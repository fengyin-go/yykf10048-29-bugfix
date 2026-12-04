"""失联移交领域协调器。

调用链：执行器登记 / 心跳上报（``worker`` 模块）
  → 按原心跳事件判定失联（``events`` 留痕、可按事件号重查/重送）
  → 生成「失联移交回执」（``handover`` 模块），只关联失联当轮该执行器负责的租约
  → 沿租约/超时/死信/审计链路完成回收（跨模块同一事务提交）
  → 租约分配凭回执受理，下发「接管指令」（``instruction`` 模块）给继任执行器
  → 继任者开始 / 确认 / 按原指令编号证明实际接管
  → 恢复补报与旧事件重送经过资格仲裁：同一租约同一时刻只有一位有效负责人。

所有办理都在 Store 的 ``BEGIN IMMEDIATE`` 写事务内完成，SQLite 写锁把并发的
失联与恢复办理串行化，检查与授权在同一事务内，因此不会出现两人同时拿到
有效继续执行资格。
"""
from __future__ import annotations

import os
import re
from contextlib import contextmanager
from datetime import datetime
from typing import Any

from app.services.base import BaseModuleService
from app.store import store as default_store

#: 心跳超过该秒数未上报即判定失联（可由环境变量或单次请求覆盖）。
HEARTBEAT_TIMEOUT_SECONDS = int(
    os.environ.get("WORKER_HEARTBEAT_TIMEOUT_SECONDS", "300")
)

TIME_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%dT%H:%M",
    "%Y-%m-%d",
    "%Y/%m/%d %H:%M:%S",
    "%Y/%m/%d %H:%M",
    "%Y/%m/%d",
)

# 租约处于这些状态时仍属于原负责人当轮在办，失联轮次可以回收。
ACTIVE_LEASE_STATUSES = ("草稿", "待确认", "已确认")
# 已经走完回收/撤回终态的租约不再被新一轮失联重复关联。
RECLAIMED_LEASE_STATUSES = ("已回收", "已撤回")

GRANT_VALID_PREFIX = "有效"

_ALIASES: dict[str, list[str]] = {
    "worker_no": [
        "执行器编号", "执行器", "执行器号", "worker_no", "worker", "worker_id",
        "executor_id", "executor", "actor",
    ],
    "worker_id": ["执行器id", "执行器ID", "worker_id_value"],
    "hb_raw": [
        "上次心跳", "心跳时间", "心跳时刻", "心跳上报时间", "heartbeat_time",
        "heartbeat", "hb_time", "last_heartbeat", "时间",
    ],
    "event_no": [
        "心跳事件号", "事件编号", "心跳事件ID", "事件ID", "心跳事件",
        "event_id", "event_no", "eventId",
    ],
    "lease_no": [
        "租约编号", "租约号", "关联租约", "lease_no", "lease_code", "leaseId",
    ],
    "receipt_no": [
        "回执编号", "移交回执号", "失联移交回执", "回执号", "回收依据编号",
        "receipt_no", "handover_no", "receipt_id",
    ],
    "instruction_no": [
        "指令编号", "接管指令编号", "指令号", "接管指令号", "移交指令编号",
        "instruction_no", "instruction_id", "order_no", "order_id", "指令id",
    ],
    "successor": [
        "接管执行器", "接收执行器", "继任执行器", "新负责人", "接手执行器",
        "takeover_worker", "successor", "assignee", "new_owner",
    ],
    "claim_lease": [
        "补报租约", "恢复补报租约", "声称执行租约", "claim_lease",
    ],
    "timeout": ["超时秒数", "心跳超时秒数", "timeout_seconds", "timeout"],
    "ack_lost": ["回执丢失", "确认丢失", "receipt_lost", "ack_lost", "lost"],
    "force": ["强制失联", "判定失联", "force_loss", "force"],
}


def now_dt() -> datetime:
    return datetime.now()


def fmt_full(dt: datetime | None = None) -> str:
    return (dt or now_dt()).strftime("%Y-%m-%d %H:%M:%S")


def fmt_minute(dt: datetime | None = None) -> str:
    return (dt or now_dt()).strftime("%Y-%m-%d %H:%M")


def minute_key(dt: datetime) -> str:
    return dt.strftime("%Y%m%d%H%M")


def parse_time(value: Any) -> datetime | None:
    """宽松解析心跳时间；无法解析时返回 None（不抛异常打断登记链）。"""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value
    text = str(value).strip()
    if not text:
        return None
    if text.isdigit():
        number = int(text)
        if number > 10_000_000_000:  # 毫秒时间戳
            number //= 1000
        try:
            return datetime.fromtimestamp(number)
        except (OverflowError, OSError, ValueError):
            return None
    for fmt in TIME_FORMATS:
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).replace(tzinfo=None)
    except ValueError:
        return None


def pick(values: dict[str, Any] | None, key: str) -> Any:
    if not values:
        return None
    for name in _ALIASES.get(key, []):
        if name in values and str(values[name]).strip() != "":
            return values[name]
    lowered = {str(k).strip().lower(): v for k, v in values.items()}
    for name in _ALIASES.get(key, []):
        value = lowered.get(name.lower())
        if value is not None and str(value).strip() != "":
            return value
    return None


def next_id(rows: list[dict[str, Any]]) -> int:
    return max((int(row.get("id", 0) or 0) for row in rows), default=0) + 1


def as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in ("1", "true", "yes", "y", "是", "真", "丢失")


def extract_lease_token(text: Any, known: list[str]) -> str | None:
    """从「当前任务」之类自由文本里认出已知租约编号（如 L29）。"""
    if not text:
        return None
    raw = str(text)
    for code in sorted(known, key=len, reverse=True):
        if code and code in raw:
            return code
    match = re.search(r"[A-Za-z]{1,4}[-_]?\d{1,4}", raw)
    return match.group(0) if match else None


class HandoverCoordinator:
    """失联移交与资格仲裁的唯一领域入口。"""

    def __init__(self, store: Any = default_store):
        self.store = store

    # ------------------------------------------------------------------
    # 事务与基础记录
    # ------------------------------------------------------------------
    @contextmanager
    def _tx(self):
        if self.store.active.get() is not None:
            # 已在执行器/租约服务的写事务中，直接复用同一单元工作集。
            yield
        else:
            with self.store.edit("handover"):
                yield

    def _rows(self, module: str) -> list[dict[str, Any]]:
        return self.store.rows(module)

    def _add_audit(
        self,
        *,
        event_type: str,
        lease_no: str = "",
        detail: str = "",
        owner: str = "",
        note: str = "",
        event_no: str = "",
        receipt_no: str = "",
        instruction_no: str = "",
        reason: str = "",
        event_time: str = "",
    ) -> dict[str, Any]:
        rows = self._rows("audit")
        row = {
            "id": next_id(rows),
            "status": "已确认",
            "pending": False,
            "abnormal": bool(reason),
            "事件时间": event_time or fmt_full(),
            "事件类型": event_type,
            "租约编号": lease_no or "",
            "操作详情": detail,
            "负责人": owner or "",
            "附注": note or reason or detail,
            "事件编号": event_no or "",
            "关联回执": receipt_no or "",
            "指令编号": instruction_no or "",
            "失败原因": reason or "",
        }
        rows.append(row)
        return row

    def _add_event(
        self,
        *,
        event_no: str,
        idem_key: str,
        kind: str,
        worker_no: str = "",
        lease_no: str = "",
        instruction_no: str = "",
        receipt_no: str = "",
        event_time: str = "",
        heartbeat_key: str = "",
        verdict: str = "",
        owner: str = "",
        reason: str = "",
        result: str = "",
        extra: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any], bool]:
        rows = self._rows("events")
        prior = next(
            (r for r in rows if r.get("幂等键") == idem_key or r.get("事件编号") == event_no),
            None,
        )
        if prior is not None:
            return prior, True
        row: dict[str, Any] = {
            "id": next_id(rows),
            "status": "已记录",
            "pending": False,
            "abnormal": bool(reason),
            "事件编号": event_no,
            "幂等键": idem_key,
            "事件类型": kind,
            "执行器编号": worker_no or "",
            "租约编号": lease_no or "",
            "指令编号": instruction_no or "",
            "关联回执": receipt_no or "",
            "事件时间": event_time or fmt_full(),
            "接收时间": fmt_full(),
            "心跳时间键": heartbeat_key,
            "判定结果": verdict,
            "责任执行器": owner or worker_no or "",
            "失败原因": reason or "",
            "处理结果": result,
            "重送次数": 0,
        }
        if extra:
            row.update(extra)
        rows.append(row)
        return row, False

    def write_worker_todo(
        self,
        worker_no: str,
        todo: str,
        *,
        connection: str | None = None,
        abnormal: bool | None = None,
        current_task: str = "",
    ) -> list[dict[str, Any]]:
        """处理结果回写执行器待办；同一编号的登记记录全部同步，保证任一口径可查。

        若该执行器尚未在执行器状态模块登记（例如仅作为接管方出现），
        则补一条状态记录承接待办，避免处理结果无处回写。
        """
        rows = self._rows("worker")
        updated = [
            row for row in rows
            if str(row.get("执行器编号", "")).strip() == str(worker_no).strip()
        ]
        if not updated:
            row = {
                "id": next_id(rows),
                "status": "草稿",
                "pending": True,
                "abnormal": bool(abnormal),
                "执行器编号": worker_no,
                "运行状态": connection or "在册",
                "当前任务": current_task or "",
                "上次心跳": "",
                "负责人": worker_no,
                "附注": "由失联移交/接管流程自动登记并回写待办",
                "待办": todo,
                "待办时间": fmt_full(),
                "连接状态": connection or "",
            }
            rows.append(row)
            updated = [row]
        for row in updated:
            row["待办"] = todo
            row["待办时间"] = fmt_full()
            if connection is not None:
                row["连接状态"] = connection
                if not str(row.get("运行状态") or "").strip():
                    row["运行状态"] = connection
            if abnormal is not None:
                row["abnormal"] = abnormal
            if current_task:
                row["当前任务"] = current_task
        return updated

    def find_worker_rows(self, worker_no: str) -> list[dict[str, Any]]:
        return [
            r for r in self._rows("worker")
            if str(r.get("执行器编号", "")).strip() == str(worker_no).strip()
        ]

    def find_lease(self, lease_no: Any) -> dict[str, Any] | None:
        code = str(lease_no or "").strip()
        if not code:
            return None
        matches = [
            r for r in self._rows("lease")
            if str(r.get("租约编号", "")).strip() == code
        ]
        if not matches:
            # 兼容只传数字主键的调用。
            try:
                return self.store.find("lease", int(code))
            except (TypeError, ValueError):
                return None
        matches.sort(key=lambda r: (bool(r.get("回执编号")), int(r.get("id", 0) or 0)))
        return matches[-1]

    def find_receipt(self, receipt_no: Any) -> dict[str, Any] | None:
        code = str(receipt_no or "").strip()
        if not code:
            return None
        return next(
            (
                r for r in self._rows("handover")
                if r.get("记录类型", "失联移交回执") == "失联移交回执"
                and str(r.get("回执编号", "")).strip() == code
            ),
            None,
        )

    def find_instruction(self, instruction_no: Any) -> dict[str, Any] | None:
        code = str(instruction_no or "").strip()
        if not code:
            return None
        return next(
            (r for r in self._rows("instruction") if str(r.get("指令编号", "")).strip() == code),
            None,
        )

    def current_grant(self, lease: dict[str, Any]) -> dict[str, Any] | None:
        for grant in reversed(lease.get("资格序列", []) or []):
            if str(grant.get("状态", "")).startswith(GRANT_VALID_PREFIX):
                return grant
        return None

    # ------------------------------------------------------------------
    # 心跳登记与失联判定（现有执行器登记调用链的核心修复）
    # ------------------------------------------------------------------
    def on_worker_registered(self, entry: dict[str, Any], values: dict[str, Any]) -> dict[str, Any]:
        """WorkerService.create_entry 在同一事务内建好执行器记录后调用。"""
        worker_no = str(entry.get("执行器编号") or pick(values, "worker_no") or "").strip()
        hb_raw = entry.get("上次心跳")
        if hb_raw in (None, ""):
            hb_raw = pick(values, "hb_raw")
        event_no = entry.get("心跳事件号") or pick(values, "event_no")
        threshold = pick(values, "timeout")
        try:
            threshold_value = int(float(threshold)) if threshold not in (None, "") else None
        except (TypeError, ValueError):
            threshold_value = None
        loss_hint = as_bool(pick(values, "force"))
        run_status = str(entry.get("运行状态") or values.get("运行状态") or "")
        if any(mark in run_status for mark in ("失联", "离线", "漏报", "过期")):
            loss_hint = True
        return self.heartbeat_report(
            {
                "执行器编号": worker_no,
                "上次心跳": hb_raw,
                "心跳事件号": event_no,
                "超时秒数": threshold_value,
                "强制失联": loss_hint,
                "当前任务": entry.get("当前任务") or values.get("当前任务"),
                "补报租约": pick(values, "claim_lease"),
            },
            worker_entry=entry,
        )

    def heartbeat_report(
        self,
        body: dict[str, Any] | None = None,
        *,
        worker_entry: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        body = dict(body or {})
        with self._tx():
            return self._heartbeat(body, worker_entry=worker_entry)

    def _heartbeat(self, body: dict[str, Any], *, worker_entry: dict[str, Any] | None) -> dict[str, Any]:
        worker_no = str(pick(body, "worker_no") or "").strip()
        if not worker_no:
            return {"ok": False, "message": "缺少执行器编号，无法登记心跳"}
        hb_raw = pick(body, "hb_raw")
        explicit_event = pick(body, "event_no")
        hb_dt = parse_time(hb_raw)
        hb_key = minute_key(hb_dt) if hb_dt else ""
        if explicit_event:
            event_no = str(explicit_event).strip()
            idem_key = f"heartbeat-event:{worker_no}:{event_no}"
        elif hb_dt is not None:
            event_no = f"HB-{worker_no}-{hb_key}"
            idem_key = f"heartbeat-minute:{worker_no}:{hb_key}"
        else:
            slug = re.sub(r"[^0-9A-Za-z]+", "_", str(hb_raw or "unknown"))[:40] or "unknown"
            event_no = f"HB-{worker_no}-{slug}"
            idem_key = f"heartbeat-raw:{worker_no}:{slug}"

        # 幂等：同一原心跳事件（或同一分钟的同一次心跳）重送，直接回放原判定。
        prior = next(
            (r for r in self._rows("events") if r.get("幂等键") == idem_key),
            None,
        )
        if prior is None and hb_key:
            prior = next(
                (
                    r for r in self._rows("events")
                    if r.get("事件类型") == "心跳上报"
                    and r.get("执行器编号") == worker_no
                    and r.get("心跳时间键") == hb_key
                ),
                None,
            )
        if prior is not None:
            return self._replay_heartbeat(prior, worker_no, event_no, worker_entry)

        threshold_raw = pick(body, "timeout")
        try:
            threshold = int(float(threshold_raw)) if threshold_raw not in (None, "") else HEARTBEAT_TIMEOUT_SECONDS
        except (TypeError, ValueError):
            threshold = HEARTBEAT_TIMEOUT_SECONDS
        force_loss = as_bool(pick(body, "force"))

        if hb_dt is None and not force_loss:
            event, _ = self._add_event(
                event_no=event_no, idem_key=idem_key, kind="心跳上报",
                worker_no=worker_no, event_time=str(hb_raw or ""),
                verdict="无法判定", result="心跳时间无法解析，未作失联判定",
            )
            if worker_entry is not None:
                worker_entry["心跳事件号"] = event_no
                worker_entry["判定结果"] = "无法判定"
            return {
                "ok": True, "replayed": False, "judgment": "无法判定",
                "event": event, "message": "心跳时间格式无法解析，未作出失联判定",
            }

        age = (now_dt() - hb_dt).total_seconds() if hb_dt else None
        stale = bool(force_loss or (age is not None and age > threshold))
        reason = ""
        if stale:
            if force_loss and (age is None or age <= threshold):
                reason = f"按登记信号判定 {worker_no} 失联（原心跳：{hb_raw or '未提供'}）"
            else:
                reason = (
                    f"执行器 {worker_no} 原心跳 {hb_raw} 距今约 {int(age or 0)} 秒，"
                    f"超过心跳超时 {threshold} 秒，漏报判定失联"
                )
        verdict = "失联" if stale else "在线"
        event, _ = self._add_event(
            event_no=event_no, idem_key=idem_key, kind="心跳上报",
            worker_no=worker_no, event_time=fmt_full(hb_dt) if hb_dt else str(hb_raw or ""),
            heartbeat_key=hb_key, verdict=verdict, owner=worker_no,
            reason=reason, result=("触发失联移交轮次" if stale else "心跳正常"),
        )

        if worker_entry is not None:
            worker_entry["心跳事件号"] = event_no
            worker_entry["判定结果"] = verdict
            worker_entry["连接状态"] = "失联" if stale else "在线"
            worker_entry["abnormal"] = stale

        if not stale:
            self.write_worker_todo(
                worker_no,
                f"心跳正常（事件 {event_no}，{fmt_minute(hb_dt) if hb_dt else hb_raw}），执行器在线。",
                connection="在线", abnormal=False,
            )
            self._add_audit(
                event_type="心跳正常", owner=worker_no, event_no=event_no,
                detail=f"收到 {worker_no} 心跳 {hb_raw}，判定在线",
                event_time=fmt_full(hb_dt) if hb_dt else "",
            )
            claim = pick(body, "claim_lease") or extract_lease_token(
                body.get("当前任务"), [r.get("租约编号") for r in self._rows("lease")]
            )
            if claim:
                recovery = self._recover(
                    worker_no=worker_no, claim_lease=claim, event_no=event_no,
                    hb_dt=hb_dt, source="心跳补报",
                )
                return {"ok": recovery.get("ok", True), "judgment": "在线", "event": event,
                        "recovery": recovery, "message": recovery.get("message", "心跳已登记")}
            return {
                "ok": True, "replayed": False, "judgment": "在线", "event": event,
                "message": f"执行器 {worker_no} 心跳正常",
            }

        receipt = self._run_loss_round(worker_no, event, reason, threshold)
        return {
            "ok": True, "replayed": False, "judgment": "失联",
            "event": event, "receipt": receipt,
            "receipt_no": receipt["回执编号"],
            "lease_nos": receipt["关联租约编号列表"],
            "message": (
                f"判定 {worker_no} 失联：已生成移交回执 {receipt['回执编号']}，"
                f"回收租约 {('、'.join(receipt['关联租约编号列表']) or '无')}"
            ),
        }

    def _replay_heartbeat(
        self,
        prior: dict[str, Any],
        worker_no: str,
        event_no: str,
        worker_entry: dict[str, Any] | None,
    ) -> dict[str, Any]:
        count = int(prior.get("重送次数", 0) or 0) + 1
        prior["重送次数"] = count
        prior["最近重送时间"] = fmt_full()
        receipt = next(
            (r for r in self._rows("handover")
             if r.get("心跳事件号") == prior.get("事件编号")
             and r.get("失联执行器") == prior.get("执行器编号", worker_no)),
            None,
        )
        replay_event, _ = self._add_event(
            event_no=f"{prior.get('事件编号')}#重送{count}",
            idem_key=f"replay:{prior.get('事件编号')}:{count}",
            kind="事件重送", worker_no=worker_no,
            lease_no=prior.get("租约编号", ""), receipt_no=(receipt or {}).get("回执编号", ""),
            event_time=fmt_full(), verdict=prior.get("判定结果", ""),
            owner=prior.get("责任执行器", worker_no),
            reason=prior.get("失败原因", ""),
            result=f"原心跳事件重送第 {count} 次，返回原判定与回执，不重复回收/授权",
        )
        self._add_audit(
            event_type="事件重送", owner=worker_no,
            event_no=prior.get("事件编号", ""),
            receipt_no=(receipt or {}).get("回执编号", ""),
            lease_no=prior.get("租约编号", ""),
            detail=f"原心跳事件 {prior.get('事件编号')} 重送（第 {count} 次），原判定 {prior.get('判定结果')}",
            reason=prior.get("失败原因", ""),
        )
        todo = (
            f"原心跳事件 {prior.get('事件编号')} 为重送（第 {count} 次）："
            f"失联判定与回执 {(receipt or {}).get('回执编号', '—')} 保持不变，"
            "不会重复回收，也不恢复你的继续执行资格。"
            if prior.get("判定结果") == "失联"
            else f"原心跳事件 {prior.get('事件编号')} 重送（第 {count} 次），原判定保持不变。"
        )
        self.write_worker_todo(worker_no, todo)
        if worker_entry is not None:
            worker_entry["心跳事件号"] = prior.get("事件编号", event_no)
            worker_entry["判定结果"] = prior.get("判定结果", "")
            worker_entry["连接状态"] = "失联" if prior.get("判定结果") == "失联" else "在线"
            worker_entry["abnormal"] = prior.get("判定结果") == "失联"
        return {
            "ok": True, "replayed": True, "judgment": prior.get("判定结果"),
            "event": prior, "replay_event": replay_event, "receipt": receipt,
            "receipt_no": (receipt or {}).get("回执编号"),
            "lease_nos": (receipt or {}).get("关联租约编号列表", []),
            "message": "原心跳事件已处理过：按原事件返回失联判定与移交回执，未重复办理",
        }

    # ------------------------------------------------------------------
    # 失联轮次：回执 + 只关联当轮负责租约 + 回收链路
    # ------------------------------------------------------------------
    def _run_loss_round(
        self,
        worker_no: str,
        event: dict[str, Any],
        reason: str,
        threshold: int,
    ) -> dict[str, Any]:
        receipts = self._rows("handover")
        receipt_id = next_id(receipts)
        receipt_no = f"HS-{worker_no}-{receipt_id:04d}"
        receipt: dict[str, Any] = {
            "id": receipt_id,
            "回执编号": receipt_no,
            "记录类型": "失联移交回执",
            "status": "待受理",
            "回执状态": "待受理",
            "pending": True,
            "abnormal": True,
            "失联执行器": worker_no,
            "负责人": worker_no,
            "心跳事件号": event["事件编号"],
            "幂等键": event.get("幂等键", ""),
            "失联时间": event.get("事件时间", ""),
            "判定时间": fmt_full(),
            "心跳超时秒数": threshold,
            "关联租约": "",
            "关联租约编号列表": [],
            "租约数": 0,
            "回收记录": [],
            "接管执行器": "",
            "指令编号": "",
            "指令编号列表": [],
            "处理结果": "已完成租约回收，等待租约分配凭回执受理",
            "失败原因": reason,
            "重送次数": 0,
            "附注": f"失联移交回执：可按原心跳事件 {event['事件编号']} 重查失联判定与回收依据",
        }
        receipts.append(receipt)

        # 只关联失联当轮该执行器仍负责、且未处于回收终态的租约。
        candidates = [
            lr for lr in self._rows("lease")
            if str(lr.get("负责人", "")).strip() == worker_no
            and lr.get("status") not in RECLAIMED_LEASE_STATUSES
        ]
        lease_nos: list[str] = []
        for lr in candidates:
            lease_no = str(lr.get("租约编号") or f"LEASE-{lr.get('id')}")
            lease_nos.append(lease_no)
            self._reclaim_lease(lr, receipt, event, reason)

        receipt["关联租约"] = "、".join(lease_nos)
        receipt["关联租约编号列表"] = lease_nos
        receipt["租约数"] = len(lease_nos)

        event["关联回执"] = receipt_no
        event["租约编号"] = "、".join(lease_nos)
        event["处理结果"] = f"生成回执 {receipt_no}，回收租约 {('、'.join(lease_nos) or '无')}"

        self._add_audit(
            event_type="失联判定", owner=worker_no,
            event_no=event["事件编号"], receipt_no=receipt_no,
            lease_no="、".join(lease_nos), reason=reason,
            detail=(
                f"执行器 {worker_no} 心跳漏报判定失联，生成移交回执 {receipt_no}；"
                f"当轮负责租约：{('、'.join(lease_nos) or '无')}"
            ),
        )
        if lease_nos:
            self._add_audit(
                event_type="租约回收", owner=worker_no,
                event_no=event["事件编号"], receipt_no=receipt_no,
                lease_no="、".join(lease_nos), reason=reason,
                detail=f"凭回执 {receipt_no} 回收租约 {('、'.join(lease_nos))}，等待移交受理",
            )

        todo = (
            f"你已被判定失联（原心跳事件 {event['事件编号']}）。当轮负责的租约 "
            f"{('、'.join(lease_nos) or '无')} 已凭回执 {receipt_no} 回收；"
            "在移交受理完成前不得继续执行，可按原心跳事件号重查判定。"
        )
        self.write_worker_todo(worker_no, todo, connection="失联", abnormal=True)
        return receipt

    def _reclaim_lease(
        self,
        lease: dict[str, Any],
        receipt: dict[str, Any],
        event: dict[str, Any],
        reason: str,
    ) -> None:
        lease_no = str(lease.get("租约编号") or f"LEASE-{lease.get('id')}")
        worker_no = receipt["失联执行器"]
        now_min = fmt_minute()
        now_full = fmt_full()

        # 超时回收记录：租约编号使用业务历史编号，兼容数字主键。
        timeout_rows = self._rows("timeout")
        timeout_row = {
            "id": next_id(timeout_rows),
            "status": "已确认",
            "pending": False,
            "abnormal": True,
            "租约编号": lease_no,
            "超时时长": f"心跳超时 {receipt.get('心跳超时秒数', HEARTBEAT_TIMEOUT_SECONDS)} 秒",
            "回收时间": now_min,
            "回收原因": reason,
            "负责人": worker_no,
            "附注": (
                f"回收依据：失联移交回执 {receipt['回执编号']}；"
                f"原心跳事件 {event['事件编号']}；lease_id={lease.get('id')}"
            ),
            "回执编号": receipt["回执编号"],
            "失联事件号": event["事件编号"],
            "回收状态": "已回收",
            "历史租约主键": lease.get("id"),
        }
        timeout_rows.append(timeout_row)

        # 死信/失败追踪记录：编号优先用业务租约号，保留历史 DL-<数字id> 兼容。
        dead_rows = self._rows("deadletter")
        dl_no = f"DL-{lease_no}"
        if any(str(r.get("死信编号")) == dl_no for r in dead_rows):
            dl_no = f"DL-{lease_no}-R{next_id(dead_rows)}"
        dead_row = {
            "id": next_id(dead_rows),
            "status": "草稿",
            "pending": True,
            "abnormal": True,
            "死信编号": dl_no,
            "原始队列": lease.get("任务类型", ""),
            "失败原因": f"{reason}；租约 {lease_no} 回收后等待凭回执移交",
            "重投次数": "0",
            "负责人": worker_no,
            "附注": f"回执 {receipt['回执编号']}；原心跳事件 {event['事件编号']}",
            "关联租约": lease_no,
            "回执编号": receipt["回执编号"],
            "历史编号": f"DL-{lease.get('id')}",
        }
        dead_rows.append(dead_row)

        # 租约本体转入回收态，并撤销原负责人的有效资格授予。
        grants = lease.setdefault("资格序列", [])
        epoch = int(lease.get("资格轮次", 1) or 1)
        for grant in grants:
            if str(grant.get("状态", "")).startswith(GRANT_VALID_PREFIX):
                grant["状态"] = "已撤销"
                grant["撤销原因"] = reason
                grant["撤销时间"] = now_full
        grants.append({
            "轮次": epoch,
            "执行器": worker_no,
            "依据": "失联当轮租约负责",
            "依据编号": "",
            "状态": "已撤销",
            "时间": now_full,
            "原因": reason,
        })

        lease.update({
            "status": "已回收",
            "pending": True,
            "abnormal": True,
            "回收前状态": lease.get("status", "草稿"),
            "原负责人": worker_no,
            "负责人": worker_no,
            "回执编号": receipt["回执编号"],
            "回收依据": (
                f"回收依据：失联移交回执 {receipt['回执编号']}"
                f"（对应失联执行器 {worker_no}，原心跳事件 {event['事件编号']}）"
            ),
            "失联事件号": event["事件编号"],
            "回收时间": now_min,
            "回收原因": reason,
            "资格状态": "失联冻结待移交",
            "资格轮次": epoch,
        })
        receipt.setdefault("回收记录", []).append({
            "租约编号": lease_no,
            "lease_id": lease.get("id"),
            "超时回收记录id": timeout_row["id"],
            "死信编号": dl_no,
        })

    # ------------------------------------------------------------------
    # 租约分配凭回执受理 → 接管指令
    # ------------------------------------------------------------------
    def accept_handover(
        self,
        body: dict[str, Any] | None = None,
        *,
        lease_entry: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        body = dict(body or {})
        with self._tx():
            return self._accept(body, lease_entry=lease_entry)

    def _accept(self, body: dict[str, Any], *, lease_entry: dict[str, Any] | None) -> dict[str, Any]:
        receipt_no = pick(body, "receipt_no")
        successor = str(pick(body, "successor") or "").strip()
        instruction_no = pick(body, "instruction_no")
        lease_no = pick(body, "lease_no")
        if lease_entry is not None:
            lease_no = lease_no or lease_entry.get("租约编号")
            receipt_no = receipt_no or lease_entry.get("回执编号")

        receipt = self.find_receipt(receipt_no) if receipt_no else None
        lease = self.find_lease(lease_no) if lease_no else None
        if receipt is None and lease is not None:
            receipt = self.find_receipt(lease.get("回执编号"))
        if receipt is None:
            candidates = [
                r for r in self._rows("handover")
                if r.get("记录类型", "失联移交回执") == "失联移交回执"
                and r.get("status") == "待受理"
            ]
            if lease_no:
                candidates = [
                    r for r in candidates
                    if lease_no in r.get("关联租约编号列表", [])
                ]
            receipt = candidates[-1] if candidates else None
        if receipt is None:
            return {
                "ok": False,
                "message": "没有可受理的失联移交回执：租约分配必须凭失联移交回执受理，不能无依据接管",
            }
        if receipt.get("status") == "已解除":
            return {
                "ok": False,
                "message": f"回执 {receipt['回执编号']} 已因原负责人恢复而解除，不能再受理移交",
                "receipt": receipt,
            }
        if not successor:
            return {"ok": False, "message": "受理移交缺少接管执行器编号（如 W30）"}

        instruction_rows = self._rows("instruction")
        if instruction_no:
            existing = self.find_instruction(instruction_no)
            if existing is not None:
                return self._accept_replay(existing, receipt)
        existing = next(
            (
                r for r in instruction_rows
                if r.get("关联回执") == receipt["回执编号"]
                and str(r.get("接管执行器", "")).strip() == successor
                and r.get("指令状态") != "已失效"
            ),
            None,
        )
        if existing is not None:
            return self._accept_replay(existing, receipt)

        if receipt.get("status") == "已受理" and receipt.get("接管执行器") \
                and str(receipt["接管执行器"]).strip() != successor:
            return {
                "ok": False,
                "message": (
                    f"回执 {receipt['回执编号']} 已受理给 {receipt['接管执行器']}，"
                    f"不能再受理给 {successor}：同一租约同一轮移交只能有一位接管负责人"
                ),
                "receipt": receipt,
            }

        lease_nos = list(receipt.get("关联租约编号列表") or [])
        if lease_no and lease_no not in lease_nos:
            lease_nos.insert(0, str(lease_no))
        if not lease_nos and lease is not None:
            lease_nos = [str(lease.get("租约编号"))]

        instructions: list[dict[str, Any]] = []
        for index, ln in enumerate(lease_nos):
            target = self.find_lease(ln)
            if target is None:
                continue
            if instruction_no and len(lease_nos) == 1:
                ino = str(instruction_no).strip()
                if self.find_instruction(ino) is not None:
                    instructions.append(self.find_instruction(ino))  # type: ignore[arg-type]
                    continue
            else:
                ino = f"JJ-{ln}-{successor}-{next_id(instruction_rows):03d}"
            inst = {
                "id": next_id(instruction_rows),
                "status": "已下发",
                "pending": True,
                "abnormal": False,
                "指令编号": ino,
                "记录类型": "接管指令",
                "关联回执": receipt["回执编号"],
                "租约编号": ln,
                "失联执行器": receipt.get("失联执行器", ""),
                "接管执行器": successor,
                "负责人": successor,
                "指令状态": "已下发",
                "下发时间": fmt_full(),
                "开始时间": "",
                "确认时间": "",
                "证明时间": "",
                "回执状态": "待确认",
                "失败原因": "",
                "重送次数": 0,
                "附注": f"凭失联移交回执 {receipt['回执编号']} 下发；原心跳事件 {receipt.get('心跳事件号')}",
            }
            instruction_rows.append(inst)
            instructions.append(inst)
            self._grant_takeover(target, receipt, inst, successor, stage="有效-待开始")
            self._add_event(
                event_no=f"EVT-{ino}", idem_key=f"instruction-issue:{ino}",
                kind="接管指令", worker_no=successor, lease_no=ln,
                instruction_no=ino, receipt_no=receipt["回执编号"],
                event_time=inst["下发时间"], verdict="已下发", owner=successor,
                result=f"向 {successor} 下发 L 租约 {ln} 接管指令",
            )
            self._add_audit(
                event_type="移交受理", owner=successor, lease_no=ln,
                instruction_no=ino, receipt_no=receipt["回执编号"],
                detail=(
                    f"租约分配凭回执 {receipt['回执编号']} 受理："
                    f"原负责人 {receipt.get('失联执行器')} 失联回收，"
                    f"向 {successor} 下发接管指令 {ino}"
                ),
            )

        receipt["status"] = "已受理"
        receipt["回执状态"] = "已受理"
        receipt["pending"] = True
        receipt["接管执行器"] = successor
        receipt["受理时间"] = fmt_full()
        receipt["指令编号"] = instructions[0]["指令编号"] if instructions else ""
        receipt.setdefault("指令编号列表", []).extend(i["指令编号"] for i in instructions)
        receipt["处理结果"] = f"已受理并向 {successor} 下发 {len(instructions)} 条接管指令"

        self.write_worker_todo(
            successor,
            (
                f"已收到接管指令 {receipt['指令编号'] or instructions[0]['指令编号'] if instructions else ''}："
                f"请开始执行租约 {('、'.join(lease_nos))}（原负责人 {receipt.get('失联执行器')} 失联，"
                f"回执 {receipt['回执编号']}）。开始/完成后请按原指令编号确认或证明接管。"
            ),
            connection="待接管", abnormal=False, current_task="、".join(lease_nos),
        )
        lost_worker = receipt.get("失联执行器", "")
        if lost_worker and lost_worker != successor:
            self.write_worker_todo(
                lost_worker,
                (
                    f"租约 {('、'.join(lease_nos))} 的移交回执 {receipt['回执编号']} 已受理，"
                    f"接管指令已下发给 {successor}。你不再拥有这些租约的继续执行资格；"
                    "如已恢复通讯，可发起恢复补报，系统将按资格仲裁处理。"
                ),
                connection="失联", abnormal=True,
            )

        primary = instructions[0] if instructions else None
        return {
            "ok": True, "replayed": False, "receipt": receipt,
            "instruction": primary, "instructions": instructions,
            "lease": self.find_lease(
                (primary or {}).get("租约编号") or (lease_nos[0] if lease_nos else "")
            ),
            "message": (
                f"已凭回执 {receipt['回执编号']} 受理移交，"
                f"接管指令 {primary['指令编号'] if primary else '—'} 已下发给 {successor}"
            ),
        }

    def _accept_replay(self, existing: dict[str, Any], receipt: dict[str, Any]) -> dict[str, Any]:
        lease = self.find_lease(existing.get("租约编号"))
        self._add_audit(
            event_type="移交受理重放", owner=existing.get("接管执行器", ""),
            lease_no=existing.get("租约编号", ""),
            instruction_no=existing.get("指令编号", ""),
            receipt_no=receipt.get("回执编号", ""),
            detail=f"接管指令 {existing.get('指令编号')} 已存在，重复受理按原指令返回",
        )
        return {
            "ok": True, "replayed": True, "receipt": receipt,
            "instruction": existing, "instructions": [existing], "lease": lease,
            "message": f"接管指令 {existing.get('指令编号')} 已存在，按原指令编号返回",
        }

    def _grant_takeover(
        self,
        lease: dict[str, Any],
        receipt: dict[str, Any],
        instruction: dict[str, Any],
        successor: str,
        *,
        stage: str,
    ) -> dict[str, Any]:
        epoch = int(lease.get("资格轮次", 1) or 1) + 1
        for grant in lease.get("资格序列", []):
            if str(grant.get("状态", "")).startswith(GRANT_VALID_PREFIX):
                grant["状态"] = "已撤销"
                grant["撤销原因"] = "新接管指令生效，负责人资格唯一"
                grant["撤销时间"] = fmt_full()
        grant = {
            "轮次": epoch,
            "执行器": successor,
            "依据": "失联移交回执受理",
            "依据编号": receipt["回执编号"],
            "指令编号": instruction["指令编号"],
            "状态": stage,
            "时间": fmt_full(),
        }
        lease.setdefault("资格序列", []).append(grant)
        lease["资格轮次"] = epoch
        lease["负责人"] = successor
        lease["接管执行器"] = successor
        lease["接管指令编号"] = instruction["指令编号"]
        lease["回执编号"] = receipt["回执编号"]
        lease["资格状态"] = {
            "有效-待开始": "移交受理-等待开始",
            "有效-接管中": "接管中（确认回执待补）",
            "有效-实际接管": "已接管-执行中",
        }.get(stage, stage)
        return grant

    # ------------------------------------------------------------------
    # 继任者开始 / 确认 / 按原指令编号证明接管
    # ------------------------------------------------------------------
    def start_takeover(self, body: dict[str, Any] | None = None) -> dict[str, Any]:
        with self._tx():
            return self._start(dict(body or {}))

    def _resolve_instruction(self, body: dict[str, Any]) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        inst = self.find_instruction(pick(body, "instruction_no"))
        lease = None
        if inst is None:
            lease_no = pick(body, "lease_no")
            lease = self.find_lease(lease_no) if lease_no else None
            if lease is not None and lease.get("接管指令编号"):
                inst = self.find_instruction(lease["接管指令编号"])
        worker_no = str(pick(body, "worker_no") or "").strip()
        if inst is None and worker_no:
            active = [
                r for r in self._rows("instruction")
                if str(r.get("接管执行器", "")).strip() == worker_no
                and r.get("指令状态") in ("已下发", "已开始", "已确认", "已证明")
            ]
            if len(active) == 1:
                inst = active[0]
        if inst is not None and lease is None:
            lease = self.find_lease(inst.get("租约编号"))
        return inst, lease

    def _start(self, body: dict[str, Any]) -> dict[str, Any]:
        inst, lease = self._resolve_instruction(body)
        if inst is None:
            return {"ok": False, "message": "找不到接管指令：开始接管需要原指令编号或租约编号"}
        worker_no = str(pick(body, "worker_no") or inst.get("接管执行器") or "").strip()
        if worker_no and str(inst.get("接管执行器", "")).strip() != worker_no:
            return {
                "ok": False,
                "message": f"指令 {inst['指令编号']} 的接管执行器是 {inst.get('接管执行器')}，{worker_no} 无权开始",
                "instruction": inst,
            }
        lost = as_bool(pick(body, "ack_lost"))
        first_start = not inst.get("开始时间")
        if first_start:
            inst["开始时间"] = fmt_full()
        inst["指令状态"] = "已开始"
        inst["pending"] = True

        if lease is not None:
            grant = self._update_grant_stage(lease, inst, "有效-接管中")
        else:
            grant = None

        if lost:
            inst["回执状态"] = "回执丢失"
            inst["失败原因"] = (
                f"{inst.get('接管执行器')} 接管租约 {inst.get('租约编号')} 的确认回执丢失"
                "（回传未达），系统未收到接管确认；需按原指令编号 "
                f"{inst['指令编号']} 补证实际接管"
            )
            self._add_event(
                event_no=f"EVT-{inst['指令编号']}-ACKLOST",
                idem_key=f"ack-lost:{inst['指令编号']}:{inst.get('开始时间')}",
                kind="接管回执丢失", worker_no=worker_no,
                lease_no=inst.get("租约编号", ""), instruction_no=inst["指令编号"],
                receipt_no=inst.get("关联回执", ""), verdict="回执丢失",
                owner=worker_no, reason=inst["失败原因"],
                result="开始已记录，确认回执丢失，等待按原指令编号补证",
            )
            self._add_audit(
                event_type="接管回执丢失", owner=worker_no,
                lease_no=inst.get("租约编号", ""), instruction_no=inst["指令编号"],
                receipt_no=inst.get("关联回执", ""), reason=inst["失败原因"],
                detail=inst["失败原因"],
            )
            self.write_worker_todo(
                worker_no,
                f"你已开始执行租约 {inst.get('租约编号')}（指令 {inst['指令编号']}），"
                "但接管确认回执丢失。恢复通讯后请按原指令编号发起「证明接管」。",
                connection="接管中", abnormal=True, current_task=str(inst.get("租约编号", "")),
            )
            return {
                "ok": True, "receipt_lost": True, "instruction": inst, "lease": lease,
                "grant": grant,
                "message": "已记录开始接管；接管确认回执丢失，可稍后按原指令编号证明实际接管",
            }

        inst["回执状态"] = "开始已记录"
        self._add_event(
            event_no=f"EVT-{inst['指令编号']}-START",
            idem_key=f"start:{inst['指令编号']}",
            kind="接管开始", worker_no=worker_no,
            lease_no=inst.get("租约编号", ""), instruction_no=inst["指令编号"],
            receipt_no=inst.get("关联回执", ""), verdict="已开始", owner=worker_no,
            result=f"{worker_no} 按指令 {inst['指令编号']} 开始执行 {inst.get('租约编号')}",
        )
        self._add_audit(
            event_type="接管开始", owner=worker_no,
            lease_no=inst.get("租约编号", ""), instruction_no=inst["指令编号"],
            receipt_no=inst.get("关联回执", ""),
            detail=f"{worker_no} 按原指令 {inst['指令编号']} 开始执行租约 {inst.get('租约编号')}",
        )
        self.write_worker_todo(
            worker_no,
            f"正在执行租约 {inst.get('租约编号')}（接管指令 {inst['指令编号']}）；请按时确认。",
            connection="接管中", abnormal=False, current_task=str(inst.get("租约编号", "")),
        )
        return {
            "ok": True, "receipt_lost": False, "instruction": inst, "lease": lease,
            "grant": grant, "replayed": not first_start,
            "message": f"{worker_no} 已按指令 {inst['指令编号']} 开始接管 {inst.get('租约编号')}",
        }

    def confirm_takeover(self, body: dict[str, Any] | None = None) -> dict[str, Any]:
        with self._tx():
            return self._confirm(dict(body or {}), proof=False)

    def prove_takeover(self, body: dict[str, Any] | None = None) -> dict[str, Any]:
        with self._tx():
            return self._confirm(dict(body or {}), proof=True)

    def _confirm(self, body: dict[str, Any], *, proof: bool) -> dict[str, Any]:
        inst, lease = self._resolve_instruction(body)
        if inst is None:
            return {"ok": False, "message": "找不到接管指令：证明/确认接管需要原指令编号"}
        worker_no = str(pick(body, "worker_no") or inst.get("接管执行器") or "").strip()
        if worker_no and str(inst.get("接管执行器", "")).strip() != worker_no:
            return {
                "ok": False,
                "message": f"指令 {inst['指令编号']} 属于 {inst.get('接管执行器')}，{worker_no} 不能证明接管",
                "instruction": inst,
            }
        already = inst.get("指令状态") in ("已确认", "已证明")
        lost_before = inst.get("回执状态") == "回执丢失" or bool(inst.get("失败原因"))
        # 幂等：同一指令的同阶确认/证明重复送达时，直接返回既有结论，不重复写审计。
        terminal_states = ("已证明",) if proof else ("已确认", "已证明")
        if inst.get("指令状态") in terminal_states and not as_bool(body.get("force")):
            return {
                "ok": True, "replayed": True, "proof": proof,
                "instruction": inst, "lease": lease,
                "message": f"指令 {inst['指令编号']} 已完成{'证明' if proof else '确认'}，按原指令编号返回既有结果",
            }
        now = fmt_full()
        if not inst.get("开始时间"):
            inst["开始时间"] = now
        inst["确认时间"] = inst.get("确认时间") or now
        if proof:
            inst["证明时间"] = now
            inst["指令状态"] = "已证明"
            inst["回执状态"] = "补证成功" if lost_before else "已确认"
        else:
            inst["指令状态"] = "已确认"
            inst["回执状态"] = "已签收"
        inst["pending"] = False
        # 失败原因保留追查链：补证成功也不清空历史，只追加结论。
        if proof and lost_before:
            inst["补证说明"] = (
                f"{now} {worker_no} 恢复后按原指令编号 {inst['指令编号']} 证明实际接管；"
                f"此前回执丢失原因保留：{inst.get('失败原因','')}"
            )
        elif not proof:
            inst["失败原因"] = ""

        if lease is not None:
            self._finalize_lease(lease, inst, worker_no, proof=proof)

        # 接管完成（确认或补证）后，本轮失联移交回执闭环。
        receipt = self.find_receipt(inst.get("关联回执")) if inst.get("关联回执") else None
        if receipt is not None and receipt.get("status") not in ("已解除", "已完成"):
            receipt["status"] = "已完成"
            receipt["回执状态"] = "已完成"
            receipt["pending"] = False
            receipt["完成时间"] = now

        kind = "接管证明" if proof else "接管确认"
        event_idem = f"prove:{inst['指令编号']}" if proof else f"confirm:{inst['指令编号']}"
        event_no = f"EVT-{inst['指令编号']}-{'PROVE' if proof else 'CONFIRM'}"
        self._add_event(
            event_no=event_no, idem_key=event_idem, kind=kind,
            worker_no=worker_no, lease_no=inst.get("租约编号", ""),
            instruction_no=inst["指令编号"], receipt_no=inst.get("关联回执", ""),
            verdict=inst["指令状态"], owner=worker_no,
            reason=inst.get("失败原因", "") if not proof else "",
            result=(
                f"{worker_no} 按原指令编号 {inst['指令编号']} 证明实际接管"
                + ("（补齐丢失回执）" if proof and lost_before else "")
            ),
        )
        self._add_audit(
            event_type=kind, owner=worker_no, lease_no=inst.get("租约编号", ""),
            instruction_no=inst["指令编号"], receipt_no=inst.get("关联回执", ""),
            reason=inst.get("失败原因", "") if (proof and lost_before) else "",
            detail=(
                f"{worker_no} 按原指令 {inst['指令编号']} "
                + ("证明实际接管，租约转入执行中" if proof else "确认接管，租约转入已确认")
                + (f"；历史失败原因可追查：{inst.get('失败原因','')}" if proof and lost_before else "")
            ),
        )
        self.write_worker_todo(
            worker_no,
            f"已{'按原指令编号证明' if proof else '确认'}实际接管租约 {inst.get('租约编号')}"
            f"（指令 {inst['指令编号']}），现在是该租约唯一有效负责人，任务执行中。",
            connection="在线", abnormal=False, current_task=str(inst.get("租约编号", "")),
        )
        return {
            "ok": True, "replayed": already, "proof": proof,
            "instruction": inst, "lease": lease,
            "message": (
                f"{worker_no} 已按原指令编号 {inst['指令编号']} 证明实际接管 "
                f"{inst.get('租约编号')}，资格仲裁通过"
            ),
        }

    def _update_grant_stage(
        self, lease: dict[str, Any], inst: dict[str, Any], stage: str
    ) -> dict[str, Any] | None:
        grant = next(
            (g for g in reversed(lease.get("资格序列", []))
             if g.get("指令编号") == inst["指令编号"]),
            None,
        )
        if grant is None:
            receipt = self.find_receipt(inst.get("关联回执")) or {}
            grant = self._grant_takeover(lease, receipt, inst, inst.get("接管执行器", ""), stage=stage)
        else:
            grant["状态"] = stage
            lease["资格状态"] = "接管中（确认回执待补）" if stage == "有效-接管中" else stage
        return grant

    def _finalize_lease(
        self, lease: dict[str, Any], inst: dict[str, Any], worker_no: str, *, proof: bool
    ) -> None:
        successor = worker_no or inst.get("接管执行器", "")
        for grant in lease.get("资格序列", []):
            if grant.get("指令编号") == inst["指令编号"]:
                grant["状态"] = "有效-实际接管"
                grant["确认时间"] = fmt_full()
        lease.update({
            "status": "已确认",
            "pending": False,
            "abnormal": False,
            "负责人": successor,
            "接管执行器": successor,
            "接管指令编号": inst["指令编号"],
            "资格状态": "已接管-执行中",
            "实际接管人": successor,
            "接管证明时间": fmt_full(),
        })

    # ------------------------------------------------------------------
    # 执行器恢复通讯 + 补报在执行租约（资格仲裁）
    # ------------------------------------------------------------------
    def recover_worker(self, body: dict[str, Any] | None = None) -> dict[str, Any]:
        with self._tx():
            return self._recover_public(dict(body or {}))

    def _recover_public(self, body: dict[str, Any]) -> dict[str, Any]:
        worker_no = str(pick(body, "worker_no") or "").strip()
        if not worker_no:
            return {"ok": False, "message": "缺少执行器编号，无法办理恢复"}
        hb_raw = pick(body, "hb_raw") or fmt_full()
        hb_dt = parse_time(hb_raw) or now_dt()
        event_no = pick(body, "event_no") or f"RC-{worker_no}-{minute_key(hb_dt)}"
        idem_key = f"recover:{worker_no}:{event_no}"
        prior = next((r for r in self._rows("events") if r.get("幂等键") == idem_key), None)
        if prior is not None:
            return {
                "ok": True, "replayed": True, "event": prior,
                "message": f"{worker_no} 的恢复上报已登记过，按原记录返回",
            }
        event, _ = self._add_event(
            event_no=event_no, idem_key=idem_key, kind="恢复上报",
            worker_no=worker_no, event_time=fmt_full(hb_dt),
            heartbeat_key=minute_key(hb_dt), verdict="在线", owner=worker_no,
            result="执行器恢复通讯",
        )
        self.write_worker_todo(worker_no, "通讯已恢复，心跳恢复正常。", connection="在线", abnormal=False)
        claim = pick(body, "claim_lease") or extract_lease_token(
            body.get("当前任务"), [r.get("租约编号") for r in self._rows("lease")]
        )
        if not claim:
            self._add_audit(event_type="执行器恢复", owner=worker_no, event_no=event_no,
                            detail=f"{worker_no} 恢复通讯")
            return {"ok": True, "accepted": True, "event": event,
                    "message": f"执行器 {worker_no} 已恢复通讯"}
        return self._recover(
            worker_no=worker_no, claim_lease=str(claim), event_no=event_no,
            hb_dt=hb_dt, source="恢复补报", recovery_event=event,
        )

    def _recover(
        self,
        *,
        worker_no: str,
        claim_lease: str,
        event_no: str,
        hb_dt: datetime | None,
        source: str,
        recovery_event: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        lease = self.find_lease(claim_lease)
        if lease is None:
            msg = f"恢复补报的租约 {claim_lease} 不存在，无法核验接管资格"
            self._add_audit(event_type="恢复补报驳回", owner=worker_no, event_no=event_no,
                            lease_no=claim_lease, reason=msg, detail=msg)
            return {"ok": False, "accepted": False, "message": msg}

        lease_no = str(lease.get("租约编号"))
        grant = self.current_grant(lease)
        grant_owner = str(grant.get("执行器", "")).strip() if grant else ""
        inst_no = lease.get("接管指令编号") or (grant or {}).get("指令编号") or ""
        inst = self.find_instruction(inst_no) if inst_no else None
        receipt = self.find_receipt(lease.get("回执编号")) if lease.get("回执编号") else None

        # 情况一：当前有效资格就是该执行器（或它已恢复接续）→ 幂等成功。
        if grant_owner == worker_no and str(grant.get("状态", "")).startswith("有效"):
            self.write_worker_todo(
                worker_no,
                f"恢复补报 {lease_no} 已核对：你仍是该租约的唯一有效负责人。",
                connection="在线", abnormal=False,
            )
            self._add_audit(
                event_type="恢复补报确认", owner=worker_no, event_no=event_no,
                lease_no=lease_no, instruction_no=inst_no,
                receipt_no=(receipt or {}).get("回执编号", ""),
                detail=f"{worker_no} 恢复通讯并补报执行 {lease_no}，资格核对一致",
            )
            return {"ok": True, "accepted": True, "lease": lease, "grant": grant,
                    "message": f"{worker_no} 对 {lease_no} 的继续执行资格仍然有效"}

        # 情况二：租约已凭回执受理给另一位负责人（W30 持有效接管指令）→ 驳回。
        if grant_owner and grant_owner != worker_no:
            reason = (
                f"{worker_no} 恢复后补报正在执行 {lease_no}，但该租约已凭失联移交回执 "
                f"{(receipt or {}).get('回执编号', lease.get('回执编号', '—'))} 受理，"
                f"接管指令 {inst_no or '—'} 已授予 {grant_owner}；"
                "同一租约同一时刻只允许一位可继续处理的负责人，补报不予认可"
            )
            self._add_event(
                event_no=f"EVT-{event_no}-CONFLICT",
                idem_key=f"conflict:{lease_no}:{worker_no}:{inst_no}",
                kind="冲突驳回", worker_no=worker_no, lease_no=lease_no,
                instruction_no=inst_no, receipt_no=(receipt or {}).get("回执编号", ""),
                verdict="驳回", owner=worker_no, reason=reason,
                result=f"恢复补报与 {grant_owner} 的有效资格冲突，驳回 {worker_no}",
            )
            self._add_audit(
                event_type="恢复冲突驳回", owner=worker_no, event_no=event_no,
                lease_no=lease_no, instruction_no=inst_no,
                receipt_no=(receipt or {}).get("回执编号", ""), reason=reason,
                detail=reason,
            )
            self.write_worker_todo(
                worker_no,
                f"恢复补报驳回：{worker_no} 补报正在执行 {lease_no} 未获认可——"
                f"该租约已由 {grant_owner} 凭指令 {inst_no or '—'} 接管"
                f"（回执 {(receipt or {}).get('回执编号', lease.get('回执编号', '—'))}）；"
                "同一租约同一时刻只允许一位可继续处理的负责人。"
                "责任与失败原因已留存审计，可按原心跳/指令事件追查。",
                connection="在线", abnormal=True,
            )
            return {
                "ok": True, "accepted": False, "conflict": True,
                "current_owner": grant_owner, "lease": lease,
                "instruction": inst, "receipt": receipt,
                "message": reason,
            }

        # 情况三：失联回收已生成回执但尚未受理移交 → 恢复的原负责人重新获得资格。
        if lease.get("status") in RECLAIMED_LEASE_STATUSES or (receipt and receipt.get("status") == "待受理"):
            prior_status = lease.get("回收前状态", "已确认")
            epoch = int(lease.get("资格轮次", 1) or 1) + 1
            for g in lease.get("资格序列", []):
                if str(g.get("状态", "")).startswith(GRANT_VALID_PREFIX):
                    g["状态"] = "已撤销"
            new_grant = {
                "轮次": epoch, "执行器": worker_no,
                "依据": "恢复通讯补报接续", "依据编号": event_no,
                "指令编号": "", "状态": "有效-实际接管", "时间": fmt_full(),
            }
            lease.setdefault("资格序列", []).append(new_grant)
            lease.update({
                "status": prior_status if prior_status in ("草稿", "待确认", "已确认") else "已确认",
                "pending": lease["status"] != "已确认",
                "abnormal": False,
                "负责人": worker_no,
                "资格状态": "原负责人恢复接续",
                "资格轮次": epoch,
                "实际接管人": worker_no,
            })
            if receipt is not None:
                receipt["status"] = "已解除"
                receipt["回执状态"] = "已解除"
                receipt["pending"] = False
                receipt["解除时间"] = fmt_full()
                receipt["解除原因"] = f"{worker_no} 恢复通讯并补报执行 {lease_no}，失联轮次未完成移交"
            self._add_event(
                event_no=f"EVT-{event_no}-RESTORE",
                idem_key=f"restore-lease:{lease_no}:{worker_no}",
                kind="恢复接续", worker_no=worker_no, lease_no=lease_no,
                receipt_no=(receipt or {}).get("回执编号", ""),
                verdict="恢复", owner=worker_no,
                result=f"{worker_no} 在移交受理前恢复，重新获得 {lease_no} 资格",
            )
            self._add_audit(
                event_type="恢复接续", owner=worker_no, event_no=event_no,
                lease_no=lease_no, receipt_no=(receipt or {}).get("回执编号", ""),
                detail=(
                    f"{worker_no} 恢复通讯并补报正在执行 {lease_no}；"
                    "回执尚未受理移交，仲裁由原负责人接续，回执标记解除"
                ),
            )
            self.write_worker_todo(
                worker_no,
                f"恢复补报 {lease_no} 已受理：移交尚未完成，你重新成为该租约唯一负责人。",
                connection="在线", abnormal=False,
            )
            return {"ok": True, "accepted": True, "restored": True, "lease": lease,
                    "grant": new_grant, "receipt": receipt,
                    "message": f"{worker_no} 已恢复并继续执行 {lease_no}"}

        # 兜底：没有明确资格链，按补报登记为有效。
        self.write_worker_todo(worker_no, f"补报执行 {claim_lease} 已记录。", connection="在线")
        return {"ok": True, "accepted": True, "lease": lease,
                "message": f"已记录 {worker_no} 对 {claim_lease} 的执行补报"}

    # ------------------------------------------------------------------
    # 查询与重查：按原心跳事件还原失联判定
    # ------------------------------------------------------------------
    def loss_judgment(
        self,
        event_no: str | None = None,
        worker_no: str | None = None,
        heartbeat_time: str | None = None,
    ) -> dict[str, Any]:
        with self._tx():
            events = self._rows("events")
            target = None
            if event_no:
                code = str(event_no).strip()
                target = next(
                    (r for r in events if r.get("事件编号") == code
                     or r.get("原事件编号") == code
                     or str(r.get("幂等键", "")).endswith(code)),
                    None,
                )
            if target is None and worker_no and heartbeat_time:
                dt = parse_time(heartbeat_time)
                key = minute_key(dt) if dt else ""
                target = next(
                    (r for r in reversed(events)
                     if r.get("执行器编号") == str(worker_no).strip()
                     and (not key or r.get("心跳时间键") == key)),
                    None,
                )
            if target is None and worker_no:
                target = next(
                    (r for r in reversed(events)
                     if r.get("执行器编号") == str(worker_no).strip()
                     and r.get("判定结果") == "失联"),
                    None,
                )
            if target is None:
                return {"ok": False, "message": "未找到对应原心跳事件的失联判定"}
            receipt = self.find_receipt(target.get("关联回执")) if target.get("关联回执") else None
            if receipt is None and target.get("事件编号"):
                receipt = next(
                    (r for r in self._rows("handover")
                     if r.get("心跳事件号") == target.get("事件编号")),
                    None,
                )
            lease_nos = (receipt or {}).get("关联租约编号列表", [])
            leases = [self.find_lease(no) for no in lease_nos]
            leases = [lr for lr in leases if lr is not None]
            instructions = [
                r for r in self._rows("instruction")
                if r.get("关联回执") == (receipt or {}).get("回执编号")
            ]
            return {
                "ok": True,
                "event": target,
                "judgment": target.get("判定结果"),
                "receipt": receipt,
                "receipt_no": (receipt or {}).get("回执编号"),
                "leases": leases,
                "instructions": instructions,
                "message": (
                    f"原心跳事件 {target.get('事件编号')} 判定：{target.get('判定结果')}；"
                    f"回收依据回执 {(receipt or {}).get('回执编号', '—')}"
                ),
            }

    def replay_event(self, event_no: str) -> dict[str, Any]:
        with self._tx():
            target = self._rows("events") and next(
                (r for r in self._rows("events") if r.get("事件编号") == str(event_no).strip()),
                None,
            )
            if target is None:
                return {"ok": False, "message": f"未找到事件 {event_no}"}
            if target.get("事件类型") == "心跳上报":
                return self._replay_heartbeat(
                    target, target.get("执行器编号", ""), target.get("事件编号", ""), None
                )
            if target.get("事件类型") in ("接管确认", "接管证明", "接管开始"):
                ino = target.get("指令编号")
                inst = self.find_instruction(ino)
                if inst is None:
                    return {"ok": False, "message": f"事件关联指令 {ino} 不存在"}
                body = {"指令编号": ino, "执行器编号": inst.get("接管执行器")}
                return self._confirm(body, proof=target.get("事件类型") == "接管证明")
            return {
                "ok": True, "event": target,
                "message": f"事件 {event_no} 已留痕，重送不改变既有结论",
            }

    def list_receipts(self, filters: dict[str, str] | None = None) -> list[dict[str, Any]]:
        rows = [r for r in self._rows("handover") if r.get("记录类型", "失联移交回执") == "失联移交回执"]
        for key, value in (filters or {}).items():
            if not value:
                continue
            rows = [
                r for r in rows
                if str(value).casefold() in str(r.get(key, "")).casefold()
                or any(str(value).casefold() in str(item).casefold()
                       for item in r.get("关联租约编号列表", []))
            ]
        return rows

    def list_instructions(self, filters: dict[str, str] | None = None) -> list[dict[str, Any]]:
        rows = list(self._rows("instruction"))
        for key, value in (filters or {}).items():
            if not value:
                continue
            rows = [r for r in rows if str(value).casefold() in str(r.get(key, "")).casefold()]
        return rows

    def worker_todo(self, worker_no: str) -> dict[str, Any]:
        rows = self.find_worker_rows(worker_no)
        latest = rows[-1] if rows else None
        return {
            "ok": latest is not None,
            "worker_no": worker_no,
            "todo": (latest or {}).get("待办", ""),
            "connection": (latest or {}).get("连接状态", ""),
            "worker_rows": rows,
            "message": "执行器待办" if latest else f"未登记执行器 {worker_no}",
        }


# 模块级单例：服务与路由共用同一协调器（默认绑定全局 store）。
handover_coordinator = HandoverCoordinator()


class HandoverService(BaseModuleService):
    """失联移交回执模块的通用资源服务（列表/登记走统一资源路由）。"""

    MODULE = "handover"
    ENTITY = "失联移交回执"
    OPERATION_TERM = "回执确认"
    ACTION_HOLD = None
    LIST_FIELDS = [
        "回执编号", "失联执行器", "心跳事件号", "失联时间", "关联租约",
        "接管执行器", "指令编号", "回执状态", "回收依据", "负责人", "附注",
    ]
    REQUIRED_FIELDS = ["回执编号", "失联执行器", "心跳事件号"]
    STATUS_ORDER = ["待受理", "已受理", "已完成", "已解除"]
    ACTION_RULES = {"回执确认": "已完成", "提交确认": "已受理", "撤回记录": "已解除"}
    NEGATIVE_ACTIONS = ["撤回记录"]


class InstructionService(BaseModuleService):
    """接管指令模块的通用资源服务。"""

    MODULE = "instruction"
    ENTITY = "接管指令"
    OPERATION_TERM = "指令确认"
    ACTION_HOLD = None
    LIST_FIELDS = [
        "指令编号", "关联回执", "租约编号", "失联执行器", "接管执行器",
        "指令状态", "下发时间", "确认时间", "回执状态", "负责人", "附注",
    ]
    REQUIRED_FIELDS = ["指令编号", "租约编号", "接管执行器"]
    STATUS_ORDER = ["已下发", "已开始", "已确认", "已证明"]
    ACTION_RULES = {
        "指令确认": "已确认",
        "开始接管": "已开始",
        "证明接管": "已证明",
        "撤回记录": "已失效",
    }
    NEGATIVE_ACTIONS = ["撤回记录"]
