"""执行器状态领域服务：心跳登记即失联判定入口。

修复要点：
- 登记执行器（POST /api/worker）沿既有调用链进入
  ``HandoverCoordinator.on_worker_registered``，过期心跳会生成失联移交回执、
  回收当轮负责的租约并回写执行器待办；
- 跨模块写入由 Store 的单元工作集在同一事务内提交，不再出现
  “执行器标记异常、租约却仍是草稿、回收不生效”的丢失更新；
- 新增心跳上报 / 恢复通讯动作，以及按原心跳事件重查判定的能力。
"""
from __future__ import annotations

from typing import Any

from app.services.base import BaseModuleService
from app.services.handover import handover_coordinator
from app.store import store

#: 登记入参别名 → 执行器模块标准字段，保证事件号/心跳时间等扩展字段不被丢弃。
_VALUE_ALIASES = {
    "worker_no": "执行器编号",
    "worker": "执行器编号",
    "executor": "执行器编号",
    "执行器": "执行器编号",
    "heartbeat_time": "上次心跳",
    "hb_time": "上次心跳",
    "heartbeat": "上次心跳",
    "心跳时间": "上次心跳",
    "心跳时刻": "上次心跳",
    "event_id": "心跳事件号",
    "event_no": "心跳事件号",
    "事件ID": "心跳事件号",
    "心跳事件ID": "心跳事件号",
    "todo": "待办",
    "connection": "连接状态",
    "current_task": "当前任务",
    "task": "当前任务",
    "owner": "负责人",
}

_DOMAIN_ACTIONS = {
    "上报心跳": "heartbeat",
    "心跳上报": "heartbeat",
    "登记心跳": "heartbeat",
    "心跳登记": "heartbeat",
    "心跳": "heartbeat",
    "心跳确认": "heartbeat",
    "失联判定": "heartbeat",
    "判定失联": "heartbeat",
    "恢复通讯": "recover",
    "恢复上报": "recover",
    "执行器恢复": "recover",
    "恢复": "recover",
}


class WorkerService(BaseModuleService):
    MODULE = "worker"
    ENTITY = "执行器"
    OPERATION_TERM = "状态确认"
    ACTION_HOLD = None
    LIST_FIELDS = [
        "执行器编号", "运行状态", "当前任务", "上次心跳", "负责人", "附注",
        "心跳事件号", "连接状态", "待办", "待办时间", "判定结果",
    ]
    REQUIRED_FIELDS = ["执行器编号", "运行状态", "当前任务"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"状态确认": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    @staticmethod
    def _normalize_values(values: dict[str, Any]) -> dict[str, Any]:
        normalized = dict(values or {})
        for alias, canonical in _VALUE_ALIASES.items():
            if alias in normalized and not str(normalized.get(canonical) or "").strip():
                normalized[canonical] = normalized[alias]
        return normalized

    def create_entry(self, values: dict[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
        normalized = self._normalize_values(values)
        missing = [
            field for field in self.REQUIRED_FIELDS
            if not str(normalized.get(field) or "").strip()
        ]
        if missing:
            return None, missing
        with store.edit(self.MODULE) as rows:
            entry = {"id": max((int(row.get("id", 0)) for row in rows), default=0) + 1}
            entry.update({field: normalized.get(field) for field in self.LIST_FIELDS})
            entry["status"] = self.STATUS_ORDER[0]
            entry["pending"] = True
            entry["abnormal"] = False
            rows.append(entry)
            # 沿现有登记调用链办理心跳判定与失联移交（复用当前写事务）。
            handover_coordinator.on_worker_registered(entry, normalized)
            return entry, []

    def run_action(
        self,
        entry_id: int,
        action: str,
        payload: Any = None,
    ) -> tuple[dict[str, Any] | None, str]:
        kind = _DOMAIN_ACTIONS.get(action)
        if kind is None:
            return super().run_action(entry_id, action)

        if payload is not None and hasattr(payload, "merged_values"):
            extra = dict(payload.merged_values())
        else:
            extra = dict(getattr(payload, "values", None) or {})
            remark = getattr(payload, "remark", None)
            if remark and "备注" not in extra:
                extra["备注"] = remark
        with store.edit(self.MODULE):
            entry = store.find(self.MODULE, entry_id)
            if entry is None:
                return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
            data = dict(extra)
            data.setdefault("执行器编号", entry.get("执行器编号"))
            if kind == "heartbeat":
                data.setdefault("上次心跳", entry.get("上次心跳"))
                data.setdefault("心跳事件号", entry.get("心跳事件号"))
                result = handover_coordinator.heartbeat_report(data, worker_entry=entry)
            else:
                data.setdefault("上次心跳", None)
                if not data.get("上次心跳"):
                    from app.services.handover import fmt_full
                    data["上次心跳"] = fmt_full()
                result = handover_coordinator.recover_worker(data)
            message = result.get("message") or f"{self.ENTITY}已{action}"
            if not result.get("ok", True):
                return entry, message
            return entry, message
