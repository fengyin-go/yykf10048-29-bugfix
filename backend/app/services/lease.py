"""租约分配领域服务：租约凭失联移交回执受理接管，回收结果可追查。

- 登记时的配额扣减等既有逻辑保留；
- 新增「受理移交 / 开始接管 / 确认接管 / 证明接管」动作，全部委托
  ``HandoverCoordinator`` 做回执校验与唯一负责人仲裁；
- 回收/撤回产生的死信编号兼容业务租约号与历史数字主键。
"""
from __future__ import annotations

from typing import Any

from app.services.base import BaseModuleService
from app.services.handover import handover_coordinator
from app.store import store

_DOMAIN_ACTIONS = {
    "受理移交": "accept",
    "移交受理": "accept",
    "受理回执": "accept",
    "回执受理": "accept",
    "凭回执受理": "accept",
    "凭回执移交": "accept",
    "受理": "accept",
    "移交": "accept",
    "分配接管": "accept",
    "发起接管": "accept",
    "下发接管指令": "accept",
    "开始接管": "start",
    "接管开始": "start",
    "开始执行": "start",
    "执行接管": "start",
    "接管": "start",
    "接管中": "start",
    "确认接管": "confirm",
    "接管确认": "confirm",
    "接管回执确认": "confirm",
    "回执确认": "confirm",
    "签收接管": "confirm",
    "确认": "confirm",
    "证明接管": "prove",
    "接管证明": "prove",
    "实际接管证明": "prove",
    "恢复证明": "prove",
    "补证接管": "prove",
    "按指令证明": "prove",
    "证明": "prove",
}


class LeaseService(BaseModuleService):
    def after_create(self, entry):
        from app.store import store as _store
        ttype = entry.get("任务类型", "")
        for row in _store.rows("quota"):
            if row.get("配额名称", "") == ttype:
                rem = int(row.get("剩余额度", 0))
                if rem <= 0:
                    entry["abnormal"] = True
                    entry["附注"] = "配额已用完"
                else:
                    row["剩余额度"] = str(rem - 1)
                break

    def after_action(self, entry, action):
        from app.store import store as _store
        if action == "回收确认" or entry.get("status") == "已撤回":
            dr = _store.rows("deadletter")
            lease_no = str(entry.get("租约编号") or "")
            dl_no = f"DL-{lease_no}" if lease_no else f"DL-{entry['id']}"
            if any(str(r.get("死信编号")) == dl_no for r in dr):
                dl_no = f"DL-{lease_no}-{entry['id']}"
            did = max((int(r.get("id", 0)) for r in dr), default=0) + 1
            dr.append({
                "id": did,
                "死信编号": dl_no,
                "原始队列": entry.get("任务类型", ""),
                "失败原因": "租约超时未确认",
                "重投次数": 0,
                "负责人": entry.get("负责人", ""),
                "附注": "",
                "status": "草稿",
                "pending": True,
                "abnormal": True,
                "关联租约": lease_no,
                "历史编号": f"DL-{entry['id']}",
            })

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
            data.setdefault("租约编号", entry.get("租约编号"))
            data.setdefault("回执编号", entry.get("回执编号"))
            data.setdefault("指令编号", entry.get("接管指令编号"))
            data.setdefault("接管执行器", entry.get("接管执行器"))
            if kind == "accept":
                result = handover_coordinator.accept_handover(data, lease_entry=entry)
            elif kind == "start":
                result = handover_coordinator.start_takeover(data)
            elif kind == "confirm":
                result = handover_coordinator.confirm_takeover(data)
            else:
                result = handover_coordinator.prove_takeover(data)
            message = result.get("message") or f"{self.ENTITY}已{action}"
            return entry, message

    MODULE = "lease"
    ENTITY = "租约"
    OPERATION_TERM = "租约确认"
    ACTION_HOLD = None
    LIST_FIELDS = [
        "租约编号", "任务类型", "分配时间", "过期时间", "负责人", "附注",
        "回执编号", "回收依据", "失联事件号", "回收状态",
        "接管指令编号", "接管执行器", "资格状态",
    ]
    REQUIRED_FIELDS = ["租约编号", "任务类型", "分配时间"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"租约确认": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]
