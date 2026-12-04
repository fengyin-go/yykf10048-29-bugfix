"""失联移交专用接口：心跳事件、失联判定重查、移交回执、接管指令与资格证明。

路由在通用资源路由之前注册，避免 ``/api/{module}/{entry_id}`` 的整数路径
抢先匹配 ``/api/worker/loss`` 这类两段式路径。业务判断全部在
``app.services.handover.HandoverCoordinator`` 内完成。
"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Body, Request

from app.services.handover import handover_coordinator

router = APIRouter(prefix="/api", tags=["失联移交"])


def _body(payload: dict[str, Any] | None) -> dict[str, Any]:
    return dict(payload or {})


@router.post("/worker/heartbeat")
@router.post("/worker/heartbeats")
def report_heartbeat(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    """登记/重送执行器心跳；过期心跳当场完成失联判定与移交回执。"""
    return handover_coordinator.heartbeat_report(_body(payload))


@router.post("/worker/recover")
def recover_worker(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    """执行器恢复通讯，可附带补报正在执行的租约编号，触发资格仲裁。"""
    return handover_coordinator.recover_worker(_body(payload))


@router.get("/worker/todo/{worker_no}")
def worker_todo(worker_no: str) -> dict[str, Any]:
    """按执行器编号读取回写后的待办与连接状态。"""
    return handover_coordinator.worker_todo(worker_no)


@router.get("/worker/loss")
def query_worker_loss(
    request: Request,
    event_id: str | None = None,
    event_no: str | None = None,
    worker: str | None = None,
    worker_no: str | None = None,
    heartbeat_time: str | None = None,
) -> dict[str, Any]:
    """按原心跳事件重查失联判定（也支持按执行器+心跳时间）。"""
    params = request.query_params
    code = event_id or event_no or params.get("心跳事件号") or params.get("事件编号")
    who = worker or worker_no or params.get("执行器编号")
    when = heartbeat_time or params.get("上次心跳") or params.get("心跳时间")
    return handover_coordinator.loss_judgment(
        event_no=code, worker_no=who, heartbeat_time=when
    )


@router.get("/loss-events/{event_no}")
@router.get("/heartbeat-events/{event_no}")
def query_loss_event(event_no: str) -> dict[str, Any]:
    """按原心跳事件号重查：判定结果、回执、关联租约与接管指令。"""
    return handover_coordinator.loss_judgment(event_no=event_no)


@router.post("/events/replay")
def replay_event(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    """旧事件重送：心跳事件幂等回放原判定；接管事件按原指令幂等续办。"""
    event_no = str(payload.get("event_no") or payload.get("事件编号") or "").strip()
    if not event_no:
        return {"ok": False, "message": "缺少 event_no / 事件编号"}
    return handover_coordinator.replay_event(event_no)


@router.get("/handover/receipts")
def list_receipts(request: Request) -> dict[str, Any]:
    filters = {k: v for k, v in request.query_params.items() if v}
    items = handover_coordinator.list_receipts(filters)
    return {"ok": True, "items": items, "total": len(items)}


@router.get("/handover/receipts/{receipt_no}")
def get_receipt(receipt_no: str) -> dict[str, Any]:
    receipt = handover_coordinator.find_receipt(receipt_no)
    if receipt is None:
        return {"ok": False, "message": f"未找到失联移交回执 {receipt_no}"}
    leases = [
        handover_coordinator.find_lease(no)
        for no in receipt.get("关联租约编号列表", [])
    ]
    instructions = handover_coordinator.list_instructions(
        {"关联回执": receipt.get("回执编号", "")}
    )
    return {
        "ok": True, "receipt": receipt,
        "leases": [lr for lr in leases if lr is not None],
        "instructions": instructions,
    }


@router.get("/handover/{receipt_no}")
def get_receipt_alias(receipt_no: str) -> dict[str, Any]:
    """单数路径别名：按回执业务编号直接查询（优先于通用 int 主键路由）。"""
    return get_receipt(receipt_no)


@router.post("/handover/accept")
@router.post("/handover/issue")
@router.post("/lease/accept-handover")
def accept_handover(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    """租约分配凭失联移交回执受理，向接管执行器下发原编号接管指令。"""
    return handover_coordinator.accept_handover(_body(payload))


@router.post("/handover/start")
def start_takeover(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    """继任执行器开始执行租约；receipt_lost=true 可登记确认回执丢失。"""
    return handover_coordinator.start_takeover(_body(payload))


@router.post("/handover/confirm")
def confirm_takeover(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    """继任执行器确认接管（回执正常签收）。"""
    return handover_coordinator.confirm_takeover(_body(payload))


@router.post("/handover/prove")
def prove_takeover(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    """恢复后按原指令编号证明实际接管；历史失败原因保留可追查。"""
    return handover_coordinator.prove_takeover(_body(payload))


@router.get("/instructions")
def list_instructions(request: Request) -> dict[str, Any]:
    filters = {k: v for k, v in request.query_params.items() if v}
    items = handover_coordinator.list_instructions(filters)
    return {"ok": True, "items": items, "total": len(items)}


@router.get("/instructions/{instruction_no}")
@router.get("/instruction/{instruction_no}")
def get_instruction(instruction_no: str) -> dict[str, Any]:
    instruction = handover_coordinator.find_instruction(instruction_no)
    if instruction is None:
        return {"ok": False, "message": f"未找到接管指令 {instruction_no}"}
    lease = handover_coordinator.find_lease(instruction.get("租约编号"))
    receipt = handover_coordinator.find_receipt(instruction.get("关联回执"))
    return {"ok": True, "instruction": instruction, "lease": lease, "receipt": receipt}
