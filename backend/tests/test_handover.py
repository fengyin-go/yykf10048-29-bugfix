"""S11 回归测试：执行器失联移交回执与租约回收/接管资格仲裁。

使用每个用例独立的临时 SQLite 与协调器，走真实的
WorkerService.create_entry / LeaseService.run_action 调用链，
覆盖题面剧情中的关键不变量。
"""
from __future__ import annotations

import threading
from datetime import datetime, timedelta

import pytest

from app.schemas import ActionPayload
from app.services import SERVICES
from app.services import base as base_mod
from app.services import lease as lease_mod
from app.services import worker as worker_mod
from app.services.handover import HandoverCoordinator
from app.store import Store


@pytest.fixture
def chain(tmp_path, monkeypatch):
    db_path = tmp_path / "workbench.sqlite3"
    monkeypatch.setenv("WORKBENCH_DB", str(db_path))
    isolated_store = Store()
    coordinator = HandoverCoordinator(isolated_store)

    # 让各服务模块与基类都使用隔离库和同一协调器。
    monkeypatch.setattr(base_mod, "store", isolated_store)
    monkeypatch.setattr(worker_mod, "store", isolated_store)
    monkeypatch.setattr(lease_mod, "store", isolated_store)
    monkeypatch.setattr(worker_mod, "handover_coordinator", coordinator)
    monkeypatch.setattr(lease_mod, "handover_coordinator", coordinator)

    worker_svc = worker_mod.WorkerService()
    lease_svc = lease_mod.LeaseService()
    return isolated_store, coordinator, worker_svc, lease_svc


def _old_hb(hours=2):
    return (datetime.now() - timedelta(hours=hours)).strftime("%Y-%m-%d %H:%M")


def _fresh_hb():
    return datetime.now().strftime("%Y-%m-%d %H:%M")


def _action(action, **values):
    return ActionPayload(action=action, values=values)


def test_expired_heartbeat_creates_receipt_and_reclaims_lease(chain):
    store, co, worker_svc, lease_svc = chain

    l29, missing = lease_svc.create_entry({
        "租约编号": "L29", "任务类型": "TASK", "分配时间": "2026-12-04 09:00",
        "负责人": "W29",
    })
    assert not missing and l29 is not None
    assert l29["status"] == "草稿"

    w29, missing = worker_svc.create_entry({
        "执行器编号": "W29", "运行状态": "执行中", "当前任务": "L29 执行中",
        "上次心跳": _old_hb(), "心跳事件号": "HB-W29-1",
    })
    assert not missing
    assert w29["判定结果"] == "失联" and w29["abnormal"] is True

    row = lease_svc.get_entry(l29["id"])
    assert row["status"] == "已回收"
    assert "W29" in row["回收依据"] and row["回执编号"]
    receipt_no = row["回执编号"]

    # 按原心跳事件可重查失联判定与回收依据。
    judgment = co.loss_judgment(event_no="HB-W29-1")
    assert judgment["ok"] and judgment["judgment"] == "失联"
    assert judgment["receipt_no"] == receipt_no
    assert judgment["receipt"]["失联执行器"] == "W29"
    assert judgment["receipt"]["关联租约编号列表"] == ["L29"]

    # 回收链路落库：超时回收记录与兼容业务编号的死信记录。
    assert any(r.get("租约编号") == "L29" and r["负责人"] == "W29"
               for r in store.rows("timeout"))
    dead = [r for r in store.rows("deadletter") if r.get("关联租约") == "L29"]
    assert dead and dead[0]["死信编号"] == "DL-L29"
    assert dead[0]["历史编号"] == f"DL-{l29['id']}"

    # 处理结果回写执行器待办。
    todo = co.worker_todo("W29")
    assert receipt_no in todo["todo"] and "L29" in todo["todo"]


def test_independent_worker_w31_confirms_own_lease(chain):
    _, co, worker_svc, lease_svc = chain

    w31, _ = worker_svc.create_entry({
        "执行器编号": "W31", "运行状态": "在线", "当前任务": "独立任务",
        "上次心跳": _fresh_hb(),
    })
    assert w31["判定结果"] == "在线"

    l31, _ = lease_svc.create_entry({
        "租约编号": "L31", "任务类型": "TASK", "分配时间": "2026-12-04 09:05",
        "负责人": "W31",
    })
    entry, msg = lease_svc.run_action(l31["id"], "租约确认")
    assert entry is not None and entry["status"] == "已确认", msg

    row = lease_svc.get_entry(l31["id"])
    assert row["status"] == "已确认"
    assert not row.get("回执编号") and row["负责人"] == "W31"


def test_handover_arbitration_proof_and_idempotent_replay(chain):
    _, co, worker_svc, lease_svc = chain

    l29, _ = lease_svc.create_entry({
        "租约编号": "L29", "任务类型": "TASK", "分配时间": "2026-12-04 09:00",
        "负责人": "W29",
    })
    worker_svc.create_entry({
        "执行器编号": "W29", "运行状态": "执行中", "当前任务": "L29",
        "上次心跳": _old_hb(), "心跳事件号": "HB-W29-2",
    })
    receipt_no = lease_svc.get_entry(l29["id"])["回执编号"]

    # 租约分配必须凭回执受理，并按指定原指令编号下发给 W30。
    entry, msg = lease_svc.run_action(
        l29["id"], "受理移交",
        _action("受理移交", **{"接管执行器": "W30", "指令编号": "L29-TO-W30"}),
    )
    assert entry is not None, msg
    row = lease_svc.get_entry(l29["id"])
    assert row["负责人"] == "W30" and row["接管指令编号"] == "L29-TO-W30"

    inst = co.find_instruction("L29-TO-W30")
    assert inst["指令状态"] == "已下发" and inst["关联回执"] == receipt_no

    # W30 开始后确认回执丢失。
    started = co.start_takeover(
        {"指令编号": "L29-TO-W30", "执行器编号": "W30", "回执丢失": True}
    )
    assert started["receipt_lost"] is True
    assert "回执丢失" in co.find_instruction("L29-TO-W30")["失败原因"]

    # W29 重送旧心跳：幂等回放，不产生第二张回执、不恢复资格。
    replay = co.heartbeat_report(
        {"执行器编号": "W29", "上次心跳": _old_hb(), "心跳事件号": "HB-W29-2"}
    )
    assert replay["replayed"] is True and replay["receipt_no"] == receipt_no
    w29_receipts = [r for r in co._rows("handover") if r.get("失联执行器") == "W29"]
    assert len(w29_receipts) == 1

    # W29 恢复补报与 W30 的有效指令冲突，必须驳回且不得双授权。
    conflict = co.recover_worker({
        "执行器编号": "W29", "上次心跳": _fresh_hb(), "补报租约": "L29",
        "事件编号": "RC-W29-1",
    })
    assert conflict["accepted"] is False and conflict["current_owner"] == "W30"

    row = lease_svc.get_entry(l29["id"])
    valid = [g for g in row["资格序列"] if str(g.get("状态", "")).startswith("有效")]
    assert len(valid) == 1 and valid[0]["执行器"] == "W30"

    # 冲突期间仍可先派新任务。
    lnew, _ = lease_svc.create_entry({
        "租约编号": "L30-NEW", "任务类型": "NEW", "分配时间": "2026-12-04 10:40",
        "负责人": "W30",
    })
    ok, msg = lease_svc.run_action(lnew["id"], "租约确认")
    assert ok is not None and ok["status"] == "已确认", msg

    # W30 恢复后按原指令编号证明实际接管。
    proof = co.prove_takeover({"指令编号": "L29-TO-W30", "执行器编号": "W30"})
    assert proof["ok"] is True and proof["instruction"]["指令状态"] == "已证明"
    row = lease_svc.get_entry(l29["id"])
    assert row["status"] == "已确认" and row["实际接管人"] == "W30"
    valid = [g for g in row["资格序列"] if str(g.get("状态", "")).startswith("有效")]
    assert len(valid) == 1 and valid[0]["状态"] == "有效-实际接管"

    # 旧事件重送后责任与失败原因仍可追查。
    assert co.replay_event("HB-W29-2")["replayed"] is True
    blob = str(co._rows("audit")) + str(co._rows("events"))
    assert "W29" in blob and "回执丢失" in blob and "L29-TO-W30" in blob


def test_concurrent_loss_and_recovery_single_owner(chain):
    _, co, _, lease_svc = chain

    l40, _ = lease_svc.create_entry({
        "租约编号": "L40", "任务类型": "RACE", "分配时间": "2026-12-04 10:00",
        "负责人": "W40",
    })
    barrier = threading.Barrier(2)
    outcomes = {}

    def loss():
        barrier.wait()
        outcomes["loss"] = co.heartbeat_report({
            "执行器编号": "W40", "上次心跳": _old_hb(), "心跳事件号": "HB-W40-RACE",
        })

    def recover():
        barrier.wait()
        outcomes["recover"] = co.recover_worker({
            "执行器编号": "W40", "上次心跳": _fresh_hb(), "补报租约": "L40",
            "事件编号": "RC-W40-RACE",
        })

    t1 = threading.Thread(target=loss)
    t2 = threading.Thread(target=recover)
    t1.start(); t2.start(); t1.join(); t2.join()

    row = lease_svc.get_entry(l40["id"])
    valid = [g for g in row.get("资格序列", []) if str(g.get("状态", "")).startswith("有效")]
    assert len(valid) <= 1
    assert (not valid) or row["负责人"] == valid[0]["执行器"]
    assert outcomes["loss"]["ok"] and outcomes["recover"].get("ok")
