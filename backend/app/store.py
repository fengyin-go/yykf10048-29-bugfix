"""Durable module records; a write transaction holds its snapshot through validation.

一次业务办理往往同时改动多个模块（执行器心跳 → 失联回执 → 租约回收 →
超时回收/死信/审计回写）。事务内首次访问的每个模块记录都会被登记到同一个
单元工作集，提交时整体 upsert，保证跨模块处理要么全部生效、要么全部回滚。
"""

from contextlib import closing, contextmanager
from contextvars import ContextVar
import json
import os
from pathlib import Path
import sqlite3
from typing import Any

from app.seed import SEED_ROWS


class _Transaction:
    """持有一条写连接与本次事务已加载的模块记录集合。"""

    def __init__(self, db: sqlite3.Connection, primary: str, records: list[dict[str, Any]]):
        self.db = db
        self.modules: dict[str, list[dict[str, Any]]] = {primary: records}


class Store:
    def __init__(self):
        self.path = Path(os.environ.get("WORKBENCH_DB", "runtime/workbench.sqlite3"))
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.active: ContextVar[_Transaction | None] = ContextVar(
            "workbench_transaction", default=None
        )
        with closing(self.connect()) as db, db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS modules (name TEXT PRIMARY KEY, records TEXT NOT NULL)"
            )
            db.executemany(
                "INSERT OR IGNORE INTO modules VALUES (?,?)",
                [
                    (name, json.dumps(rows, ensure_ascii=False))
                    for name, rows in SEED_ROWS.items()
                ],
            )

    def connect(self):
        return sqlite3.connect(self.path, timeout=10)

    @contextmanager
    def edit(self, module):
        """开启写事务并返回主模块的记录列表。

        事务中通过 ``rows(other)`` 访问到的其他模块也会被跟踪，
        退出时把所有改动过的模块记录一起持久化。
        """
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            records = self.read(db, module)
            tx = _Transaction(db, module, records)
            token = self.active.set(tx)
            try:
                yield records
                for name, module_records in tx.modules.items():
                    db.execute(
                        "INSERT INTO modules (name, records) VALUES (?, ?) "
                        "ON CONFLICT(name) DO UPDATE SET records=excluded.records",
                        (name, json.dumps(module_records, ensure_ascii=False)),
                    )
            finally:
                self.active.reset(token)

    @staticmethod
    def read(db, module):
        row = db.execute(
            "SELECT records FROM modules WHERE name=?", (module,)
        ).fetchone()
        return json.loads(row[0]) if row else []

    def module_names(self):
        return sorted(SEED_ROWS)

    def rows(self, module):
        tx = self.active.get()
        if tx is not None:
            if module not in tx.modules:
                # 同一写连接内读取，能看到本事务尚未提交的改动；
                # 读入后纳入工作集，后续修改会在提交时一并落库。
                tx.modules[module] = self.read(tx.db, module)
            return tx.modules[module]
        with closing(self.connect()) as db:
            return self.read(db, module)

    def find(self, module, entry_id):
        return next((row for row in self.rows(module) if row["id"] == entry_id), None)

    def overview(self):
        with closing(self.connect()) as db:
            modules = []
            for key, encoded in db.execute(
                "SELECT name, records FROM modules ORDER BY name"
            ):
                rows = json.loads(encoded)
                modules.append(
                    dict(
                        name=key,
                        created=len(rows),
                        pending=sum(bool(r.get("pending")) for r in rows),
                        abnormal=sum(bool(r.get("abnormal")) for r in rows),
                    )
                )
        cards = [{"label": "业务模块", "value": len(modules)}]
        for field, label in [
            ("created", "记录总数"),
            ("pending", "待处理"),
            ("abnormal", "异常量"),
        ]:
            cards.append({"label": label, "value": sum(row[field] for row in modules)})
        return {"cards": cards, "modules": modules}


store = Store()
