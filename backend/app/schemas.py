"""通用接口契约；模块字段由领域服务持有，不再为每个模块复制一份模型类。"""
from __future__ import annotations

from typing import Any, Generic, TypeVar

from pydantic import BaseModel, ConfigDict, Field

T = TypeVar("T")


class PageResult(BaseModel, Generic[T]):
    items: list[T]
    total: int
    page: int = 1
    size: int = 20


class ActionResult(BaseModel):
    ok: bool
    message: str
    entry: dict[str, Any] | None = None


class EntryPayload(BaseModel):
    # 兼容扁平登记体：未显式放进 values 的业务字段也会并入 values。
    model_config = ConfigDict(extra="allow")

    values: dict[str, Any] = Field(default_factory=dict)
    remark: str | None = None

    def merged_values(self) -> dict[str, Any]:
        data = dict(self.values or {})
        for key, value in (self.model_extra or {}).items():
            if key in ("values", "remark"):
                continue
            data.setdefault(key, value)
        return data


class ActionPayload(BaseModel):
    # 兼容把指令编号/接管执行器/事件号等参数平铺在动作体里的调用方。
    model_config = ConfigDict(extra="allow")

    action: str
    remark: str | None = None
    values: dict[str, Any] | None = None

    def merged_values(self) -> dict[str, Any]:
        data = dict(self.values or {})
        for key, value in (self.model_extra or {}).items():
            if key in ("action", "remark", "values"):
                continue
            data.setdefault(key, value)
        if self.remark:
            data.setdefault("备注", self.remark)
        return data
