"""API 请求模型。"""
from __future__ import annotations

from pydantic import BaseModel, Field, field_validator

from .cases import BUILTIN_CASES, SERVICES


class Faults(BaseModel):
    """故障注入：用于演示依赖故障的传播语义。"""

    not_ready: list[str] = Field(
        default_factory=list,
        description="这些服务的替身永不就绪（/health 恒 503），触发就绪超时",
    )
    crash_after_ms: dict[str, int] = Field(
        default_factory=dict,
        description="服务启动 N 毫秒后自杀，模拟意外退出",
    )

    @field_validator("not_ready")
    @classmethod
    def _check_not_ready(cls, v):
        bad = [x for x in v if x not in SERVICES]
        if bad:
            raise ValueError(f"未知服务: {bad}，可选: {sorted(SERVICES)}")
        return v

    @field_validator("crash_after_ms")
    @classmethod
    def _check_crash(cls, v):
        bad = [k for k in v if k not in SERVICES]
        if bad:
            raise ValueError(f"未知服务: {bad}，可选: {sorted(SERVICES)}")
        if any(ms <= 0 for ms in v.values()):
            raise ValueError("crash_after_ms 必须为正整数")
        return v


class BatchRequest(BaseModel):
    cases: list[str] = Field(min_length=1, max_length=20, description="要运行的内置用例（可重复）")
    faults: Faults = Field(default_factory=Faults)
    ready_timeout_ms: int = Field(default=3000, ge=200, le=15000, description="服务就绪超时")
    batch_timeout_ms: int = Field(default=60000, ge=1000, le=300000, description="整批超时（安全兜底）")

    @field_validator("cases")
    @classmethod
    def _check_cases(cls, v):
        bad = [c for c in v if c not in BUILTIN_CASES]
        if bad:
            raise ValueError(f"未知用例: {bad}，可用: {sorted(BUILTIN_CASES)}")
        return v
