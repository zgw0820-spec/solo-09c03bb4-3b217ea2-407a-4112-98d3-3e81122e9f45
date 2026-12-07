"""API 请求模型。"""
from __future__ import annotations

import base64
import binascii
import re

from pydantic import BaseModel, Field, field_validator, model_validator

from .cases import BUILTIN_CASES, SERVICES

# 样例文件名：会拼进替身 URL 路径，限制为安全字符集
SAMPLE_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
# 样例内容上限（解码后字节数）：内容随命令行传给替身进程，不宜过大
SAMPLE_MAX_BYTES = 64 * 1024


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


class SampleSpec(BaseModel):
    """一条 backup_object 样例：同名不同内容文件的备份演练数据。

    带样例的用例使用专属的源站/存储替身实例（与其他样例、普通用例完全隔离）：
    源站清单只含该文件，存储开跑时为空。
    """

    case: int = Field(ge=1, description="用例编号（1-based），必须指向 cases 中的 backup_object")
    name: str = Field(description="样例文件名（源站对象名）")
    content_b64: str = Field(description="样例文件内容（Base64 编码）")

    @field_validator("name")
    @classmethod
    def _check_name(cls, v):
        if not SAMPLE_NAME_RE.match(v):
            raise ValueError(
                "样例文件名须为 1-128 位字母/数字/._-，且以字母或数字开头"
            )
        return v

    @field_validator("content_b64")
    @classmethod
    def _check_content(cls, v):
        try:
            raw = base64.b64decode(v, validate=True)
        except (binascii.Error, ValueError):
            raise ValueError("content_b64 不是合法 Base64")
        if len(raw) > SAMPLE_MAX_BYTES:
            raise ValueError(f"样例内容超限: {len(raw)} 字节 > {SAMPLE_MAX_BYTES}")
        return v


class BatchRequest(BaseModel):
    cases: list[str] = Field(min_length=1, max_length=20, description="要运行的内置用例（可重复）")
    samples: list[SampleSpec] = Field(
        default_factory=list,
        max_length=20,
        description="按用例编号为 backup_object 指定样例文件（同名不同内容可混跑）",
    )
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

    @model_validator(mode="after")
    def _check_samples(self):
        seen: set[int] = set()
        for s in self.samples:
            if s.case > len(self.cases):
                raise ValueError(
                    f"样例指向用例编号 #{s.case}，但本批只有 {len(self.cases)} 条用例"
                )
            if self.cases[s.case - 1] != "backup_object":
                raise ValueError(
                    f"样例只能挂在 backup_object 用例上，#{s.case} 是 {self.cases[s.case - 1]}"
                )
            if s.case in seen:
                raise ValueError(f"用例编号 #{s.case} 重复指定样例")
            seen.add(s.case)
        return self
