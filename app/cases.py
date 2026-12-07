"""内置用例与服务替身的注册表。

调度器（scheduler）与用例工作进程（case_worker）共用此处的元数据，
保证 API 展示、调度依赖、工作进程自检三者一致。
"""

# 本地替身服务：备份代理 CI 的三类外部依赖
SERVICES: dict[str, str] = {
    "source": "源站替身：提供对象清单与对象内容",
    "storage": "对象存储替身：支持对象写入/读回/列举",
    "receipt": "回执端替身：接收并查询备份回执",
}

# 内置用例：deps 为依赖的替身服务（每条用例最多依赖两个服务）
BUILTIN_CASES: dict[str, dict] = {
    "source_listing": {
        "deps": ["source"],
        "description": "从源站拉取对象清单并校验条目",
    },
    "storage_roundtrip": {
        "deps": ["storage"],
        "description": "向对象存储写入对象并读回逐字节校验",
    },
    "backup_object": {
        "deps": ["source", "storage"],
        "description": "从源站取对象备份到对象存储并读回校验",
    },
    "receipt_post": {
        "deps": ["receipt"],
        "description": "向回执端投递备份回执并查询确认",
    },
    "backup_with_receipt": {
        "deps": ["storage", "receipt"],
        "description": "写入对象存储后向回执端报备并确认",
    },
    "manifest_forward": {
        "deps": ["source", "receipt"],
        "description": "把源站对象清单作为回执转发到回执端",
    },
    "slow_sync": {
        "deps": ["source", "storage"],
        "description": "大对象慢速同步（驻留进程位更久，便于演示并发上限与故障传播）",
    },
}
