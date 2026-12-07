"""HTTP 接口的 Pydantic 模型。"""
from __future__ import annotations

from datetime import datetime
from typing import List, Literal, Optional

from pydantic import BaseModel, Field


# ---------- 发布增量事件 ----------

class CorrectionEvent(BaseModel):
    """机房更正事件：把 alarm_id 的有效机房改成 new_idc。"""

    kind: Literal["correction"] = "correction"
    alarm_id: str = Field(min_length=1)
    new_idc: str = Field(min_length=1)
    # 提交方认知中的原机房，仅用于审计；有效机房始终以底表 + 最后一次更正为准
    old_idc: Optional[str] = None
    event_seq: int = Field(ge=1)
    event_time: datetime


class WithdrawalEvent(BaseModel):
    """撤警事件：alarm_id 不再返回。"""

    kind: Literal["withdrawal"] = "withdrawal"
    alarm_id: str = Field(min_length=1)
    event_seq: int = Field(ge=1)
    event_time: datetime


class PublishRequest(BaseModel):
    version: str = Field(min_length=1, description="新版本号，如 v2；已存在则 409")
    parent_version: str = Field(min_length=1, description="所基于的已发布版本，如 v1")
    corrections: List[CorrectionEvent] = Field(default_factory=list)
    withdrawals: List[WithdrawalEvent] = Field(default_factory=list)
    # 底表重排进行中时，本次发布如何协调：
    # continue=照常基于受理时刻的活动布局发布；wait=等重排切换完成后再发布；
    # conflict=立即返回 409。
    rearrange_policy: Literal["continue", "wait", "conflict"] = Field(
        default="continue",
        description="重排期间的发布策略：continue（默认，可继续）/ wait（等待）/ conflict（报冲突 409）",
    )
    # policy 作为 rearrange_policy 的简写别名，方便值班脚本调用
    policy: Optional[Literal["continue", "wait", "conflict"]] = Field(
        default=None, description="rearrange_policy 的别名"
    )
    rearrange_wait_timeout_seconds: float = Field(
        default=30.0, ge=0, le=600, description="rearrange_policy=wait 时等待重排结束的最长秒数"
    )


# ---------- 底表重排 ----------

class RearrangeRequest(BaseModel):
    max_rows_per_group: int = Field(
        ge=1,
        le=1_000_000,
        description="每个新行组最多容纳多少行（值班员填写）。同一机房的行可被拆到多个"
        "行组；每个新行组只包含同一个机房的行；原行数据完整保留。",
    )


class RearrangeResponse(BaseModel):
    layout_id: str = Field(description="新布局代次 id")
    source_layout_id: str = Field(description="重排所基于的活动布局代次 id")
    max_rows_per_group: int
    total_rows: int = Field(description="重排后底表总行数（与重排前一致）")
    old_row_group_count: int = Field(description="重排前行组数")
    new_row_group_count: int = Field(description="重排后行组数")
    # 新旧行组数的无后缀别名，语义同上
    old_row_groups: int
    new_row_groups: int
    switched: bool = Field(description="活动布局指针是否已原子切换到新代次")
    active_layout_id: str
    duration_seconds: float
    row_groups: List[RowGroupRef]
    message: str


class RearrangeJobInfo(BaseModel):
    layout_id: str
    max_rows_per_group: int
    started_at: str
    status: Literal["running", "succeeded", "failed"]
    finished_at: Optional[str] = None
    error: Optional[str] = None
    source_layout_id: Optional[str] = None
    old_row_group_count: Optional[int] = None
    new_row_group_count: Optional[int] = None


class RearrangeStatusResponse(BaseModel):
    state: Literal["idle", "running"]
    active_layout_id: str
    current: Optional[RearrangeJobInfo] = None
    last: Optional[RearrangeJobInfo] = None


# ---------- 响应模型 ----------

class RowGroupRef(BaseModel):
    row_group: int
    idc: str
    rows: int


class ExtraReadTrigger(BaseModel):
    """触发一次跨机房移入补读的更正事件：只补读 source_row_group 这一个源行组。"""

    alarm_id: str
    target_idc: str
    source_row_group: int


class ReadReport(BaseModel):
    # 本次查询实际使用的底表布局代次（重排切换后新请求为新代次；在途请求仍为旧代次）
    base_layout_id: Optional[str] = None
    # 实际读过正文（数据页）的行组；仅看统计值/页脚的行组不在其中
    body_read_row_groups: List[RowGroupRef]
    # 统计值判定不覆盖目标机房、最终也确实没读正文的行组（因增量移入而补读的不在内）
    stats_pruned_row_groups: List[RowGroupRef]
    # 统计值命中、计划读取的行组（body_read 的来源之一）
    stats_matched_row_groups: List[RowGroupRef]
    # 统计值原本排除、因增量移入而额外补读正文的行组
    extra_read_row_groups: List[RowGroupRef]
    # 每条跨机房移入分别命中了哪个含相关告警的源行组（照实报告）
    extra_read_triggers: List[ExtraReadTrigger] = Field(default_factory=list)
    slow_read_enabled: bool
    slow_read_seconds: float


class AlarmRow(BaseModel):
    alarm_id: str
    idc: str
    level: int
    occurred_at: datetime
    # 该行在底表中的原始机房（与 idc 不同说明经历过更正）
    base_idc: str
    source_row_group: int
    withdrawn: bool = False
    last_event_seq: Optional[int] = None
    last_event_kind: Optional[Literal["correction", "withdrawal"]] = None


class QueryResponse(BaseModel):
    idc: str
    version: str
    # 受理时刻固定的底表布局代次（与 read_report.base_layout_id 相同）
    base_layout_id: Optional[str] = None
    count: int
    alarms: List[AlarmRow]
    read_report: ReadReport


class VersionSummary(BaseModel):
    version: str
    parent_version: Optional[str]
    # 该版本发布时锚定的底表布局代次（仅血缘/审计；查询始终用受理时的活动布局）
    base_layout_id: Optional[str] = None
    base_fingerprint: str
    corrections: int
    withdrawals: int
    created_at: datetime
    active: bool


class PublishResponse(BaseModel):
    version: str
    parent_version: Optional[str]
    # 发布过程中为校验增量、构建索引实际读过正文的底表行组
    body_read_row_groups: List[RowGroupRef]
    stats_pruned_row_groups: List[RowGroupRef]
    versions: List[VersionSummary]


class ActiveVersionResponse(BaseModel):
    active_version: Optional[str]
    versions: List[VersionSummary]


class SlowReadResponse(BaseModel):
    slow_read_enabled: bool
    slow_read_seconds: float
