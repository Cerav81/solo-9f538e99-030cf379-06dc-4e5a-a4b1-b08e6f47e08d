"""FastAPI 入口。

启动后访问 /docs 可直接演示：
  1. GET /alarms/by-idc/{idc}        按机房查未解除告警（带行组读取记账）
  2. POST /admin/rearrange           重排底表：值班员填每组最多几行（在线、原子切换）
  3. POST /admin/slow-read           打开慢读开关
  4. 慢读期间重排/发布：在途请求沿用受理时的版本与底表布局
  5. GET /versions                   查看版本与当前活动版本
"""
from __future__ import annotations

from typing import List, Optional

from fastapi import Body, FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse

from .models import (
    ActiveVersionResponse,
    PublishRequest,
    PublishResponse,
    QueryResponse,
    RearrangeRequest,
    RearrangeResponse,
    RearrangeStatusResponse,
    SlowReadResponse,
)
from .storage import (
    InvalidIncrementError,
    StoreError,
    VersionConflictError,
    VersionNotFoundError,
    store,
)

app = FastAPI(
    title="机房告警查询 API",
    version="1.1.0",
    description=(
        "Parquet 底表按机房分行组；机房更正与撤警以增量 Parquet 另存为不可变版本。"
        "每个告警号以查询版本里最后一次变更为准；统计值排除的行组不读正文，"
        "跨机房移入只补读含相关告警的源行组；正文读取失败则整次报错。\n\n"
        "底表支持在线重排（`POST /admin/rearrange`，填写每组最多行数）："
        "重排保留全部原行、每组只含同一机房，返回新旧行组数；新布局原子切换，"
        "在途查询仍用原底表与索引，新请求用新布局；失败自动沿用原布局，重启后仍用新布局。"
    ),
)


@app.exception_handler(StoreError)
async def store_error_handler(_request, exc: StoreError):
    if isinstance(exc, VersionNotFoundError):
        code = 404
    elif isinstance(exc, VersionConflictError):
        code = 409
    elif isinstance(exc, InvalidIncrementError):
        code = 400
    else:
        code = 500
    return JSONResponse(status_code=code, content={"detail": str(exc)})


@app.get("/", tags=["meta"])
def root():
    return {
        "service": "idc-alert-query",
        "docs": "/docs",
        "store_root": store.root,
        "active_version": store.get_active_version_name(),
        "active_layout": store.active_layout_id(),
        "slow_read_enabled": store.reader.slow_enabled,
    }


@app.get("/health", tags=["meta"])
def health():
    return {
        "status": "ok",
        "active_version": store.get_active_version_name(),
        "active_layout": store.active_layout_id(),
    }


@app.get(
    "/alarms/by-idc/{idc}",
    response_model=QueryResponse,
    tags=["query"],
    summary="按机房查询尚未解除的告警",
)
def query_by_idc(
    idc: str,
    version: Optional[str] = Query(
        default=None, description="指定查询版本；缺省用当前活动版本。受理后即固定，不受后续发布影响。"
    ),
):
    view = store.get_view(version)  # 受理时固定版本视图
    return view.query_idc(idc)


@app.get(
    "/versions",
    response_model=ActiveVersionResponse,
    tags=["version"],
    summary="查看全部版本与活动版本",
)
def list_versions():
    return {
        "active_version": store.get_active_version_name(),
        "versions": store.version_summaries(),
    }


@app.post(
    "/versions/publish",
    response_model=PublishResponse,
    status_code=201,
    tags=["version"],
    summary="发布新版本（机房更正 / 撤警增量）",
)
def publish_version(
    req: PublishRequest,
    rearrange_policy: Optional[str] = Query(
        default=None,
        pattern="^(continue|wait|conflict)$",
        description="可选：重排期间发布策略（也可在请求体 rearrange_policy/policy 中给出）",
    ),
):
    corrections = [e.model_dump() for e in req.corrections]
    withdrawals = [e.model_dump() for e in req.withdrawals]
    policy = rearrange_policy or req.policy or req.rearrange_policy
    return store.publish(
        req.version,
        req.parent_version,
        corrections,
        withdrawals,
        rearrange_policy=policy,
        rearrange_wait_timeout=req.rearrange_wait_timeout_seconds,
    )


@app.post(
    "/admin/rearrange",
    response_model=RearrangeResponse,
    tags=["admin"],
    summary="重排 Parquet 底表（按机房切组、限制每组最大行数，在线原子切换）",
)
@app.post(
    "/admin/base/rearrange",
    response_model=RearrangeResponse,
    tags=["admin"],
    include_in_schema=False,
)
@app.post(
    "/base/rearrange",
    response_model=RearrangeResponse,
    tags=["admin"],
    include_in_schema=False,
)
def rearrange_base(
    payload: Optional[RearrangeRequest] = Body(default=None),
    max_rows_per_group: Optional[int] = Query(
        default=None, ge=1, le=1_000_000,
        description="每组最多行数；也可放在 JSON 请求体 {\"max_rows_per_group\": N}",
    ),
):
    """重排底表：

    - 值班员填写 `max_rows_per_group`（每组最多几行，>=1），JSON 体或查询参数均可；
    - 保留全部原行数据（列与值不变），每个新行组只含同一机房的行，
      同一机房超出上限的行顺序拆到多个行组；
    - 返回 `old_row_group_count` / `new_row_group_count`（及 `old_row_groups`
      / `new_row_groups` 别名）与每个新行组的机房、行数；
    - 构建期间查询照常；切换是 `LAYOUT_ACTIVE` 指针的原子替换，不等待慢查：
      受理在前的查询继续用旧底表与旧索引，新请求用新布局；
    - 失败自动清理并沿用原布局（HTTP 500/409）；成功后指针落盘，重启仍用新布局。
    """
    if payload is not None:
        cap = payload.max_rows_per_group
    elif max_rows_per_group is not None:
        cap = max_rows_per_group
    else:
        raise HTTPException(
            status_code=422,
            detail="必须提供每组最大行数：JSON 体 {\"max_rows_per_group\": N} "
                   "或查询参数 ?max_rows_per_group=N（N>=1）",
        )
    return store.rearrange(cap)


@app.get(
    "/admin/rearrange/status",
    response_model=RearrangeStatusResponse,
    tags=["admin"],
    summary="查看底表重排状态（在途任务与最近一次结果/失败原因）",
)
@app.get(
    "/admin/base/rearrange/status",
    response_model=RearrangeStatusResponse,
    tags=["admin"],
    include_in_schema=False,
)
def rearrange_status():
    return store.rearrange_status()


@app.get("/admin/slow-read", response_model=SlowReadResponse, tags=["admin"], summary="查看慢读开关")
def get_slow_read():
    return {
        "slow_read_enabled": store.reader.slow_enabled,
        "slow_read_seconds": store.reader.slow_seconds,
    }


@app.post("/admin/slow-read", response_model=SlowReadResponse, tags=["admin"], summary="切换慢读开关")
def set_slow_read(
    enabled: Optional[bool] = Query(default=None, description="true/false；缺省不改"),
    seconds: Optional[float] = Query(default=None, ge=0, description="每个行组正文读取前睡眠秒数"),
):
    on, secs = store.reader.update_slow(enabled, seconds)
    return {"slow_read_enabled": on, "slow_read_seconds": secs}


@app.post("/admin/faults/inject", tags=["admin"], summary="故障注入：指定底表行组正文读取失败")
def inject_fault(row_groups: List[int] = Query(..., description="要注入故障的底表行组号")):
    store.reader.inject_failure(row_groups)
    return {"injected": sorted(set(row_groups))}


@app.delete("/admin/faults", tags=["admin"], summary="清除全部故障注入")
def clear_faults():
    store.reader.clear_failures()
    return {"cleared": True}
