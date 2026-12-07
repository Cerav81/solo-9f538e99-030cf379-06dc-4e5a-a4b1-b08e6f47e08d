"""Parquet 存储与版本管理。

目录布局
--------
store_root/
  base/
    alarms.parquet        # 原始底表（legacy 布局代次，永不重写，作为最早的布局快照）
    LAYOUT_ACTIVE         # 单行文本：当前活动底表布局代次 id；缺失即 legacy；os.replace 原子切换
    layouts/<layout_id>/
        alarms.parquet    # 重排后的底表：每个行组只含同一机房，且每组行数 <= max_rows_per_group
        layout.json       # 布局元数据：指纹、新旧行组数、行组清单、alarm_id -> 本行组号索引
  versions/v1/
      manifest.json       # 不可变版本清单（合并后的全量事件、告警->发布时布局行组索引、底表指纹）
      corrections.parquet # 机房更正增量（全量快照，自包含）
      withdrawals.parquet # 撤警增量（全量快照，自包含）
  versions/v2/ ...
  ACTIVE                  # 单行文本，当前活动版本名；os.replace 原子切换

两条互相独立的切换轴
--------------------
* **版本轴**（ACTIVE 指针 + versions/）：决定查询采用哪一批更正/撤警事件；版本目录不可变。
* **底表布局轴**（LAYOUT_ACTIVE 指针 + base/layouts/）：决定底表行组的物理切分与
  alarm->行组 坐标。重排只改变行组切分，不改变任何一行数据；所有布局代次都保留全部行。

查询在**受理时**同时固定“版本事件视图”和“底表布局快照”（文件路径 + 该布局索引）：
重排切换指针不影响在途查询（它们继续读旧代次文件与旧索引），切换后的新请求使用新布局。
已发布版本永远可查（事件语义不变），也永远可作为增量发布的父版本；发布校验读取
受理时刻的活动布局。

语义
----
* 每个告警号以“查询版本里 event_seq 最大的一次变更”为准。
* 撤警 / 移出目标机房后，底表旧行不会再出现在该机房的查询结果里。
* 行组统计值已排除的行组不读正文；跨机房移入只补读“索引指向的、含相关告警的那个
  行组”（重排后该组很小）；任何一次正文读取失败 -> 整次查询/发布/重排报错。
"""
from __future__ import annotations

import json
import os
import shutil
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

import pyarrow as pa
import pyarrow.parquet as pq

from .config import Settings, settings

# 原始底表对应的布局代次 id（base/alarms.parquet，一个机房一个行组）
LEGACY_LAYOUT_ID = "legacy"

# ---------- Parquet schema ----------

BASE_SCHEMA = pa.schema([
    pa.field("alarm_id", pa.string()),
    pa.field("idc", pa.string()),
    pa.field("level", pa.int32()),
    pa.field("occurred_at", pa.timestamp("ms")),
])

CORRECTION_SCHEMA = pa.schema([
    pa.field("alarm_id", pa.string()),
    pa.field("new_idc", pa.string()),
    pa.field("old_idc", pa.string()),
    pa.field("event_seq", pa.int64()),
    pa.field("event_time", pa.timestamp("ms")),
])

WITHDRAWAL_SCHEMA = pa.schema([
    pa.field("alarm_id", pa.string()),
    pa.field("event_seq", pa.int64()),
    pa.field("event_time", pa.timestamp("ms")),
])


# ---------- 异常 ----------

class StoreError(Exception):
    """底表/增量实际读取失败等存储层错误（对应 HTTP 500）。"""


class VersionNotFoundError(StoreError):
    """版本不存在或当前没有活动版本（对应 HTTP 404）。"""


class VersionConflictError(StoreError):
    """版本号已存在（对应 HTTP 409）。"""


class InvalidIncrementError(StoreError):
    """增量引用了底表不存在的告警、事件序号非法等（对应 HTTP 400）。"""


class RearrangementError(StoreError):
    """底表重排构建/切换失败（对应 HTTP 500）；失败时活动布局指针保持原样。"""


class RearrangementConflictError(VersionConflictError):
    """已有重排进行中，或重排期间发布策略选择 conflict（对应 HTTP 409）。"""


# ---------- 底表布局代次（RCU 快照） ----------

@dataclass
class BaseLayout:
    """一个底表布局代次的不可变快照：物理文件 + 该布局坐标下的行组清单/告警索引。

    查询受理时抓取一个实例并持有到请求结束；重排切换指针不会使旧实例失效
    （代次目录只增不改、不删除）。
    """

    id: str
    path: str
    fingerprint: str
    num_rows: int
    num_row_groups: int
    #: [{row_group, idc, rows}]，行组号即该布局 ParquetFile 的行组坐标
    row_groups: List[Dict[str, Any]]
    #: alarm_id -> 本行组号（本布局坐标）。legacy 代次为 None，
    #: 此时沿用版本 manifest 里的 alarm_index（legacy 文件永不重写，坐标一致）。
    alarm_index: Optional[Dict[str, int]]
    kind: str = "generation"  # "legacy" | "generation"
    max_rows_per_group: Optional[int] = None
    source_layout_id: Optional[str] = None
    created_at: Optional[str] = None


# ---------- 读取控制器：慢读 + 故障注入 ----------

class ReadController:
    """所有“正文读取”统一经过这里，便于慢读开关与读取失败演练。"""

    def __init__(self, cfg: Settings) -> None:
        self._cfg = cfg
        self._lock = threading.Lock()
        # 注入故障的底表行组号：读取这些行组正文时抛 StoreError
        self._fail_row_groups: Set[int] = set()

    @property
    def slow_enabled(self) -> bool:
        return self._cfg.slow_read_enabled

    @property
    def slow_seconds(self) -> float:
        return self._cfg.slow_read_seconds

    def update_slow(self, enabled: Optional[bool], seconds: Optional[float]) -> Tuple[bool, float]:
        with self._lock:
            if enabled is not None or seconds is not None:
                self._cfg = Settings(
                    store_root=self._cfg.store_root,
                    slow_read_enabled=self._cfg.slow_read_enabled if enabled is None else enabled,
                    slow_read_seconds=self._cfg.slow_read_seconds if seconds is None else seconds,
                )
            return self._cfg.slow_read_enabled, self._cfg.slow_read_seconds

    def inject_failure(self, row_groups: List[int]) -> None:
        with self._lock:
            self._fail_row_groups.update(row_groups)

    def clear_failures(self) -> None:
        with self._lock:
            self._fail_row_groups.clear()

    def read_row_group(
        self,
        pf: pq.ParquetFile,
        row_group: int,
        *,
        columns: Optional[List[str]] = None,
    ) -> pa.Table:
        """读取单个行组正文。失败时抛 StoreError，由调用方整次失败处理。"""
        with self._lock:
            should_fail = row_group in self._fail_row_groups
            slow_enabled = self._cfg.slow_read_enabled
            slow_seconds = self._cfg.slow_read_seconds
        if should_fail:
            raise StoreError(f"注入的读取失败：底表行组 {row_group} 正文不可读")
        if slow_enabled and slow_seconds > 0:
            time.sleep(slow_seconds)
        try:
            return pf.read_row_group(row_group, columns=columns)
        except Exception as exc:  # pragma: no cover - 兜底真实 IO/损坏错误
            raise StoreError(f"底表行组 {row_group} 正文读取失败：{exc}") from exc


# ---------- 工具 ----------

def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _rg_ref(rg: int, idc: str, rows: int) -> Dict[str, Any]:
    return {"row_group": rg, "idc": idc, "rows": rows}


def fingerprint_for_path(path: str, pf: Optional[pq.ParquetFile] = None) -> str:
    """底表指纹：文件 stat + 页脚规模。与历史 manifest 的 base_fingerprint 同格式。"""
    pf = pf or pq.ParquetFile(path)
    st = os.stat(path)
    return (
        f"size={st.st_size}:mtime_ns={st.st_mtime_ns}:"
        f"rows={pf.metadata.num_rows}:rgs={pf.num_row_groups}:"
        f"meta_bytes={pf.metadata.serialized_size}"
    )


def remove_dir_quiet(path: str) -> None:
    """清理重排/发布的临时目录；失败不掩盖主异常。"""
    if os.path.isdir(path):
        shutil.rmtree(path, ignore_errors=True)


def _write_parquet(path: str, table: pa.Table) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    # 关闭字典编码，保证 idc 列 min/max 统计值可用于行组裁剪
    pq.write_table(table, path, use_dictionary=False, compression="snappy")


def write_base_table(path: str, rows_by_idc: Dict[str, List[Dict[str, Any]]]) -> None:
    """按机房分行组写底表。每个 idc 一个 write_table 批次 = 一个行组。"""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    writer = pq.ParquetWriter(path, BASE_SCHEMA, use_dictionary=False, compression="snappy")
    try:
        for idc in sorted(rows_by_idc):
            table = pa.Table.from_pylist(rows_by_idc[idc], schema=BASE_SCHEMA)
            writer.write_table(table)
    finally:
        writer.close()


def _to_dt(value: Any) -> datetime:
    """event_time 可能是 datetime（新事件）或 manifest 里的 ISO 字符串（父版本事件）。"""
    if isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value))


def _events_to_correction_table(events: List[Dict[str, Any]]) -> pa.Table:
    return pa.Table.from_pylist(
        [
            {
                "alarm_id": e["alarm_id"],
                "new_idc": e["new_idc"],
                "old_idc": e.get("old_idc"),
                "event_seq": int(e["event_seq"]),
                "event_time": _to_dt(e["event_time"]),
            }
            for e in events
        ],
        schema=CORRECTION_SCHEMA,
    )


def _events_to_withdrawal_table(events: List[Dict[str, Any]]) -> pa.Table:
    return pa.Table.from_pylist(
        [
            {
                "alarm_id": e["alarm_id"],
                "event_seq": int(e["event_seq"]),
                "event_time": _to_dt(e["event_time"]),
            }
            for e in events
        ],
        schema=WITHDRAWAL_SCHEMA,
    )


# ---------- 版本视图（一次查询受理时固定） ----------

@dataclass
class EffectiveState:
    # alarm_id -> 最后一次更正事件
    corrections: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    # alarm_id -> 最后一次撤警事件
    withdrawals: Dict[str, Dict[str, Any]] = field(default_factory=dict)

    def is_withdrawn(self, alarm_id: str) -> bool:
        return alarm_id in self.withdrawals

    def effective_idc(self, alarm_id: str, base_idc: str) -> str:
        corr = self.corrections.get(alarm_id)
        return corr["new_idc"] if corr else base_idc


class VersionView:
    """受理查询时固定下来的版本事件视图 + 底表布局快照。

    * 版本事件（更正/撤警）来自不可变 manifest，之后发布新版本不影响本视图；
    * 底表布局来自受理时刻的 LAYOUT_ACTIVE 指针快照，之后重排切换不影响本视图
      （旧代次文件与索引继续可用）。
    """

    def __init__(self, store: "VersionStore", manifest: Dict[str, Any], layout: BaseLayout):
        self._store = store
        self.manifest = manifest
        self._layout = layout

    @property
    def version(self) -> str:
        return self.manifest["version"]

    @property
    def layout(self) -> BaseLayout:
        return self._layout

    def _load_state(self) -> EffectiveState:
        vdir = self._store.version_dir(self.version)
        state = EffectiveState()
        cpath = os.path.join(vdir, "corrections.parquet")
        wpath = os.path.join(vdir, "withdrawals.parquet")
        try:
            corr_rows = pq.read_table(cpath).to_pylist() if os.path.getsize(cpath) > 0 else []
            wd_rows = pq.read_table(wpath).to_pylist() if os.path.getsize(wpath) > 0 else []
        except Exception as exc:
            raise StoreError(f"版本 {self.version} 增量读取失败：{exc}") from exc
        for row in corr_rows:
            old = state.corrections.get(row["alarm_id"])
            if old is None or row["event_seq"] > old["event_seq"]:
                state.corrections[row["alarm_id"]] = row
        for row in wd_rows:
            old = state.withdrawals.get(row["alarm_id"])
            if old is None or row["event_seq"] > old["event_seq"]:
                state.withdrawals[row["alarm_id"]] = row
        return state

    def query_idc(self, target_idc: str) -> Dict[str, Any]:
        """按机房查询未解除告警，返回告警行与读取记账。"""
        store = self._store
        reader = store.reader
        layout = self._layout

        try:
            pf = pq.ParquetFile(layout.path)
        except Exception as exc:
            raise StoreError(f"底表布局 {layout.id} 无法打开：{exc}") from exc

        n_rg = pf.num_row_groups
        idc_col = pf.schema_arrow.names.index("idc")
        meta = pf.metadata

        # 1) 只看行组统计值（页脚），判定每个行组的底表机房是否覆盖目标机房
        matched: List[int] = []
        pruned: List[int] = []
        rg_idc: Dict[int, str] = {}
        for rg in range(n_rg):
            stats = meta.row_group(rg).column(idc_col).statistics
            if stats is None or not stats.has_min_max:
                # 没有统计值则保守读取（本项目写表保证有统计值）
                matched.append(rg)
                rg_idc[rg] = "UNKNOWN"
                continue
            mn, mx = stats.min, stats.max
            if mn <= target_idc <= mx:
                matched.append(rg)
                rg_idc[rg] = mn if mn == mx else f"{mn}..{mx}"
                continue
            pruned.append(rg)
            rg_idc[rg] = mn if mn == mx else f"{mn}..{mx}"
        # 2) 装载本版本合并后的增量（小文件，不属于底表行组正文读取）
        state = self._load_state()
        # 坐标必须与本次读取的布局一致：重排代次自带新索引；legacy 沿用版本清单索引
        index: Dict[str, int] = (
            layout.alarm_index if layout.alarm_index is not None else self.manifest["alarm_index"]
        )

        # 3) 更正后“移入”目标机房、但底表行组已被统计值裁掉的 -> 只补读索引指向的
        #    那个含相关告警的源行组（重排后通常只有 max_rows_per_group 行）
        extra: Set[int] = set()
        extra_triggers: List[Dict[str, Any]] = []
        for alarm_id, corr in state.corrections.items():
            if corr["new_idc"] != target_idc:
                continue
            source_rg = index.get(alarm_id)
            if source_rg is None:
                raise StoreError(f"版本清单缺少告警 {alarm_id} 的行组索引（布局 {layout.id}）")
            if source_rg not in matched:
                extra.add(source_rg)
                extra_triggers.append({
                    "alarm_id": alarm_id,
                    "target_idc": target_idc,
                    "source_row_group": source_rg,
                })
        extra_triggers.sort(key=lambda t: t["alarm_id"])

        read_set = sorted(set(matched) | extra)
        # 统计值原本排除、但因增量移入而补读的行组不算“没读正文”；
        # stats_pruned 只保留最终确实没有读正文的行组
        final_pruned = sorted(set(pruned) - extra)

        # 4) 实际读取正文；任何一个行组失败 -> 整次报错，不返回部分结果
        fetched: Dict[int, pa.Table] = {}
        for rg in read_set:
            fetched[rg] = reader.read_row_group(pf, rg)

        # 5) 组装结果：撤警剔除、更正以最后一次为准、移出后不返回旧行
        alarms: List[Dict[str, Any]] = []
        for rg in read_set:
            for row in fetched[rg].to_pylist():
                alarm_id = row["alarm_id"]
                if state.is_withdrawn(alarm_id):
                    continue
                effective = state.effective_idc(alarm_id, row["idc"])
                if effective != target_idc:
                    continue
                last_corr = state.corrections.get(alarm_id)
                alarms.append({
                    "alarm_id": alarm_id,
                    "idc": effective,
                    "level": row["level"],
                    "occurred_at": row["occurred_at"],
                    "base_idc": row["idc"],
                    "source_row_group": rg,
                    "withdrawn": False,
                    "last_event_seq": last_corr["event_seq"] if last_corr else None,
                    "last_event_kind": "correction" if last_corr else None,
                })
        alarms.sort(key=lambda a: a["alarm_id"])

        def refs(rgs: List[int]) -> List[Dict[str, Any]]:
            return [
                _rg_ref(rg, rg_idc[rg], meta.row_group(rg).num_rows)
                for rg in rgs
            ]

        return {
            "idc": target_idc,
            "version": self.version,
            "base_layout_id": layout.id,
            "count": len(alarms),
            "alarms": alarms,
            "read_report": {
                "base_layout_id": layout.id,
                "body_read_row_groups": refs(read_set),
                "stats_pruned_row_groups": refs(final_pruned),
                "stats_matched_row_groups": refs(matched),
                "extra_read_row_groups": refs(sorted(extra)),
                "extra_read_triggers": extra_triggers,
                "slow_read_enabled": reader.slow_enabled,
                "slow_read_seconds": reader.slow_seconds,
            },
        }


# ---------- 版本库 ----------

class VersionStore:
    def __init__(self, root: str, cfg: Optional[Settings] = None) -> None:
        self.root = os.path.abspath(root)
        self.reader = ReadController(cfg or settings)
        self._publish_lock = threading.Lock()
        # 底表重排协调：_rearranging 为 True 表示有重排构建/切换在途；
        # 发布接口按 rearrange_policy 决定继续 / 等待 / 冲突。
        self._layout_cond = threading.Condition()
        self._rearranging = False
        self._rearrange_job: Optional[Dict[str, Any]] = None
        self._last_rearrange: Optional[Dict[str, Any]] = None

    # 路径
    @property
    def base_path(self) -> str:
        return os.path.join(self.root, "base", "alarms.parquet")

    @property
    def base_dir(self) -> str:
        return os.path.join(self.root, "base")

    @property
    def layouts_dir(self) -> str:
        return os.path.join(self.base_dir, "layouts")

    @property
    def layout_pointer_path(self) -> str:
        return os.path.join(self.base_dir, "LAYOUT_ACTIVE")

    def layout_dir(self, layout_id: str) -> str:
        return os.path.join(self.layouts_dir, layout_id)

    def layout_parquet_path(self, layout_id: str) -> str:
        return os.path.join(self.layout_dir(layout_id), "alarms.parquet")

    def layout_meta_path(self, layout_id: str) -> str:
        return os.path.join(self.layout_dir(layout_id), "layout.json")

    def version_dir(self, version: str) -> str:
        return os.path.join(self.root, "versions", version)

    def _manifest_path(self, version: str) -> str:
        return os.path.join(self.version_dir(version), "manifest.json")

    @property
    def _active_path(self) -> str:
        return os.path.join(self.root, "ACTIVE")

    # ---------- 底表布局代次 ----------

    def active_layout_id(self) -> str:
        """读 LAYOUT_ACTIVE 指针；文件缺失（旧库）时活动布局即 legacy 原始底表。"""
        try:
            with open(self.layout_pointer_path, "r", encoding="utf-8") as fh:
                lid = fh.read().strip()
            return lid or LEGACY_LAYOUT_ID
        except FileNotFoundError:
            return LEGACY_LAYOUT_ID

    def _write_layout_pointer(self, layout_id: str) -> None:
        tmp = self.layout_pointer_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(layout_id)
        os.replace(tmp, self.layout_pointer_path)

    @staticmethod
    def _footer_rg_refs(pf: pq.ParquetFile) -> List[Dict[str, Any]]:
        idc_col = pf.schema_arrow.names.index("idc")
        meta = pf.metadata
        refs: List[Dict[str, Any]] = []
        for rg in range(pf.num_row_groups):
            rgmd = meta.row_group(rg)
            stt = rgmd.column(idc_col).statistics
            idc = stt.min if stt is not None and stt.has_min_max else "UNKNOWN"
            refs.append(_rg_ref(rg, idc, rgmd.num_rows))
        return refs

    def get_layout(self, layout_id: Optional[str]) -> BaseLayout:
        """按代次 id 打开一个不可变布局快照（不读正文，只看页脚/布局元数据）。"""
        lid = layout_id or LEGACY_LAYOUT_ID
        if lid == LEGACY_LAYOUT_ID:
            path = self.base_path
            if not os.path.isfile(path):
                raise StoreError(f"原始底表不存在：{path}")
            pf = self._open_base()
            return BaseLayout(
                id=LEGACY_LAYOUT_ID,
                path=path,
                fingerprint=fingerprint_for_path(path, pf),
                num_rows=pf.metadata.num_rows,
                num_row_groups=pf.num_row_groups,
                row_groups=self._footer_rg_refs(pf),
                alarm_index=None,
                kind="legacy",
            )
        meta_path = self.layout_meta_path(lid)
        if not os.path.isfile(meta_path):
            raise StoreError(f"底表布局代次不存在：{lid}")
        with open(meta_path, "r", encoding="utf-8") as fh:
            meta = json.load(fh)
        path = self.layout_parquet_path(lid)
        if not os.path.isfile(path):
            raise StoreError(f"布局 {lid} 的 Parquet 文件缺失：{path}")
        return BaseLayout(
            id=meta["layout_id"],
            path=path,
            fingerprint=meta["base_fingerprint"],
            num_rows=meta["num_rows"],
            num_row_groups=meta["new_row_group_count"],
            row_groups=meta["row_groups"],
            alarm_index=meta.get("alarm_index"),
            kind="generation",
            max_rows_per_group=meta.get("max_rows_per_group"),
            source_layout_id=meta.get("source_layout_id"),
            created_at=meta.get("created_at"),
        )

    def active_layout_snapshot(self) -> BaseLayout:
        """受理请求时调用：抓取当前活动布局快照，之后的重排切换不影响本快照。"""
        return self.get_layout(self.active_layout_id())

    def reset_rearrange_state(self) -> None:
        """测试夹具用：清空重排在途/上次记录（每个用例使用全新临时根目录）。"""
        with self._layout_cond:
            self._rearranging = False
            self._rearrange_job = None
            self._last_rearrange = None

    def rearrange_status(self) -> Dict[str, Any]:
        with self._layout_cond:
            return {
                "state": "running" if self._rearranging else "idle",
                "active_layout_id": self.active_layout_id(),
                "current": dict(self._rearrange_job) if self._rearrange_job else None,
                "last": dict(self._last_rearrange) if self._last_rearrange else None,
            }

    def _begin_rearrange(self, max_rows_per_group: int) -> Dict[str, Any]:
        with self._layout_cond:
            if self._rearranging:
                raise RearrangementConflictError("已有底表重排正在进行，请等待其结束后再发起")
            job = {
                "layout_id": (
                    f"gen-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}"
                    f"-{os.getpid()}-{uuid.uuid4().hex[:8]}"
                ),
                "max_rows_per_group": max_rows_per_group,
                "started_at": _now_iso(),
                "status": "running",
            }
            self._rearranging = True
            self._rearrange_job = dict(job)
            return job

    def _finish_rearrange(self, job: Dict[str, Any], result: Dict[str, Any]) -> None:
        with self._layout_cond:
            self._rearranging = False
            self._rearrange_job = None
            self._last_rearrange = {
                **job,
                "status": "succeeded",
                "finished_at": _now_iso(),
                "layout_id": result["layout_id"],
                "source_layout_id": result["source_layout_id"],
                "old_row_group_count": result["old_row_group_count"],
                "new_row_group_count": result["new_row_group_count"],
            }
            self._layout_cond.notify_all()

    def _fail_rearrange(self, job: Dict[str, Any], exc: BaseException) -> None:
        with self._layout_cond:
            self._rearranging = False
            self._rearrange_job = None
            self._last_rearrange = {
                **job,
                "status": "failed",
                "finished_at": _now_iso(),
                "error": str(exc),
            }
            self._layout_cond.notify_all()

    def gate_publish_for_rearrange(
        self, policy: str, wait_timeout: float
    ) -> None:
        """重排期间发布的三种策略：continue 直接继续；wait 等重排结束；conflict 409。"""
        if policy == "continue":
            return
        with self._layout_cond:
            if not self._rearranging:
                return
            if policy == "conflict":
                raise RearrangementConflictError(
                    "底表正在重排中；本次发布指定 rearrange_policy=conflict，返回 409"
                )
            if policy != "wait":
                raise InvalidIncrementError(f"未知的 rearrange_policy：{policy}")
            if not self._layout_cond.wait_for(lambda: not self._rearranging, timeout=wait_timeout):
                raise RearrangementConflictError(
                    f"等待底表重排结束超时（{wait_timeout}s），本次发布未受理"
                )

    def rearrange(self, max_rows_per_group: int) -> Dict[str, Any]:
        """重排底表：保留全部原行数据，按机房切组、每组不超过 cap 行。

        在线构建新代次 -> 原子改名落盘 -> 原子切换 LAYOUT_ACTIVE 指针。
        任何失败都清理临时产物且不动活动指针，原布局继续服务查询。
        """
        cap = max_rows_per_group
        if isinstance(cap, bool) or not isinstance(cap, int) or cap < 1:
            raise InvalidIncrementError(
                f"max_rows_per_group 必须是 >=1 的整数，收到：{cap!r}"
            )
        job = self._begin_rearrange(cap)
        started = time.monotonic()
        try:
            result = self._build_rearranged_layout(cap, job, started)
            self._finish_rearrange(job, result)
            return result
        except StoreError as exc:
            # 读取故障/校验失败等存储层错误：记录失败状态后原样抛出（路由映射 500/400/409）
            self._fail_rearrange(job, exc)
            raise
        except Exception as exc:  # 兜底：任何意外都按重排失败处理并保留原布局
            err = RearrangementError(f"底表重排失败，已沿用原布局：{exc}")
            self._fail_rearrange(job, err)
            raise err from exc

    def _build_rearranged_layout(
        self, cap: int, job: Dict[str, Any], started: float
    ) -> Dict[str, Any]:
        source = self.active_layout_snapshot()
        if source.num_rows <= 0 or source.num_row_groups <= 0:
            raise RearrangementError("源底表为空，没有可重排的行")
        try:
            pf = pq.ParquetFile(source.path)
        except Exception as exc:
            raise RearrangementError(f"源底表布局 {source.id} 无法打开：{exc}") from exc

        os.makedirs(self.layouts_dir, exist_ok=True)

        # 1) 读源布局全部行正文（统一经过 ReadController：慢读开关/故障注入生效）。
        #    按行组顺序、行内顺序收集，保证原行数据与次序可追溯。
        rows_by_idc: Dict[str, List[Dict[str, Any]]] = {}
        for rg in range(pf.num_row_groups):
            table = self.reader.read_row_group(pf, rg)
            for row in table.to_pylist():
                rows_by_idc.setdefault(row["idc"], []).append(row)

        # 2) 每个机房内部按原顺序切成 <= cap 的块；每个块写一个新行组。
        groups: List[Dict[str, Any]] = []
        new_index: Dict[str, int] = {}
        for idc in sorted(rows_by_idc):
            idc_rows = rows_by_idc[idc]
            for start in range(0, len(idc_rows), cap):
                chunk = idc_rows[start:start + cap]
                new_rg = len(groups)
                groups.append({"row_group": new_rg, "idc": idc, "rows": chunk})
                for row in chunk:
                    new_index[row["alarm_id"]] = new_rg

        total_rows = sum(len(g["rows"]) for g in groups)
        if total_rows != source.num_rows:
            raise RearrangementError(
                f"重排前后总行数不一致：{source.num_rows} -> {total_rows}，已中止切换"
            )
        if sum(len(set(r["alarm_id"] for r in g["rows"])) for g in groups) != len(new_index):
            # 底表 alarm_id 唯一是本系统索引语义的前提；出现重复时拒绝重排以免索引歧义
            raise RearrangementError("底表存在重复 alarm_id，无法建立唯一行组索引，已中止")

        # 3) 写临时代次目录（Parquet + layout.json），完成后原子 rename
        layout_id = job["layout_id"]
        final_dir = self.layout_dir(layout_id)
        tmp_dir = os.path.join(self.layouts_dir, f".tmp-{layout_id}-{os.getpid()}")
        if os.path.exists(tmp_dir):
            raise RearrangementError(f"重排临时目录已存在：{tmp_dir}")
        os.makedirs(tmp_dir)
        tmp_parquet = os.path.join(tmp_dir, "alarms.parquet")
        try:
            writer = pq.ParquetWriter(
                tmp_parquet, BASE_SCHEMA, use_dictionary=False, compression="snappy"
            )
            try:
                for g in groups:
                    writer.write_table(pa.Table.from_pylist(g["rows"], schema=BASE_SCHEMA))
            finally:
                writer.close()

            fingerprint = fingerprint_for_path(tmp_parquet)
            rg_refs = [_rg_ref(g["row_group"], g["idc"], len(g["rows"])) for g in groups]
            layout_meta = {
                "layout_id": layout_id,
                "kind": "rearranged",
                "created_at": _now_iso(),
                "max_rows_per_group": cap,
                "source_layout_id": source.id,
                "source_base_fingerprint": source.fingerprint,
                "base_fingerprint": fingerprint,
                "num_rows": total_rows,
                "old_row_group_count": source.num_row_groups,
                "new_row_group_count": len(groups),
                "row_groups": rg_refs,
                "alarm_index": new_index,
            }
            with open(os.path.join(tmp_dir, "layout.json"), "w", encoding="utf-8") as fh:
                json.dump(layout_meta, fh, ensure_ascii=False, indent=2)
            os.rename(tmp_dir, final_dir)
        except Exception:
            remove_dir_quiet(tmp_dir)
            raise

        # 4) 原子切换活动布局指针；指针切换失败则删除刚落盘的代次，原布局不动
        try:
            self._write_layout_pointer(layout_id)
        except Exception as exc:
            remove_dir_quiet(final_dir)
            raise RearrangementError(f"活动布局指针切换失败，已沿用原布局：{exc}") from exc

        return {
            "layout_id": layout_id,
            "source_layout_id": source.id,
            "max_rows_per_group": cap,
            "total_rows": total_rows,
            "old_row_group_count": source.num_row_groups,
            "new_row_group_count": len(groups),
            # 同时提供不带 _count 后缀的别名，便于不同调用方核对“新旧行组数”
            "old_row_groups": source.num_row_groups,
            "new_row_groups": len(groups),
            "switched": True,
            "active_layout_id": layout_id,
            "duration_seconds": round(time.monotonic() - started, 4),
            "row_groups": rg_refs,
            "message": (
                f"重排完成：{source.num_row_groups} 个旧行组 -> {len(groups)} 个新行组；"
                f"每组不超过 {cap} 行且只含同一机房；原布局代次 {source.id} 保留，"
                f"在途查询仍可读取。"
            ),
        }

    # 基础操作
    def ensure_layout(self) -> None:
        os.makedirs(os.path.join(self.root, "base"), exist_ok=True)
        os.makedirs(os.path.join(self.root, "versions"), exist_ok=True)

    def base_exists(self) -> bool:
        return os.path.exists(self.base_path)

    def _open_base(self) -> pq.ParquetFile:
        try:
            return pq.ParquetFile(self.base_path)
        except Exception as exc:
            raise StoreError(f"底表无法打开：{exc}") from exc

    def base_fingerprint(self) -> str:
        pf = self._open_base()
        return fingerprint_for_path(self.base_path, pf)

    def list_versions(self) -> List[str]:
        vroot = os.path.join(self.root, "versions")
        if not os.path.isdir(vroot):
            return []
        return sorted(
            name for name in os.listdir(vroot)
            if os.path.isfile(os.path.join(vroot, name, "manifest.json"))
        )

    def get_active_version_name(self) -> Optional[str]:
        try:
            with open(self._active_path, "r", encoding="utf-8") as fh:
                name = fh.read().strip()
            return name or None
        except FileNotFoundError:
            return None

    def _read_manifest(self, version: str) -> Dict[str, Any]:
        path = self._manifest_path(version)
        if not os.path.isfile(path):
            raise VersionNotFoundError(f"版本不存在：{version}")
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)

    def get_view(self, version: Optional[str] = None) -> VersionView:
        name = version or self.get_active_version_name()
        if not name:
            raise VersionNotFoundError("当前没有活动版本，请先发布")
        manifest = self._read_manifest(name)
        # 受理时刻固定活动底表布局快照（文件 + 该布局索引）；重排切换不影响本视图
        layout = self.active_layout_snapshot()
        return VersionView(self, manifest, layout)

    def version_summaries(self) -> List[Dict[str, Any]]:
        active = self.get_active_version_name()
        out = []
        for name in self.list_versions():
            m = self._read_manifest(name)
            out.append({
                "version": m["version"],
                "parent_version": m.get("parent_version"),
                "base_layout_id": m.get("base_layout_id", LEGACY_LAYOUT_ID),
                "base_fingerprint": m["base_fingerprint"],
                "corrections": len(m["corrections"]),
                "withdrawals": len(m["withdrawals"]),
                "created_at": m["created_at"],
                "active": name == active,
            })
        return out

    # 发布
    def publish(
        self,
        version: str,
        parent_version: str,
        corrections: List[Dict[str, Any]],
        withdrawals: List[Dict[str, Any]],
        *,
        activate: bool = True,
        rearrange_policy: str = "continue",
        rearrange_wait_timeout: float = 30.0,
    ) -> Dict[str, Any]:
        with self._publish_lock:
            return self._publish_locked(
                version,
                parent_version,
                corrections,
                withdrawals,
                activate,
                rearrange_policy,
                rearrange_wait_timeout,
            )

    def _publish_locked(
        self,
        version: str,
        parent_version: str,
        corrections: List[Dict[str, Any]],
        withdrawals: List[Dict[str, Any]],
        activate: bool,
        rearrange_policy: str = "continue",
        rearrange_wait_timeout: float = 30.0,
    ) -> Dict[str, Any]:
        # 重排期间的发布策略：continue 照常 / wait 等切换完成 / conflict 报 409
        self.gate_publish_for_rearrange(rearrange_policy, rearrange_wait_timeout)

        if os.path.isdir(self.version_dir(version)):
            raise VersionConflictError(f"版本已存在：{version}")
        parent_manifest = self._read_manifest(parent_version)

        # 发布校验与新清单都基于“受理时刻的活动底表布局”。重排只切分不改行，
        # 因此任何已发布版本（哪怕其清单锚定 legacy 布局）都仍可作父版本。
        layout = self.active_layout_snapshot()
        try:
            pf = pq.ParquetFile(layout.path)
        except Exception as exc:
            raise StoreError(f"活动底表布局 {layout.id} 无法打开：{exc}") from exc
        fingerprint = layout.fingerprint

        # 序号校验：同告警号在同一批次内不得重复，且必须大于父版本该告警的最大序号
        parent_max_seq: Dict[str, int] = {}
        for ev in (*parent_manifest["corrections"], *parent_manifest["withdrawals"]):
            parent_max_seq[ev["alarm_id"]] = max(
                parent_max_seq.get(ev["alarm_id"], 0), int(ev["event_seq"])
            )
        seen: Set[Tuple[str, int]] = set()
        new_events = [*corrections, *withdrawals]
        for ev in new_events:
            key = (ev["alarm_id"], int(ev["event_seq"]))
            if key in seen:
                raise InvalidIncrementError(
                    f"告警 {ev['alarm_id']} 事件序号 {ev['event_seq']} 在本批次重复"
                )
            seen.add(key)
            if int(ev["event_seq"]) <= parent_max_seq.get(ev["alarm_id"], 0):
                raise InvalidIncrementError(
                    f"告警 {ev['alarm_id']} 新事件序号必须大于父版本最大序号 "
                    f"{parent_max_seq.get(ev['alarm_id'], 0)}"
                )

        # 读底表正文：校验增量里的告警都存在，并构建/续用 alarm_id -> 行组索引。
        # 坐标以本次活动布局为准：重排代次自带新索引；legacy 沿用父版本清单索引。
        parent_index: Dict[str, int] = dict(parent_manifest["alarm_index"])
        coord_index: Dict[str, int] = (
            dict(layout.alarm_index) if layout.alarm_index is not None else parent_index
        )
        new_alarm_ids = sorted({ev["alarm_id"] for ev in new_events})
        needed_rgs = sorted({
            coord_index[aid] for aid in new_alarm_ids if aid in coord_index
        })
        unknown_ids = [aid for aid in new_alarm_ids if aid not in coord_index]
        if unknown_ids:
            # 当前布局索引没有的告警：全表扫定位（仍逐行组记账）
            needed_rgs = list(range(pf.num_row_groups))

        body_read: List[int] = []
        discovered: Dict[str, int] = {}
        idc_col = pf.schema_arrow.names.index("idc")
        meta = pf.metadata
        rg_idc: Dict[int, str] = {}
        for rg in range(pf.num_row_groups):
            stt = meta.row_group(rg).column(idc_col).statistics
            rg_idc[rg] = stt.min if stt is not None and stt.has_min_max else "UNKNOWN"
        for rg in needed_rgs:
            table = self.reader.read_row_group(pf, rg, columns=["alarm_id"])  # 正文读取
            body_read.append(rg)
            for row in table.to_pylist():
                discovered[row["alarm_id"]] = rg

        index = dict(coord_index)
        index.update(discovered)
        missing = [aid for aid in new_alarm_ids if aid not in index]
        if missing:
            raise InvalidIncrementError(f"增量引用了底表不存在的告警：{missing}")

        # 合并父版本全量事件 + 本批次事件（版本目录自包含）
        merged_corr = list(parent_manifest["corrections"]) + [
            {
                "alarm_id": e["alarm_id"],
                "new_idc": e["new_idc"],
                "old_idc": e.get("old_idc"),
                "event_seq": int(e["event_seq"]),
                "event_time": e["event_time"],
            }
            for e in corrections
        ]
        merged_wd = list(parent_manifest["withdrawals"]) + [
            {
                "alarm_id": e["alarm_id"],
                "event_seq": int(e["event_seq"]),
                "event_time": e["event_time"],
            }
            for e in withdrawals
        ]
        # 事件时间统一成 ISO 字符串存入 manifest
        def _iso(v: Any) -> str:
            return v.isoformat() if isinstance(v, datetime) else str(v)

        manifest = {
            "version": version,
            "parent_version": parent_version,
            "created_at": _now_iso(),
            "base_layout_id": layout.id,
            "base_fingerprint": fingerprint,
            "alarm_index": index,
            "corrections": [
                {**e, "event_time": _iso(e["event_time"])} for e in merged_corr
            ],
            "withdrawals": [
                {**e, "event_time": _iso(e["event_time"])} for e in merged_wd
            ],
        }

        # 原子落盘：先写临时目录，再 rename；最后才切 ACTIVE 指针
        tmp_dir = os.path.join(self.root, "versions", f".tmp-{version}-{os.getpid()}")
        final_dir = self.version_dir(version)
        if os.path.exists(tmp_dir):
            raise StoreError(f"临时目录已存在：{tmp_dir}")
        os.makedirs(tmp_dir)
        try:
            _write_parquet(os.path.join(tmp_dir, "corrections.parquet"),
                           _events_to_correction_table(merged_corr))
            _write_parquet(os.path.join(tmp_dir, "withdrawals.parquet"),
                           _events_to_withdrawal_table(merged_wd))
            with open(os.path.join(tmp_dir, "manifest.json"), "w", encoding="utf-8") as fh:
                json.dump(manifest, fh, ensure_ascii=False, indent=2)
            os.rename(tmp_dir, final_dir)
        finally:
            if os.path.isdir(tmp_dir):
                # 落盘失败则整体作废，ACTIVE 不动
                for name in os.listdir(tmp_dir):
                    os.remove(os.path.join(tmp_dir, name))
                os.rmdir(tmp_dir)

        if activate:
            self._set_active(version)

        pruned = [rg for rg in range(pf.num_row_groups) if rg not in body_read]

        def refs(rgs: List[int]) -> List[Dict[str, Any]]:
            return [
                _rg_ref(rg, rg_idc[rg], meta.row_group(rg).num_rows)
                for rg in rgs
            ]

        return {
            "version": version,
            "parent_version": parent_version,
            "body_read_row_groups": refs(sorted(body_read)),
            "stats_pruned_row_groups": refs(pruned),
            "versions": self.version_summaries(),
        }

    def _set_active(self, version: str) -> None:
        if not os.path.isdir(self.version_dir(version)):
            raise VersionNotFoundError(f"版本不存在：{version}")
        tmp = self._active_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(version)
        os.replace(tmp, self._active_path)

    # 首版初始化（由样例脚本使用）：直接构建 v1，无父版本
    def bootstrap_v1(
        self,
        version: str,
        corrections: List[Dict[str, Any]],
        withdrawals: List[Dict[str, Any]],
        *,
        activate: bool = True,
    ) -> Dict[str, Any]:
        with self._publish_lock:
            if os.path.isdir(self.version_dir(version)):
                raise VersionConflictError(f"版本已存在：{version}")
            pf = self._open_base()
            fingerprint = self.base_fingerprint()

            body_read: List[int] = []
            index: Dict[str, int] = {}
            idc_col = pf.schema_arrow.names.index("idc")
            meta = pf.metadata
            rg_idc: Dict[int, str] = {}
            for rg in range(pf.num_row_groups):
                stt = meta.row_group(rg).column(idc_col).statistics
                rg_idc[rg] = stt.min if stt is not None and stt.has_min_max else "UNKNOWN"
            # 首版没有父索引，读全部行组正文建全量索引
            for rg in range(pf.num_row_groups):
                table = self.reader.read_row_group(pf, rg, columns=["alarm_id"])
                body_read.append(rg)
                for row in table.to_pylist():
                    index[row["alarm_id"]] = rg

            def _iso(v: Any) -> str:
                return v.isoformat() if isinstance(v, datetime) else str(v)

            manifest = {
                "version": version,
                "parent_version": None,
                "created_at": _now_iso(),
                "base_layout_id": LEGACY_LAYOUT_ID,
                "base_fingerprint": fingerprint,
                "alarm_index": index,
                "corrections": [
                    {
                        "alarm_id": e["alarm_id"],
                        "new_idc": e["new_idc"],
                        "old_idc": e.get("old_idc"),
                        "event_seq": int(e["event_seq"]),
                        "event_time": _iso(e["event_time"]),
                    }
                    for e in corrections
                ],
                "withdrawals": [
                    {
                        "alarm_id": e["alarm_id"],
                        "event_seq": int(e["event_seq"]),
                        "event_time": _iso(e["event_time"]),
                    }
                    for e in withdrawals
                ],
            }
            tmp_dir = os.path.join(self.root, "versions", f".tmp-{version}-{os.getpid()}")
            final_dir = self.version_dir(version)
            os.makedirs(tmp_dir)
            try:
                _write_parquet(os.path.join(tmp_dir, "corrections.parquet"),
                               _events_to_correction_table(corrections))
                _write_parquet(os.path.join(tmp_dir, "withdrawals.parquet"),
                               _events_to_withdrawal_table(withdrawals))
                with open(os.path.join(tmp_dir, "manifest.json"), "w", encoding="utf-8") as fh:
                    json.dump(manifest, fh, ensure_ascii=False, indent=2)
                os.rename(tmp_dir, final_dir)
            finally:
                if os.path.isdir(tmp_dir):
                    for name in os.listdir(tmp_dir):
                        os.remove(os.path.join(tmp_dir, name))
                    os.rmdir(tmp_dir)
            if activate:
                self._set_active(version)

            def refs(rgs: List[int]) -> List[Dict[str, Any]]:
                return [
                    _rg_ref(rg, rg_idc[rg], meta.row_group(rg).num_rows)
                    for rg in rgs
                ]

            return {
                "version": version,
                "parent_version": None,
                "body_read_row_groups": refs(sorted(body_read)),
                "stats_pruned_row_groups": refs([]),
                "versions": self.version_summaries(),
            }


# 进程内单例（main.py 导入）
store = VersionStore(settings.store_root)
