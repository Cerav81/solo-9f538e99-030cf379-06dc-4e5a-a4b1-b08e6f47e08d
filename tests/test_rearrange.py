"""Parquet 底表重排 API 与布局代次 RCU 语义测试。

覆盖任务要求的三类自测场景：
  * 慢查进行中切换：在途查询受理于旧布局，重排切换后新请求用新布局；
  * 历史版本补读：重排后显式查 v1，跨机房移入只补读含相关告警的小行组；
  * 重排失败：注入正文读取故障 -> 500 且沿用原布局，清除后可重排成功。
另含：行数据逐行保留、按机房切组/上限、重启持久化、v1 仍可作父版本、
重排期间发布 continue/wait/conflict 三种策略、并发重排冲突、参数校验与别名路径。
"""
from __future__ import annotations

import os
import threading
import time

import pyarrow.parquet as pq
from fastapi.testclient import TestClient

from app.main import app
from app.storage import LEGACY_LAYOUT_ID, VersionStore, store as app_store


# ---------- 辅助 ----------

def _wait_until_rearranging(client: TestClient, timeout: float = 5.0) -> dict:
    deadline = time.monotonic() + timeout
    status = {}
    while time.monotonic() < deadline:
        status = client.get("/admin/rearrange/status").json()
        if status.get("state") == "running":
            return status
        time.sleep(0.02)
    raise AssertionError(f"重排未在 {timeout}s 内进入 running：{status}")


def _start_rearrange_thread(cap: int) -> dict:
    """在独立线程里用独立 TestClient 发起重排，返回存放响应的字典。"""
    outcome: dict = {}

    def worker() -> None:
        local = TestClient(app)
        outcome["resp"] = local.post("/admin/rearrange", json={"max_rows_per_group": cap})

    t = threading.Thread(target=worker, daemon=True)
    t.start()
    outcome["thread"] = t
    return outcome


V2_CORRECTION_AL2002 = {
    "version": "v2",
    "parent_version": "v1",
    "corrections": [
        {"kind": "correction", "alarm_id": "AL-2002", "new_idc": "GZ-C",
         "old_idc": "SH-B", "event_seq": 2,
         "event_time": "2026-12-01T11:00:00+00:00"},
    ],
    "withdrawals": [],
}


# ---------- 重排基本语义 ----------

def test_rearrange_counts_groups_by_idc_and_cap(client):
    """cap=2：3 个机房行组（4/3/4 行）-> 6 个行组，每组同机房且 <=2 行。"""
    resp = client.post("/admin/rearrange", json={"max_rows_per_group": 2})
    assert resp.status_code == 200, resp.text
    r = resp.json()

    assert r["source_layout_id"] == LEGACY_LAYOUT_ID
    assert r["old_row_group_count"] == 3
    assert r["new_row_group_count"] == 6
    assert r["old_row_groups"] == 3
    assert r["new_row_groups"] == 6
    assert r["total_rows"] == 11
    assert r["switched"] is True
    assert r["active_layout_id"] == r["layout_id"]

    refs = r["row_groups"]
    assert [g["row_group"] for g in refs] == list(range(6))
    assert [g["idc"] for g in refs] == [
        "BJ-A", "BJ-A", "GZ-C", "GZ-C", "SH-B", "SH-B",
    ]
    assert [g["rows"] for g in refs] == [2, 2, 2, 1, 2, 2]
    # 每组行数不超过值班员填写的上限
    assert all(g["rows"] <= 2 for g in refs)

    # 状态接口与根接口都报告新布局
    st = client.get("/admin/rearrange/status").json()
    assert st["state"] == "idle"
    assert st["active_layout_id"] == r["layout_id"]
    assert st["last"]["status"] == "succeeded"
    assert client.get("/").json()["active_layout"] == r["layout_id"]


def test_rearrange_preserves_every_row_exactly(client):
    """重排前后底表全部行（四列、值、类型）按 alarm_id 排序完全一致。"""
    before = pq.read_table(app_store.base_path).to_pylist()
    resp = client.post("/admin/rearrange", json={"max_rows_per_group": 2})
    assert resp.status_code == 200, resp.text
    new_id = resp.json()["layout_id"]

    layout = app_store.active_layout_snapshot()
    assert layout.id == new_id
    after = pq.read_table(layout.path).to_pylist()

    key = lambda row: row["alarm_id"]  # noqa: E731
    assert sorted(before, key=key) == sorted(after, key=key)
    assert len(after) == 11
    # 新文件确实在代次目录下，且原始 legacy 文件未被改动
    assert os.path.isfile(app_store.layout_parquet_path(new_id))
    assert app_store.active_layout_id() == new_id


def test_rearrange_cap_larger_than_idc_rows_keeps_three_groups(client):
    """上限足够大时每个机房仍只占一个行组：新旧组数相同但布局代次已切换。"""
    resp = client.post("/admin/rearrange", json={"max_rows_per_group": 100})
    assert resp.status_code == 200, resp.text
    r = resp.json()
    assert (r["old_row_group_count"], r["new_row_group_count"]) == (3, 3)
    assert [g["idc"] for g in r["row_groups"]] == ["BJ-A", "GZ-C", "SH-B"]
    assert [g["rows"] for g in r["row_groups"]] == [4, 3, 4]


def test_rearrange_rejects_bad_cap(client):
    assert client.post("/admin/rearrange", json={"max_rows_per_group": 0}).status_code == 422
    assert client.post("/admin/rearrange", json={"max_rows_per_group": -1}).status_code == 422
    assert client.post("/admin/rearrange", json={}).status_code == 422


def test_rearrange_accepts_query_param_cap_and_requires_cap(client):
    """也支持 /admin/rearrange?max_rows_per_group=N 风格（与既有 admin 接口一致）。"""
    resp = client.post("/admin/rearrange", params={"max_rows_per_group": 4})
    assert resp.status_code == 200, resp.text
    # cap=4：每个机房的行数都 <=4，各机房恰好一个行组 -> 仍为 3 组
    assert resp.json()["new_row_group_count"] == 3
    assert resp.json()["max_rows_per_group"] == 4

    missing = client.post("/admin/rearrange")
    assert missing.status_code == 422

    bad = client.post("/admin/rearrange", params={"max_rows_per_group": 0})
    assert bad.status_code == 422


def test_rearrange_alias_paths_work(client):
    for path in ("/admin/base/rearrange", "/base/rearrange"):
        r = client.post(path, json={"max_rows_per_group": 5})
        assert r.status_code == 200, (path, r.text)
        body = r.json()
        # cap=5：BJ-A 4 / GZ-C 3 / SH-B 4 各一组 -> 3 组
        assert body["new_row_group_count"] == 3


# ---------- 切换后新请求使用新布局 + 精准补读 ----------

def test_new_query_uses_new_layout_and_targeted_extra_read(client):
    """重排 cap=2 后查 SH-B：命中两个 SH-B 小行组，AL-1003 只补读其所在 BJ-A 小块。"""
    r = client.post("/admin/rearrange", json={"max_rows_per_group": 2})
    assert r.status_code == 200, r.text
    new_id = r.json()["layout_id"]

    resp = client.get("/alarms/by-idc/SH-B")
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["version"] == "v1"
    assert body["base_layout_id"] == new_id
    report = body["read_report"]
    assert report["base_layout_id"] == new_id

    # 新行组坐标：BJ-A 0/1，GZ-C 2/3，SH-B 4/5
    read_refs = {g["row_group"]: g for g in report["body_read_row_groups"]}
    assert sorted(read_refs) == [1, 4, 5]
    extra = report["extra_read_row_groups"]
    assert [g["row_group"] for g in extra] == [1]
    assert extra[0]["idc"] == "BJ-A"
    assert extra[0]["rows"] == 2  # 旧布局这里是 4 行的整机房大行组
    assert report["extra_read_triggers"] == [
        {"alarm_id": "AL-1003", "target_idc": "SH-B", "source_row_group": 1}
    ]
    # BJ-A 第一个小块 rg0（含 AL-1001/1002）与 GZ-C 两块都最终未读正文
    assert [g["row_group"] for g in report["stats_pruned_row_groups"]] == [0, 2, 3]

    ids = [a["alarm_id"] for a in body["alarms"]]
    assert ids == ["AL-1003", "AL-2001", "AL-2002", "AL-2003", "AL-2004"]
    moved = next(a for a in body["alarms"] if a["alarm_id"] == "AL-1003")
    assert moved["base_idc"] == "BJ-A"
    assert moved["source_row_group"] == 1  # 新布局中小块坐标


def test_new_query_gz_and_bj_on_rearranged_layout(client):
    """重排后其余机房查询的结果语义不变，记账坐标换成新行组。"""
    client.post("/admin/rearrange", json={"max_rows_per_group": 2})

    gz = client.get("/alarms/by-idc/GZ-C").json()
    assert [a["alarm_id"] for a in gz["alarms"]] == ["AL-3002", "AL-3003"]
    assert [g["row_group"] for g in gz["read_report"]["body_read_row_groups"]] == [2, 3]
    assert [g["rows"] for g in gz["read_report"]["body_read_row_groups"]] == [2, 1]

    bj = client.get("/alarms/by-idc/BJ-A").json()
    assert [a["alarm_id"] for a in bj["alarms"]] == ["AL-1001", "AL-1002", "AL-1004"]
    assert [g["row_group"] for g in bj["read_report"]["body_read_row_groups"]] == [0, 1]


# ---------- 历史版本补读 + 旧版本作父版本 ----------

def test_historical_v1_supplement_read_on_new_layout(client):
    """历史版本 v1 在重排后仍可查：AL-1003 的跨机房移入照常触发精准小行组补读。"""
    r = client.post("/admin/rearrange", json={"max_rows_per_group": 2})
    new_id = r.json()["layout_id"]

    resp = client.get("/alarms/by-idc/SH-B?version=v1")
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["version"] == "v1"
    # 查询用受理时刻的活动布局（新布局），版本事件仍固定为 v1
    assert body["base_layout_id"] == new_id
    assert [a["alarm_id"] for a in body["alarms"]] == [
        "AL-1003", "AL-2001", "AL-2002", "AL-2003", "AL-2004",
    ]
    extra = body["read_report"]["extra_read_row_groups"]
    assert [g["row_group"] for g in extra] == [1]
    assert extra[0]["rows"] == 2
    assert body["read_report"]["extra_read_triggers"][0]["alarm_id"] == "AL-1003"


def test_publish_parent_v1_after_rearrange_uses_new_layout(client):
    """重排后 v1 仍可作增量发布父版本；发布校验读新布局里的相关小行组。"""
    r = client.post("/admin/rearrange", json={"max_rows_per_group": 2})
    new_id = r.json()["layout_id"]

    pub = client.post("/versions/publish", json=V2_CORRECTION_AL2002)
    assert pub.status_code == 201, pub.text
    pbody = pub.json()
    # AL-2002 在新布局 SH-B 的第一个小块（行组 4，含 AL-2001/AL-2002，2 行）
    assert [g["row_group"] for g in pbody["body_read_row_groups"]] == [4]
    assert [g["row_group"] for g in pbody["stats_pruned_row_groups"]] == [0, 1, 2, 3, 5]

    summary = next(v for v in pbody["versions"] if v["version"] == "v2")
    assert summary["base_layout_id"] == new_id
    assert summary["parent_version"] == "v1"
    assert summary["active"] is True

    # 新发布的 v2 成为活动版本：AL-2002 移到 GZ-C
    gz = client.get("/alarms/by-idc/GZ-C").json()
    assert "AL-2002" in [a["alarm_id"] for a in gz["alarms"]]
    # 历史 v1 事件语义不变：AL-2002 仍在 SH-B
    v1_sh = client.get("/alarms/by-idc/SH-B?version=v1").json()
    assert "AL-2002" in [a["alarm_id"] for a in v1_sh["alarms"]]
    assert v1_sh["version"] == "v1"


# ---------- RCU：受理在前的视图固定旧布局 ----------

def test_accepted_view_pinned_to_old_layout_after_switch(client):
    """先受理 v1 视图（快照 legacy），再重排切换；旧视图仍读旧底表与旧索引。"""
    view = app_store.get_view("v1")
    assert view.layout.id == LEGACY_LAYOUT_ID

    r = client.post("/admin/rearrange", json={"max_rows_per_group": 2})
    assert r.status_code == 200, r.text
    new_id = r.json()["layout_id"]
    assert app_store.active_layout_id() == new_id

    # 切换之后才用这个“早已受理”的视图查询
    resp = view.query_idc("SH-B")
    assert resp["base_layout_id"] == LEGACY_LAYOUT_ID
    extra = resp["read_report"]["extra_read_row_groups"]
    assert [g["row_group"] for g in extra] == [0]
    assert extra[0]["idc"] == "BJ-A"
    assert extra[0]["rows"] == 4  # 旧的整机房大行组，原样可读
    assert resp["read_report"]["extra_read_triggers"] == [
        {"alarm_id": "AL-1003", "target_idc": "SH-B", "source_row_group": 0}
    ]
    assert [a["alarm_id"] for a in resp["alarms"]] == [
        "AL-1003", "AL-2001", "AL-2002", "AL-2003", "AL-2004",
    ]

    # 切换后的全新请求走新布局
    fresh = client.get("/alarms/by-idc/SH-B").json()
    assert fresh["base_layout_id"] == new_id
    assert fresh["read_report"]["extra_read_row_groups"][0]["row_group"] == 1
    assert fresh["read_report"]["extra_read_row_groups"][0]["rows"] == 2


def test_slow_query_in_flight_during_rearrange_switch(client):
    """慢读窗口内发起重排：在途 SH-B 查询必须仍报告 legacy 布局/旧行组，
    重排完成后的新请求报告新布局/小行组。"""
    client.post("/admin/slow-read?enabled=true&seconds=0.15")
    try:
        result: dict = {}

        def query_worker() -> None:
            local = TestClient(app)
            result["resp"] = local.get("/alarms/by-idc/SH-B").json()

        qt = threading.Thread(target=query_worker, daemon=True)
        qt.start()
        time.sleep(0.08)  # 等查询已受理并进入正文慢读

        rr = client.post("/admin/rearrange", json={"max_rows_per_group": 2})
        assert rr.status_code == 200, rr.text
        new_id = rr.json()["layout_id"]
        qt.join(timeout=20)
        assert not qt.is_alive()

        inflight = result["resp"]
        assert inflight["version"] == "v1"
        # 受理于切换前：旧布局、旧坐标、旧的 4 行 BJ-A 大行组
        assert inflight["base_layout_id"] == LEGACY_LAYOUT_ID
        extra = inflight["read_report"]["extra_read_row_groups"]
        assert [g["row_group"] for g in extra] == [0]
        assert extra[0]["rows"] == 4
        assert [a["alarm_id"] for a in inflight["alarms"]] == [
            "AL-1003", "AL-2001", "AL-2002", "AL-2003", "AL-2004",
        ]

        after = client.get("/alarms/by-idc/SH-B").json()
        assert after["base_layout_id"] == new_id
        assert after["read_report"]["extra_read_row_groups"][0]["row_group"] == 1
        assert after["read_report"]["extra_read_row_groups"][0]["rows"] == 2
    finally:
        client.post("/admin/slow-read?enabled=false")


# ---------- 重排失败 ----------

def test_rearrange_failure_keeps_original_layout(client):
    """注入 legacy 行组 0 正文故障：重排 500、状态 failed、指针仍是 legacy、
    无临时目录残留；清障后重排成功。"""
    assert client.post("/admin/faults/inject?row_groups=0").status_code == 200
    try:
        resp = client.post("/admin/rearrange", json={"max_rows_per_group": 2})
        assert resp.status_code == 500
        assert "行组 0" in resp.json()["detail"]

        st = client.get("/admin/rearrange/status").json()
        assert st["state"] == "idle"
        assert st["last"]["status"] == "failed"
        assert "行组 0" in (st["last"].get("error") or "")

        # 原布局沿用：指针与根接口
        assert client.get("/").json()["active_layout"] == LEGACY_LAYOUT_ID
        assert app_store.active_layout_id() == LEGACY_LAYOUT_ID
        # 没有 .tmp-* 临时代次目录残留
        leftovers = [n for n in os.listdir(app_store.layouts_dir) if n.startswith(".tmp-")]
        assert leftovers == []

        # 故障期间查询该行组也会 500（既有语义）；清除后恢复
        assert client.get("/alarms/by-idc/SH-B").status_code == 500
    finally:
        client.delete("/admin/faults")

    ok = client.get("/alarms/by-idc/GZ-C")
    assert ok.status_code == 200, ok.text
    assert ok.json()["read_report"]["base_layout_id"] == LEGACY_LAYOUT_ID

    retry = client.post("/admin/rearrange", json={"max_rows_per_group": 2})
    assert retry.status_code == 200, retry.text
    assert retry.json()["new_row_group_count"] == 6
    assert client.get("/").json()["active_layout"] == retry.json()["layout_id"]


def test_concurrent_rearrange_second_conflicts(client):
    """同一时刻只允许一个重排：第二个请求 409，第一个正常完成。"""
    client.post("/admin/slow-read?enabled=true&seconds=0.2")
    try:
        outcome = _start_rearrange_thread(2)
        status = _wait_until_rearranging(client)
        assert status["current"]["max_rows_per_group"] == 2

        second = client.post("/admin/rearrange", json={"max_rows_per_group": 4})
        assert second.status_code == 409
        assert "重排" in second.json()["detail"]

        outcome["thread"].join(timeout=20)
        assert outcome["thread"] and not outcome["thread"].is_alive()
        assert outcome["resp"].status_code == 200
        assert outcome["resp"].json()["new_row_group_count"] == 6
    finally:
        client.post("/admin/slow-read?enabled=false")


# ---------- 重排期间发布的三种策略 ----------

def test_publish_policy_conflict_during_rearrange(client):
    """policy=conflict：重排在途时发布立即 409，版本不落地；重排成功。"""
    client.post("/admin/slow-read?enabled=true&seconds=0.2")
    try:
        outcome = _start_rearrange_thread(2)
        _wait_until_rearranging(client)

        pub = client.post("/versions/publish", json={
            "version": "v2", "parent_version": "v1",
            "corrections": [],
            "withdrawals": [{"kind": "withdrawal", "alarm_id": "AL-2001",
                             "event_seq": 2, "event_time": "2026-12-01T12:00:00+00:00"}],
            "rearrange_policy": "conflict",
        })
        assert pub.status_code == 409
        assert "重排" in pub.json()["detail"]

        outcome["thread"].join(timeout=20)
        assert outcome["resp"].status_code == 200
    finally:
        client.post("/admin/slow-read?enabled=false")

    versions = client.get("/versions").json()
    assert versions["active_version"] == "v1"
    assert [v["version"] for v in versions["versions"]] == ["v1"]


def test_publish_policy_wait_during_rearrange(client):
    """policy=wait：发布阻塞到重排切换完成，随后基于新布局发布；更正保留可查。"""
    client.post("/admin/slow-read?enabled=true&seconds=0.15")
    try:
        outcome = _start_rearrange_thread(2)
        _wait_until_rearranging(client)

        pub = client.post("/versions/publish", json={
            "version": "v2", "parent_version": "v1",
            "corrections": [
                {"kind": "correction", "alarm_id": "AL-2001", "new_idc": "GZ-C",
                 "old_idc": "SH-B", "event_seq": 2,
                 "event_time": "2026-12-01T12:00:00+00:00"},
            ],
            "withdrawals": [],
            "rearrange_policy": "wait",
            "rearrange_wait_timeout_seconds": 15,
        })
        assert pub.status_code == 201, pub.text
        outcome["thread"].join(timeout=20)
        assert outcome["resp"].status_code == 200
        new_id = outcome["resp"].json()["layout_id"]

        # wait 策略在切换后才受理发布：新版本锚定新布局
        summary = next(v for v in pub.json()["versions"] if v["version"] == "v2")
        assert summary["base_layout_id"] == new_id

        # 已发布成功的更正必须保留：活动版本 v2 下 AL-2001 已在 GZ-C
        gz = client.get("/alarms/by-idc/GZ-C").json()
        assert "AL-2001" in [a["alarm_id"] for a in gz["alarms"]]
        sh = client.get("/alarms/by-idc/SH-B").json()
        assert "AL-2001" not in [a["alarm_id"] for a in sh["alarms"]]
    finally:
        client.post("/admin/slow-read?enabled=false")


def test_publish_policy_continue_during_rearrange(client):
    """policy=continue（默认）：重排期间发布照常成功，撤警持久保留。"""
    client.post("/admin/slow-read?enabled=true&seconds=0.2")
    try:
        outcome = _start_rearrange_thread(2)
        _wait_until_rearranging(client)

        pub = client.post("/versions/publish", json={
            "version": "v2", "parent_version": "v1",
            "corrections": [],
            "withdrawals": [{"kind": "withdrawal", "alarm_id": "AL-1002",
                             "event_seq": 2, "event_time": "2026-12-01T12:00:00+00:00"}],
            "policy": "continue",  # 别名
        })
        assert pub.status_code == 201, pub.text

        outcome["thread"].join(timeout=20)
        assert outcome["resp"].status_code == 200
        assert outcome["resp"].json()["new_row_group_count"] == 6
    finally:
        client.post("/admin/slow-read?enabled=false")

    # 重排与发布都成功：撤警结果在新布局下依然生效，版本指针是 v2
    versions = client.get("/versions").json()
    assert versions["active_version"] == "v2"
    bj = client.get("/alarms/by-idc/BJ-A").json()
    assert "AL-1002" not in [a["alarm_id"] for a in bj["alarms"]]
    assert "AL-1001" in [a["alarm_id"] for a in bj["alarms"]]
    # 布局最终是重排后的新代次
    assert client.get("/").json()["active_layout"] == outcome["resp"].json()["layout_id"]


# ---------- 重启持久化 ----------

def test_rearranged_layout_survives_process_restart(client, store):
    """成功重排后用同一根目录新建 VersionStore（模拟进程重启）：仍用新布局。"""
    r = client.post("/admin/rearrange", json={"max_rows_per_group": 3})
    assert r.status_code == 200, r.text
    new_id = r.json()["layout_id"]
    # cap=3：BJ-A 4 -> 2 组(3+1)，GZ-C 3 -> 1 组，SH-B 4 -> 2 组(3+1) => 5 组
    assert r.json()["new_row_group_count"] == 5

    reopened = VersionStore(store.root)
    assert reopened.active_layout_id() == new_id
    layout = reopened.active_layout_snapshot()
    assert layout.id == new_id
    assert layout.num_row_groups == 5
    assert layout.num_rows == 11
    assert layout.alarm_index is not None and len(layout.alarm_index) == 11

    # 重启后的库查询 v1：事件来自 v1，底表走持久化的新布局
    resp = reopened.get_view("v1").query_idc("SH-B")
    assert resp["base_layout_id"] == new_id
    assert resp["count"] == 5
    assert resp["read_report"]["extra_read_row_groups"][0]["rows"] == 3
