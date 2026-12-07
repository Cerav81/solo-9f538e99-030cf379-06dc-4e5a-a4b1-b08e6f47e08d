#!/usr/bin/env bash
# 底表重排 API 端到端演示（对已启动的 API 运行；配合 `docker compose up --build`）。
#
# 用法：
#   docker compose up --build            # 另一个终端
#   bash scripts/demo_rearrange.sh       # 默认 BASE_URL=http://localhost:8000，每组最多 2 行
#   BASE_URL=http://127.0.0.1:8000 CAP=3 bash scripts/demo_rearrange.sh
#
# 脚本会依次演示：
#   1. 重排前 v1 查 SH-B：AL-1003 跨机房移入，补读整个 BJ-A 旧大行组（4 行）
#   2. 慢读窗口内发起查询 + 重排切换：在途查询固定 legacy 布局/旧行组
#   3. 切换后新请求：新布局（每组 <= CAP 行），只补读含 AL-1003 的小行组
#   4. 显式查历史版本 v1：版本事件不变，补读走新布局的小行组（历史版补读）
#   5. v1 仍可作父版本发布 v2（使用 data/store/sample-publish-v2.json）
#   6. 重排失败演练：注入行组故障 -> 500 且沿用原布局；清障后重排恢复
#   7. 重排期间发布策略 conflict：在途重排时发布直接 409
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8000}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(dirname "$SCRIPT_DIR")"
CAP="${CAP:-2}"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

# v2 发布样例请求体：优先显式 PAYLOAD；其次仓库自带 data/store；
# Docker Compose 下容器内由 generate_sample 写到 $STORE_ROOT/sample-publish-v2.json
if [ -z "${PAYLOAD:-}" ]; then
  for candidate in \
    "$REPO_ROOT/data/store/sample-publish-v2.json" \
    "${STORE_ROOT:-/data/store}/sample-publish-v2.json" \
    "/data/store/sample-publish-v2.json"; do
    if [ -f "$candidate" ]; then PAYLOAD="$candidate"; break; fi
  done
fi
PAYLOAD="${PAYLOAD:-}"

hr() {
  printf '\n======================================================================\n'
  printf '# %s\n' "$*"
  printf '======================================================================\n'
}

# 从查询响应 JSON 中打印关键记账（不依赖 jq；Python 仅用标准库）
summ_query() {
  python3 -c '
import json, sys
b = json.load(sys.stdin)
r = b.get("read_report", {})
def refs(xs):
    return [(g["row_group"], g["idc"], g["rows"]) for g in xs]
print("  version=", b.get("version"), " base_layout_id=", b.get("base_layout_id"), " count=", b.get("count"))
print("  alarms=", [a["alarm_id"] for a in b.get("alarms", [])])
print("  body_read=", refs(r.get("body_read_row_groups", [])))
print("  stats_pruned=", refs(r.get("stats_pruned_row_groups", [])))
print("  extra_read=", refs(r.get("extra_read_row_groups", [])))
print("  extra_triggers=", r.get("extra_read_triggers", []))
'
}

wait_running() {
  for _ in $(seq 1 100); do
    local st
    st="$(curl -sS "$BASE_URL/admin/rearrange/status" || true)"
    if printf '%s' "$st" | python3 -c 'import json,sys; sys.exit(0 if json.load(sys.stdin).get("state")=="running" else 1)' 2>/dev/null; then
      return 0
    fi
    sleep 0.05
  done
  return 1
}

hr "0. 服务指针：版本轴 ACTIVE=v1，底表布局轴 LAYOUT_ACTIVE=legacy"
curl -sS "$BASE_URL/health" | python3 -m json.tool
curl -sS "$BASE_URL/" | python3 -m json.tool

hr "1. 重排前 GET /alarms/by-idc/SH-B?version=v1（旧布局：BJ-A 是 4 行的整行组 0）"
curl -sS "$BASE_URL/alarms/by-idc/SH-B?version=v1" | summ_query

hr "2. 慢读切换：开启 0.8s/行组慢读，先在途发起 SH-B 查询，再 POST /admin/rearrange cap=$CAP"
curl -sS -X POST "$BASE_URL/admin/slow-read?enabled=true&seconds=0.8" >/dev/null
curl -sS "$BASE_URL/alarms/by-idc/SH-B?version=v1" -o "$TMP_DIR/inflight.json" &
QPID=$!
sleep 0.3
curl -sS -X POST "$BASE_URL/admin/rearrange" -H 'Content-Type: application/json' \
  -d "{\"max_rows_per_group\": $CAP}" -o "$TMP_DIR/rearrange.json"
wait "$QPID" || true
curl -sS -X POST "$BASE_URL/admin/slow-read?enabled=false" >/dev/null

echo "--- 重排响应：新旧行组数与新行组清单 ---"
python3 -m json.tool "$TMP_DIR/rearrange.json"
echo "--- 在途查询记账（受理于切换前：必须仍是 legacy 布局、旧行组 0 且 rows=4）---"
summ_query < "$TMP_DIR/inflight.json"

hr "3. 切换后的新请求 GET /alarms/by-idc/SH-B（新布局：AL-1003 只补读其所在的小行组）"
curl -sS "$BASE_URL/alarms/by-idc/SH-B" | summ_query

hr "4. 历史版本补读 GET /alarms/by-idc/SH-B?version=v1（事件仍是 v1；底表走新布局小行组）"
curl -sS "$BASE_URL/alarms/by-idc/SH-B?version=v1" | summ_query

hr "5. 已发布版本仍可作父版本：POST /versions/publish v2 parent=v1"
if [ -f "$PAYLOAD" ]; then
  existing="$(curl -sS "$BASE_URL/versions" | python3 -c 'import json,sys; print(",".join(v["version"] for v in json.load(sys.stdin)["versions"]))')"
  echo "  现有版本：$existing；请求体：$PAYLOAD"
  if printf '%s' "$existing" | grep -qE '(^|,)v2(,|$)'; then
    echo "  v2 已存在，跳过发布（如需重放请换新库或改用新版本号）"
  else
    curl -sS -w '\n  HTTP_STATUS=%{http_code}\n' -X POST "$BASE_URL/versions/publish" \
      -H 'Content-Type: application/json' --data @"$PAYLOAD" \
      | python3 -c '
import json,sys
raw=sys.stdin.read()
body, _, tail = raw.rpartition("\n  HTTP_STATUS=")
try:
    d=json.loads(body)
    print("  version=",d.get("version"),"parent=",d.get("parent_version"))
    print("  body_read=",[ (g["row_group"],g["idc"],g["rows"]) for g in d.get("body_read_row_groups",[])])
    print("  HTTP_STATUS="+tail.strip())
except Exception:
    print(raw)
'
  fi
else
  echo "  未找到样例请求体 $PAYLOAD，跳过（可从 /docs 手动粘贴 sample-publish-v2.json）"
fi

hr "6. 重排失败演练：注入当前布局行组 0 读取故障，再重排 cap=$((CAP+1))"
curl -sS -X POST "$BASE_URL/admin/faults/inject?row_groups=0" | python3 -m json.tool
set +e
curl -sS -w '\nHTTP_STATUS=%{http_code}\n' -X POST "$BASE_URL/admin/rearrange" \
  -H 'Content-Type: application/json' -d "{\"max_rows_per_group\": $((CAP+1))}" \
  -o "$TMP_DIR/fail.json"
cat "$TMP_DIR/fail.json" | python3 -m json.tool 2>/dev/null || cat "$TMP_DIR/fail.json"
set -e
echo "--- 重排状态（last.status 应为 failed）与活动布局（应保持切换前的代次）---"
curl -sS "$BASE_URL/admin/rearrange/status" | python3 -m json.tool
curl -sS "$BASE_URL/" | python3 -c 'import json,sys; d=json.load(sys.stdin); print("  active_layout =", d["active_layout"], " active_version =", d["active_version"])'
curl -sS -X DELETE "$BASE_URL/admin/faults" | python3 -m json.tool

hr "7. 重排期间发布策略 conflict：慢读下后台重排，发布带 rearrange_policy=conflict 应得 409"
curl -sS -X POST "$BASE_URL/admin/slow-read?enabled=true&seconds=0.15" >/dev/null
curl -sS -X POST "$BASE_URL/admin/rearrange" -H 'Content-Type: application/json' \
  -d "{\"max_rows_per_group\": 1}" -o "$TMP_DIR/race-rearrange.json" &
RACE_PID=$!
wait_running || echo "  （未捕获 running 窗口，继续尝试）"
curl -sS -w '\n  HTTP_STATUS=%{http_code}\n' -X POST "$BASE_URL/versions/publish" \
  -H 'Content-Type: application/json' \
  -d '{"version":"v-conflict","parent_version":"v1","corrections":[],"withdrawals":[{"kind":"withdrawal","alarm_id":"AL-2001","event_seq":9,"event_time":"2026-12-01T12:00:00+00:00"}],"rearrange_policy":"conflict"}' \
  | sed 's/^/  /'
wait "$RACE_PID" || true
curl -sS -X POST "$BASE_URL/admin/slow-read?enabled=false" >/dev/null
echo "  后台重排结果："
python3 -c 'import json; d=json.load(open("'"$TMP_DIR"'/race-rearrange.json")); print("   ", d["layout_id"], d["old_row_group_count"], "->", d["new_row_group_count"], "groups")' 2>/dev/null || true
echo "  版本列表（v-conflict 不应出现）："
curl -sS "$BASE_URL/versions" | python3 -c 'import json,sys; print("   ", [(v["version"],v["base_layout_id"],v["active"]) for v in json.load(sys.stdin)["versions"]])'

hr "演示完成。可继续在 $BASE_URL/docs 交互式试用全部接口。"
