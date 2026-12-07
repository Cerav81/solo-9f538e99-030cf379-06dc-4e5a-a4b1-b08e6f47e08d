# 机房告警查询 API（FastAPI + PyArrow + Parquet）

值班员按机房查看**尚未解除**的告警。底表是 Parquet，原始布局一个机房一个行组；
机房更正与撤警以增量 Parquet 另存为不可变版本；每个告警号以查询版本里**最后一次变更**
为准。

本次新增**Parquet 底表在线重排 API**：值班员填写“每组最多几行”，把按机房的大行组
重切成“每组只含同一机房、行数有上限”的小行组，原行数据逐行保留，返回新旧行组数。
重排以“布局代次 + 原子指针 + RCU 快照”方式切换：重排期间查询照常，切换不等慢查结束，
**已受理查询继续用原底表和索引，新请求用新布局**；历史版本仍可查、仍可作父版本；
跨机房移入只补读含相关告警的那个小行组并如实记账；重排失败沿用原布局，成功后重启
仍用新布局。

---

## 一、已实现的功能

### 1. 存储模型：两条互相独立的切换轴

- **版本轴（事件）**：`ACTIVE` 指针 + `versions/vN/`（`manifest.json`、
  `corrections.parquet`、`withdrawals.parquet`）。版本目录不可变、原子发布；
  决定查询采用哪一批更正/撤警事件。
- **底表布局轴（物理切分）**：
  - `base/alarms.parquet` 是**原始 `legacy` 布局代次**（一个机房一个行组，
    写表关闭字典编码，保证 `idc` 列 min/max 统计可裁剪），**永不重写**；
  - 每次成功重排生成 `base/layouts/<layout_id>/alarms.parquet` + `layout.json`，
    其中记录指纹、`max_rows_per_group`、来源代次、新旧行组数、每个行组的
    `{row_group, idc, rows}` 清单和 **`alarm_id -> 本行组号` 新索引**；
  - `base/LAYOUT_ACTIVE` 是单行文本指针（缺省即 `legacy`），用临时文件 +
    `os.replace` 原子切换。布局代次目录只增不改、不删除。
- 重排**只改变行组切分，不改变任何一行数据**（同 schema、同列值、同次序分组），
  所以所有布局代次覆盖同一批告警，版本事件语义与布局无关。
- 新版本 manifest 额外记录 `base_layout_id`（发布时锚定的布局，仅作血缘/审计）；
  旧 v1 manifest 没有该字段，按 `legacy` 解析，指纹仍与原始文件一致。

### 2. 底表重排 API（本次新增）

`POST /admin/rearrange`，值班员填写每组最多行数，两种传参方式等价：

```bash
curl -X POST http://localhost:8000/admin/rearrange \
  -H 'Content-Type: application/json' -d '{"max_rows_per_group": 2}'
# 或
curl -X POST 'http://localhost:8000/admin/rearrange?max_rows_per_group=2'
```

（兼容别名：`POST /admin/base/rearrange`、`POST /base/rearrange`；
状态查询 `GET /admin/rearrange/status`，别名 `/admin/base/rearrange/status`。）

执行流程：

1. 受理时抓取**当前活动布局快照**（代次 id、文件路径、页脚行组清单、索引）；
   同一时刻只允许一个重排（第二个返回 409）。
2. 按行组顺序、行内顺序经统一的 `ReadController` 读源布局全部正文
   （慢读开关、故障注入对重排同样生效），按 `idc` 归集；
3. 机房按名字排序，每个机房内部保持原行序切成 `<= max_rows_per_group` 的块，
   每个块写一个新行组——**每组只含同一机房**；同时构建新 `alarm_id -> 行组` 索引；
4. 校验总行数与源表一致、`alarm_id` 无重复歧义后，写
   `base/layouts/.tmp-<id>-<pid>/`，成功后 `rename` 为正式代次目录；
5. 原子写 `LAYOUT_ACTIVE` 指针并 `os.replace` 切换。

响应 `RearrangeResponse` 包含：`layout_id`、`source_layout_id`、
`max_rows_per_group`、`total_rows`、`old_row_group_count`、
`new_row_group_count`（以及无后缀别名 `old_row_groups`/`new_row_groups`）、
`switched`、`active_layout_id`、`duration_seconds` 和每个新行组的
`row_group/idc/rows` 清单。

失败语义：读正文故障、行数不一致、写盘/指针切换异常等都会清理临时目录，
**活动指针保持原样**，原布局继续服务；读取类错误映射 500（注入故障原文透传），
并发重排/策略冲突映射 409，`max_rows_per_group` 非法由 Pydantic/查询校验返回 422。
成功时代次与指针都在 `STORE_ROOT` 下（Docker 中是命名卷 `alert-store`），
**进程/容器重启后仍加载新布局**。

### 3. 查询语义（`GET /alarms/by-idc/{idc}`，已增强）

- 每个告警号以受理版本内 `event_seq` 最大的一次变更为准；撤警任何机房都不返回；
  移出目标机房后底表旧行不返回。
- **受理时同时固定两件事**：版本 manifest 的事件视图 + 当前活动底表布局快照
  （文件路径与该布局的 `alarm_index`）。重排切换指针后，在途请求仍读旧代次文件、
  用旧索引（旧 `ParquetFile` 句柄与快照对象随请求存活）；切换后的新请求用新布局。
- 行组统计值（只读页脚）先做机房裁剪，被排除的行组不读正文。
- **跨机房移入的精准补读**：对每个“最后一次更正为移入目标机房”的告警，
  用**本次布局的索引**找到它所在的行组；若该行组被统计值裁掉，只把这一个行组
  加入补读集合（多个告警命中同一组只读一次）。重排后该行组最多 `max_rows_per_group`
  行——一条告警的跨机房更正不再拖进整个源机房的大行组。
- 响应 `read_report` 在原有 `body_read_row_groups / stats_pruned_row_groups /
  stats_matched_row_groups / extra_read_row_groups`（每个引用带真实 `idc/rows`）
  基础上新增：
  - `base_layout_id`：本次查询实际使用的布局代次（响应顶层也有同名字段）；
  - `extra_read_triggers`：每条补读对应的
    `{alarm_id, target_idc, source_row_group}`，照实报告“为哪条告警、补读哪个组”。
- 任一正文读取失败 → 整次查询 500，不返回部分结果。
- `version` 参数可指定历史版本；缺省用活动版本。**版本事件在受理时固定**；
  布局则取受理时刻的活动布局（重排是同一批行的物理重排，历史版本的更正语义在新
  布局上照样成立，补读因此也能享受到小行组）。

### 4. 发布（`POST /versions/publish`，已增强）

- 仍基于父版本叠加本批次更正/撤警，落盘自包含新版本目录；校验父版本存在（404）、
  版本号不重复（409）、增量告警存在于底表（400）、同告警序号严格递增（400）。
- **底表布局不再要求与父版本指纹相同**：重排后任何已发布版本（含锚定 `legacy`
  的 v1）都能继续作父版本。发布校验读取**受理时刻的活动布局**，用该布局索引定位
  增量告警相关行组并记账；新 manifest 记录当时的 `base_layout_id` 与指纹。
- **重排期间的三种协调策略**（请求体 `rearrange_policy`，别名 `policy`，
  也可用查询参数 `?rearrange_policy=`）：
  - `continue`（默认）：不等待，按受理时活动布局照常发布；
  - `wait`：在条件变量上等待本次重排切换结束（`rearrange_wait_timeout_seconds`，
    默认 30s），随后基于新布局发布；
  - `conflict`：重排在途时立即返回 409，发布不落地。
- 版本发布锁与重排协调锁相互独立；查询路径不加任何重排锁，**重排/切换都不会等待
  慢查**。无论哪种策略，已成功 `rename` + 切 `ACTIVE` 的版本与更正都持久保留，
  不受后续重排失败影响。

### 5. 慢读开关与故障注入（沿用，并覆盖重排）

- `GET/POST /admin/slow-read`：运行期开关，每个行组正文读取前睡眠 N 秒；
  重排读源表全部行组时同样生效，便于制造“慢查期间切换”的时间窗。
- `POST /admin/faults/inject?row_groups=...`、`DELETE /admin/faults`：
  注入/清除指定行组正文读取失败；对查询、发布、重排三类正文读取都生效。

## 二、目录结构

```
app/
  config.py        # 环境变量配置（STORE_ROOT / SLOW_READ_*）
  models.py        # Pydantic 模型（含 RearrangeRequest/Response/Status、策略字段、trigger）
  storage.py       # Parquet 读写、行组裁剪、布局代次 RCU、版本库、读取控制器、重排协调
  main.py          # FastAPI 路由与异常映射（/admin/rearrange 等）
scripts/
  generate_sample.py   # 生成底表 + v1，并写出 v2 发布请求样例
  demo_rearrange.sh   # 重排专题端到端演示（curl + 标准库 python 汇总，可在容器内运行）
tests/             # 36 个 pytest 用例（原 18 + test_rearrange.py 18）
Dockerfile, docker-compose.yml, requirements.txt, pytest.ini
data/store/        # 仓库自带的一份样例库（gitignore；Docker 中使用命名卷，不依赖此目录）
```

## 三、启动方式

### Docker Compose（推荐演示路径）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000/docs
```

容器启动时自动生成样例数据（命名卷 `alert-store` 中已存在则跳过），再启动 uvicorn；
重排产生的 `base/LAYOUT_ACTIVE` 与 `base/layouts/` 都在卷内，容器重启不丢。

在宿主机跑专题脚本（或 `docker compose exec alert-api bash scripts/demo_rearrange.sh`，
容器内会自动使用 `/data/store/sample-publish-v2.json`）：

```bash
bash scripts/demo_rearrange.sh                      # 默认 BASE_URL=http://localhost:8000 CAP=2
BASE_URL=http://127.0.0.1:8000 CAP=3 bash scripts/demo_rearrange.sh
```

### 本地直接运行（本次实测路径）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python scripts/generate_sample.py --root ./data/store --force
STORE_ROOT=./data/store uvicorn app.main:app --host 127.0.0.1 --port 8000
# 打开 http://127.0.0.1:8000/docs
```

## 四、/docs 演示脚本

### A. 两版样例（未重排的原始 3 行组布局）

样例底表 11 条告警、3 个机房行组（字典序：BJ-A=行组0 4 行，GZ-C=行组1 3 行，
SH-B=行组2 4 行）：

| 版本 | 变更 |
|---|---|
| v1（自动激活） | AL-1003 更正 BJ-A→SH-B；AL-3001 撤警 |
| v2（手动发布，请求体 `data/store/sample-publish-v2.json`） | AL-2002 SH-B→GZ-C；AL-1004 两次更正 BJ-A→SH-B→GZ-C（最后一次为准）；AL-1001 撤警 |

1. `GET /alarms/by-idc/GZ-C`：只读行组 1，行组 0/2 被统计值裁剪；
2. `GET /alarms/by-idc/SH-B`：命中行组 2，补读行组 0（移入的 AL-1003，整组 4 行）；
3. `POST /admin/slow-read?enabled=true&seconds=1.2`；
4. 慢读期间 `POST /versions/publish`（样例 JSON）发布 v2；
5. 在途查询仍返回 v1，发布后的新请求走 v2；
6. `GET /alarms/by-idc/BJ-A?version=v1` 显式查历史版本，结果固定。

### B. 底表重排专题（本次新增；`scripts/demo_rearrange.sh` 全自动串演）

以 `max_rows_per_group=2` 为例（下列记账为本次沙箱实跑输出，见第五节）：

1. **重排前** `GET /alarms/by-idc/SH-B?version=v1`：
   `base_layout_id=legacy`，`body_read=[(0,BJ-A,4),(2,SH-B,4)]`，
   `extra_read=[(0,BJ-A,4)]`——一条 AL-1003 的更正补读了整个 4 行 BJ-A 大行组。
2. 打开 0.8s 慢读，后台发起同一查询，随即
   `POST /admin/rearrange {"max_rows_per_group":2}`：
   返回 **旧 3 行组 → 新 6 行组**，新组清单
   `BJ-A[2,2] / GZ-C[2,1] / SH-B[2,2]`。
3. **在途查询**的响应仍为 `base_layout_id=legacy`、`extra_read=[(0,BJ-A,4)]`：
   切换没有等待慢查，受理在前的请求沿用原底表与索引。
4. **切换后新请求** `GET /alarms/by-idc/SH-B`：
   `base_layout_id=<新代次>`，`body_read=[(1,BJ-A,2),(4,SH-B,2),(5,SH-B,2)]`，
   `extra_read=[(1,BJ-A,2)]`，
   `extra_read_triggers=[{AL-1003, SH-B, source_row_group:1}]`——
   只为 AL-1003 补读含它的 2 行小块。
5. `GET /alarms/by-idc/SH-B?version=v1`：历史版本事件不变（仍 5 条），
   补读同样落在新布局的行组 1（2 行）——**历史版补读**正确且如实记账。
6. 重排后 `POST /versions/publish` 用样例体以 `parent_version=v1` 发布 v2：
   201，发布记账 `body_read=[(0,BJ-A,2),(1,BJ-A,2),(4,SH-B,2)]`
   （样例增量涉及的 AL-1001/AL-1004/AL-2002 所在新小块），
   版本摘要里 `base_layout_id` 为新代次。
7. **重排失败**：`POST /admin/faults/inject?row_groups=0` 后再重排 →
   HTTP 500 `注入的读取失败：底表行组 0 正文不可读`；
   `GET /admin/rearrange/status` 中 `last.status=failed`；
   `GET /` 的 `active_layout` 仍是切换前代次；无 `.tmp-*` 残留；
   `DELETE /admin/faults` 后重排成功。
8. **重排期间发布报冲突**：慢读下后台重排（cap=1，6 组→11 组），
   同时 `POST /versions/publish` 带 `"rearrange_policy":"conflict"` → 409，
   `v-conflict` 不落地；不带策略的 `continue` 与带 `wait` 的发布由 pytest 覆盖。
9. **重启**：用同一 `STORE_ROOT` 重启 uvicorn，`/health` 立即报告
   `active_layout` 为磁盘上的最新代次（实测 cap=1 的 11 组代次），查询正常。

## 五、实测结果（2026-12-07，本沙箱）

环境：Debian 12 / Python 3.11.2；在隔离 venv 中按 `requirements.txt` 安装
（fastapi 0.165.2、uvicorn 0.55.0、pyarrow 26.0.1、pydantic 2.14.4、
pytest 9.2.0、httpx 0.29.0）。本沙箱**没有 docker/podman 可执行文件或 daemon**
（见第六节），故除 pytest 外，另用真实 uvicorn + curl/脚本做了 HTTP 端到端实测。

### 自动化测试

- **`pytest`：36/36 通过，0 失败/0 错误/0 跳过**（JUnit XML 核对）。
  其中原有用例 18 个（`test_query.py` 8、`test_publish.py` 8、
  `test_concurrency.py` 2）全部保持通过；新增 `tests/test_rearrange.py` 18 个：
  - 新旧行组数/每组同机房/上限切块/组清单与响应别名；
  - **重排逐行数据与原表按 alarm_id 排序完全相等**、schema 不变；
  - cap 大于机房行数时组数不变但代次切换；非法 cap 422、查询参数传参、别名路径；
  - 切换后新查询的新坐标记账与精准补读（trigger 断言）；
  - 重排后 GZ-C/BJ-A 语义不变；**历史 v1 在新布局上的补读**；
  - 重排后 v1 作父版本发布 v2 且记账坐标正确；
  - **受理在前的 `VersionView` 在切换后仍读 legacy 旧组（4 行）**；
  - **慢读进行中重排切换**的 HTTP 并发用例（在途响应固定 legacy/旧 rg0/4 行）；
  - **重排失败 500 + 指针不变 + 无临时目录 + 清障后成功**；
  - 并发重排第二个 409；发布策略 conflict（409 不落地）/wait（等切换后锚定新
    布局且更正保留）/continue（默认/别名，撤警在新布局下生效）；
  - 用全新 `VersionStore(root)` 模拟进程重启，指针/布局索引/查询均持久。
- 稳定性：全量套件在改动过程中以 JUnit 方式连跑 3 次（35 用例时）均 0 失败；
  时序/并发相关文件单独重复运行 5 次退出码均为 0；最终 36 用例全绿。

### 真实 uvicorn 端到端（非 TestClient）

- 用 `scripts/generate_sample.py` 建全新库，`uvicorn app.main:app` 起在
  127.0.0.1:8013；`/docs`、`/openapi.json` 均 200，OpenAPI 可见
  `/admin/rearrange`、`/admin/rearrange/status` 与
  `RearrangeRequest/Response/StatusResponse` 等 schema。
- 交付脚本 `scripts/demo_rearrange.sh` 两次整跑退出码均为 0
  （8011 与 8013 两个全新库）。关键实测记账（cap=2 干净库）：
  - 重排前 SH-B/v1：`extra_read=[(0,'BJ-A',4)]`；
  - 重排：`3 -> 6` 组，行组行数 `[2,2,2,1,2,2]`，
    代次 `gen-20261207T164317-2422-4accbded`（慢读 0.8s/组下构建耗时约 2.4s）；
  - 慢读窗口内在途查询响应 `base_layout_id=legacy`、补读旧 `rg0 rows=4`；
    切换后新请求为新代次、补读 `rg1 rows=2` 且 trigger 指向 AL-1003；
  - 显式 `?version=v1` 历史补读同样走新小行组；
  - 重排后以 v1 为父发布样例 v2：201，`body_read=[0,1,4]`（新坐标）；
  - 注入 rg0 故障后重排：HTTP 500 且 detail 为注入原文，状态 `failed`，
    `active_layout` 仍为 `gen-...4accbded`；清障后流程恢复；
  - `rearrange_policy=conflict` 发布：HTTP 409 且 `v-conflict` 不在版本列表；
    同段后台 cap=1 重排把 6 组切成 11 个单行组并成功切换。
- **极端切分的收益量化**：cap=1 的 11 组布局下，活动 v2 查 GZ-C 返回 4 条
  （AL-1004/AL-2002/AL-3002/AL-3003），正文只读 5 个单行组
  `[3,4,5,6,8]`；两条跨机房移入触发分别补读 `rg3`（AL-1004，1 行）与
  `rg8`（AL-2002，1 行）——对照重排前同类补读要读 4 行的整个 BJ-A/SH-B 组。
- **重启持久化实测**：对第一个演示库（已切到 cap=1 的 11 组代次
  `gen-20261207T163953-2254-ca0b3cc9` 且活动版本 v2）杀掉 uvicorn 进程后，
  用同一 `STORE_ROOT` 在新端口重启；`/health` 直接报告
  `active_version=v2、active_layout=gen-...ca0b3cc9`，
  `GET /alarms/by-idc/SH-B?version=v1` 正常并使用该持久化布局
  （AL-1003 位于 BJ-A 单行组 rg2，补读 `[(2,'BJ-A',1)]`）。

### 原有能力回归

- 18 个原有用例在重构存储/查询路径后全部通过；README 此前记录的语义保持：
  v1 查 SH-B 5 条含 AL-1003（`base_idc=BJ-A`）；AL-3001 撤警各处不出现；
  v2 链式更正 AL-1004 最后一次落 GZ-C；不存在机房零正文读取；
  注入故障整次 500、版本不落地；重复版本 409/未知父 404/未知告警 400/序号倒退 400；
  慢读期间换版在途请求固定 v1；并发同版本发布一个 201 一个 409。

## 六、待补事项 / 已知限制

1. **本沙箱没有 Docker daemon 也没有 docker/podman 命令**，`docker compose up
   --build` 未在本机实跑；已做 `docker-compose.yml` YAML 解析与结构核对
   （服务 `alert-api`、端口 8000、命名卷 `alert-store:/data/store`、healthcheck）
   和 Dockerfile 静态审查（仅 COPY `app/`、`scripts/`，新脚本随镜像可用，
   依赖与 `requirements.txt` 一致）。容器路径的功能已由“同一份代码 + 真实
   uvicorn + 同一套 STORE_ROOT 布局文件”的本地实测与 36 个 pytest 覆盖；
   在有 Docker 的环境执行 `docker compose up --build` 与
   `bash scripts/demo_rearrange.sh` 即可完成最终容器验收。
2. 重排目前只提供“向前切换到新代次”，**未提供一键回退/切回旧代次的管理接口**
   （指针机制已支持，后续可加 `POST /admin/rearrange/activate/<layout_id>`
   与代次列表/删除）；失败回退已由“指针从不切换”保证。
3. 每个布局代次都是底表的一份完整 Parquet 副本（仅切分不同），代次增多会线性
   占盘；当前为可追溯/RCU 简单可靠优先，后续可对未被任何在途快照引用的旧代次
   做 GC，或用硬链接/增量文件去重。
4. 进程在重排写临时目录期间被 `kill -9` 可能留下 `.tmp-*` 目录（不影响下次
   重排，因为代次 id 含时间戳/pid/随机串）；尚缺启动时临时目录清扫。
5. `policy=wait` 是进程内条件变量等待，超时默认 30s；没有持久化重排任务队列，
   多副本部署时协调状态不跨进程（当前 Compose 为单服务单卷，符合演示定位）。
6. 故障注入、慢读、重排等管理接口仍无鉴权，仅适合内网演示；上线前需加访问控制。
7. 版本 manifest 里的 `alarm_index` 现在主要用于发布血缘与 legacy 坐标；查询在
   重排后以活动布局自带索引为准。时间戳统一毫秒精度；真实数据源接入仍需补去重与
   迟到事件策略（沿用原已知限制）。
