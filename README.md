# 生产值班 · 故障响应协调器

多产品生产值班的本地响应协调服务。Python + FastAPI + SQLite，**不联网探测、
不发送任何外部消息**。所有状态都写入本地 SQLite，接口通过 OpenAPI 暴露。

## 快速开始

```bash
python3 -m pip install -r requirements.txt
python3 main.py                       # 或 uvicorn app.main:app --reload
```

- 默认监听 `127.0.0.1:8000`，数据库 `data/coordinator.db`（可用
  `COORDINATOR_DB` / `COORDINATOR_HOST` / `COORDINATOR_PORT` 覆盖）。
- 交互式文档：`/docs`；契约文件：`docs/openapi.json`
  （`python3 scripts/export_openapi.py` 重新导出）。
- 测试：`python3 -m pip install -r requirements-dev.txt && python3 -m pytest`

## 领域模型

| 概念 | 说明 |
| --- | --- |
| 产品 | 故障、告警、队列都按 `product_id` 隔离。 |
| 告警配置 | 一条告警 = 责任团队 + 影响区域。多条告警可覆盖同一区域。 |
| 信号 | 每条告警一个监听器，上报 `seq`（单调递增）与 `on/off`。 |
| 故障 incident | 产品自第一次出现活动信号起开一次；同一时刻最多一个进行中。 |
| 区域轮次 round | 一次故障内每个受影响区域按轮次推进，用于处理“结案后又复发”。 |
| 领用 claim | 同一轮只能有一个受理中的团队；责任变化可撤销。 |
| 排查事实 finding | 登记在轮次上，领用被撤销后仍保留。 |
| 冗余组 group | 一组互为备用的区域 + 至少保留的可用区域数；同一区域可属于多组。 |
| 割接单 ticket | 产品内唯一单号，需要同时停用的区域与 UTC 左闭右开窗口。 |
| 实际占用 occupancy | 开工后逐区占用；只有现场显式归还才释放。 |
| 依赖边 dependency | 跨产品的有向边“A 依赖 B”：B 的活动故障可能沿依赖（含传递）影响 A。 |
| 影响时段 impact | 某产品被某根故障影响的 `[started_at, ended_at)` 区间，标明根故障 `product_id` 与故障 ID。 |

### 状态机（每个区域轮次）

```
          活动信号覆盖
   (新) ───────────────► active ──覆盖清零且无人受理────────► auto_ended
                          │  ▲                                  （补记：仅从未受理）
                          │  └────── 再次覆盖（同一轮） ──┐
                 覆盖清零 ▼                              │
                     awaiting_confirmation ──────────────┘
                          │ 最后受理者确认（无活动覆盖）
                          ▼
                      confirmed  ── 故障内再次覆盖 ──► 新一轮 active
                                 ── 故障结束后再次覆盖 ──► 新故障 + 新一轮
```

## 规则对照

1. **序号单调**：`seq` 严格递增才生效。旧 `seq` 返回
   `applied=false / stale_seq_ignored`，绝不覆盖新值；同 `seq` 视为重复投递
   （`duplicate_seq_ignored`）。
2. **开一次故障**：同一产品同一时刻唯一进行中故障（SQLite 部分唯一索引兜底）。
   故障从第一个活动信号开始，直到“所有信号关闭”且“所有**已受理**区域完成
   交接结案”。
3. **覆盖即禁止结案**：区域仍被任何活动信号覆盖时，确认返回 `409
   area_still_covered`。
4. **清零后确认**：覆盖清零且该轮有人受理过 → `awaiting_confirmation`，
   由最后受理者确认；从未有人受理 → `auto_ended`（自动结束，无需确认）。
5. **按团队派单**：队列按**当前活动信号**的责任团队划分区域；多信号多团队时
   `eligible_teams` 为并集，任一当前有权团队可领；同一轮只能一队领
   （`409 round_already_claimed`）。
6. **责任变化交接**：原团队失去资格时，其领用被标记 `revoked`（`reason=
   assignment_changed`），**领用记录与排查事实全部保留**；当前有权团队可接手。
   接手时旧排查已在区域详情里，不要求重复登记。
7. **清零后未确认又复发**：同一轮继续（`round_resumed`），原受理仍在；此时不能
   再被别的团队领用。
8. **已确认又复发**：若故障尚未结束（其他区域仍覆盖）→ 同故障内开新一轮；若
   故障已结束 → 开新故障、新轮次。**旧回执不能关闭新一轮**：传入旧 `receipt`
   返回 `409 stale_receipt`，传入旧 `round_no` 返回 `409 stale_round`。
9. **一致先后**：每个写操作在 `BEGIN IMMEDIATE` 事务内完成，信号/领用/确认/
   配置变更按提交顺序取得一致先后；每次变更写入 `event` 流水，`event_id` 即
   产品内操作顺序。`GET /events` 可核对。

### 计划割接

割接只协调值班人员与日历，**不执行任何割接命令、不发送外部消息**。窗口一律为
UTC 左闭右开 `[window_start, window_end)`；交错比较按毫秒精度，时间写为
ISO-8601（无时区按 UTC 处理）。

1. **冗余组**：每组给定成员区域与 `min_available`。同一区域可属于多组。组的
   成员/下限变更若会破坏“已接受预约的剩余窗口”或“当前实际占用（未归还区域）”的
   下限，返回 `409 group_change_breaks_availability`，整笔变更不落地；删除尚未
   归还区域会返回 `409 group_change_breaks_actual_occupancy`。
2. **预约**：单号在产品内唯一；整单接受或拒绝。窗口内任一时刻同一区域不能被两单
   同时预留（左闭右开，恰好相接不算冲突）；各组在窗口内**每一时刻**扣除所有预留
   区域后都必须达到下限。拒绝时 `error.detail` 同时给出 `conflict_areas`（冲突
   区域）与 `violating_groups`（不达标冗余组）。预约期间的活动告警不阻塞预约，
   也**不会**被外推到未来；已到期窗口（`end <= now`）返回 `400 window_in_past`。
3. **改期 / 撤销**：仅限未开工单。改期重新完整校验，失败时原预约（窗口/版本）
   保持不变；成功则 `version+1`。已开工单即使已提前归还全部区域，也不可改期、
   不可撤销，日历仍保留原窗口。
4. **开工放行**：现场凭**当前预约版本** `POST …/start`。此刻再核对：请求版本与
   当前版本一致；当前时间落在窗口内；目标区域无活动告警（仅“活动信号”算数，
   已恢复待确认的轮次不算）、未被其他已开工单实际占用；对包含任一目标区域的
   冗余组，以“当前活动告警区域 ∪ 所有实际尚未归还区域 ∪ 本次目标区域”扣减后
   仍达下限。全部通过才发 `credential` 并占用整单区域；任一失败整单不动。
   重送已成功的开工请求（同版本）只返回原结果，不重置任何归还状态；其他版本
   返回 `409 stale_ticket_version`。
5. **逐区归还**：`POST …/areas/{area_id}/return`，必须携带该单 `credential`。
   目标区当下无活动告警才可归还；归还只释放该区，其他区仍占用。清除告警、
   到达原定结束时间、服务重启都不会代替归还。重复归还幂等（`replayed=true`，
   不产生新变更），旧凭据不能释放后一单的占用。日历窗口不因提前归还而缩短。
6. **告警照常受理**：割接占用/预约都不影响告警写入与故障响应；`GET /cutovers/
   status` 与 `/check` 之外的视图互不阻塞。`GET /cutovers/status` 会列出当前
   `below_minimum` 的冗余组及其 `shortfall`。
7. **并发**：预约、规则变更、开工、归还与告警写入都在同库 `BEGIN IMMEDIATE`
   下串行提交，按提交顺序得到一致结果；可据 `event` 流水核对先后。

### 服务依赖与故障影响

值班台可以为产品间登记依赖，并据此说明活动故障正沿依赖关系影响哪些其他
产品、影响何时开始与结束。依赖与影响都只是本地记录，**不探测外部服务、
不发送通知**。

1. **依赖边**：`{"dependent": "A", "dependency": "B"}` 表示“A 依赖 B”，
   即 B 的活动故障可能影响 A；沿依赖链传递（A 依赖 B、B 依赖 C 时，C 的
   故障影响 B 与 A）。依赖只能连接**已存在的产品**（有任一告警配置或故障
   记录），否则返回 `404 unknown_product`。
2. **整批原子变更**：`POST /api/v1/dependencies` 一次提交若干 `add` /
   `remove`，校验（产品存在、无环）全部通过才落库，**要么全部生效、要么
   全部不生效**。结果边集合 =（当前边 − remove）∪ add，同一批内先删后加；
   重复添加、删除不存在的边是幂等空操作。任何会使拓扑成环（含自环）的
   批次整体拒绝，返回 `409 dependency_cycle` 并在 `detail.cycle` 给出构成
   环的产品序列。
3. **影响时段**：根产品故障一开立，当前拓扑下每个（传递）依赖它的产品
   立即记一条影响时段（`start_reason=incident_opened`）；依赖变更立即重新
   评估**所有**活动故障的直接及传递影响——路径消失的时段关闭、路径出现的
   时段开启（`topology_changed`）；根故障结束时，以它为根的全部开放时段
   关闭（`end_reason=incident_ended`）。
4. **多故障并存**：同一产品可同时受多个故障影响，每根故障一条时段，互不
   清除——结束其中一个故障或移除其中一条依赖，只关闭对应的时段；只要还
   有另一条路径通向仍活动的根故障，影响就继续。
5. **历史保留**：已结束的时段是历史事实，后续拓扑变化与故障变化都不会
   改写或删除它们；同一对产品再次受影响时开启新时段（新 `impact_id`），
   与历史时段并存。重估只关闭/开启时段，发生在触发它的同一事务内。
6. **一致先后**：依赖变更与影响重估和信号、领用、结案、割接共用同库
   `BEGIN IMMEDIATE` 写锁，按提交顺序取得一致先后；`dependency_updated`、
   `impact_started`、`impact_ended` 都写入相关产品的 `event` 流水。
   `GET /check` 会顺带核对影响时段不变量（开放时段的根故障仍在进行、
   依赖路径仍存在、开放故障的依赖者都有开放时段）。

## API 摘要

所有路径前缀 `/api/v1/products/{product_id}`。

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| PUT | `/alerts/{alert_id}` | 配置/更新告警的责任团队与影响区域 |
| DELETE | `/alerts/{alert_id}` | 删除告警配置及其信号 |
| GET | `/alerts` | 告警配置 + 当前信号状态 |
| POST | `/alerts/{alert_id}/signals` | 上报 `{seq, state}`；返回是否被采纳 |
| GET | `/incident` | 故障视图：是否结束、区域、待确认、队列 |
| GET | `/queue` | 值班队列、待确认、需接手 |
| GET | `/teams` | 各区域责任/可领团队、按团队派单 |
| POST | `/areas/{area_id}/claim` | `{team_id}` 领用区域 |
| POST | `/areas/{area_id}/findings` | 登记排查事实（交接后保留） |
| POST | `/areas/{area_id}/confirm` | `{team_id, receipt?, round_no?}` 最后受理者结案 |
| GET | `/areas/{area_id}` | 区域交接状态、历史轮次、事实、领用记录 |
| GET | `/events` | 操作流水（一致先后） |
| GET | `/check` | 只读核心不变量检查 |
| PUT | `/redundancy-groups/{group_id}` | 新增/修改冗余组 `{min_available, areas?, name?}` |
| DELETE | `/redundancy-groups/{group_id}` | 删除冗余组 |
| GET | `/redundancy-groups` | 冗余组、当前可用数与是否低于下限 |
| POST | `/cutovers` | 预约 `{ticket_no, areas, window_start, window_end, title?, created_by?}` |
| GET | `/cutovers?status=` | 预约单列表 |
| GET | `/cutovers/calendar?start=&end=` | 日历（已开工提前归还仍占原窗口） |
| GET | `/cutovers/status` | 割接总览 + 低于下限的冗余组 + 未归还占用 |
| GET | `/cutovers/{ticket_no}` | 预约版本、开工状态、逐区归还状态、割接事件 |
| POST | `/cutovers/{ticket_no}/reschedule` | 改期 `{window_start, window_end}`（仅未开工） |
| POST | `/cutovers/{ticket_no}/cancel` | 撤销 `{reason?}`（仅未开工） |
| POST | `/cutovers/{ticket_no}/start` | 开工 `{version, operator?, areas?}`，返回 `credential` |
| POST | `/cutovers/{ticket_no}/areas/{area_id}/return` | 归还 `{credential, operator?}` |
| GET | `/impacts?status=` | 本产品作为受影响方的影响时段（根故障产品 + 故障 ID） |
| GET | `/impacts/caused?status=` | 本产品故障沿依赖影响了哪些其他产品 |

跨产品接口（前缀 `/api/v1`，不带 `product_id`）：

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| GET | `/dependencies?product_id=` | 依赖边列表（可按相关产品过滤） |
| POST | `/dependencies` | 整批应用 `{add: [...], remove: [...]}`；拒绝成环，全部生效或全部不生效 |
| GET | `/impacts?status=&product_id=&root_product_id=&incident_id=` | 全局影响时段查询 |

`status` 过滤取值：`active`（仍在影响中）、`ended`（已结束）、`all`（默认，全部）。

错误体统一为 `{"error": {"code": "...", "message": "...", "detail": {...}?}}`。
`detail` 仅在需要区分冲突区域/不达标冗余组等结构化冲突时出现。

故障响应常见错误码：`team_not_eligible`(403)、`last_accepter_only`(403)、
`round_already_claimed`、`area_still_covered`、`area_recovered_awaiting_confirmation`、
`stale_receipt`、`stale_round`、`incident_not_open`（均 409）。

割接常见错误码：

| 错误码 | 状态 | 含义 |
| --- | --- | --- |
| `invalid_time` / `invalid_window` / `window_in_past` / `areas_mismatch` | 400 | 输入窗口非法、已到期、开工区域与预约不符 |
| `ticket_no_exists` | 409 | 产品内单号重复 |
| `reservation_conflict` | 409 | 窗口内同区已被其他预约预留（`detail.conflict_areas`） |
| `redundancy_below_minimum` | 409 | 扣减后冗余组低于下限（`detail.violating_groups`） |
| `reservation_rejected` | 409 | 同时存在冲突区域与不达标冗余组 |
| `ticket_started` / `ticket_cancelled` | 409 | 已开工/已撤销单不可改期、撤销或开工 |
| `stale_ticket_version` | 409 | 开工版本不是当前/开工时的预约版本 |
| `outside_window` | 409 | 当前不在预约窗口内 |
| `target_area_alert_active` | 409 | 目标区域当前有活动告警 |
| `area_occupied_by_cutover` | 409 | 目标区域已被其他已开工单实际占用 |
| `area_alert_active` | 409 | 归还时目标区域仍有活动告警 |
| `invalid_credential` | 403 | 归还凭据无效或不属于该单 |
| `ticket_not_started` | 409 | 未开工单没有可归还区域 |
| `group_change_breaks_availability` | 409 | 冗余组变更破坏已接受预约或当前实际占用 |
| `group_change_breaks_actual_occupancy` | 409 | 变更试图移除尚未归还的区域 |

依赖与影响常见错误码：

| 错误码 | 状态 | 含义 |
| --- | --- | --- |
| `unknown_product` | 404 | 新增依赖边引用了不存在的产品（无告警配置也无故障记录），`detail.unknown_products` 列出 |
| `dependency_cycle` | 409 | 批量变更会使依赖拓扑成环（含自环），整批拒绝，`detail.cycle` 给出环路径 |

## 典型流程

```bash
B=http://127.0.0.1:8000/api/v1/products/prod-a
# 1. 配置告警
curl -s -X PUT $B/alerts/db-pool -H 'content-type: application/json' \
  -d '{"team_id":"dba","area_id":"payments","area_name":"支付区"}'

# 2. 监控器开信号
curl -s -X POST $B/alerts/db-pool/signals -H 'content-type: application/json' \
  -d '{"seq":1,"state":"on"}'

# 3. 值班团队领用 + 登记排查
curl -s -X POST $B/areas/payments/claim -H 'content-type: application/json' \
  -d '{"team_id":"dba","operator":"oncall-1"}'
curl -s -X POST $B/areas/payments/findings -H 'content-type: application/json' \
  -d '{"text":"连接池耗尽，已扩容并观察"}'

# 4. 信号关闭 -> 待确认 -> 最后受理者结案
curl -s -X POST $B/alerts/db-pool/signals -H 'content-type: application/json' \
  -d '{"seq":2,"state":"off"}'
curl -s -X POST $B/areas/payments/confirm -H 'content-type: application/json' \
  -d '{"team_id":"dba"}'

# 5. 查询
curl -s $B/incident; curl -s $B/queue; curl -s $B/teams
```

### 割接流程

```bash
B=http://127.0.0.1:8000/api/v1/products/prod-a
S=$(date -u -d '+10 minutes' +%Y-%m-%dT%H:%M:%SZ)
E=$(date -u -d '+70 minutes' +%Y-%m-%dT%H:%M:%SZ)

# 1. 冗余组：app-1/app-2/app-3 至少保留 1 个可用
curl -s -X PUT $B/redundancy-groups/app-tier -H 'content-type: application/json' \
  -d '{"min_available":1,"areas":["app-1","app-2","app-3"]}'

# 2. 预约（整单接受或拒绝）
curl -s -X POST $B/cutovers -H 'content-type: application/json' \
  -d "{\"ticket_no\":\"CT-2026-001\",\"areas\":[\"app-1\",\"app-2\"],\
\"window_start\":\"$S\",\"window_end\":\"$E\",\"created_by\":\"sre\"}"

# 3. 改期（仅未开工）；失败会保留原窗口/版本
curl -s -X POST $B/cutovers/CT-2026-001/reschedule -H 'content-type: application/json' \
  -d "{\"window_start\":\"$S\",\"window_end\":\"$E\"}"

# 4. 现场凭当前 version 开工（在窗口内执行）
curl -s -X POST $B/cutovers/CT-2026-001/start -H 'content-type: application/json' \
  -d '{"version":2,"operator":"field-1"}'
# 返回 {"credential":"CT-…","areas":[…],"replayed":false,…}

# 5. 逐区归还（目标区无活动告警才成功）
curl -s -X POST $B/cutovers/CT-2026-001/areas/app-1/return \
  -H 'content-type: application/json' \
  -d '{"credential":"CT-…","operator":"field-1"}'

# 6. 查询
curl -s $B/cutovers/status; curl -s $B/cutovers/CT-2026-001
curl -s "$B/cutovers/calendar?start=$S&end=$E"
```

### 依赖与影响查询流程

```bash
V=http://127.0.0.1:8000/api/v1
# 0. 依赖只能连接已存在的产品（先各自配置过告警）
curl -s -X PUT $V/products/web/alerts/http-5xx -H 'content-type: application/json' \
  -d '{"team_id":"sre","area_id":"ingress"}'
curl -s -X PUT $V/products/db/alerts/db-pool -H 'content-type: application/json' \
  -d '{"team_id":"dba","area_id":"payments"}'

# 1. 整批维护依赖：web 依赖 db（全部生效或全部不生效；成环整批拒绝）
curl -s -X POST $V/dependencies -H 'content-type: application/json' \
  -d '{"add":[{"dependent":"web","dependency":"db"}],"remove":[]}'

# 2. db 出现活动故障 -> web 立即出现影响时段
curl -s -X POST $V/products/db/alerts/db-pool/signals \
  -H 'content-type: application/json' -d '{"seq":1,"state":"on"}'

# 3. 查询：web 正被哪些故障影响；db 的故障正影响哪些产品
curl -s "$V/products/web/impacts?status=active"
curl -s "$V/products/db/impacts/caused?status=active"
curl -s "$V/impacts?status=active"            # 全局视图

# 4. 故障结束或依赖移除 -> 时段关闭并保留（status=all 可查历史）
curl -s -X POST $V/products/db/alerts/db-pool/signals \
  -H 'content-type: application/json' -d '{"seq":2,"state":"off"}'
curl -s "$V/products/web/impacts?status=all"
```

## 实现结构

```
app/db.py        SQLite 连接与 schema；写事务 BEGIN IMMEDIATE
app/service.py   Coordinator（故障状态机）+ CutoverCoordinator（割接协调）
                 + DependencyCoordinator（依赖拓扑与影响重估）
app/schemas.py   Pydantic 请求/响应契约
app/main.py      FastAPI 路由、错误映射
tests/           规则、并发、不变量、割接、依赖与影响测试（合计 92 项）
```

设计取舍：故障内区域复发按“轮次”而不是另开故障，因此旧回执天然有轮次边界；
轮次号在全故障内单调，回执全局唯一。割接与故障共用同一 SQLite 与写锁，
预约/规则/开工/归还/信号按提交顺序取得一致先后；失败一律在事务内回滚，绝不
留下半张单。实际占用单独记在 `cutover_ticket_area.occupied`，与日历窗口解耦，
因此提前归还、窗口到期、服务重启都不会误释放或误保留占用。依赖拓扑只允许
有向无环，批量变更先整体校验再落库；影响重估与触发它的变更（故障开立/结束、
依赖批量变更）在同一事务内完成，因此影响时段永远与拓扑和故障状态一致。
已结束的影响时段只增不改，是后续复盘的事实来源。写串行化换取确定
顺序，读用普通事务，并发读不受阻塞。
