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

错误体统一为 `{"error": {"code": "...", "message": "..."}}`。
常见错误码：`team_not_eligible`(403)、`last_accepter_only`(403)、
`round_already_claimed`、`area_still_covered`、`area_recovered_awaiting_confirmation`、
`stale_receipt`、`stale_round`、`incident_not_open`（均 409）。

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

## 实现结构

```
app/db.py        SQLite 连接与 schema；写事务 BEGIN IMMEDIATE
app/service.py   领域状态机（信号、轮次、领用、交接、确认、结案）
app/schemas.py   Pydantic 请求/响应契约
app/main.py      FastAPI 路由、错误映射
tests/           规则、并发、不变量测试（30 项）
```

设计取舍：故障内区域复发按“轮次”而不是另开故障，因此旧回执天然有轮次边界；
轮次号在全故障内单调，回执全局唯一。写串行化换取确定顺序，读用普通事务，
并发读不受阻塞。
