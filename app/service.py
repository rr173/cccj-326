"""生产故障响应的领域模型。

设计要点（对应需求逐条）：
1. 信号 seq 在单条告警内单调递增；旧 seq 整条丢弃，不覆盖新值。
2. 每个产品同一时刻只有一个进行中的故障（incident），从第一次出现活动
   信号开始；全部信号关闭且所有“已受理”的区域完成确认后结束。
3. 一次故障内，每个区域按轮次（round）推进：活动信号覆盖期间禁止结案；
   覆盖清零后进入“已恢复待确认”，由最后受理者确认；从未有人受理的区域
   直接自动结束。
4. 覆盖清零但未确认时再次出现信号 -> 同一轮继续；已确认后又出现信号 ->
   同一故障/新故障里开新一轮，旧回执不能关闭新一轮。
5. 同一轮只允许一个受理中的领用；责任团队变化导致原受理失去资格时，
   原领用记录与排查事实保留，当前有权团队可接手，无需重新登记旧排查。
6. 所有写操作在 SQLite 的 BEGIN IMMEDIATE 下串行执行，并写入 event 流水，
   因此领用、信号变化、结案之间有一致的先后顺序。
"""
from __future__ import annotations

import json
import secrets
import sqlite3
from datetime import datetime, timezone
from typing import Any, Optional

from .db import Database, utc_now

ACTIVE = "active"
AWAITING = "awaiting_confirmation"
CONFIRMED = "confirmed"
AUTO_ENDED = "auto_ended"
OPEN_ROUND_STATUSES = (ACTIVE, AWAITING)


class DomainError(Exception):
    """业务规则冲突；HTTP 层映射为稳定的 4xx 错误体。

    detail 用于冲突类错误附带结构化信息（例如割接预约的冲突区域与不达标
    冗余组），常规错误保持只有 code/message。
    """

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        detail: Optional[dict] = None,
    ):
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.detail = detail


def _conflict(code: str, message: str, detail: Optional[dict] = None) -> DomainError:
    return DomainError(409, code, message, detail)


def _bad_request(code: str, message: str, detail: Optional[dict] = None) -> DomainError:
    return DomainError(400, code, message, detail)


def _not_found(message: str) -> DomainError:
    return DomainError(404, "not_found", message)


def _forbidden(code: str, message: str) -> DomainError:
    return DomainError(403, code, message)


def _one(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> Optional[sqlite3.Row]:
    return conn.execute(sql, params).fetchone()


def _many(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
    return list(conn.execute(sql, params).fetchall())


def _count(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> int:
    return int(conn.execute(sql, params).fetchone()[0])


def _event(
    conn: sqlite3.Connection,
    product_id: str,
    kind: str,
    *,
    incident_id: Optional[int] = None,
    area_id: Optional[str] = None,
    round_id: Optional[int] = None,
    team_id: Optional[str] = None,
    detail: Any = None,
) -> int:
    """写入一致性流水；自增 id 即产品内操作的先后顺序。"""
    return conn.execute(
        "INSERT INTO event(product_id, incident_id, area_id, round_id, kind,"
        " team_id, detail, created_at) VALUES (?,?,?,?,?,?,?,?)",
        (
            product_id,
            incident_id,
            area_id,
            round_id,
            kind,
            team_id,
            json.dumps(detail, ensure_ascii=False) if detail is not None else None,
            utc_now(),
        ),
    ).lastrowid


# ---------------------------------------------------------------- 服务依赖与故障影响
#
# 边 (dependent, dependency) 表示 “dependent 依赖 dependency”：dependency 的
# 活动故障沿依赖的反方向传播，影响所有直接/传递依赖它的产品。影响按
# (受影响产品, 根故障产品, 根故障 ID) 记录为时段：
#   * 故障开立时，为当前拓扑下每个依赖者开启时段（start_reason=incident_opened）；
#   * 依赖批量变更后立即全量重估：路径消失的时段关闭、路径出现的时段开启
#     （reason=topology_changed）；
#   * 故障结束时，以其为根的全部开放时段关闭（end_reason=incident_ended）。
# 已结束时段是历史事实，重估只关闭/开启时段，绝不改写或删除历史行；
# 同一产品可同时被多个故障影响，互不清除。

IMPACT_INCIDENT_OPENED = "incident_opened"
IMPACT_INCIDENT_ENDED = "incident_ended"
IMPACT_TOPOLOGY_CHANGED = "topology_changed"


def _dependency_edges(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return _many(
        conn,
        "SELECT dependent_product, dependency_product, created_at"
        " FROM dependency_edge ORDER BY dependent_product, dependency_product",
    )


def _dependents_index(edges: list[sqlite3.Row]) -> dict[str, set[str]]:
    """被依赖方 -> 直接依赖它的产品集合（影响传播方向）。"""
    dependents_of: dict[str, set[str]] = {}
    for edge in edges:
        dependents_of.setdefault(edge["dependency_product"], set()).add(
            edge["dependent_product"]
        )
    return dependents_of


def _reachable_dependents(
    dependents_of: dict[str, set[str]], root_product: str
) -> set[str]:
    """所有（传递）依赖 root_product 的产品；不含 root 本身。"""
    seen: set[str] = set()
    stack = [root_product]
    while stack:
        node = stack.pop()
        for dependent in dependents_of.get(node, ()):
            if dependent == root_product or dependent in seen:
                continue
            seen.add(dependent)
            stack.append(dependent)
    return seen


def _recompute_impacts(conn: sqlite3.Connection, now: str, reason: str) -> dict:
    """全量重估所有活动故障的直接及传递影响，返回开启/关闭的时段数。

    期望状态 = 对每个开放故障，当前拓扑下每个（传递）依赖根产品的产品都应有
    一条开放时段。与库中开放时段做差集：多出来的关闭、缺失的开启。整个重估
    在调用方的写事务内完成，与触发它的变更同生共死。
    """
    dependents_of = _dependents_index(_dependency_edges(conn))
    desired: set[tuple[str, str, int]] = set()
    for incident in _many(
        conn, "SELECT id, product_id FROM incident WHERE status='open'"
    ):
        root = incident["product_id"]
        for product in _reachable_dependents(dependents_of, root):
            desired.add((product, root, incident["id"]))

    open_periods = _many(conn, "SELECT * FROM impact_period WHERE ended_at IS NULL")
    current = {
        (row["product_id"], row["root_product_id"], row["incident_id"]): row
        for row in open_periods
    }

    ended = 0
    if reason == IMPACT_INCIDENT_ENDED:
        end_reason = IMPACT_INCIDENT_ENDED
    else:
        end_reason = IMPACT_TOPOLOGY_CHANGED
    for key in sorted(current):
        if key in desired:
            continue
        row = current[key]
        conn.execute(
            "UPDATE impact_period SET ended_at=?, end_reason=?, updated_at=?"
            " WHERE id=?",
            (now, end_reason, now, row["id"]),
        )
        _event(
            conn,
            row["product_id"],
            "impact_ended",
            detail={
                "impact_id": row["id"],
                "root_product_id": row["root_product_id"],
                "incident_id": row["incident_id"],
                "started_at": row["started_at"],
                "ended_at": now,
                "end_reason": end_reason,
            },
        )
        ended += 1

    started = 0
    start_reason = (
        IMPACT_INCIDENT_OPENED if reason == IMPACT_INCIDENT_OPENED else IMPACT_TOPOLOGY_CHANGED
    )
    for product, root, incident_id in sorted(desired - current.keys()):
        impact_id = conn.execute(
            "INSERT INTO impact_period(product_id, root_product_id, incident_id,"
            " started_at, ended_at, start_reason, end_reason, created_at, updated_at)"
            " VALUES (?,?,?,?,NULL,?,NULL,?,?)",
            (product, root, incident_id, now, start_reason, now, now),
        ).lastrowid
        _event(
            conn,
            product,
            "impact_started",
            detail={
                "impact_id": impact_id,
                "root_product_id": root,
                "incident_id": incident_id,
                "started_at": now,
                "start_reason": start_reason,
            },
        )
        started += 1
    return {"started": started, "ended": ended}


def _find_cycle(edges: set[tuple[str, str]]) -> Optional[list[str]]:
    """检测依赖图中的有向环；返回构成环的产品序列（首尾相同），无环返回 None。

    边方向为 dependent -> dependency（“依赖于”），自环视为长度为 1 的环。
    """
    adjacency: dict[str, list[str]] = {}
    for dependent, dependency in edges:
        adjacency.setdefault(dependent, []).append(dependency)
    for neighbours in adjacency.values():
        neighbours.sort()
    color: dict[str, int] = {}  # 0=未访问 1=在栈上 2=已完成
    stack: list[str] = []

    def visit(node: str) -> Optional[list[str]]:
        color[node] = 1
        stack.append(node)
        for nxt in adjacency.get(node, []):
            state = color.get(nxt, 0)
            if state == 1:
                return stack[stack.index(nxt):] + [nxt]
            if state == 0:
                found = visit(nxt)
                if found is not None:
                    return found
        stack.pop()
        color[node] = 2
        return None

    for node in sorted(adjacency):
        if color.get(node, 0) == 0:
            found = visit(node)
            if found is not None:
                return found
    return None


# ---------------------------------------------------------------- 计划割接
#
# 与告警/故障共用同一数据库与写锁：预约、规则变更、开工、归还和信号写入都
# 在 BEGIN IMMEDIATE 下串行提交，因而彼此有一致的先后顺序。
#
# 时间约定：窗口为 UTC 左闭右开 [start, end)；窗口比较全部使用规范化后的
# 毫秒精度字符串（与 utc_now() 同格式），可直接按字典序比较。
#
# 名词：
#   ticket    预约单（product 内 ticket_no 唯一），保存 window/version/status；
#   plan      预约的区域集合（cutover_ticket_area）：occupied=1 表示该区
#             已被实际占用、尚未归还；
#   group     冗余组（product 内 group_id 唯一）；
#   member    组成员区域（同一区域可属于多个组）。
#
# 关键不变量：
#   * 日历预留与“实际占用”分离：scheduled/started 都占日历窗口；只有
#     started 且 occupied=1 才是实际占用，且只能由现场显式逐区归还释放。
#   * 日历窗口一经开工即冻结（改期/撤销被拒），提前归还也不缩短窗口。
#   * 规则变更保护两类状态：scheduled 的剩余窗口、occupied 的当前实际占用。

TICKET_SCHEDULED = "scheduled"
TICKET_STARTED = "started"
TICKET_CANCELLED = "cancelled"


def normalize_utc(value: str, field: str) -> str:
    """把 ISO-8601 时间规范化为 UTC 毫秒串；无时区按 UTC 处理。

    输出格式与 utc_now() 完全一致（毫秒精度），因此窗口比较可以直接使用
    字符串字典序，且与数据库中的时间戳同构。
    """
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        raise _bad_request(
            "invalid_time",
            f"{field} 不是合法的 ISO-8601 时间: {value}",
        )
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    parsed = parsed.astimezone(timezone.utc)
    millis = parsed.microsecond // 1000
    return parsed.strftime("%Y-%m-%dT%H:%M:%S.") + f"{millis:03d}Z"


def windows_overlap(a_start: str, a_end: str, b_start: str, b_end: str) -> bool:
    """左闭右开窗口是否在任一时刻相交。"""
    return a_start < b_end and b_start < a_end


def _segments(
    intervals: list[tuple[str, str, set[str]]]
) -> list[tuple[str, str, set[str]]]:
    """把若干 [start, end) 上的区域集合切成“扣除集合恒定”的连续分段。

    只返回长度为正、且至少有一段区间覆盖的分段。分段点取所有起止边界；
    每个分段内是否有覆盖、以及覆盖了哪些区域都是恒定的，因此可以据此精确
    判断“任一时刻”的可用数。
    """
    points = sorted({p for start, end, _ in intervals for p in (start, end)})
    segments: list[tuple[str, str, set[str]]] = []
    for left, right in zip(points, points[1:]):
        if not left < right:
            continue
        active: set[str] = set()
        for start, end, reserved in intervals:
            if start <= left < end:
                active |= reserved
        if not active:
            continue
        segments.append((left, right, active))
    return segments


class CutoverCoordinator:
    """计划割接的预约、放行与逐区归还。

    与 Coordinator 使用同一个 Database 与 event 流水；不执行命令、不发消息。
    """

    def __init__(self, database: Database):
        self.db = database
        # 复用值班协调器的只读视图辅助方法（告警覆盖等）。
        self._fault = Coordinator(database)

    # ------------------------------------------------------------- 冗余组
    def put_group(
        self,
        product_id: str,
        group_id: str,
        data: dict,
        *,
        replace_members: bool = True,
    ) -> dict:
        members = data.get("areas")
        if members is not None:
            members = _dedupe(members)
        min_available = int(data["min_available"])
        with self.db.write() as conn:
            now = utc_now()
            old = _one(
                conn,
                "SELECT * FROM redundancy_group WHERE product_id=? AND group_id=?",
                (product_id, group_id),
            )
            if old is None:
                if not members:
                    raise _bad_request(
                        "group_requires_areas", "新建冗余组至少需要一个成员区域"
                    )
                conn.execute(
                    "INSERT INTO redundancy_group(product_id, group_id, name,"
                    " min_available, created_at, updated_at) VALUES (?,?,?,?,?,?)",
                    (product_id, group_id, data.get("name"), min_available, now, now),
                )
            else:
                conn.execute(
                    "UPDATE redundancy_group SET name=?, min_available=?,"
                    " updated_at=? WHERE product_id=? AND group_id=?",
                    (data.get("name", old["name"]), min_available, now, product_id, group_id),
                )
            if members is not None:
                old_members = {
                    r["area_id"]
                    for r in _many(
                        conn,
                        "SELECT area_id FROM redundancy_group_member"
                        " WHERE product_id=? AND group_id=?",
                        (product_id, group_id),
                    )
                }
                removed = old_members - set(members)
                added = set(members) - old_members
                # 不能把尚未归还的区域从组里删掉：否则等于抹掉其实际占用，
                # 让“实际可用数”凭空回升。整笔变更拒绝并回滚。
                still_occupied = sorted(removed & self._occupied_areas(conn, product_id))
                if still_occupied:
                    raise _conflict(
                        "group_change_breaks_actual_occupancy",
                        f"冗余组 {group_id} 不能移除尚未归还的区域",
                        {
                            "group_id": group_id,
                            "removed_areas": still_occupied,
                        },
                    )
                for area_id in members:
                    conn.execute(
                        "INSERT OR IGNORE INTO redundancy_group_member(product_id,"
                        " group_id, area_id) VALUES (?,?,?)",
                        (product_id, group_id, area_id),
                    )
                # 先加后删：即便同时增减，也不能在中间态丢掉尚未归还区域。
                for area_id in sorted(removed):
                    conn.execute(
                        "DELETE FROM redundancy_group_member WHERE product_id=?"
                        " AND group_id=? AND area_id=?",
                        (product_id, group_id, area_id),
                    )
            else:
                added = set()
                removed = set()
            self._ensure_group_viable(conn, product_id, group_id)
            group = self._group_view(conn, product_id, group_id)
            _event(
                conn,
                product_id,
                "cutover_group_saved",
                detail={
                    "group_id": group_id,
                    "min_available": min_available,
                    "members_added": sorted(added),
                    "members_removed": sorted(removed),
                },
            )
            return group

    def delete_group(self, product_id: str, group_id: str) -> None:
        with self.db.write() as conn:
            group = _one(
                conn,
                "SELECT * FROM redundancy_group WHERE product_id=? AND group_id=?",
                (product_id, group_id),
            )
            if group is None:
                raise _not_found(f"冗余组不存在: {product_id}/{group_id}")
            conn.execute(
                "DELETE FROM redundancy_group_member WHERE product_id=? AND group_id=?",
                (product_id, group_id),
            )
            conn.execute(
                "DELETE FROM redundancy_group WHERE product_id=? AND group_id=?",
                (product_id, group_id),
            )
            _event(
                conn,
                product_id,
                "cutover_group_deleted",
                detail={"group_id": group_id},
            )

    def list_groups(self, product_id: str) -> list[dict]:
        with self.db.read() as conn:
            rows = _many(
                conn,
                "SELECT group_id FROM redundancy_group WHERE product_id=?"
                " ORDER BY group_id",
                (product_id,),
            )
            return [self._group_view(conn, product_id, r["group_id"]) for r in rows]

    def _ensure_group_viable(self, conn: sqlite3.Connection, product_id: str, group_id: str) -> None:
        """规则新增/修改后：对已接受预约的剩余窗口和当前实际占用都须满足下限。"""
        group = _one(
            conn,
            "SELECT * FROM redundancy_group WHERE product_id=? AND group_id=?",
            (product_id, group_id),
        )
        members = self._group_members(conn, product_id, group_id)
        occupied = self._occupied_areas(conn, product_id)
        violations: list[dict] = []

        # 1) 当前实际占用（occupied=1 的未归还区域）必须仍满足下限。
        usable_now = len(members - occupied)
        if usable_now < group["min_available"]:
            violations.append(
                {
                    "kind": "actual_occupancy",
                    "usable": usable_now,
                    "min_available": group["min_available"],
                }
            )

        # 2) 已接受、尚未开工预约的剩余窗口：窗口内任一时刻扣减其全部预留
        #    区域后仍须达下限。已开工单的占用不绑定窗口，由上面的“当前实际
        #    占用”检查覆盖（提前归还会释放实际占用，窗口仅留作日历记录）。
        now = utc_now()
        for ticket in self._reserving_tickets(conn, product_id):
            if ticket["status"] != TICKET_SCHEDULED:
                continue
            if ticket["window_end"] <= now:
                # 窗口已全部过去，没有“剩余窗口”可被破坏。
                continue
            if not self._ticket_touches(members, ticket):
                continue
            unavailable = ticket["_areas"]
            usable = len(members - unavailable - occupied)
            if usable < group["min_available"]:
                violations.append(
                    {
                        "kind": "reservation",
                        "ticket_no": ticket["ticket_no"],
                        "ticket_status": ticket["status"],
                        "window_start": ticket["window_start"],
                        "window_end": ticket["window_end"],
                        "unavailable_areas": sorted(unavailable & members),
                        "usable": usable,
                        "min_available": group["min_available"],
                    }
                )
        if violations:
            raise _conflict(
                "group_change_breaks_availability",
                f"冗余组 {group_id} 的变更会破坏已接受预约或当前实际占用",
                {
                    "group_id": group_id,
                    "violations": violations,
                    "members": sorted(members),
                },
            )

    def _group_members(self, conn: sqlite3.Connection, product_id: str, group_id: str) -> set[str]:
        return {
            r["area_id"]
            for r in _many(
                conn,
                "SELECT area_id FROM redundancy_group_member"
                " WHERE product_id=? AND group_id=?",
                (product_id, group_id),
            )
        }

    def _group_view(self, conn: sqlite3.Connection, product_id: str, group_id: str) -> dict:
        group = _one(
            conn,
            "SELECT * FROM redundancy_group WHERE product_id=? AND group_id=?",
            (product_id, group_id),
        )
        if group is None:
            raise _not_found(f"冗余组不存在: {product_id}/{group_id}")
        members = sorted(self._group_members(conn, product_id, group_id))
        occupied = self._occupied_areas(conn, product_id)
        alert_covered = {
            row["area_id"] for row in self._fault._active_alerts(conn, product_id)
        }
        occupied_members = sorted(set(members) & occupied)
        alert_members = sorted(set(members) & alert_covered)
        # 查询口径：当前可用 = 成员扣除“未归还的割接占用”与“活动告警覆盖”。
        # 告警照常受理，所以这里可能低于下限；start/预约的规则各有自己的口径。
        available = len(members) - len(set(occupied_members) | set(alert_members))
        below = available < group["min_available"]
        return {
            "product_id": product_id,
            "group_id": group_id,
            "name": group["name"],
            "min_available": group["min_available"],
            "areas": members,
            "occupied_areas": occupied_members,
            "active_alert_areas": alert_members,
            "usable_now": len(members) - len(occupied_members),
            "available_now": available,
            "below_minimum": below,
            "shortfall": group["min_available"] - available if below else 0,
            "created_at": group["created_at"],
            "updated_at": group["updated_at"],
        }

    # ------------------------------------------------------------- 预约
    def create_ticket(self, product_id: str, data: dict, operator: Optional[str]) -> dict:
        start = normalize_utc(data["window_start"], "window_start")
        end = normalize_utc(data["window_end"], "window_end")
        if not start < end:
            raise _bad_request("invalid_window", "预约窗口必须满足开始早于结束")
        if end <= utc_now():
            raise _bad_request("window_in_past", "预约窗口已到期，不能预约")
        areas = _dedupe(data["areas"])
        with self.db.write() as conn:
            if self._ticket_no_taken(conn, product_id, data["ticket_no"]):
                # 单号在产品内唯一：重复单号直接拒绝，不产生任何写入。
                raise _conflict(
                    "ticket_no_exists",
                    f"预约单号已存在: {data['ticket_no']}",
                    {"ticket_no": data["ticket_no"]},
                )
            conflicts = self._reservation_conflicts(conn, product_id, start, end, areas)
            violations = self._group_violations(conn, product_id, areas, start, end)
            if conflicts or violations:
                self._raise_reservation_rejected(conflicts, violations)
            now = utc_now()
            ticket_id = conn.execute(
                "INSERT INTO cutover_ticket(product_id, ticket_no, title, status,"
                " window_start, window_end, version, created_at, updated_at,"
                " created_by) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (
                    product_id,
                    data["ticket_no"],
                    data.get("title"),
                    TICKET_SCHEDULED,
                    start,
                    end,
                    1,
                    now,
                    now,
                    operator,
                ),
            ).lastrowid
            for area in areas:
                conn.execute(
                    "INSERT INTO cutover_ticket_area(product_id, ticket_id, area_id,"
                    " area_name) VALUES (?,?,?,?)",
                    (product_id, ticket_id, area, (data.get("area_names") or {}).get(area)),
                )
            _event(
                conn,
                product_id,
                "cutover_reserved",
                detail={
                    "ticket_id": ticket_id,
                    "ticket_no": data["ticket_no"],
                    "version": 1,
                    "areas": areas,
                    "window_start": start,
                    "window_end": end,
                },
            )
            return self._ticket_view(conn, product_id, ticket_id)

    def _ticket_no_taken(self, conn: sqlite3.Connection, product_id: str, ticket_no: str) -> bool:
        return (
            _one(
                conn,
                "SELECT 1 FROM cutover_ticket WHERE product_id=? AND ticket_no=?",
                (product_id, ticket_no),
            )
            is not None
        )

    def reschedule_ticket(
        self,
        product_id: str,
        ticket_no: str,
        data: dict,
        operator: Optional[str],
    ) -> dict:
        start = normalize_utc(data["window_start"], "window_start")
        end = normalize_utc(data["window_end"], "window_end")
        if not start < end:
            raise _bad_request("invalid_window", "预约窗口必须满足开始早于结束")
        if end <= utc_now():
            raise _bad_request("window_in_past", "预约窗口已到期，不能改期")
        with self.db.write() as conn:
            ticket = self._ticket_row(conn, product_id, ticket_no)
            self._ensure_mutable(ticket, "改期")
            areas = set(self._ticket_areas(conn, ticket["id"]))
            conflicts = self._reservation_conflicts(
                conn, product_id, start, end, sorted(areas), exclude_ticket_id=ticket["id"]
            )
            violations = self._group_violations(
                conn, product_id, sorted(areas), start, end, exclude_ticket_id=ticket["id"]
            )
            if conflicts or violations:
                # 改期失败不改动原预约（事务内未写入任何东西）。
                self._raise_reservation_rejected(conflicts, violations)
            now = utc_now()
            conn.execute(
                "UPDATE cutover_ticket SET window_start=?, window_end=?, version=version+1,"
                " updated_at=? WHERE id=?",
                (start, end, now, ticket["id"]),
            )
            upgraded = _one(conn, "SELECT * FROM cutover_ticket WHERE id=?", (ticket["id"],))
            _event(
                conn,
                product_id,
                "cutover_rescheduled",
                detail={
                    "ticket_id": ticket["id"],
                    "ticket_no": ticket_no,
                    "version": upgraded["version"],
                    "window_start": start,
                    "window_end": end,
                    "operator": operator,
                },
            )
            return self._ticket_view(conn, product_id, ticket["id"])

    def cancel_ticket(
        self, product_id: str, ticket_no: str, reason: Optional[str], operator: Optional[str]
    ) -> dict:
        with self.db.write() as conn:
            ticket = self._ticket_row(conn, product_id, ticket_no)
            self._ensure_mutable(ticket, "撤销")
            now = utc_now()
            conn.execute(
                "UPDATE cutover_ticket SET status=?, cancelled_at=?, cancel_reason=?,"
                " updated_at=? WHERE id=?",
                (TICKET_CANCELLED, now, reason, now, ticket["id"]),
            )
            _event(
                conn,
                product_id,
                "cutover_cancelled",
                detail={
                    "ticket_id": ticket["id"],
                    "ticket_no": ticket_no,
                    "version": ticket["version"],
                    "reason": reason,
                    "operator": operator,
                },
            )
            return self._ticket_view(conn, product_id, ticket["id"])

    def _ensure_mutable(self, ticket: sqlite3.Row, action: str) -> None:
        if ticket["status"] == TICKET_STARTED:
            raise _conflict(
                "ticket_started",
                f"预约单已开工，不能{action}；日历仍保留原窗口",
                {"ticket_no": ticket["ticket_no"], "status": ticket["status"]},
            )
        if ticket["status"] == TICKET_CANCELLED:
            raise _conflict(
                "ticket_cancelled",
                f"预约单已撤销，不能{action}",
                {"ticket_no": ticket["ticket_no"], "status": ticket["status"]},
            )

    def _ticket_row(self, conn: sqlite3.Connection, product_id: str, ticket_no: str) -> sqlite3.Row:
        row = _one(
            conn,
            "SELECT * FROM cutover_ticket WHERE product_id=? AND ticket_no=?",
            (product_id, ticket_no),
        )
        if row is None:
            raise _not_found(f"预约单不存在: {product_id}/{ticket_no}")
        return row

    def _ticket_areas(self, conn: sqlite3.Connection, ticket_id: int) -> list[str]:
        return [
            r["area_id"]
            for r in _many(
                conn,
                "SELECT area_id FROM cutover_ticket_area WHERE ticket_id=?"
                " ORDER BY area_id",
                (ticket_id,),
            )
        ]

    def _reserving_tickets(self, conn: sqlite3.Connection, product_id: str) -> list[dict]:
        """所有仍占用日历窗口的预约（scheduled/started），附带其区域集合。

        字典携带 `_areas`，避免在预约/规则/开工校验里为每张单重复查询。
        """
        rows = _many(
            conn,
            "SELECT * FROM cutover_ticket WHERE product_id=?"
            " AND status IN ('scheduled','started') ORDER BY id",
            (product_id,),
        )
        tickets = []
        for row in rows:
            item = dict(row)
            item["_areas"] = set(self._ticket_areas(conn, row["id"]))
            tickets.append(item)
        return tickets

    def _ticket_touches(self, members: set[str], ticket: dict) -> bool:
        """预约区域集合与组成员是否有交集。"""
        return bool(ticket["_areas"] & members)

    def _occupied_areas(self, conn: sqlite3.Connection, product_id: str) -> set[str]:
        return {
            r["area_id"]
            for r in _many(
                conn,
                "SELECT area_id FROM cutover_ticket_area WHERE product_id=?"
                " AND occupied=1",
                (product_id,),
            )
        }

    # ------------------------------------------------- 预约/开工的约束校验
    def _reservation_conflicts(
        self,
        conn: sqlite3.Connection,
        product_id: str,
        start: str,
        end: str,
        areas: list[str],
        *,
        exclude_ticket_id: Optional[int] = None,
    ) -> list[dict]:
        """返回与本次窗口/区域冲突的已有预约（任一时刻同区不可被两单预留）。"""
        wanted = set(areas)
        conflicts: list[dict] = []
        for other in self._reserving_tickets(conn, product_id):
            if exclude_ticket_id is not None and other["id"] == exclude_ticket_id:
                continue
            if not windows_overlap(start, end, other["window_start"], other["window_end"]):
                continue
            shared = sorted(wanted & other["_areas"])
            if shared:
                conflicts.append(
                    {
                        "ticket_no": other["ticket_no"],
                        "ticket_status": other["status"],
                        "areas": shared,
                        "window_start": other["window_start"],
                        "window_end": other["window_end"],
                    }
                )
        return conflicts

    def _group_violations(
        self,
        conn: sqlite3.Connection,
        product_id: str,
        areas: list[str],
        start: str,
        end: str,
        *,
        exclude_ticket_id: Optional[int] = None,
    ) -> list[dict]:
        """窗口内任一时刻，扣减该时刻所有预留区域后各相关组须达到下限。

        预留在窗口内变动的时点只有各单的起止边界，因此对 [start, end) 做
        精确的分段扫描：每个分段内被扣减的区域集合恒定。对每个相关组取
        可用数最低的分段用于拒绝信息。
        """
        intervals: list[tuple[str, str, set[str]]] = [(start, end, set(areas))]
        for ticket in self._reserving_tickets(conn, product_id):
            if exclude_ticket_id is not None and ticket["id"] == exclude_ticket_id:
                continue
            if not windows_overlap(start, end, ticket["window_start"], ticket["window_end"]):
                continue
            intervals.append(
                (ticket["window_start"], ticket["window_end"], set(ticket["_areas"]))
            )
        segments = _segments(intervals)
        returns = []
        for row in _many(
            conn,
            "SELECT * FROM redundancy_group WHERE product_id=? ORDER BY group_id",
            (product_id,),
        ):
            members = self._group_members(conn, product_id, row["group_id"])
            if not any(members & reserved for _, _, reserved in segments):
                continue
            worst_usable = min(len(members - reserved) for _, _, reserved in segments)
            at, _, worst_reserved = min(
                segments, key=lambda s: len(members - s[2])
            )
            if worst_usable < row["min_available"]:
                returns.append(
                    {
                        "group_id": row["group_id"],
                        "min_available": row["min_available"],
                        "members": sorted(members),
                        "unavailable_areas": sorted(members & worst_reserved),
                        "usable": worst_usable,
                        "shortfall": row["min_available"] - worst_usable,
                        "at": at,
                    }
                )
        return returns

    def _raise_reservation_rejected(
        self, conflicts: list[dict], violations: list[dict]
    ) -> None:
        """整单拒绝：同时区分冲突区域与不达标冗余组。"""
        detail = {
            "conflict_areas": sorted({a for c in conflicts for a in c["areas"]}),
            "conflicts": conflicts,
            "violating_groups": [v["group_id"] for v in violations],
            "group_violations": violations,
        }
        if conflicts and violations:
            code = "reservation_rejected"
            message = "预约被拒：存在区域冲突且冗余组可用数低于下限"
        elif conflicts:
            code = "reservation_conflict"
            message = "预约被拒：窗口内有其他预约预留了相同区域"
        else:
            code = "redundancy_below_minimum"
            message = "预约被拒：扣减预留区域后冗余组可用数低于下限"
        raise _conflict(code, message, detail)

    # ------------------------------------------------------------- 开工
    def start_ticket(
        self, product_id: str, ticket_no: str, data: dict
    ) -> dict:
        version = int(data["version"])
        areas_declared = data.get("areas")
        with self.db.write() as conn:
            ticket = self._ticket_row(conn, product_id, ticket_no)
            if areas_declared is not None:
                declared = set(_dedupe(areas_declared))
                if declared != set(self._ticket_areas(conn, ticket["id"])):
                    raise _bad_request(
                        "areas_mismatch",
                        "开工请求的区域与预约单不一致",
                        {
                            "expected": sorted(self._ticket_areas(conn, ticket["id"])),
                            "received": sorted(declared),
                        },
                    )
            if ticket["status"] == TICKET_STARTED and version == ticket["start_version"]:
                # 重送已成功的开工请求：返回原结果，不做任何写入/重置。
                return self._start_result(conn, product_id, ticket["id"], replayed=True)
            self._ensure_startable(ticket, version)
            areas = set(self._ticket_areas(conn, ticket["id"]))
            now = utc_now()
            if not (ticket["window_start"] <= now < ticket["window_end"]):
                raise _conflict(
                    "outside_window",
                    "当前不在预约窗口内，不能开工",
                    {
                        "ticket_no": ticket_no,
                        "window_start": ticket["window_start"],
                        "window_end": ticket["window_end"],
                        "now": now,
                    },
                )
            alerts = self._active_alerts_for(conn, product_id, sorted(areas))
            if alerts:
                raise _conflict(
                    "target_area_alert_active",
                    "目标区域存在活动告警，不能开工",
                    {"conflict_areas": sorted(alerts)},
                )
            occupied = self._occupied_areas(conn, product_id)
            blocked = sorted(areas & occupied)
            if blocked:
                raise _conflict(
                    "area_occupied_by_cutover",
                    "目标区域已被其他已开工割接占用",
                    {"conflict_areas": blocked, "occupied_areas": sorted(occupied)},
                )
            violations = self._start_group_violations(conn, product_id, areas, occupied)
            if violations:
                raise _conflict(
                    "redundancy_below_minimum",
                    "开工后冗余组可用数将低于下限",
                    {
                        "violating_groups": [v["group_id"] for v in violations],
                        "group_violations": violations,
                    },
                )
            credential = f"CT-{ticket['id']}-{secrets.token_hex(8)}"
            conn.execute(
                "UPDATE cutover_ticket SET status=?, started_at=?, start_version=?,"
                " credential=?, started_by=?, updated_at=? WHERE id=?",
                (
                    TICKET_STARTED,
                    now,
                    version,
                    credential,
                    data.get("operator"),
                    now,
                    ticket["id"],
                ),
            )
            for area_id in sorted(areas):
                conn.execute(
                    "UPDATE cutover_ticket_area SET occupied=1, returned_at=NULL,"
                    " returned_by=NULL WHERE ticket_id=? AND area_id=?",
                    (ticket["id"], area_id),
                )
                _event(
                    conn,
                    product_id,
                    "cutover_area_occupied",
                    area_id=area_id,
                    detail={"ticket_id": ticket["id"], "ticket_no": ticket_no},
                )
            _event(
                conn,
                product_id,
                "cutover_started",
                detail={
                    "ticket_id": ticket["id"],
                    "ticket_no": ticket_no,
                    "version": version,
                    "areas": sorted(areas),
                    "credential": credential,
                    "operator": data.get("operator"),
                },
            )
            return self._start_result(conn, product_id, ticket["id"], replayed=False)

    def _ensure_startable(self, ticket: sqlite3.Row, version: int) -> None:
        if ticket["status"] == TICKET_CANCELLED:
            raise _conflict(
                "ticket_cancelled",
                "预约单已撤销，不能开工",
                {"ticket_no": ticket["ticket_no"], "status": ticket["status"]},
            )
        # 已开工：只有“当前预约版本”的重送才返回原结果；旧版本一律拒绝，
        # 且绝不重置任何归还状态。
        if ticket["status"] == TICKET_STARTED:
            if version == ticket["start_version"]:
                return
            raise _conflict(
                "stale_ticket_version",
                "预约单已按其他版本开工，当前请求版本不是开工时的预约版本",
                {
                    "ticket_no": ticket["ticket_no"],
                    "requested_version": version,
                    "current_version": ticket["version"],
                    "start_version": ticket["start_version"],
                },
            )
        if version != ticket["version"]:
            raise _conflict(
                "stale_ticket_version",
                "预约版本已过期，请使用当前预约版本开工",
                {
                    "ticket_no": ticket["ticket_no"],
                    "requested_version": version,
                    "current_version": ticket["version"],
                },
            )

    def _active_alerts_for(
        self, conn: sqlite3.Connection, product_id: str, areas: list[str]
    ) -> set[str]:
        """区域当前的活动告警覆盖。仅“活动信号”算数，待确认结案轮次不算。"""
        wanted = set(areas)
        return {
            row["area_id"]
            for row in self._fault._active_alerts(conn, product_id)
            if row["area_id"] in wanted
        }

    def _start_group_violations(
        self,
        conn: sqlite3.Connection,
        product_id: str,
        target_areas: set[str],
        occupied: set[str],
    ) -> list[dict]:
        """对包含任一目标区域的组：扣“活动告警覆盖 ∪ 实际未归还 ∪ 目标区域”。"""
        alert_covered = {
            row["area_id"] for row in self._fault._active_alerts(conn, product_id)
        }
        unavailable = alert_covered | occupied | target_areas
        violations: list[dict] = []
        for row in _many(
            conn,
            "SELECT * FROM redundancy_group WHERE product_id=? ORDER BY group_id",
            (product_id,),
        ):
            members = self._group_members(conn, product_id, row["group_id"])
            if not members & target_areas:
                continue
            covered = sorted(members & unavailable)
            usable = len(members) - len(covered)
            if usable < row["min_available"]:
                violations.append(
                    {
                        "group_id": row["group_id"],
                        "min_available": row["min_available"],
                        "members": sorted(members),
                        "unavailable_areas": covered,
                        "active_alert_areas": sorted(members & alert_covered),
                        "occupied_areas": sorted(members & occupied),
                        "target_areas": sorted(members & target_areas),
                        "usable": usable,
                        "shortfall": row["min_available"] - usable,
                    }
                )
        return violations

    # ------------------------------------------------------------- 归还
    def return_area(
        self, product_id: str, ticket_no: str, area_id: str, data: dict
    ) -> dict:
        credential = data["credential"]
        with self.db.write() as conn:
            ticket = self._ticket_row(conn, product_id, ticket_no)
            if ticket["status"] != TICKET_STARTED:
                raise _conflict(
                    "ticket_not_started",
                    "预约单尚未开工，没有可归还的区域",
                    {"ticket_no": ticket_no, "status": ticket["status"]},
                )
            if credential != ticket["credential"]:
                raise _forbidden(
                    "invalid_credential",
                    "开工凭据无效或不属于该预约单",
                )
            row = _one(
                conn,
                "SELECT * FROM cutover_ticket_area WHERE ticket_id=? AND area_id=?",
                (ticket["id"], area_id),
            )
            if row is None:
                raise _not_found(f"区域不在该预约单中: {ticket_no}/{area_id}")
            if row["occupied"] == 0:
                # 重复归还 / 已提前归还：幂等返回原状态，不产生新变更。
                return self._return_result(conn, product_id, ticket["id"], area_id, replayed=True)
            if self._active_alerts_for(conn, product_id, [area_id]):
                raise _conflict(
                    "area_alert_active",
                    f"区域 {area_id} 当前存在活动告警，不能归还",
                    {"conflict_areas": [area_id]},
                )
            now = utc_now()
            conn.execute(
                "UPDATE cutover_ticket_area SET occupied=0, returned_at=?, returned_by=?"
                " WHERE ticket_id=? AND area_id=?",
                (now, data.get("operator"), ticket["id"], area_id),
            )
            _event(
                conn,
                product_id,
                "cutover_area_returned",
                area_id=area_id,
                detail={
                    "ticket_id": ticket["id"],
                    "ticket_no": ticket_no,
                    "operator": data.get("operator"),
                },
            )
            return self._return_result(conn, product_id, ticket["id"], area_id, replayed=False)

    def _return_result(
        self,
        conn: sqlite3.Connection,
        product_id: str,
        ticket_id: int,
        area_id: str,
        *,
        replayed: bool,
    ) -> dict:
        view = self._ticket_view(conn, product_id, ticket_id)
        area = next(a for a in view["areas"] if a["area_id"] == area_id)
        return {
            "ticket_no": view["ticket_no"],
            "ticket_status": view["status"],
            "area": area,
            "replayed": replayed,
            "all_returned": view["all_returned"],
            "ticket": view,
        }

    def _start_result(
        self, conn: sqlite3.Connection, product_id: str, ticket_id: int, *, replayed: bool
    ) -> dict:
        view = self._ticket_view(conn, product_id, ticket_id)
        return {
            "ticket_no": view["ticket_no"],
            "ticket_status": view["status"],
            "version": view["version"],
            "start_version": view["start_version"],
            "started_at": view["started_at"],
            "credential": view["credential"],
            "areas": [a["area_id"] for a in view["areas"]],
            "replayed": replayed,
            "ticket": view,
        }

    # ------------------------------------------------------------- 查询
    def list_tickets(self, product_id: str, *, status: Optional[str] = None) -> list[dict]:
        with self.db.read() as conn:
            if status is None:
                rows = _many(
                    conn,
                    "SELECT id FROM cutover_ticket WHERE product_id=? ORDER BY id",
                    (product_id,),
                )
            else:
                rows = _many(
                    conn,
                    "SELECT id FROM cutover_ticket WHERE product_id=? AND status=?"
                    " ORDER BY id",
                    (product_id, status),
                )
            return [self._ticket_view(conn, product_id, r["id"]) for r in rows]

    def ticket_detail(self, product_id: str, ticket_no: str) -> dict:
        with self.db.read() as conn:
            ticket = self._ticket_row(conn, product_id, ticket_no)
            view = self._ticket_view(conn, product_id, ticket["id"])
            view["events"] = [
                {
                    "event_id": r["id"],
                    "kind": r["kind"],
                    "area_id": r["area_id"],
                    "detail": r["detail"],
                    "created_at": r["created_at"],
                }
                for r in _many(
                    conn,
                    "SELECT * FROM event WHERE product_id=? AND kind LIKE 'cutover_%'"
                    " AND detail LIKE ? ORDER BY id",
                    (product_id, f'%"ticket_id": {ticket["id"]}%'),
                )
            ]
            return view

    def calendar_view(
        self, product_id: str, start: Optional[str] = None, end: Optional[str] = None
    ) -> dict:
        """日历视图：预约与已开工单的窗口（已开工即使提前归还仍保留原窗口）。"""
        start_n = normalize_utc(start, "start") if start else None
        end_n = normalize_utc(end, "end") if end else None
        with self.db.read() as conn:
            entries = []
            for ticket in self._reserving_tickets(conn, product_id):
                if start_n and not (ticket["window_end"] > start_n):
                    continue
                if end_n and not (ticket["window_start"] < end_n):
                    continue
                entries.append(self._ticket_view(conn, product_id, ticket["id"]))
            return {
                "product_id": product_id,
                "window_start": start_n,
                "window_end": end_n,
                "entries": entries,
            }

    def status_view(self, product_id: str) -> dict:
        """割接总览：各单状态 + 各冗余组当前是否低于下限。"""
        with self.db.read() as conn:
            groups = [
                self._group_view(conn, product_id, r["group_id"])
                for r in _many(
                    conn,
                    "SELECT group_id FROM redundancy_group WHERE product_id=?"
                    " ORDER BY group_id",
                    (product_id,),
                )
            ]
        tickets = self.list_tickets(product_id)
        return {
            "product_id": product_id,
            "groups": groups,
            "groups_below_minimum": [g for g in groups if g["below_minimum"]],
            "tickets": tickets,
            "started_tickets": [t for t in tickets if t["status"] == TICKET_STARTED],
            "open_occupancies": [
                {"ticket_no": t["ticket_no"], "area_id": a["area_id"]}
                for t in tickets
                for a in t["areas"]
                if a["occupied"]
            ],
        }

    def _ticket_view(self, conn: sqlite3.Connection, product_id: str, ticket_id: int) -> dict:
        ticket = _one(conn, "SELECT * FROM cutover_ticket WHERE id=?", (ticket_id,))
        if ticket is None:
            raise _not_found(f"预约单不存在: {product_id}/{ticket_id}")
        areas = _many(
            conn,
            "SELECT * FROM cutover_ticket_area WHERE ticket_id=? ORDER BY area_id",
            (ticket_id,),
        )
        area_views = [
            {
                "area_id": row["area_id"],
                "area_name": row["area_name"],
                "occupied": bool(row["occupied"]),
                "returned": row["returned_at"] is not None,
                "returned_at": row["returned_at"],
                "returned_by": row["returned_by"],
            }
            for row in areas
        ]
        occupied_count = sum(1 for a in area_views if a["occupied"])
        return {
            "product_id": ticket["product_id"],
            "ticket_no": ticket["ticket_no"],
            "title": ticket["title"],
            "status": ticket["status"],
            "version": ticket["version"],
            "window_start": ticket["window_start"],
            "window_end": ticket["window_end"],
            "created_at": ticket["created_at"],
            "updated_at": ticket["updated_at"],
            "created_by": ticket["created_by"],
            "started_at": ticket["started_at"],
            "start_version": ticket["start_version"],
            "credential": ticket["credential"],
            "started_by": ticket["started_by"],
            "cancelled_at": ticket["cancelled_at"],
            "cancel_reason": ticket["cancel_reason"],
            "areas": area_views,
            "area_ids": [a["area_id"] for a in area_views],
            "occupied_areas": [a["area_id"] for a in area_views if a["occupied"]],
            "returned_areas": [a["area_id"] for a in area_views if a["returned"]],
            "all_returned": bool(area_views) and occupied_count == 0,
        }


def _dedupe(values: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for value in values:
        if value in seen:
            continue
        seen.add(value)
        out.append(value)
    return out


class Coordinator:
    def __init__(self, database: Database):
        self.db = database

    # ---------------------------------------------------------------- config
    def put_config(self, product_id: str, alert_id: str, data: dict) -> dict:
        now = utc_now()
        with self.db.write() as conn:
            old = _one(
                conn,
                "SELECT * FROM alert_config WHERE product_id=? AND alert_id=?",
                (product_id, alert_id),
            )
            conn.execute(
                "INSERT INTO alert_config(product_id, alert_id, team_id, team_name,"
                " area_id, area_name, updated_at) VALUES (?,?,?,?,?,?,?)"
                " ON CONFLICT(product_id, alert_id) DO UPDATE SET"
                " team_id=excluded.team_id, team_name=excluded.team_name,"
                " area_id=excluded.area_id, area_name=excluded.area_name,"
                " updated_at=excluded.updated_at",
                (
                    product_id,
                    alert_id,
                    data["team_id"],
                    data.get("team_name"),
                    data["area_id"],
                    data.get("area_name"),
                    now,
                ),
            )
            incident = self._open_incident(conn, product_id)
            if incident is not None:
                # 活动信号的影响区域/责任团队可能变化：先让区域轮次追随覆盖，
                # 再调整领用，最后判断故障是否可结束。
                self._ensure_rounds(conn, incident, product_id)
                self._apply_claim_eligibility(conn, incident, product_id)
                self._reconcile(conn, incident, product_id)
            _event(
                conn,
                product_id,
                "config_updated",
                incident_id=incident["id"] if incident else None,
                detail={
                    "alert_id": alert_id,
                    "before": (
                        {"team_id": old["team_id"], "area_id": old["area_id"]}
                        if old
                        else None
                    ),
                    "after": {
                        "team_id": data["team_id"],
                        "area_id": data["area_id"],
                    },
                },
            )
            return dict(
                _one(
                    conn,
                    "SELECT * FROM alert_config WHERE product_id=? AND alert_id=?",
                    (product_id, alert_id),
                )
            )

    def delete_config(self, product_id: str, alert_id: str) -> None:
        with self.db.write() as conn:
            old = _one(
                conn,
                "SELECT * FROM alert_config WHERE product_id=? AND alert_id=?",
                (product_id, alert_id),
            )
            if old is None:
                raise _not_found(f"告警配置不存在: {product_id}/{alert_id}")
            conn.execute(
                "DELETE FROM alert_config WHERE product_id=? AND alert_id=?",
                (product_id, alert_id),
            )
            conn.execute(
                "DELETE FROM signal_state WHERE product_id=? AND alert_id=?",
                (product_id, alert_id),
            )
            incident = self._open_incident(conn, product_id)
            if incident is not None:
                self._ensure_rounds(conn, incident, product_id)
                self._apply_claim_eligibility(conn, incident, product_id)
                self._reconcile(conn, incident, product_id)
            _event(
                conn,
                product_id,
                "config_deleted",
                incident_id=incident["id"] if incident else None,
                detail={"alert_id": alert_id},
            )

    def list_configs(self, product_id: str) -> list[dict]:
        with self.db.read() as conn:
            rows = _many(
                conn,
                "SELECT c.*, s.seq AS seq, s.state AS signal_state,"
                " s.updated_at AS signal_updated_at FROM alert_config c"
                " LEFT JOIN signal_state s ON c.product_id=s.product_id"
                " AND c.alert_id=s.alert_id WHERE c.product_id=?"
                " ORDER BY c.area_id, c.alert_id",
                (product_id,),
            )
            return [dict(r) for r in rows]

    # --------------------------------------------------------------- signals
    def signal(self, product_id: str, alert_id: str, seq: int, state: str) -> dict:
        with self.db.write() as conn:
            config = self._config(conn, product_id, alert_id)
            current = _one(
                conn,
                "SELECT * FROM signal_state WHERE product_id=? AND alert_id=?",
                (product_id, alert_id),
            )
            if current is not None and seq < current["seq"]:
                # 迟到的旧序号：整条忽略，绝不回退状态。
                incident = self._latest_incident(conn, product_id)
                return {
                    "product_id": product_id,
                    "alert_id": alert_id,
                    "seq": seq,
                    "state": state,
                    "applied": False,
                    "accepted": False,
                    "note": "stale_seq_ignored",
                    "current_seq": current["seq"],
                    "current_state": current["state"],
                    "incident_id": incident["id"] if incident else None,
                    "incident_status": incident["status"] if incident else None,
                }
            if current is not None and seq == current["seq"]:
                # 序号严格单调递增；同序号是重复投递，不再改变状态。
                incident = self._latest_incident(conn, product_id)
                return {
                    "product_id": product_id,
                    "alert_id": alert_id,
                    "seq": seq,
                    "state": state,
                    "applied": False,
                    "accepted": True,
                    "note": "duplicate_seq_ignored",
                    "current_seq": current["seq"],
                    "current_state": current["state"],
                    "incident_id": incident["id"] if incident else None,
                    "incident_status": incident["status"] if incident else None,
                }
            unchanged = current is not None and current["state"] == state
            conn.execute(
                "INSERT INTO signal_state(product_id, alert_id, seq, state, updated_at)"
                " VALUES (?,?,?,?,?) ON CONFLICT(product_id, alert_id) DO UPDATE SET"
                " seq=excluded.seq, state=excluded.state, updated_at=excluded.updated_at",
                (product_id, alert_id, seq, state, utc_now()),
            )
            incident = self._open_incident(conn, product_id)
            if state == "on":
                if incident is None:
                    incident = self._open_incident_row(conn, product_id, config, seq)
                self._ensure_rounds(conn, incident, product_id)
                self._apply_claim_eligibility(conn, incident, product_id)
            elif incident is not None:
                self._ensure_rounds(conn, incident, product_id)
                self._apply_claim_eligibility(conn, incident, product_id)
            if incident is not None:
                self._reconcile(conn, incident, product_id)
            _event(
                conn,
                product_id,
                "signal",
                incident_id=incident["id"] if incident else None,
                detail={"alert_id": alert_id, "seq": seq, "state": state},
            )
            current = _one(
                conn,
                "SELECT * FROM signal_state WHERE product_id=? AND alert_id=?",
                (product_id, alert_id),
            )
            return {
                "product_id": product_id,
                "alert_id": alert_id,
                "seq": seq,
                "state": state,
                "applied": True,
                "accepted": True,
                "note": "state_unchanged" if unchanged else "applied",
                "current_seq": current["seq"],
                "current_state": current["state"],
                "incident_id": incident["id"] if incident else None,
                "incident_status": incident["status"] if incident else None,
            }

    def _config(self, conn: sqlite3.Connection, product_id: str, alert_id: str) -> sqlite3.Row:
        row = _one(
            conn,
            "SELECT * FROM alert_config WHERE product_id=? AND alert_id=?",
            (product_id, alert_id),
        )
        if row is None:
            raise _not_found(f"告警未配置: {product_id}/{alert_id}")
        return row

    def _open_incident(self, conn: sqlite3.Connection, product_id: str) -> Optional[sqlite3.Row]:
        return _one(
            conn,
            "SELECT * FROM incident WHERE product_id=? AND status='open'",
            (product_id,),
        )

    def _latest_incident(self, conn: sqlite3.Connection, product_id: str) -> Optional[sqlite3.Row]:
        return _one(
            conn,
            "SELECT * FROM incident WHERE product_id=? ORDER BY id DESC LIMIT 1",
            (product_id,),
        )

    def _open_incident_row(
        self,
        conn: sqlite3.Connection,
        product_id: str,
        config: sqlite3.Row,
        seq: int,
    ) -> sqlite3.Row:
        now = utc_now()
        incident_id = conn.execute(
            "INSERT INTO incident(product_id, status, opened_at, opened_by_alert,"
            " opened_by_seq) VALUES (?,?,?,?,?)",
            (product_id, "open", now, config["alert_id"], seq),
        ).lastrowid
        _event(
            conn,
            product_id,
            "incident_opened",
            incident_id=incident_id,
            detail={"alert_id": config["alert_id"], "seq": seq},
        )
        # 新故障立即按当前依赖拓扑评估对其他产品的影响。
        _recompute_impacts(conn, now, IMPACT_INCIDENT_OPENED)
        return _one(conn, "SELECT * FROM incident WHERE id=?", (incident_id,))

    def _active_alerts(self, conn: sqlite3.Connection, product_id: str) -> list[sqlite3.Row]:
        return _many(
            conn,
            "SELECT c.*, s.seq AS seq FROM alert_config c"
            " JOIN signal_state s ON c.product_id=s.product_id"
            " AND c.alert_id=s.alert_id WHERE c.product_id=? AND s.state='on'"
            " ORDER BY c.area_id, c.alert_id",
            (product_id,),
        )

    def _coverage(self, conn: sqlite3.Connection, product_id: str, area_id: str) -> list[sqlite3.Row]:
        return _many(
            conn,
            "SELECT c.*, s.seq AS seq FROM alert_config c"
            " JOIN signal_state s ON c.product_id=s.product_id"
            " AND c.alert_id=s.alert_id WHERE c.product_id=? AND c.area_id=?"
            " AND s.state='on' ORDER BY c.alert_id",
            (product_id, area_id),
        )

    def _eligible_teams(self, conn: sqlite3.Connection, product_id: str, area_id: str) -> set[str]:
        return {r["team_id"] for r in self._coverage(conn, product_id, area_id)}

    # ----------------------------------------------------------------- areas
    def _current_round(self, conn: sqlite3.Connection, incident_id: int, area_id: str) -> Optional[sqlite3.Row]:
        return _one(
            conn,
            "SELECT * FROM area_round WHERE incident_id=? AND area_id=?"
            " AND status IN ('active','awaiting_confirmation')"
            " ORDER BY round_no DESC LIMIT 1",
            (incident_id, area_id),
        )

    def _latest_round(self, conn: sqlite3.Connection, incident_id: int, area_id: str) -> Optional[sqlite3.Row]:
        return _one(
            conn,
            "SELECT * FROM area_round WHERE incident_id=? AND area_id=?"
            " ORDER BY round_no DESC LIMIT 1",
            (incident_id, area_id),
        )

    def _new_round(
        self,
        conn: sqlite3.Connection,
        incident: sqlite3.Row,
        area_id: str,
        area_name: Optional[str],
        coverage: list[sqlite3.Row],
    ) -> sqlite3.Row:
        latest = self._latest_round(conn, incident["id"], area_id)
        round_no = latest["round_no"] + 1 if latest else 1
        now = utc_now()
        round_id = conn.execute(
            "INSERT INTO area_round(incident_id, area_id, area_name, round_no, status,"
            " created_at, updated_at) VALUES (?,?,?,?,?,?,?)",
            (incident["id"], area_id, area_name, round_no, ACTIVE, now, now),
        ).lastrowid
        _event(
            conn,
            incident["product_id"],
            "round_opened",
            incident_id=incident["id"],
            area_id=area_id,
            round_id=round_id,
            detail={
                "round_no": round_no,
                "coverage": [r["alert_id"] for r in coverage] if coverage else [],
            },
        )
        return _one(conn, "SELECT * FROM area_round WHERE id=?", (round_id,))

    def _ensure_rounds(self, conn: sqlite3.Connection, incident: sqlite3.Row, product_id: str) -> None:
        coverage_by_area: dict[str, list[sqlite3.Row]] = {}
        for row in self._active_alerts(conn, product_id):
            coverage_by_area.setdefault(row["area_id"], []).append(row)

        for area_id, coverage in coverage_by_area.items():
            current = self._current_round(conn, incident["id"], area_id)
            if current is None:
                # 该区域此前没有当前轮（全新、或上一轮已确认）。同一故障中
                # 已确认区域再次出现活动信号时，必须开启新一轮。
                self._new_round(
                    conn, incident, area_id, coverage[0]["area_name"], coverage
                )
            elif current["status"] == AWAITING:
                # 覆盖清零后还没确认就又有信号：同一轮继续响应。
                self._reopen(conn, incident, current)

        for round_row in _many(
            conn,
            "SELECT * FROM area_round WHERE incident_id=?"
            " AND status IN ('active','awaiting_confirmation')",
            (incident["id"],),
        ):
            if round_row["area_id"] in coverage_by_area:
                continue
            self._recover(conn, incident, round_row)

    def _reopen(self, conn: sqlite3.Connection, incident: sqlite3.Row, round_row: sqlite3.Row) -> None:
        conn.execute(
            "UPDATE area_round SET status=?, updated_at=? WHERE id=?",
            (ACTIVE, utc_now(), round_row["id"]),
        )
        _event(
            conn,
            incident["product_id"],
            "round_resumed",
            incident_id=incident["id"],
            area_id=round_row["area_id"],
            round_id=round_row["id"],
            detail={"round_no": round_row["round_no"]},
        )

    def _recover(self, conn: sqlite3.Connection, incident: sqlite3.Row, round_row: sqlite3.Row) -> None:
        if round_row["status"] == AWAITING:
            return
        now = utc_now()
        claim = _one(
            conn,
            "SELECT * FROM claim WHERE round_id=? AND status='active'",
            (round_row["id"],),
        )
        if claim is None:
            # 没有受理中的团队，但本轮曾经被受理过（例如责任变化撤下原
            # 受理）：按“已受理区域须完成交接结案”保留待确认，由最后一位
            # 受理者确认；从未受理过的区域才自动结束。
            claim = _one(
                conn,
                "SELECT * FROM claim WHERE round_id=? ORDER BY id DESC LIMIT 1",
                (round_row["id"],),
            )
        if claim is None:
            conn.execute(
                "UPDATE area_round SET status=?, updated_at=?, auto_ended_at=? WHERE id=?",
                (AUTO_ENDED, now, now, round_row["id"]),
            )
            _event(
                conn,
                incident["product_id"],
                "area_auto_ended",
                incident_id=incident["id"],
                area_id=round_row["area_id"],
                round_id=round_row["id"],
                detail={"round_no": round_row["round_no"]},
            )
            return
        # 区域清零后，只有最后一位受理者能确认结案。
        conn.execute(
            "UPDATE area_round SET status=?, updated_at=?, last_accepter_team=?,"
            " last_accepter_claim_id=? WHERE id=?",
            (AWAITING, now, claim["team_id"], claim["id"], round_row["id"]),
        )
        _event(
            conn,
            incident["product_id"],
            "area_recovered",
            incident_id=incident["id"],
            area_id=round_row["area_id"],
            round_id=round_row["id"],
            team_id=claim["team_id"],
            detail={"round_no": round_row["round_no"], "accepter": claim["team_id"]},
        )

    def _apply_claim_eligibility(
        self, conn: sqlite3.Connection, incident: sqlite3.Row, product_id: str
    ) -> None:
        """仍有活动覆盖时，责任变化撤去原团队资格则撤下其受理。

        原领用记录、排查事实都保留在库中；区域变为待接手，当前有权团队
        可重新领用且无需重复登记旧排查。已恢复待确认的轮次不在此处改动，
        其确认权归最后受理者。
        """
        for round_row in _many(
            conn,
            "SELECT * FROM area_round WHERE incident_id=? AND status='active'",
            (incident["id"],),
        ):
            if not self._coverage(conn, product_id, round_row["area_id"]):
                continue
            claim = _one(
                conn,
                "SELECT * FROM claim WHERE round_id=? AND status='active'",
                (round_row["id"],),
            )
            if claim is None:
                continue
            eligible = self._eligible_teams(conn, product_id, round_row["area_id"])
            if claim["team_id"] in eligible:
                continue
            now = utc_now()
            conn.execute(
                "UPDATE claim SET status='revoked', ended_at=?, revoked_reason=?"
                " WHERE id=?",
                ("assignment_changed", now, claim["id"]),
            )
            _event(
                conn,
                product_id,
                "claim_revoked",
                incident_id=incident["id"],
                area_id=round_row["area_id"],
                round_id=round_row["id"],
                team_id=claim["team_id"],
                detail={
                    "reason": "assignment_changed",
                    "eligible": sorted(eligible),
                    "claim_id": claim["id"],
                },
            )

    def _reconcile(
        self, conn: sqlite3.Connection, incident: sqlite3.Row, product_id: str
    ) -> None:
        if incident["status"] != "open":
            return
        if _count(
            conn,
            "SELECT COUNT(*) FROM area_round WHERE incident_id=?"
            " AND status IN ('active','awaiting_confirmation')",
            (incident["id"],),
        ):
            return
        if self._active_alerts(conn, product_id):
            return
        now = utc_now()
        conn.execute(
            "UPDATE incident SET status='ended', ended_at=? WHERE id=?",
            (now, incident["id"]),
        )
        _event(
            conn,
            product_id,
            "incident_ended",
            incident_id=incident["id"],
            detail={"ended_at": now},
        )
        # 故障结束：以它为根的全部影响时段关闭；其他活动故障造成的影响保留。
        _recompute_impacts(conn, now, IMPACT_INCIDENT_ENDED)

    # ---------------------------------------------------------------- claims
    def claim(
        self, product_id: str, area_id: str, team_id: str, operator: Optional[str]
    ) -> dict:
        with self.db.write() as conn:
            incident = self._open_incident(conn, product_id)
            if incident is None:
                raise _conflict("incident_not_open", "当前没有进行中的故障，无法领用")
            current = self._current_round(conn, incident["id"], area_id)
            if current is None:
                raise _not_found(f"区域不在本次故障中: {area_id}")
            if current["status"] == AWAITING:
                raise _conflict(
                    "area_recovered_awaiting_confirmation",
                    "区域已恢复、暂无活动信号覆盖，只能由最后受理者确认结案",
                )
            coverage = self._coverage(conn, product_id, area_id)
            if not coverage:
                raise _conflict(
                    "area_not_covered", "区域当前没有被活动信号覆盖，不能领用"
                )
            eligible = {r["team_id"] for r in coverage}
            if team_id not in eligible:
                raise _forbidden(
                    "team_not_eligible",
                    f"团队 {team_id} 当前无权处理区域 {area_id}",
                )
            active_claim = _one(
                conn,
                "SELECT * FROM claim WHERE round_id=? AND status='active'",
                (current["id"],),
            )
            if active_claim is not None:
                # 同一轮响应只能一队领；需要换队时必须先因责任变化撤下原受理。
                raise _conflict(
                    "round_already_claimed",
                    f"区域 {area_id} 本轮已由团队 {active_claim['team_id']} 受理",
                )
            previous = _one(
                conn,
                "SELECT * FROM claim WHERE round_id=? AND status='revoked'"
                " ORDER BY id DESC LIMIT 1",
                (current["id"],),
            )
            now = utc_now()
            claim_id = conn.execute(
                "INSERT INTO claim(round_id, team_id, operator, status, claimed_at,"
                " previous_team, revision) VALUES (?,?,?,?,?,?,?)",
                (
                    current["id"],
                    team_id,
                    operator,
                    "active",
                    now,
                    previous["team_id"] if previous else None,
                    self._next_claim_revision(conn, current["id"]),
                ),
            ).lastrowid
            _event(
                conn,
                product_id,
                "claim_taken" if previous is None else "claim_assumed",
                incident_id=incident["id"],
                area_id=area_id,
                round_id=current["id"],
                team_id=team_id,
                detail={
                    "claim_id": claim_id,
                    "previous_team": previous["team_id"] if previous else None,
                    "operator": operator,
                },
            )
            return {
                "claim_id": claim_id,
                "area_id": area_id,
                "round_no": current["round_no"],
                "team_id": team_id,
                "operator": operator,
                "claimed_at": now,
                "takeover": previous is not None,
                "previous_accepter": previous["team_id"] if previous else None,
            }

    def _next_claim_revision(self, conn: sqlite3.Connection, round_id: int) -> int:
        return _count(conn, "SELECT COALESCE(MAX(revision),0)+1 FROM claim WHERE round_id=?", (round_id,))

    def add_finding(
        self,
        product_id: str,
        area_id: str,
        text: str,
        team_id: Optional[str],
        operator: Optional[str],
    ) -> dict:
        with self.db.write() as conn:
            incident = self._open_incident(conn, product_id)
            if incident is None:
                raise _conflict("incident_not_open", "当前没有进行中的故障")
            current = self._current_round(conn, incident["id"], area_id)
            if current is None:
                raise _not_found(f"区域不在本次故障中: {area_id}")
            active_claim = _one(
                conn,
                "SELECT * FROM claim WHERE round_id=? AND status='active'",
                (current["id"],),
            )
            if team_id is None:
                if active_claim is None:
                    raise _conflict(
                        "no_active_claim",
                        "区域当前没有受理团队；请显式提供登记排查事实的团队",
                    )
                team_id = active_claim["team_id"]
            allowed = team_id in self._eligible_teams(conn, product_id, area_id)
            if active_claim is not None and active_claim["team_id"] == team_id:
                allowed = True
            if not allowed:
                raise _forbidden(
                    "team_not_eligible",
                    f"团队 {team_id} 当前无权在区域 {area_id} 登记排查事实",
                )
            created = utc_now()
            finding_id = conn.execute(
                "INSERT INTO finding(round_id, claim_id, team_id, operator, text,"
                " created_at, revision) VALUES (?,?,?,?,?,?,?)",
                (
                    current["id"],
                    active_claim["id"] if active_claim else None,
                    team_id,
                    operator,
                    text,
                    created,
                    _count(
                        conn,
                        "SELECT COALESCE(MAX(revision),0)+1 FROM finding WHERE round_id=?",
                        (current["id"],),
                    ),
                ),
            ).lastrowid
            _event(
                conn,
                product_id,
                "finding_added",
                incident_id=incident["id"],
                area_id=area_id,
                round_id=current["id"],
                team_id=team_id,
                detail={
                    "finding_id": finding_id,
                    "claim_id": active_claim["id"] if active_claim else None,
                },
            )
            return {
                "finding_id": finding_id,
                "area_id": area_id,
                "round_no": current["round_no"],
                "claim_id": active_claim["id"] if active_claim else None,
                "team_id": team_id,
                "operator": operator,
                "text": text,
                "created_at": created,
            }

    # ---------------------------------------------------------- confirmation
    def confirm(
        self,
        product_id: str,
        area_id: str,
        team_id: str,
        operator: Optional[str],
        receipt: Optional[str],
        round_no: Optional[int],
    ) -> dict:
        with self.db.write() as conn:
            incident = self._open_incident(conn, product_id)
            if incident is None:
                raise _conflict("incident_not_open", "当前没有进行中的故障，无法确认结案")
            current = self._current_round(conn, incident["id"], area_id)
            if current is None:
                latest = self._latest_round(conn, incident["id"], area_id)
                if latest is None:
                    raise _not_found(f"区域不在本次故障中: {area_id}")
                if latest["status"] == CONFIRMED:
                    if receipt is not None and latest["receipt"] == receipt:
                        raise _conflict(
                            "round_already_confirmed",
                            "该回执已用于关闭本轮；旧回执不能关闭新一轮",
                        )
                    raise _conflict(
                        "round_confirmed",
                        "该区域本轮已结案；若又出现活动信号，请处理新一轮",
                    )
                raise _conflict(
                    "round_auto_ended",
                    "该区域本轮无人受理、已自动结束",
                )
            if receipt is not None:
                used = _one(
                    conn,
                    "SELECT * FROM area_round WHERE receipt=?",
                    (receipt,),
                )
                if used is not None and used["id"] != current["id"]:
                    # 旧回执不能关掉新一轮（包括新故障里的新一轮）。
                    raise _conflict(
                        "stale_receipt",
                        "该回执已用于关闭其他轮次，不能关闭当前轮次",
                    )
            if round_no is not None and round_no != current["round_no"]:
                raise _conflict(
                    "stale_round",
                    f"旧轮次回执不能关闭当前轮次（current={current['round_no']}）",
                )
            if self._coverage(conn, product_id, area_id):
                raise _conflict(
                    "area_still_covered",
                    f"区域 {area_id} 仍有活动信号覆盖，不能结案",
                )
            if current["status"] != AWAITING:
                raise _conflict("area_still_active", "区域尚未进入已恢复待确认状态")
            active_claim = _one(
                conn,
                "SELECT * FROM claim WHERE round_id=? AND status='active'",
                (current["id"],),
            )
            # 允许的最后确认者：当前受理中的团队；若责任变化撤下了原受理且
            # 无人接手，则本轮最后一位受理者保留结案回执权（覆盖清零后只
            # 剩确认，不存在继续办理）。
            last_claim = _one(
                conn,
                "SELECT * FROM claim WHERE round_id=? ORDER BY id DESC LIMIT 1",
                (current["id"],),
            )
            confirmer = active_claim or last_claim
            if confirmer is None:
                raise _conflict("no_active_claim", "该区域没有受理过的团队，无法确认结案")
            if confirmer["team_id"] != team_id:
                raise _forbidden(
                    "last_accepter_only",
                    f"只有最后一位受理者 {confirmer['team_id']} 能确认结案",
                )
            if current["last_accepter_claim_id"] not in (None, confirmer["id"]):
                raise _conflict("accepter_changed", "受理者已变化，需由新的受理者确认")
            if receipt is not None and current["receipt"] == receipt:
                raise _conflict("round_already_confirmed", "本轮已用该回执结案")
            now = utc_now()
            new_receipt = f"R{current['id']}-{secrets.token_hex(6)}"
            conn.execute(
                "UPDATE area_round SET status=?, updated_at=?, confirmed_at=?,"
                " receipt=?, last_accepter_team=?, last_accepter_claim_id=? WHERE id=?",
                (
                    CONFIRMED,
                    now,
                    now,
                    new_receipt,
                    confirmer["team_id"],
                    confirmer["id"],
                    current["id"],
                ),
            )
            conn.execute(
                "UPDATE claim SET status='confirmed', ended_at=? WHERE id=?",
                (now, confirmer["id"]),
            )
            _event(
                conn,
                product_id,
                "area_confirmed",
                incident_id=incident["id"],
                area_id=area_id,
                round_id=current["id"],
                team_id=team_id,
                detail={
                    "receipt": new_receipt,
                    "round_no": current["round_no"],
                    "operator": operator,
                },
            )
            self._reconcile(conn, incident, product_id)
            still_open = self._open_incident(conn, product_id)
            return {
                "product_id": product_id,
                "area": self._area_view(conn, incident, area_id),
                "receipt": new_receipt,
                "incident_status": "ended" if still_open is None else "open",
                "incident_ended": still_open is None,
            }

    # ------------------------------------------------------------------ views
    def _area_view(
        self, conn: sqlite3.Connection, incident: sqlite3.Row, area_id: str
    ) -> dict:
        product_id = incident["product_id"]
        current = self._current_round(conn, incident["id"], area_id)
        if current is None:
            current = self._latest_round(conn, incident["id"], area_id)
        if current is None:
            raise _not_found(f"区域不在本次故障中: {area_id}")
        coverage = self._coverage(conn, product_id, area_id)
        eligible = sorted({r["team_id"] for r in coverage})
        configured = _many(
            conn,
            "SELECT c.alert_id, s.state AS signal_state FROM alert_config c"
            " LEFT JOIN signal_state s ON c.product_id=s.product_id"
            " AND c.alert_id=s.alert_id WHERE c.product_id=? AND c.area_id=?"
            " ORDER BY c.alert_id",
            (product_id, area_id),
        )
        active_claim = _one(
            conn,
            "SELECT * FROM claim WHERE round_id=? AND status='active'",
            (current["id"],),
        )
        claims_in_round = _many(
            conn,
            "SELECT * FROM claim WHERE round_id=? ORDER BY id",
            (current["id"],),
        )
        revoked = [c for c in claims_in_round if c["status"] == "revoked"]
        previous_accepter = revoked[-1]["team_id"] if revoked else None
        awaiting = current["status"] == AWAITING
        claimable = bool(
            current["status"] == ACTIVE
            and coverage
            and active_claim is None
        )
        handover_required = bool(
            current["status"] == ACTIVE and active_claim is None and revoked
        )
        if current["status"] == CONFIRMED:
            duty = "confirmed"
        elif current["status"] == AUTO_ENDED:
            duty = "auto_ended"
        elif awaiting:
            duty = "awaiting_confirmation"
        elif active_claim is not None:
            duty = "claimed"
        elif handover_required:
            duty = "takeover_required"
        else:
            duty = "unclaimed"
        return {
            "product_id": product_id,
            "incident_id": incident["id"],
            "area_id": area_id,
            "area_name": current["area_name"],
            "round_id": current["id"],
            "round_no": current["round_no"],
            "round_created_at": current["created_at"],
            "status": current["status"],
            "duty_status": duty,
            "has_active_coverage": bool(coverage),
            "alert_ids": [r["alert_id"] for r in configured],
            "active_alert_ids": [r["alert_id"] for r in coverage],
            "eligible_teams": eligible,
            "claimant": active_claim["team_id"] if active_claim else None,
            "claim_id": active_claim["id"] if active_claim else None,
            "claim_status": "active" if active_claim else None,
            "last_accepter": current["last_accepter_team"],
            "last_accepter_claim_id": current["last_accepter_claim_id"],
            "previous_accepter": previous_accepter,
            "handover_required": handover_required,
            "claimable": claimable,
            "awaiting_confirmation": awaiting,
            "recovered_awaiting_confirmation": awaiting,
            "receipt": current["receipt"],
            "claim_count": len(claims_in_round),
            "findings_count": _count(
                conn, "SELECT COUNT(*) FROM finding WHERE round_id=?", (current["id"],)
            ),
            "confirmed_at": current["confirmed_at"],
            "auto_ended_at": current["auto_ended_at"],
        }

    def incident_view(self, product_id: str) -> dict:
        with self.db.read() as conn:
            return self._incident_view(conn, product_id)

    def _incident_view(self, conn: sqlite3.Connection, product_id: str) -> dict:
        incident = self._open_incident(conn, product_id)
        if incident is None:
            incident = self._latest_incident(conn, product_id)
        active = self._active_alerts(conn, product_id)
        incident_count = _count(
            conn, "SELECT COUNT(*) FROM incident WHERE product_id=?", (product_id,)
        )
        if incident is None:
            return {
                "product_id": product_id,
                "status": "none",
                "incident_id": None,
                "opened_at": None,
                "ended_at": None,
                "ended": True,
                "active_signal_count": len(active),
                "all_signals_off": not active,
                "areas": [],
                "queue": [],
                "pending_confirmation": [],
                "auto_ended_areas": [],
                "confirmed_areas": [],
                "incident_count": incident_count,
            }
        area_ids = sorted(
            {
                r["area_id"]
                for r in _many(
                    conn,
                    "SELECT area_id FROM area_round WHERE incident_id=?",
                    (incident["id"],),
                )
            }
        )
        views = [self._area_view(conn, incident, a) for a in area_ids]
        ended = incident["status"] == "ended"
        open_views = [v for v in views if v["status"] in OPEN_ROUND_STATUSES]
        return {
            "product_id": product_id,
            "status": incident["status"],
            "incident_id": incident["id"],
            "opened_at": incident["opened_at"],
            "ended_at": incident["ended_at"],
            "ended": ended,
            "active_signal_count": len(active),
            "all_signals_off": not active,
            "areas": views,
            "queue": [v for v in open_views if v["status"] == ACTIVE and v["claimable"]],
            "pending_confirmation": [v for v in open_views if v["awaiting_confirmation"]],
            "auto_ended_areas": [v["area_id"] for v in views if v["status"] == AUTO_ENDED],
            "confirmed_areas": [v["area_id"] for v in views if v["status"] == CONFIRMED],
            "incident_count": incident_count,
        }

    def queue_view(self, product_id: str) -> dict:
        view = self.incident_view(product_id)
        return {
            "product_id": product_id,
            "incident_id": view["incident_id"],
            "incident_status": view["status"],
            "ended": view["ended"],
            "queue": view["queue"],
            "pending_confirmation": view["pending_confirmation"],
            "handover_required": [
                v for v in view["areas"]
                if v["status"] == ACTIVE and v["handover_required"]
            ],
        }

    def teams_view(self, product_id: str) -> dict:
        view = self.incident_view(product_id)
        teams_by_area: dict[str, list[str]] = {}
        claimable_by_area: dict[str, list[str]] = {}
        claimed_by_area: dict[str, str] = {}
        queue_by_team: dict[str, list[str]] = {}
        for v in view["areas"]:
            teams_by_area[v["area_id"]] = v["eligible_teams"]
            if v["status"] == ACTIVE and v["has_active_coverage"]:
                claimable_by_area[v["area_id"]] = v["eligible_teams"]
                for team in v["eligible_teams"]:
                    queue_by_team.setdefault(team, []).append(v["area_id"])
            if v["status"] == ACTIVE and v["claimant"]:
                claimed_by_area[v["area_id"]] = v["claimant"]
        # 已被领用的区域不再出现在“可领”列表里，避免重复派单。
        for v in view["areas"]:
            if v["status"] == ACTIVE and v["claimant"]:
                claimable_by_area.pop(v["area_id"], None)
                for team in list(queue_by_team):
                    if v["area_id"] in queue_by_team[team]:
                        queue_by_team[team].remove(v["area_id"])
        return {
            "product_id": product_id,
            "incident_id": view["incident_id"],
            "incident_status": view["status"],
            "teams_by_area": teams_by_area,
            "claimable_by_area": claimable_by_area,
            "claimed_by_area": claimed_by_area,
            "queue_by_team": queue_by_team,
            "all_claimable_teams": sorted(queue_by_team),
        }

    def area_detail(self, product_id: str, area_id: str) -> dict:
        with self.db.read() as conn:
            incident = self._open_incident(conn, product_id)
            if incident is None:
                incident = self._latest_incident(conn, product_id)
            if incident is None:
                raise _not_found("该产品尚无故障")
            rounds = _many(
                conn,
                "SELECT * FROM area_round WHERE incident_id=? AND area_id=?"
                " ORDER BY round_no",
                (incident["id"], area_id),
            )
            if not rounds:
                raise _not_found(f"区域不在本次故障中: {area_id}")
            current = self._current_round(conn, incident["id"], area_id)
            base = self._area_view(conn, incident, area_id)
            history = []
            for r in rounds:
                claim_count = _count(
                    conn, "SELECT COUNT(*) FROM claim WHERE round_id=?", (r["id"],)
                )
                finding_count = _count(
                    conn, "SELECT COUNT(*) FROM finding WHERE round_id=?", (r["id"],)
                )
                history.append(
                    {
                        "round_id": r["id"],
                        "incident_id": incident["id"],
                        "area_id": area_id,
                        "area_name": r["area_name"],
                        "round_no": r["round_no"],
                        "status": r["status"],
                        "duty_status": (
                            base["duty_status"]
                            if current and current["id"] == r["id"]
                            else "confirmed"
                            if r["status"] == CONFIRMED
                            else "auto_ended"
                            if r["status"] == AUTO_ENDED
                            else "unclaimed"
                        ),
                        "receipt": r["receipt"],
                        "last_accepter": r["last_accepter_team"],
                        "claim_count": claim_count,
                        "findings_count": finding_count,
                        "created_at": r["created_at"],
                        "updated_at": r["updated_at"],
                        "confirmed_at": r["confirmed_at"],
                        "auto_ended_at": r["auto_ended_at"],
                        "is_current": bool(current and current["id"] == r["id"]),
                    }
                )
            findings = [
                {
                    "finding_id": row["id"],
                    "area_id": area_id,
                    "round_no": row["round_no"],
                    "claim_id": row["claim_id"],
                    "team_id": row["team_id"],
                    "operator": row["operator"],
                    "text": row["text"],
                    "created_at": row["created_at"],
                }
                for row in _many(
                    conn,
                    "SELECT f.*, r.round_no FROM finding f"
                    " JOIN area_round r ON f.round_id=r.id"
                    " WHERE r.incident_id=? AND r.area_id=? ORDER BY f.id",
                    (incident["id"], area_id),
                )
            ]
            claims = [
                {
                    "claim_id": row["id"],
                    "round_no": row["round_no"],
                    "team_id": row["team_id"],
                    "operator": row["operator"],
                    "status": row["status"],
                    "claimed_at": row["claimed_at"],
                    "ended_at": row["ended_at"],
                    "revoked_reason": row["revoked_reason"],
                    "previous_team": row["previous_team"],
                }
                for row in _many(
                    conn,
                    "SELECT c.*, r.round_no FROM claim c"
                    " JOIN area_round r ON c.round_id=r.id"
                    " WHERE r.incident_id=? AND r.area_id=? ORDER BY c.id",
                    (incident["id"], area_id),
                )
            ]
            base["history"] = history
            base["findings"] = findings
            base["claims"] = claims
            return base

    def events(self, product_id: str, limit: int = 100) -> list[dict]:
        with self.db.read() as conn:
            rows = _many(
                conn,
                "SELECT * FROM event WHERE product_id=? ORDER BY id DESC LIMIT ?",
                (product_id, limit),
            )
            return [
                {
                    "event_id": r["id"],
                    "product_id": r["product_id"],
                    "incident_id": r["incident_id"],
                    "area_id": r["area_id"],
                    "round_id": r["round_id"],
                    "kind": r["kind"],
                    "team_id": r["team_id"],
                    "detail": r["detail"],
                    "created_at": r["created_at"],
                }
                for r in rows
            ]

    def check(self, product_id: str, product_version: str) -> dict:
        """只读一致性检查：直接核对核心不变量，供值班排查。"""
        with self.db.read() as conn:
            problems: list[str] = []
            open_incident = self._open_incident(conn, product_id)
            active_alerts = self._active_alerts(conn, product_id)

            # 同一时刻最多一个进行中的故障由部分唯一索引兜底，这里再确认。
            open_count = _count(
                conn,
                "SELECT COUNT(*) FROM incident WHERE product_id=? AND status='open'",
                (product_id,),
            )
            if open_count > 1:
                problems.append(f"{open_count} open incidents for product")
            if open_incident is not None and active_alerts:
                # 有活动信号时故障必须存在（由 signal 逻辑保证）。
                pass
            if open_incident is None and active_alerts:
                problems.append("active signals without an open incident")

            if open_incident is not None:
                for area_id in {
                    r["area_id"]
                    for r in _many(
                        conn,
                        "SELECT area_id FROM area_round WHERE incident_id=?"
                        " AND status IN ('active','awaiting_confirmation')",
                        (open_incident["id"],),
                    )
                }:
                    coverage = self._coverage(conn, product_id, area_id)
                    rounds = _many(
                        conn,
                        "SELECT * FROM area_round WHERE incident_id=? AND area_id=?"
                        " AND status IN ('active','awaiting_confirmation')",
                        (open_incident["id"], area_id),
                    )
                    if len(rounds) > 1:
                        problems.append(f"{area_id}: multiple current rounds")
                    if coverage and rounds and rounds[0]["status"] != ACTIVE:
                        problems.append(
                            f"{area_id}: active coverage but round is {rounds[0]['status']}"
                        )
                    if not coverage and rounds and rounds[0]["status"] != AWAITING:
                        # 覆盖清零后要么待确认、要么自动结束；active 是异常的。
                        problems.append(
                            f"{area_id}: no coverage but round is {rounds[0]['status']}"
                        )
                    claim_count = _count(
                        conn,
                        "SELECT COUNT(*) FROM claim WHERE round_id=?"
                        " AND status='active'",
                        (rounds[0]["id"],),
                    ) if rounds else 0
                    if claim_count > 1:
                        problems.append(f"{area_id}: multiple active claims")
                    if rounds and rounds[0]["status"] == AWAITING and claim_count == 0:
                        problems.append(f"{area_id}: awaiting without claimant")
                    if rounds and rounds[0]["status"] == CONFIRMED and not rounds[0]["receipt"]:
                        problems.append(f"{area_id}: confirmed without receipt")

                # 故障已结束却仍有活动信号 / 仍有未收尾轮次
                ended = [
                    r for r in _many(
                        conn,
                        "SELECT * FROM incident WHERE product_id=? AND status='ended'"
                        " ORDER BY id DESC LIMIT 1",
                        (product_id,),
                    )
                ]
                if ended and _count(
                    conn,
                    "SELECT COUNT(*) FROM area_round WHERE incident_id=?"
                    " AND status IN ('active','awaiting_confirmation')",
                    (ended[0]["id"],),
                ):
                    problems.append("ended incident still has open rounds")

            # 被活动信号覆盖的区域绝不能停留在“已确认”轮次：必须已有新一轮。
            for row in active_alerts:
                for rnd in _many(
                    conn,
                    "SELECT r.* FROM area_round r JOIN incident i ON r.incident_id=i.id"
                    " WHERE i.status='open' AND r.area_id=? AND r.status='confirmed'"
                    " AND NOT EXISTS ("
                    "   SELECT 1 FROM area_round cur WHERE cur.incident_id=r.incident_id"
                    "   AND cur.area_id=r.area_id"
                    "   AND cur.status IN ('active','awaiting_confirmation'))",
                    (row["area_id"],),
                ):
                    problems.append(
                        f"{row['area_id']}: confirmed while signal {row['alert_id']} active"
                    )

            # 影响时段不变量：
            # 1) 开放时段的根故障必须仍在进行；
            # 2) 开放时段必须仍存在从受影响产品到根产品的依赖路径；
            # 3) 本产品开放故障的每个（传递）依赖者都必须已有开放时段。
            dependents_of = _dependents_index(_dependency_edges(conn))
            for period in _many(
                conn,
                "SELECT * FROM impact_period WHERE product_id=?"
                " AND ended_at IS NULL",
                (product_id,),
            ):
                root_incident = _one(
                    conn, "SELECT * FROM incident WHERE id=?", (period["incident_id"],)
                )
                if (
                    root_incident is None
                    or root_incident["status"] != "open"
                    or root_incident["product_id"] != period["root_product_id"]
                ):
                    problems.append(
                        f"impact {period['id']}: root incident not open"
                    )
                    continue
                reachable = _reachable_dependents(dependents_of, period["root_product_id"])
                if product_id not in reachable:
                    problems.append(
                        f"impact {period['id']}: dependency path to"
                        f" {period['root_product_id']} no longer exists"
                    )
            for incident_row in _many(
                conn,
                "SELECT id, product_id FROM incident WHERE product_id=?"
                " AND status='open'",
                (product_id,),
            ):
                for dependent in _reachable_dependents(dependents_of, product_id):
                    missing = _one(
                        conn,
                        "SELECT 1 FROM impact_period WHERE product_id=?"
                        " AND root_product_id=? AND incident_id=? AND ended_at IS NULL",
                        (dependent, product_id, incident_row["id"]),
                    )
                    if missing is None:
                        problems.append(
                            f"incident {incident_row['id']}: missing open impact"
                            f" for dependent {dependent}"
                        )

            view = self._incident_view(conn, product_id)
            return {
                "product_id": product_id,
                "version": product_version,
                "incident_status": view["status"],
                "problems": problems,
            }


class DependencyCoordinator:
    """服务依赖拓扑维护与故障影响查询。

    与告警/故障、割接共用同一个 Database 与写锁：批量依赖变更、故障开立/
    结束都在 BEGIN IMMEDIATE 下串行提交，影响重估与触发它的变更在同一事务
    内完成，因此影响时段与拓扑、故障状态始终一致。
    """

    def __init__(self, database: Database):
        self.db = database

    # ------------------------------------------------------------- 依赖维护
    def apply_batch(self, data: dict) -> dict:
        """整批应用依赖变更：全部生效或全部不生效。

        结果边集合 = (当前边 − remove) ∪ add；同一批里先删后加。校验（产品
        存在、无环）全部通过才写入任何一条边；随后立即重估所有活动故障的
        影响。重复添加/删除不存在的边是幂等空操作。
        """
        adds = [(e["dependent"], e["dependency"]) for e in data.get("add") or []]
        removes = [(e["dependent"], e["dependency"]) for e in data.get("remove") or []]
        with self.db.write() as conn:
            known = self._known_products(conn)
            # 只校验新增边：删除边只会收缩拓扑（不可能成环），且必须允许清理
            # 那些端点产品后来已删除全部告警配置的旧边。
            unknown = sorted({p for edge in adds for p in edge} - known)
            if unknown:
                raise DomainError(
                    404,
                    "unknown_product",
                    "依赖关系只能连接已存在的产品（有告警配置或故障记录）",
                    {"unknown_products": unknown},
                )
            current = {
                (row["dependent_product"], row["dependency_product"])
                for row in _dependency_edges(conn)
            }
            new_edges = (current - set(removes)) | set(adds)
            cycle = _find_cycle(new_edges)
            if cycle is not None:
                raise _conflict(
                    "dependency_cycle",
                    "依赖变更会形成循环依赖，整批变更已拒绝",
                    {"cycle": cycle},
                )
            actually_removed = sorted(current & set(removes))
            actually_added = sorted(set(adds) - current)
            now = utc_now()
            for dependent, dependency in actually_removed:
                conn.execute(
                    "DELETE FROM dependency_edge WHERE dependent_product=?"
                    " AND dependency_product=?",
                    (dependent, dependency),
                )
            for dependent, dependency in actually_added:
                conn.execute(
                    "INSERT INTO dependency_edge(dependent_product,"
                    " dependency_product, created_at) VALUES (?,?,?)",
                    (dependent, dependency, now),
                )
            # 拓扑变化立即重估所有活动故障的直接及传递影响。
            stats = _recompute_impacts(conn, utc_now(), IMPACT_TOPOLOGY_CHANGED)
            for action, edges in (("added", actually_added), ("removed", actually_removed)):
                for dependent, dependency in edges:
                    for product in {dependent, dependency}:
                        _event(
                            conn,
                            product,
                            "dependency_updated",
                            detail={
                                "action": action,
                                "dependent": dependent,
                                "dependency": dependency,
                            },
                        )
            return {
                "applied": True,
                "added": [self._edge_pair(e) for e in actually_added],
                "removed": [self._edge_pair(e) for e in actually_removed],
                "impacts_started": stats["started"],
                "impacts_ended": stats["ended"],
                "edges": self._edge_views(conn),
            }

    @staticmethod
    def _edge_pair(edge: tuple[str, str]) -> dict:
        return {"dependent": edge[0], "dependency": edge[1]}

    def _known_products(self, conn: sqlite3.Connection) -> set[str]:
        """已存在的产品：有任一告警配置或故障记录（含历史）。"""
        known = {
            row[0]
            for row in conn.execute("SELECT DISTINCT product_id FROM alert_config")
        }
        known |= {
            row[0]
            for row in conn.execute("SELECT DISTINCT product_id FROM incident")
        }
        return known

    def _edge_views(
        self, conn: sqlite3.Connection, product_id: Optional[str] = None
    ) -> list[dict]:
        rows = _dependency_edges(conn)
        views = []
        for row in rows:
            if product_id is not None and product_id not in (
                row["dependent_product"],
                row["dependency_product"],
            ):
                continue
            views.append(
                {
                    "dependent": row["dependent_product"],
                    "dependency": row["dependency_product"],
                    "created_at": row["created_at"],
                }
            )
        return views

    def list_edges(self, product_id: Optional[str] = None) -> dict:
        with self.db.read() as conn:
            edges = self._edge_views(conn, product_id)
            products = sorted({p for e in edges for p in (e["dependent"], e["dependency"])})
            return {"edges": edges, "products": products}

    # ------------------------------------------------------------- 影响查询
    @staticmethod
    def _impact_view(row: sqlite3.Row) -> dict:
        return {
            "impact_id": row["id"],
            "product_id": row["product_id"],
            "root_product_id": row["root_product_id"],
            "incident_id": row["incident_id"],
            "started_at": row["started_at"],
            "ended_at": row["ended_at"],
            "active": row["ended_at"] is None,
            "start_reason": row["start_reason"],
            "end_reason": row["end_reason"],
        }

    @staticmethod
    def _status_clause(status: str) -> str:
        if status == "active":
            return " AND ended_at IS NULL"
        if status == "ended":
            return " AND ended_at IS NOT NULL"
        return ""

    def impacts_for_product(self, product_id: str, status: str = "all") -> dict:
        """某产品作为受影响方的影响时段（标明根故障产品与故障 ID）。"""
        with self.db.read() as conn:
            rows = _many(
                conn,
                "SELECT * FROM impact_period WHERE product_id=?"
                + self._status_clause(status)
                + " ORDER BY id",
                (product_id,),
            )
            impacts = [self._impact_view(r) for r in rows]
            return {
                "product_id": product_id,
                "impacts": impacts,
                "active_impacts": [i for i in impacts if i["active"]],
            }

    def impacts_caused(self, product_id: str, status: str = "all") -> dict:
        """某产品作为根故障方造成的影响时段（该故障正影响哪些其他产品）。"""
        with self.db.read() as conn:
            rows = _many(
                conn,
                "SELECT * FROM impact_period WHERE root_product_id=?"
                + self._status_clause(status)
                + " ORDER BY id",
                (product_id,),
            )
            impacts = [self._impact_view(r) for r in rows]
            return {
                "product_id": product_id,
                "impacts": impacts,
                "affected_products": sorted(
                    {i["product_id"] for i in impacts if i["active"]}
                ),
            }

    def list_impacts(
        self,
        status: str = "all",
        product_id: Optional[str] = None,
        root_product_id: Optional[str] = None,
        incident_id: Optional[int] = None,
        limit: int = 100,
    ) -> list[dict]:
        """全局影响时段查询，可按受影响产品/根故障产品/根故障过滤。"""
        sql = "SELECT * FROM impact_period WHERE 1=1"
        params: list = []
        if product_id is not None:
            sql += " AND product_id=?"
            params.append(product_id)
        if root_product_id is not None:
            sql += " AND root_product_id=?"
            params.append(root_product_id)
        if incident_id is not None:
            sql += " AND incident_id=?"
            params.append(incident_id)
        sql += self._status_clause(status) + " ORDER BY id DESC LIMIT ?"
        params.append(limit)
        with self.db.read() as conn:
            return [self._impact_view(r) for r in _many(conn, sql, tuple(params))]
