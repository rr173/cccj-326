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
from typing import Any, Optional

from .db import Database, utc_now

ACTIVE = "active"
AWAITING = "awaiting_confirmation"
CONFIRMED = "confirmed"
AUTO_ENDED = "auto_ended"
OPEN_ROUND_STATUSES = (ACTIVE, AWAITING)


class DomainError(Exception):
    """业务规则冲突；HTTP 层映射为稳定的 4xx 错误体。"""

    def __init__(self, status_code: int, code: str, message: str):
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message


def _conflict(code: str, message: str) -> DomainError:
    return DomainError(409, code, message)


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

            view = self._incident_view(conn, product_id)
            return {
                "product_id": product_id,
                "version": product_version,
                "incident_status": view["status"],
                "problems": problems,
            }
