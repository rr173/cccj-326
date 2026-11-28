from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator, Optional

SCHEMA = """
CREATE TABLE IF NOT EXISTS alert_config (
    product_id  TEXT NOT NULL,
    alert_id    TEXT NOT NULL,
    team_id     TEXT NOT NULL,
    team_name   TEXT,
    area_id     TEXT NOT NULL,
    area_name   TEXT,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (product_id, alert_id)
);

CREATE TABLE IF NOT EXISTS signal_state (
    product_id  TEXT NOT NULL,
    alert_id    TEXT NOT NULL,
    seq         INTEGER NOT NULL,
    state       TEXT NOT NULL CHECK (state IN ('on', 'off')),
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (product_id, alert_id)
);

CREATE TABLE IF NOT EXISTS incident (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    product_id  TEXT NOT NULL,
    status      TEXT NOT NULL CHECK (status IN ('open', 'ended')),
    opened_at   TEXT NOT NULL,
    ended_at    TEXT,
    opened_by_alert TEXT,
    opened_by_seq INTEGER
);

CREATE UNIQUE INDEX IF NOT EXISTS incident_one_open
    ON incident(product_id) WHERE status = 'open';
CREATE INDEX IF NOT EXISTS incident_product
    ON incident(product_id, id);

-- 一个区域在一次故障里可以有多轮；同一时刻最多一个当前轮次。
CREATE TABLE IF NOT EXISTS area_round (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    incident_id INTEGER NOT NULL REFERENCES incident(id),
    area_id     TEXT NOT NULL,
    area_name   TEXT,
    round_no    INTEGER NOT NULL,
    status      TEXT NOT NULL
        CHECK (status IN ('active', 'awaiting_confirmation', 'confirmed', 'auto_ended')),
    receipt     TEXT UNIQUE,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    confirmed_at TEXT,
    auto_ended_at TEXT,
    last_accepter_team TEXT,
    last_accepter_claim_id INTEGER,
    UNIQUE (incident_id, area_id, round_no)
);
CREATE UNIQUE INDEX IF NOT EXISTS area_round_one_current
    ON area_round(incident_id, area_id)
    WHERE status IN ('active', 'awaiting_confirmation');
CREATE INDEX IF NOT EXISTS area_round_area
    ON area_round(area_id, id);

-- 同一轮响应只能有一支队伍处于受理中。
CREATE TABLE IF NOT EXISTS claim (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    round_id    INTEGER NOT NULL REFERENCES area_round(id),
    team_id     TEXT NOT NULL,
    team_name   TEXT,
    operator    TEXT,
    status      TEXT NOT NULL CHECK (status IN ('active', 'revoked', 'confirmed')),
    claimed_at  TEXT NOT NULL,
    ended_at    TEXT,
    revoked_reason TEXT,
    previous_team TEXT,
    revision    INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS claim_one_active
    ON claim(round_id) WHERE status = 'active';

CREATE TABLE IF NOT EXISTS finding (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    round_id    INTEGER NOT NULL REFERENCES area_round(id),
    claim_id    INTEGER REFERENCES claim(id),
    team_id     TEXT NOT NULL,
    operator    TEXT,
    text        TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    revision    INTEGER NOT NULL
);

-- 所有变更都写入事件流，id 即产品内一致的操作先后。
CREATE TABLE IF NOT EXISTS event (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    product_id  TEXT NOT NULL,
    incident_id INTEGER,
    area_id     TEXT,
    round_id    INTEGER,
    kind        TEXT NOT NULL,
    team_id     TEXT,
    detail      TEXT,
    created_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS event_product ON event(product_id, id);

-- ---------------------------------------------------------------------------
-- 计划割接：冗余组、预约单、逐区实际占用。
-- ---------------------------------------------------------------------------

-- 每个产品可配置多个冗余组；同一区域可属于多个组。
CREATE TABLE IF NOT EXISTS redundancy_group (
    product_id   TEXT NOT NULL,
    group_id     TEXT NOT NULL,
    name         TEXT,
    min_available INTEGER NOT NULL CHECK (min_available >= 0),
    created_at   TEXT NOT NULL,
    updated_at   TEXT NOT NULL,
    PRIMARY KEY (product_id, group_id)
);

CREATE TABLE IF NOT EXISTS redundancy_group_member (
    product_id TEXT NOT NULL,
    group_id   TEXT NOT NULL,
    area_id    TEXT NOT NULL,
    PRIMARY KEY (product_id, group_id, area_id),
    FOREIGN KEY (product_id, group_id)
        REFERENCES redundancy_group(product_id, group_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS redundancy_member_area
    ON redundancy_group_member(product_id, area_id);

-- 预约单。version 在每次改期时递增，开工时必须与现场持有的版本一致。
-- 一经开工（status='started'）就不可改期/撤销，即使区域已提前归还：
-- window_start/window_end 仍代表日历上的原预约窗口。
CREATE TABLE IF NOT EXISTS cutover_ticket (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    product_id     TEXT NOT NULL,
    ticket_no      TEXT NOT NULL,
    title          TEXT,
    status         TEXT NOT NULL
        CHECK (status IN ('scheduled', 'started', 'cancelled')),
    window_start   TEXT NOT NULL,
    window_end     TEXT NOT NULL,
    version        INTEGER NOT NULL,
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL,
    created_by     TEXT,
    started_at     TEXT,
    start_version  INTEGER,
    credential     TEXT UNIQUE,
    started_by     TEXT,
    cancelled_at   TEXT,
    cancel_reason  TEXT,
    UNIQUE (product_id, ticket_no)
);
CREATE INDEX IF NOT EXISTS cutover_ticket_product
    ON cutover_ticket(product_id, id);
CREATE INDEX IF NOT EXISTS cutover_ticket_window
    ON cutover_ticket(product_id, window_start, window_end);

CREATE TABLE IF NOT EXISTS cutover_ticket_area (
    product_id  TEXT NOT NULL,
    ticket_id   INTEGER NOT NULL REFERENCES cutover_ticket(id) ON DELETE CASCADE,
    area_id     TEXT NOT NULL,
    area_name   TEXT,
    occupied    INTEGER NOT NULL DEFAULT 0 CHECK (occupied IN (0, 1)),
    returned_at TEXT,
    returned_by TEXT,
    PRIMARY KEY (ticket_id, area_id)
);
-- 同一产品同一时刻最多一个“实际尚未归还”的占用；数据库兜底。
CREATE UNIQUE INDEX IF NOT EXISTS cutover_area_one_occupied
    ON cutover_ticket_area(product_id, area_id) WHERE occupied = 1;
CREATE INDEX IF NOT EXISTS cutover_area_ticket
    ON cutover_ticket_area(ticket_id, area_id);

-- ---------------------------------------------------------------------------
-- 服务依赖与故障影响。
-- ---------------------------------------------------------------------------

-- 边 (dependent_product, dependency_product) 表示 “dependent 依赖 dependency”：
-- dependency 的活动故障可能沿依赖关系（含传递）影响 dependent。
-- 拓扑只允许有向无环：任何会形成循环的批量变更整体拒绝。
CREATE TABLE IF NOT EXISTS dependency_edge (
    dependent_product  TEXT NOT NULL,
    dependency_product TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (dependent_product, dependency_product)
);

-- 影响时段：某产品被某根故障（root_product_id 的 incident_id）影响的
-- [started_at, ended_at) 区间；ended_at 为 NULL 表示仍在影响中。
-- 同一产品可同时被多个故障影响（每根故障一行）；已结束的时段保留，
-- 后续拓扑变化只关闭当前开放的时段或开启新时段，绝不改写历史行。
CREATE TABLE IF NOT EXISTS impact_period (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    product_id TEXT NOT NULL,
    root_product_id TEXT NOT NULL,
    incident_id INTEGER NOT NULL,
    started_at TEXT NOT NULL,
    ended_at TEXT,
    start_reason TEXT NOT NULL
        CHECK (start_reason IN ('incident_opened', 'topology_changed')),
    end_reason TEXT
        CHECK (end_reason IN ('incident_ended', 'topology_changed')),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
-- 同一 (受影响产品, 根故障产品, 根故障) 同一时刻最多一个开放时段；数据库兜底。
CREATE UNIQUE INDEX IF NOT EXISTS impact_period_one_open
    ON impact_period(product_id, root_product_id, incident_id)
    WHERE ended_at IS NULL;
CREATE INDEX IF NOT EXISTS impact_period_product
    ON impact_period(product_id, id);
CREATE INDEX IF NOT EXISTS impact_period_root
    ON impact_period(root_product_id, incident_id);
"""


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


class Database:
    """每个操作一条 SQLite 连接；写操作使用 BEGIN IMMEDIATE 串行化。

    所有写事务在同一个产品的数据上取得一致的先后顺序：SQLite 的写锁覆盖
    信号变化、领用、配置变更与结案，先进入事务的动作先提交，后进入者看到的
    一定是前者提交后的状态。
    """

    def __init__(self, path: str | Path):
        self.path = str(path)
        if self.path == ":memory:":
            raise ValueError("请使用临时文件而不是 :memory:，多个连接需要共享数据库")
        self._init_lock = threading.Lock()
        self._initialized = False

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=30.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 30000")
        return conn

    def initialize(self) -> None:
        with self._init_lock:
            if self._initialized:
                return
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
            conn = self._connect()
            try:
                conn.execute("PRAGMA journal_mode = WAL")
                conn.execute("PRAGMA synchronous = NORMAL")
                conn.executescript(SCHEMA)
            finally:
                conn.close()
            self._initialized = True

    @contextmanager
    def write(self) -> Iterator[sqlite3.Connection]:
        self.initialize()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        self.initialize()
        conn = self._connect()
        try:
            conn.execute("BEGIN")
            yield conn
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
