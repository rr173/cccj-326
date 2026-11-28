from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.db import Database  # noqa: E402
from app.service import Coordinator  # noqa: E402


@pytest.fixture()
def coord(tmp_path):
    db = Database(tmp_path / "c.db")
    db.initialize()
    return Coordinator(db)


def test_check_reports_clean_state(coord):
    coord.put_config("p", "a1", {"team_id": "t1", "area_id": "z1"})
    coord.put_config("p", "a2", {"team_id": "t2", "area_id": "z2"})
    coord.signal("p", "a1", 1, "on")
    coord.signal("p", "a2", 1, "on")
    coord.claim("p", "z1", "t1", None)
    coord.signal("p", "a1", 2, "off")
    result = coord.check("p", "test")
    assert result["problems"] == []
    assert result["incident_status"] == "open"

    coord.signal("p", "a2", 2, "off")
    coord.confirm("p", "z1", "t1", None, None, None)
    result = coord.check("p", "test")
    assert result["problems"] == []
    assert result["incident_status"] == "ended"


def test_check_detects_corrupted_state(coord):
    coord.put_config("p", "a1", {"team_id": "t1", "area_id": "z1"})
    coord.signal("p", "a1", 1, "on")
    # 直接注入不可能通过 API 产生的脏数据，验证检查能发现。
    with coord.db.write() as conn:
        conn.execute(
            "INSERT INTO claim(round_id, team_id, status, claimed_at, revision)"
            " SELECT id, 't1', 'active', 'x', 1 FROM area_round"
        )
        conn.execute(
            "UPDATE area_round SET status='confirmed', receipt='bad'"
        )
    problems = coord.check("p", "test")["problems"]
    assert any("confirmed while signal" in p for p in problems)


def test_config_delete_ends_incident(coord):
    coord.put_config("p", "a1", {"team_id": "t1", "area_id": "z1"})
    coord.signal("p", "a1", 1, "on")
    assert coord.incident_view("p")["status"] == "open"
    coord.delete_config("p", "a1")
    view = coord.incident_view("p")
    assert view["status"] == "ended"
    assert view["active_signal_count"] == 0
    # 删除后重新配置并开启信号，会再开一次故障
    coord.put_config("p", "a1", {"team_id": "t1", "area_id": "z1"})
    coord.signal("p", "a1", 1, "on")
    view = coord.incident_view("p")
    assert view["status"] == "open"
    assert view["incident_count"] == 2


def test_area_moves_between_products_do_not_leak(coord):
    coord.put_config("p1", "a1", {"team_id": "t1", "area_id": "z1"})
    coord.put_config("p2", "a1", {"team_id": "t1", "area_id": "z1"})
    coord.signal("p1", "a1", 1, "on")
    coord.signal("p2", "a1", 1, "on")
    coord.claim("p1", "z1", "t1", None)
    # p2 同样区域仍可独立领用
    r = coord.claim("p2", "z1", "t1", None)
    assert r["claim_id"] != 0
    assert coord.area_detail("p1", "z1")["incident_id"] != coord.area_detail("p2", "z1")["incident_id"]
