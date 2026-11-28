from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.main import create_app  # noqa: E402


@pytest.fixture()
def client(tmp_path):
    app = create_app(str(tmp_path / "coordinator.db"))
    with TestClient(app) as c:
        yield c


P = "/api/v1/products"


def api(client: TestClient, method: str, path: str, **kwargs):
    return client.request(method, f"{path}" if path.startswith("/") else f"{P}{path}", **kwargs)


def config(client, product, alert, team, area, area_name=None):
    r = api(
        client,
        "PUT",
        f"{P}/{product}/alerts/{alert}",
        json={"team_id": team, "area_id": area, "area_name": area_name or area},
    )
    assert r.status_code == 200, r.text
    return r.json()


def signal(client, product, alert, seq, state):
    r = api(
        client,
        "POST",
        f"{P}/{product}/alerts/{alert}/signals",
        json={"seq": seq, "state": state},
    )
    assert r.status_code == 200, r.text
    return r.json()


def claim(client, product, area, team):
    r = api(client, "POST", f"{P}/{product}/areas/{area}/claim", json={"team_id": team})
    return r


def confirm(client, product, area, team, **kw):
    r = api(
        client,
        "POST",
        f"{P}/{product}/areas/{area}/confirm",
        json={"team_id": team, **kw},
    )
    return r


def finding(client, product, area, text, team=None):
    return api(
        client,
        "POST",
        f"{P}/{product}/areas/{area}/findings",
        json={"text": text, "team_id": team},
    )


def view(client, product):
    return api(client, "GET", f"{P}/{product}/incident").json()


def area(client, product, area_id):
    return api(client, "GET", f"{P}/{product}/areas/{area_id}").json()


# ------------------------------------------------------------------ signals
def test_stale_seq_never_overwrites(client):
    config(client, "p", "a1", "t1", "z1")
    first = signal(client, "p", "a1", 10, "on")
    assert first["applied"] is True
    stale = signal(client, "p", "a1", 9, "off")
    assert stale["applied"] is False and stale["accepted"] is False
    assert stale["current_seq"] == 10 and stale["current_state"] == "on"

    newer = signal(client, "p", "a1", 11, "off")
    assert newer["applied"] is True
    # 更旧或相同 seq 的“开”都不能复活
    again = signal(client, "p", "a1", 10, "on")
    assert again["applied"] is False and again["current_state"] == "off"


def test_equal_seq_is_duplicate_delivery(client):
    config(client, "p", "a1", "t1", "z1")
    signal(client, "p", "a1", 5, "on")
    # 序号必须严格递增：同序号视为重复投递，不改状态。
    r = signal(client, "p", "a1", 5, "off")
    assert r["applied"] is False and r["note"] == "duplicate_seq_ignored"
    assert r["current_state"] == "on"
    r = signal(client, "p", "a1", 6, "off")
    assert r["applied"] is True and r["current_state"] == "off"


# --------------------------------------------------------------- incident
def test_incident_opens_once_and_ends_after_all_clear(client):
    config(client, "p", "a1", "t1", "z1")
    config(client, "p", "a2", "t2", "z2")

    signal(client, "p", "a1", 1, "on")
    signal(client, "p", "a2", 1, "on")
    v = view(client, "p")
    assert v["status"] == "open" and v["incident_count"] == 1
    assert {a["area_id"] for a in v["areas"]} == {"z1", "z2"}
    assert v["all_signals_off"] is False

    # 多个信号覆盖同一区域
    config(client, "p", "a3", "t3", "z1")
    signal(client, "p", "a3", 1, "on")
    v = view(client, "p")
    assert v["incident_id"] == 1
    z1 = next(a for a in v["areas"] if a["area_id"] == "z1")
    assert z1["eligible_teams"] == ["t1", "t3"]

    # 关闭部分信号：z2 仍有 a2 覆盖
    signal(client, "p", "a1", 2, "off")
    signal(client, "p", "a3", 2, "off")
    v = view(client, "p")
    assert v["incident_id"] == 1
    z1 = next(a for a in v["areas"] if a["area_id"] == "z1")
    assert z1["has_active_coverage"] is False
    assert z1["status"] == "auto_ended"  # 无人受理 -> 自动结束
    # z2 仍覆盖
    z2 = next(a for a in v["areas"] if a["area_id"] == "z2")
    assert z2["status"] == "active" and z2["has_active_coverage"] is True

    signal(client, "p", "a2", 2, "off")
    v = view(client, "p")
    assert v["status"] == "ended" and v["ended"] is True
    assert v["active_signal_count"] == 0


def test_no_incident_until_first_active_signal(client):
    config(client, "p", "a1", "t1", "z1")
    signal(client, "p", "a1", 1, "off")
    v = view(client, "p")
    assert v["status"] == "none" and v["incident_count"] == 0


# ------------------------------------------------------------------ claims
def test_queue_by_team_and_single_claim_per_round(client):
    config(client, "p", "a1", "t1", "z1")
    config(client, "p", "a2", "t2", "z2")
    signal(client, "p", "a1", 1, "on")
    signal(client, "p", "a2", 1, "on")

    teams = api(client, "GET", f"{P}/p/teams").json()
    assert teams["claimable_by_area"]["z1"] == ["t1"]
    assert teams["claimable_by_area"]["z2"] == ["t2"]
    assert teams["queue_by_team"] == {"t1": ["z1"], "t2": ["z2"]}

    assert claim(client, "p", "z1", "t2").status_code == 403
    ok = claim(client, "p", "z1", "t1")
    assert ok.status_code == 200, ok.text
    assert ok.json()["takeover"] is False

    again = claim(client, "p", "z1", "t1")
    assert again.status_code == 409
    assert again.json()["error"]["code"] == "round_already_claimed"

    teams = api(client, "GET", f"{P}/p/teams").json()
    assert "z1" not in teams["claimable_by_area"]
    assert teams["claimed_by_area"]["z1"] == "t1"


def test_multiple_eligible_teams_any_can_claim(client):
    config(client, "p", "a1", "t1", "z1")
    config(client, "p", "a2", "t2", "z1")
    signal(client, "p", "a1", 1, "on")
    signal(client, "p", "a2", 1, "on")

    r = claim(client, "p", "z1", "t2")
    assert r.status_code == 200 and r.json()["takeover"] is False
    # 同轮不能再由 t1 领
    r2 = claim(client, "p", "z1", "t1")
    assert r2.status_code == 409


# --------------------------------------------------- handover on assignment change
def test_assignment_change_revokes_and_handover_keeps_findings(client):
    config(client, "p", "a1", "t1", "z1")
    signal(client, "p", "a1", 1, "on")
    c = claim(client, "p", "z1", "t1")
    assert c.status_code == 200
    f = finding(client, "p", "z1", "初步排查：数据库连接数异常")
    assert f.status_code == 200
    assert f.json()["team_id"] == "t1"

    # 责任团队换成 t2（同一告警）
    config(client, "p", "a1", "t2", "z1")

    a = area(client, "p", "z1")
    assert a["status"] == "active"
    assert a["claimant"] is None
    assert a["handover_required"] is True
    assert a["previous_accepter"] == "t1"
    assert a["findings_count"] == 1
    assert a["eligible_teams"] == ["t2"]

    # 原团队失去办理权：不能确认、不能登记（除非显式属于当前团队）
    assert confirm(client, "p", "z1", "t1").status_code == 409
    assert finding(client, "p", "z1", "t1 继续", team="t1").status_code == 403

    # 当前有权团队接手，无需重复登记旧排查
    h = claim(client, "p", "z1", "t2")
    assert h.status_code == 200, h.text
    assert h.json()["takeover"] is True
    assert h.json()["previous_accepter"] == "t1"

    detail = area(client, "p", "z1")
    assert detail["claimant"] == "t2"
    assert detail["findings_count"] == 1  # 保留，不要求重复登记
    assert [x["team_id"] for x in detail["findings"]] == ["t1"]
    claim_states = {c["claim_id"]: c["status"] for c in detail["claims"]}
    assert claim_states[c.json()["claim_id"]] == "revoked"
    assert claim_states[h.json()["claim_id"]] == "active"


def test_coverage_loss_of_claiming_alert_revokes_claim(client):
    """多信号覆盖同区域：受理团队所属的最后一条活动信号关闭后应交接。"""
    config(client, "p", "a1", "t1", "z1")
    config(client, "p", "a2", "t2", "z1")
    signal(client, "p", "a1", 1, "on")
    signal(client, "p", "a2", 1, "on")
    claim(client, "p", "z1", "t1")

    # a1 关闭，只剩 a2 -> t1 失去资格；区域仍有覆盖，t2 可接手
    signal(client, "p", "a1", 2, "off")
    a = area(client, "p", "z1")
    assert a["status"] == "active"
    assert a["claimant"] is None
    assert a["eligible_teams"] == ["t2"]
    assert a["previous_accepter"] == "t1"
    assert a["findings_count"] == 0

    assert claim(client, "p", "z1", "t1").status_code == 403
    h = claim(client, "p", "z1", "t2")
    assert h.status_code == 200 and h.json()["takeover"] is True


def test_handover_via_area_change(client):
    config(client, "p", "a1", "t1", "z1")
    config(client, "p", "a2", "t2", "z2")
    signal(client, "p", "a1", 1, "on")
    signal(client, "p", "a2", 1, "on")
    claim(client, "p", "z1", "t1")
    # a1 的影响区域从 z1 改到 z2；t1 失去 z1，但 t1 仍有 a1 覆盖 z2
    config(client, "p", "a1", "t1", "z2")

    v = view(client, "p")
    z1 = next(a for a in v["areas"] if a["area_id"] == "z1")
    # z1 不再被任何活动信号覆盖 -> 已受理区域进入待确认（由最后受理者确认）
    assert z1["status"] == "awaiting_confirmation"
    assert z1["last_accepter"] == "t1"
    z2 = next(a for a in v["areas"] if a["area_id"] == "z2")
    assert set(z2["eligible_teams"]) == {"t1", "t2"}


def test_same_incident_recurrence_before_confirmation_resumes_round(client):
    config(client, "p", "a1", "t1", "z1")
    signal(client, "p", "a1", 1, "on")
    claim(client, "p", "z1", "t1")
    signal(client, "p", "a1", 2, "off")

    v = view(client, "p")
    z1 = next(a for a in v["areas"] if a["area_id"] == "z1")
    assert z1["status"] == "awaiting_confirmation"
    assert z1["recovered_awaiting_confirmation"] is True
    assert v["pending_confirmation"][0]["area_id"] == "z1"
    # 已恢复未确认期间不能再被别的队领
    assert claim(client, "p", "z1", "t1").status_code == 409

    signal(client, "p", "a1", 3, "on")
    z1 = next(a for a in view(client, "p")["areas"] if a["area_id"] == "z1")
    assert z1["status"] == "active"
    assert z1["round_no"] == 1  # 同一轮继续
    assert z1["claimant"] == "t1"  # 原受理仍在


# ------------------------------------------------------ confirmation rules
def test_cannot_confirm_while_still_covered(client):
    config(client, "p", "a1", "t1", "z1")
    signal(client, "p", "a1", 1, "on")
    claim(client, "p", "z1", "t1")
    r = confirm(client, "p", "z1", "t1")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "area_still_covered"


def test_only_last_accepter_can_confirm(client):
    config(client, "p", "a1", "t1", "z1")
    config(client, "p", "a2", "t2", "z2")
    signal(client, "p", "a1", 1, "on")
    signal(client, "p", "a2", 1, "on")
    claim(client, "p", "z1", "t1")
    signal(client, "p", "a1", 2, "off")

    # z1 由 t1 受理，进入待确认；非受理团队不能确认
    assert confirm(client, "p", "z1", "t2").status_code == 403
    ok = confirm(client, "p", "z1", "t1")
    assert ok.status_code == 200, ok.text
    body = ok.json()
    assert body["area"]["status"] == "confirmed"
    assert body["receipt"]
    # z2 未被受理，但仍有 a2 覆盖，故障未结束
    assert body["incident_ended"] is False
    signal(client, "p", "a2", 2, "off")
    assert view(client, "p")["ended"] is True


def test_unclaimed_area_auto_ends_and_no_incident_until_clear(client):
    config(client, "p", "a1", "t1", "z1")
    signal(client, "p", "a1", 1, "on")
    # 不领用直接关信号
    signal(client, "p", "a1", 2, "off")
    v = view(client, "p")
    z1 = next(a for a in v["areas"] if a["area_id"] == "z1")
    assert z1["status"] == "auto_ended"
    assert v["ended"] is True


def test_handover_without_takeover_still_needs_last_accepter_confirmation(client):
    """曾受理的区域即使责任变化后无人接手，清零也必须由最后受理者确认。"""
    config(client, "p", "a1", "t1", "z1")
    signal(client, "p", "a1", 1, "on")
    claim(client, "p", "z1", "t1")
    # 责任变化 -> t1 被撤；覆盖仍在
    config(client, "p", "a1", "t2", "z1")
    signal(client, "p", "a1", 2, "off")

    a = area(client, "p", "z1")
    assert a["status"] == "awaiting_confirmation"  # 不能静默自动结束
    assert a["claimant"] is None
    assert a["last_accepter"] == "t1"
    assert a["handover_required"] is False  # 覆盖已清零，不需要再接手办理
    assert a["recovered_awaiting_confirmation"] is True
    assert a["eligible_teams"] == []  # 无活动覆盖 -> 当前无团队有权

    # 当前有权团队 t2 未接手过，不能替 t1 确认
    assert confirm(client, "p", "z1", "t2").status_code == 403
    ok = confirm(client, "p", "z1", "t1")
    assert ok.status_code == 200, ok.text
    assert ok.json()["incident_ended"] is True


# --------------------------------------------------------- new round / receipts
def test_old_receipt_cannot_close_new_round(client):
    config(client, "p", "a1", "t1", "z1")
    signal(client, "p", "a1", 1, "on")
    claim(client, "p", "z1", "t1")
    signal(client, "p", "a1", 2, "off")
    first = confirm(client, "p", "z1", "t1")
    assert first.status_code == 200
    receipt = first.json()["receipt"]
    assert view(client, "p")["status"] == "ended"

    # 复发 -> 新故障、新一轮
    signal(client, "p", "a1", 3, "on")
    v = view(client, "p")
    assert v["status"] == "open"
    assert v["incident_id"] == 2
    z1 = next(a for a in v["areas"] if a["area_id"] == "z1")
    assert z1["round_no"] == 1  # 新故障内从第 1 轮开始
    assert z1["round_id"] != first.json()["area"]["round_id"]

    # 用旧回执确认新一轮 -> 拒绝
    r = confirm(client, "p", "z1", "t1", receipt=receipt)
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "stale_receipt"

    claim(client, "p", "z1", "t1")
    signal(client, "p", "a1", 4, "off")
    new = confirm(client, "p", "z1", "t1", round_no=1)
    assert new.status_code == 200
    assert new.json()["receipt"] != receipt


def test_old_round_no_rejected_within_same_incident(client):
    config(client, "p", "a1", "t1", "z1")
    signal(client, "p", "a1", 1, "on")
    claim(client, "p", "z1", "t1")
    signal(client, "p", "a1", 2, "off")
    first = confirm(client, "p", "z1", "t1")
    assert first.status_code == 200
    # 故障已结束；新一轮故障开始，尝试用旧 round_no=1 关闭（当前也是 1，
    # 所以用 receipt 校验），这里改测同一故障内的轮次递进场景见下一个用例。


def test_recurrence_while_open_after_confirmation_is_new_round(client):
    """区域已确认但故障尚未结束（其他区域仍覆盖），再次出现信号 -> 新一轮。"""
    config(client, "p", "a1", "t1", "z1")
    config(client, "p", "a2", "t2", "z2")
    signal(client, "p", "a1", 1, "on")
    signal(client, "p", "a2", 1, "on")
    claim(client, "p", "z1", "t1")
    signal(client, "p", "a1", 2, "off")
    first = confirm(client, "p", "z1", "t1")
    assert first.status_code == 200
    assert first.json()["incident_ended"] is False  # z2 仍在覆盖

    signal(client, "p", "a1", 3, "on")
    z1 = next(a for a in view(client, "p")["areas"] if a["area_id"] == "z1")
    assert z1["status"] == "active"
    assert z1["round_no"] == 2
    # 旧回执 / 旧轮次都不能关闭新一轮
    stale = confirm(client, "p", "z1", "t1", receipt=first.json()["receipt"])
    assert stale.status_code == 409 and stale.json()["error"]["code"] == "stale_receipt"
    stale2 = confirm(client, "p", "z1", "t1", round_no=1)
    assert stale2.status_code == 409 and stale2.json()["error"]["code"] == "stale_round"


def test_duplicate_confirmation_rejected(client):
    config(client, "p", "a1", "t1", "z1")
    signal(client, "p", "a1", 1, "on")
    claim(client, "p", "z1", "t1")
    signal(client, "p", "a1", 2, "off")
    first = confirm(client, "p", "z1", "t1")
    assert first.status_code == 200
    again = confirm(client, "p", "z1", "t1", receipt=first.json()["receipt"])
    assert again.status_code == 409


# ---------------------------------------------------------- queries and products
def test_queries_claimable_teams_handover_pending_and_ended(client):
    config(client, "p", "a1", "t1", "z1")
    config(client, "p", "a2", "t2", "z1")
    config(client, "p", "a3", "t3", "z2")
    signal(client, "p", "a1", 1, "on")
    signal(client, "p", "a2", 1, "on")
    signal(client, "p", "a3", 1, "on")

    teams = api(client, "GET", f"{P}/p/teams").json()
    assert teams["claimable_by_area"]["z1"] == ["t1", "t2"]
    assert teams["all_claimable_teams"] == ["t1", "t2", "t3"]

    claim(client, "p", "z1", "t2")
    queue = api(client, "GET", f"{P}/p/queue").json()
    assert [a["area_id"] for a in queue["queue"]] == ["z2"]
    assert "z1" not in [a["area_id"] for a in queue["queue"]]

    signal(client, "p", "a1", 2, "off")
    signal(client, "p", "a2", 2, "off")
    queue = api(client, "GET", f"{P}/p/queue").json()
    assert [a["area_id"] for a in queue["pending_confirmation"]] == ["z1"]
    assert queue["pending_confirmation"][0]["claimant"] == "t2"
    assert view(client, "p")["ended"] is False

    signal(client, "p", "a3", 2, "off")
    # z1 已受理、等确认 -> 故障必须等它确认后才结束
    assert view(client, "p")["ended"] is False
    confirmed = confirm(client, "p", "z1", "t2")
    assert confirmed.status_code == 200
    assert confirmed.json()["incident_ended"] is True
    assert view(client, "p")["ended"] is True


def test_products_are_isolated(client):
    config(client, "p1", "a1", "t1", "z1")
    config(client, "p2", "a1", "t1", "z1")
    signal(client, "p1", "a1", 1, "on")
    assert view(client, "p2")["status"] == "none"
    signal(client, "p2", "a1", 1, "on")
    v1, v2 = view(client, "p1"), view(client, "p2")
    assert v1["status"] == v2["status"] == "open"
    assert v1["incident_id"] != v2["incident_id"]
    assert v1["incident_count"] == v2["incident_count"] == 1
    assert {a["area_id"] for a in v1["areas"]} == {"z1"}



def test_signal_sequence_and_event_log_order(client):
    config(client, "p", "a1", "t1", "z1")
    signal(client, "p", "a1", 1, "on")
    claim(client, "p", "z1", "t1")
    signal(client, "p", "a1", 2, "off")
    confirm(client, "p", "z1", "t1")

    events = api(client, "GET", f"{P}/p/events").json()
    kinds = [e["kind"] for e in reversed(events)]
    assert kinds.index("signal") < kinds.index("claim_taken") < kinds.index("area_confirmed")


def test_takeover_accepter_is_the_one_who_confirms(client):
    config(client, "p", "a1", "t1", "z1")
    signal(client, "p", "a1", 1, "on")
    claim(client, "p", "z1", "t1")
    finding(client, "p", "z1", "t1 排查：上游超时")

    # 责任变更为 t2 -> t1 撤下，t2 接手
    config(client, "p", "a1", "t2", "z1")
    h = claim(client, "p", "z1", "t2")
    assert h.status_code == 200 and h.json()["takeover"] is True
    # 新受理者能补充排查，旧事实仍在
    finding(client, "p", "z1", "t2 排查：确认根因")
    detail = area(client, "p", "z1")
    assert detail["findings_count"] == 2
    assert {f["team_id"] for f in detail["findings"]} == {"t1", "t2"}

    signal(client, "p", "a1", 2, "off")
    a = area(client, "p", "z1")
    assert a["status"] == "awaiting_confirmation"
    assert a["last_accepter"] == "t2"
    # 原受理者已失去办理权，不能确认
    assert confirm(client, "p", "z1", "t1").status_code == 403
    ok = confirm(client, "p", "z1", "t2")
    assert ok.status_code == 200
    assert ok.json()["area"]["findings_count"] == 2
