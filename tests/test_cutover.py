"""计划割接：预约、开工放行、逐区归还与冗余组约束的回归测试。

时间窗口使用 UTC 左闭右开 [start, end)。测试用固定时间点构造，避免依赖
真实时钟；需要“当前在窗口内”的场景用相对 now 的偏差构造。
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.main import create_app  # noqa: E402

P = "/api/v1/products"


@pytest.fixture()
def client(tmp_path):
    app = create_app(str(tmp_path / "coordinator.db"))
    with TestClient(app) as c:
        yield c


# ------------------------------------------------------------------ helpers
def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def near(offset_minutes: float) -> str:
    return iso(datetime.now(timezone.utc) + timedelta(minutes=offset_minutes))


def window(start_min: float, end_min: float) -> dict:
    return {"window_start": near(start_min), "window_end": near(end_min)}


def put_group(client, product, group_id, min_available, areas, name=None):
    return client.put(
        f"{P}/{product}/redundancy-groups/{group_id}",
        json={"min_available": min_available, "areas": areas, "name": name},
    )


def create_ticket(client, product, ticket_no, areas, start_min, end_min, **extra):
    return client.post(
        f"{P}/{product}/cutovers",
        json={
            "ticket_no": ticket_no,
            "areas": areas,
            **window(start_min, end_min),
            **extra,
        },
    )


def reschedule(client, product, ticket_no, start_min, end_min, operator=None):
    payload = window(start_min, end_min)
    if operator is not None:
        payload["operator"] = operator
    return client.post(
        f"{P}/{product}/cutovers/{ticket_no}/reschedule", json=payload
    )


def cancel(client, product, ticket_no, reason=None):
    return client.post(
        f"{P}/{product}/cutovers/{ticket_no}/cancel", json={"reason": reason}
    )


def start(client, product, ticket_no, version, **extra):
    return client.post(
        f"{P}/{product}/cutovers/{ticket_no}/start",
        json={"version": version, **extra},
    )


def return_area(client, product, ticket_no, area_id, credential, operator=None):
    return client.post(
        f"{P}/{product}/cutovers/{ticket_no}/areas/{area_id}/return",
        json={"credential": credential, "operator": operator},
    )


def ticket(client, product, ticket_no):
    return client.get(f"{P}/{product}/cutovers/{ticket_no}").json()


def status(client, product):
    return client.get(f"{P}/{product}/cutovers/status").json()


def configure_alert(client, product, alert_id, area_id, team="t1"):
    r = client.put(
        f"{P}/{product}/alerts/{alert_id}",
        json={"team_id": team, "area_id": area_id},
    )
    assert r.status_code == 200, r.text


def signal(client, product, alert_id, seq, state):
    r = client.post(
        f"{P}/{product}/alerts/{alert_id}/signals",
        json={"seq": seq, "state": state},
    )
    assert r.status_code == 200, r.text
    return r.json()


def error_code(response) -> str:
    return response.json()["error"]["code"]


# ----------------------------------------------------------- 冗余组与预约
def test_group_creation_and_listing(client):
    r = put_group(client, "p", "pay", 1, ["a", "b", "c"], name="支付")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["min_available"] == 1
    assert body["areas"] == ["a", "b", "c"]
    assert body["usable_now"] == 3
    assert body["below_minimum"] is False

    # 同一区域可属于多个组
    put_group(client, "p", "db", 2, ["a", "b", "d"])
    groups = client.get(f"{P}/p/redundancy-groups").json()
    assert [g["group_id"] for g in groups] == ["db", "pay"]

    # 新建组必须至少一个成员
    r = put_group(client, "p", "empty", 0, [])
    assert r.status_code == 400 and error_code(r) == "group_requires_areas"


def test_reservation_accepted_when_group_keeps_minimum(client):
    put_group(client, "p", "g", 1, ["a", "b", "c"])
    r = create_ticket(client, "p", "T1", ["a", "b"], 10, 40)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["status"] == "scheduled"
    assert body["version"] == 1
    assert body["area_ids"] == ["a", "b"]
    assert body["credential"] is None


def test_reservation_conflict_reports_areas(client):
    put_group(client, "p", "g", 0, ["a", "b", "c"])
    assert create_ticket(client, "p", "T1", ["a"], 10, 40).status_code == 200
    r = create_ticket(client, "p", "T2", ["a", "b"], 20, 50)
    assert r.status_code == 409
    body = r.json()["error"]
    assert body["code"] == "reservation_conflict"
    assert body["detail"]["conflict_areas"] == ["a"]
    assert body["detail"]["violating_groups"] == []
    # 整单拒绝：T2 的 b 也没有被预留
    assert create_ticket(client, "p", "T3", ["b"], 20, 50).status_code == 200


def test_reservation_rejected_when_group_below_minimum(client):
    put_group(client, "p", "g", 1, ["a", "b", "c"])
    assert create_ticket(client, "p", "T1", ["a", "b"], 10, 40).status_code == 200
    # 扣减 a,b,c 后 0 < 1
    r = create_ticket(client, "p", "T2", ["c"], 20, 50)
    assert r.status_code == 409
    err = r.json()["error"]
    assert err["code"] == "redundancy_below_minimum"
    assert err["detail"]["conflict_areas"] == []
    assert err["detail"]["violating_groups"] == ["g"]
    violation = err["detail"]["group_violations"][0]
    assert violation["usable"] == 0
    assert violation["shortfall"] == 1


def test_reservation_rejection_reports_both_kinds(client):
    put_group(client, "p", "g", 1, ["a", "b"])
    assert create_ticket(client, "p", "T1", ["a"], 10, 40).status_code == 200
    r = create_ticket(client, "p", "T2", ["a", "b"], 15, 45)
    assert r.status_code == 409
    err = r.json()["error"]
    assert err["code"] == "reservation_rejected"
    assert err["detail"]["conflict_areas"] == ["a"]
    assert err["detail"]["violating_groups"] == ["g"]


def test_only_moments_overlap_matter_not_whole_window_union(client):
    """两段不重叠的预约不能错误地把同一组压到下限以下。"""
    put_group(client, "p", "g", 1, ["a", "b", "c"])
    assert create_ticket(client, "p", "T1", ["a"], 10, 20).status_code == 200
    assert create_ticket(client, "p", "T2", ["b"], 25, 30).status_code == 200
    # T3 与两段都相邻但不重叠
    assert create_ticket(client, "p", "T3", ["c"], 10, 30).status_code == 200


def test_ticket_no_unique_within_product_but_reusable_across_products(client):
    assert create_ticket(client, "p1", "T1", ["a"], 10, 20).status_code == 200
    r = create_ticket(client, "p1", "T1", ["a"], 30, 40)
    assert r.status_code == 409 and error_code(r) == "ticket_no_exists"
    assert create_ticket(client, "p2", "T1", ["a"], 10, 20).status_code == 200


def test_past_and_empty_windows_rejected(client):
    r = create_ticket(client, "p", "PAST", ["a"], -120, -60)
    assert r.status_code == 400 and error_code(r) == "window_in_past"
    r = create_ticket(client, "p", "EMPTY", ["a"], 10, 10)
    assert r.status_code == 400 and error_code(r) == "invalid_window"
    r = client.post(
        f"{P}/p/cutovers",
        json={
            "ticket_no": "BAD",
            "areas": ["a"],
            "window_start": "not-a-time",
            "window_end": near(30),
        },
    )
    assert r.status_code == 400 and error_code(r) == "invalid_time"


def test_window_is_half_open(client):
    W = {"window_start": "2030-01-01T00:00:00Z", "window_end": "2030-01-01T01:00:00Z"}
    assert client.post(
        f"{P}/p/cutovers", json={"ticket_no": "A", "areas": ["a"], **W}
    ).status_code == 200
    # 恰好相接（终点 = 起点）不冲突
    adjacent = {"window_start": W["window_end"], "window_end": "2030-01-01T02:00:00Z"}
    assert client.post(
        f"{P}/p/cutovers", json={"ticket_no": "B", "areas": ["a"], **adjacent}
    ).status_code == 200
    # 差 1 毫秒相交
    tiny = {
        "window_start": "2030-01-01T00:59:59.999Z",
        "window_end": "2030-01-01T03:00:00Z",
    }
    r = client.post(f"{P}/p/cutovers", json={"ticket_no": "C", "areas": ["a"], **tiny})
    assert r.status_code == 409 and error_code(r) == "reservation_conflict"


def test_reservation_does_not_extrapolate_current_alerts(client):
    """当前活动告警不阻止预约（预约只协调日历，不外推告警到未来）。"""
    configure_alert(client, "p", "al", "a")
    signal(client, "p", "al", 1, "on")
    r = create_ticket(client, "p", "T1", ["a"], 10, 40)
    assert r.status_code == 200


# ------------------------------------------------------------- 改期 / 撤销
def test_reschedule_success_bumps_version_and_revalidates(client):
    put_group(client, "p", "g", 1, ["a", "b", "c"])
    create_ticket(client, "p", "T1", ["a", "b"], 10, 40)
    create_ticket(client, "p", "T2", ["c"], 60, 90)
    # 改到与 T2 重叠：扣减 a,b,c 后 0 < 1 -> 拒绝，原预约不变
    r = reschedule(client, "p", "T1", 70, 100)
    assert r.status_code == 409 and error_code(r) == "redundancy_below_minimum"
    original = ticket(client, "p", "T1")
    assert original["version"] == 1
    assert original["window_start"] < near(20)
    # 改到不冲突的窗口成功
    r = reschedule(client, "p", "T1", 100, 130)
    assert r.status_code == 200
    assert r.json()["version"] == 2


def test_reschedule_conflict_keeps_old_reservation(client):
    create_ticket(client, "p", "T1", ["a"], 10, 40)
    create_ticket(client, "p", "T2", ["a"], 60, 90)
    before = ticket(client, "p", "T1")
    r = reschedule(client, "p", "T1", 70, 100)
    assert r.status_code == 409
    assert r.json()["error"]["detail"]["conflict_areas"] == ["a"]
    after = ticket(client, "p", "T1")
    assert after == before  # 版本、窗口、状态均未改变


def test_cancel_releases_calendar_slot(client):
    create_ticket(client, "p", "T1", ["a"], 10, 40)
    assert cancel(client, "p", "T1", reason="变更窗口").status_code == 200
    body = ticket(client, "p", "T1")
    assert body["status"] == "cancelled"
    # 撤销后同窗口可再预约
    assert create_ticket(client, "p", "T2", ["a"], 10, 40).status_code == 200
    # 已撤销单不能改期/开工
    assert reschedule(client, "p", "T1", 50, 60).status_code == 409
    assert start(client, "p", "T1", 1).status_code == 409


# --------------------------------------------------------- 冗余组规则变更
def test_group_change_breaking_future_reservation_rejected(client):
    put_group(client, "p", "g", 1, ["a", "b"])
    create_ticket(client, "p", "T1", ["a"], 60, 90)
    # 把下限提到 2：剩余窗口扣减 a 后可用 1 < 2
    r = put_group(client, "p", "g", 2, ["a", "b"])
    assert r.status_code == 409
    err = r.json()["error"]
    assert err["code"] == "group_change_breaks_availability"
    assert err["detail"]["violations"][0]["kind"] == "reservation"
    assert err["detail"]["violations"][0]["ticket_no"] == "T1"
    # 规则未生效
    assert client.get(f"{P}/p/redundancy-groups").json()[0]["min_available"] == 1


def test_group_change_removing_member_breaking_reservation_rejected(client):
    put_group(client, "p", "g", 1, ["a", "b"])
    create_ticket(client, "p", "T1", ["a"], 60, 90)
    # 移除 b：剩 a，被预约占用 -> 0 < 1
    r = put_group(client, "p", "g", 1, ["a"])
    assert r.status_code == 409
    assert error_code(r) == "group_change_breaks_availability"


def test_group_change_allowed_when_reservation_still_viable(client):
    put_group(client, "p", "g", 1, ["a", "b", "c"])
    create_ticket(client, "p", "T1", ["a"], 60, 90)
    # 增加成员 d，下限不变 -> 允许
    assert put_group(client, "p", "g", 1, ["a", "b", "c", "d"]).status_code == 200


def test_group_change_cannot_drop_unreturned_area(client):
    put_group(client, "p", "g", 0, ["a", "b"])
    create_ticket(client, "p", "T1", ["a"], -1, 40)
    assert start(client, "p", "T1", 1).status_code == 200
    # a 尚未归还：不能从组里删掉 a
    r = put_group(client, "p", "g", 0, ["b"])
    assert r.status_code == 409
    assert error_code(r) == "group_change_breaks_actual_occupancy"
    members = client.get(f"{P}/p/redundancy-groups").json()[0]["areas"]
    assert members == ["a", "b"]


def test_group_minimum_change_checked_against_actual_occupancy(client):
    put_group(client, "p", "g", 0, ["a", "b"])
    create_ticket(client, "p", "T1", ["a"], -1, 40)
    assert start(client, "p", "T1", 1).status_code == 200
    # 实际占用 a -> 可用 1；下限提到 2 不允许
    r = put_group(client, "p", "g", 2, ["a", "b"])
    assert r.status_code == 409
    kinds = {v["kind"] for v in r.json()["error"]["detail"]["violations"]}
    assert "actual_occupancy" in kinds


# ------------------------------------------------------------------ 开工
def test_start_requires_current_version_and_window(client):
    create_ticket(client, "p", "T1", ["a"], 30, 60)
    # 窗口外
    r = start(client, "p", "T1", 1)
    assert r.status_code == 409 and error_code(r) == "outside_window"
    # 改期到当前窗口内，版本变为 2
    assert reschedule(client, "p", "T1", -1, 40).status_code == 200
    # 旧版本被拒
    r = start(client, "p", "T1", 1)
    assert r.status_code == 409 and error_code(r) == "stale_ticket_version"
    # 当前版本成功
    ok = start(client, "p", "T1", 2, operator="oncall-1")
    assert ok.status_code == 200, ok.text
    body = ok.json()
    assert body["ticket_status"] == "started"
    assert body["credential"]
    assert body["areas"] == ["a"]
    assert body["replayed"] is False


def test_start_blocked_by_active_alert_on_target_area(client):
    put_group(client, "p", "g", 0, ["a", "b"])
    create_ticket(client, "p", "T1", ["a"], -1, 40)
    configure_alert(client, "p", "al", "a")
    signal(client, "p", "al", 1, "on")
    r = start(client, "p", "T1", 1)
    assert r.status_code == 409
    err = r.json()["error"]
    assert err["code"] == "target_area_alert_active"
    assert err["detail"]["conflict_areas"] == ["a"]
    # 整单不动：仍为 scheduled、无占用
    body = ticket(client, "p", "T1")
    assert body["status"] == "scheduled"
    assert body["occupied_areas"] == []


def test_awaiting_confirmation_round_is_not_active_alert(client):
    """只待确认结案的轮次不算活动告警：不阻止开工。"""
    put_group(client, "p", "g", 0, ["a", "b"])
    create_ticket(client, "p", "T1", ["b"], -1, 40)
    configure_alert(client, "p", "al", "b")
    signal(client, "p", "al", 1, "on")
    assert client.post(
        f"{P}/p/areas/b/claim", json={"team_id": "t1"}
    ).status_code == 200
    # 信号关闭：区域进入待确认（不是活动告警）
    signal(client, "p", "al", 2, "off")
    assert client.get(f"{P}/p/areas/b").json()["status"] == "awaiting_confirmation"
    r = start(client, "p", "T1", 1)
    assert r.status_code == 200, r.text


def test_start_blocked_by_other_started_cutover_on_same_area(client):
    put_group(client, "p", "g", 0, ["a", "b"])
    create_ticket(client, "p", "T1", ["a"], -1, 40)
    assert start(client, "p", "T1", 1).status_code == 200
    # 模拟 T1 的窗口早已结束但仍未归还（到达结束时间不会自动归还）。
    with client.app.state.cutover.db.write() as conn:
        conn.execute(
            "UPDATE cutover_ticket SET window_start='2020-01-01T00:00:00.000Z',"
            " window_end='2020-01-01T01:00:00.000Z' WHERE product_id='p'"
            " AND ticket_no='T1'"
        )
    # 同一区域的新单日历窗口不冲突（起点已过去），但 T1 仍实际占用。
    create_ticket(client, "p", "T2", ["a"], -1, 40)
    r = start(client, "p", "T2", 1)
    assert r.status_code == 409
    err = r.json()["error"]
    assert err["code"] == "area_occupied_by_cutover"
    assert err["detail"]["conflict_areas"] == ["a"]


def test_start_group_violation_counts_alerts_and_occupied(client):
    put_group(client, "p", "g", 1, ["a", "b", "c"])
    create_ticket(client, "p", "T1", ["b"], -1, 40)
    # a 有活动告警
    configure_alert(client, "p", "al", "a")
    signal(client, "p", "al", 1, "on")
    # c 已被另一单实际占用（日历用不冲突的窗口避免预约被拒，开工前改到当前窗口）
    create_ticket(client, "p", "T2", ["c"], 41, 60)
    assert reschedule(client, "p", "T2", -1, 40).status_code == 200
    assert start(client, "p", "T2", 2).status_code == 200
    # T1 开工：不可用 = 告警 a ∪ 已占用 c ∪ 目标 b = {a,b,c} -> 0 < 1
    r = start(client, "p", "T1", 1)
    assert r.status_code == 409
    err = r.json()["error"]
    assert err["code"] == "redundancy_below_minimum"
    assert err["detail"]["violating_groups"] == ["g"]
    violation = err["detail"]["group_violations"][0]
    assert violation["active_alert_areas"] == ["a"]
    assert violation["occupied_areas"] == ["c"]
    assert violation["target_areas"] == ["b"]


def test_start_replay_returns_original_result_and_keeps_returns(client):
    create_ticket(client, "p", "T1", ["a", "b"], -1, 40)
    first = start(client, "p", "T1", 1)
    assert first.status_code == 200
    credential = first.json()["credential"]
    assert return_area(client, "p", "T1", "a", credential).status_code == 200
    # 重送开工：返回原结果，不重新占用 a
    replay = start(client, "p", "T1", 1)
    assert replay.status_code == 200
    body = replay.json()
    assert body["replayed"] is True
    assert body["credential"] == credential
    assert ticket(client, "p", "T1")["occupied_areas"] == ["b"]


def test_started_ticket_cannot_be_rescheduled_or_cancelled(client):
    create_ticket(client, "p", "T1", ["a"], -1, 40)
    assert start(client, "p", "T1", 1).status_code == 200
    r = reschedule(client, "p", "T1", 60, 90)
    assert r.status_code == 409 and error_code(r) == "ticket_started"
    r = cancel(client, "p", "T1")
    assert r.status_code == 409 and error_code(r) == "ticket_started"


def test_started_ticket_keeps_window_after_early_return(client):
    create_ticket(client, "p", "T1", ["a"], -1, 40)
    started = start(client, "p", "T1", 1)
    assert started.status_code == 200
    original_end = ticket(client, "p", "T1")["window_end"]
    assert return_area(
        client, "p", "T1", "a", started.json()["credential"]
    ).status_code == 200
    body = ticket(client, "p", "T1")
    assert body["window_end"] == original_end
    assert body["all_returned"] is True
    calendar = client.get(f"{P}/p/cutovers/calendar").json()
    assert "T1" in [e["ticket_no"] for e in calendar["entries"]]


# ------------------------------------------------------------------ 归还
def test_partial_return_releases_only_that_area(client):
    create_ticket(client, "p", "T1", ["a", "b"], -1, 40)
    credential = start(client, "p", "T1", 1).json()["credential"]
    r = return_area(client, "p", "T1", "a", credential)
    assert r.status_code == 200
    body = r.json()
    assert body["area"]["area_id"] == "a"
    assert body["area"]["occupied"] is False
    assert body["all_returned"] is False
    current = ticket(client, "p", "T1")
    assert current["occupied_areas"] == ["b"]
    assert current["returned_areas"] == ["a"]


def test_return_blocked_by_active_alert_then_allowed_when_cleared(client):
    create_ticket(client, "p", "T1", ["a", "b"], -1, 40)
    credential = start(client, "p", "T1", 1).json()["credential"]
    configure_alert(client, "p", "al", "a")
    signal(client, "p", "al", 1, "on")
    r = return_area(client, "p", "T1", "a", credential)
    assert r.status_code == 409 and error_code(r) == "area_alert_active"
    assert ticket(client, "p", "T1")["occupied_areas"] == ["a", "b"]
    signal(client, "p", "al", 2, "off")
    assert return_area(client, "p", "T1", "a", credential).status_code == 200


def test_reaching_window_end_does_not_auto_return(client):
    create_ticket(client, "p", "T1", ["a"], -5, 0.05)
    credential = start(client, "p", "T1", 1)
    # 起点 -5 分钟、终点 3 秒：即便时间过去，占用仍在，必须显式归还
    assert credential.status_code == 200
    body = ticket(client, "p", "T1")
    assert body["occupied_areas"] == ["a"]
    assert return_area(client, "p", "T1", "a", credential.json()["credential"]).status_code == 200


def test_restart_does_not_clear_occupancy(client, tmp_path):
    db_path = str(tmp_path / "restart.db")
    app1 = create_app(db_path)
    with TestClient(app1) as c1:
        create_ticket(c1, "p", "T1", ["a"], -1, 40)
        credential = start(c1, "p", "T1", 1).json()["credential"]
    # 新进程/新连接打开同一数据库：占用与凭据仍然有效
    app2 = create_app(db_path)
    with TestClient(app2) as c2:
        body = ticket(c2, "p", "T1")
        assert body["status"] == "started"
        assert body["occupied_areas"] == ["a"]
        assert return_area(c2, "p", "T1", "a", credential).status_code == 200


def test_duplicate_return_is_idempotent(client):
    create_ticket(client, "p", "T1", ["a"], -1, 40)
    credential = start(client, "p", "T1", 1).json()["credential"]
    first = return_area(client, "p", "T1", "a", credential)
    assert first.status_code == 200 and first.json()["replayed"] is False
    server_ts = first.json()["area"]["returned_at"]
    again = return_area(client, "p", "T1", "a", credential)
    assert again.status_code == 200 and again.json()["replayed"] is True
    assert again.json()["area"]["returned_at"] == server_ts


def test_old_credential_cannot_release_later_occupancy(client):
    create_ticket(client, "p", "T1", ["a"], -1, 40)
    old = start(client, "p", "T1", 1).json()["credential"]
    # 另一产品/另一单在同一区域 x（不同产品时区域隔离，这里直接同产品）
    create_ticket(client, "p", "T2", ["b"], 41, 60)
    assert reschedule(client, "p", "T2", -1, 40).status_code == 200
    new_cred = start(client, "p", "T2", 2).json()["credential"]
    # 旧凭据不能用于释放 T2
    r = return_area(client, "p", "T2", "b", old)
    assert r.status_code == 403 and error_code(r) == "invalid_credential"
    assert ticket(client, "p", "T2")["occupied_areas"] == ["b"]
    assert return_area(client, "p", "T2", "b", new_cred).status_code == 200


def test_return_requires_started_ticket_and_known_area(client):
    create_ticket(client, "p", "T1", ["a"], 10, 40)
    r = return_area(client, "p", "T1", "a", "whatever")
    assert r.status_code == 409 and error_code(r) == "ticket_not_started"
    create_ticket(client, "p", "T2", ["b"], -1, 40)
    credential = start(client, "p", "T2", 1).json()["credential"]
    r = return_area(client, "p", "T2", "zzz", credential)
    assert r.status_code == 404


# -------------------------------------------------------------- 查询与并发
def test_status_reports_groups_below_minimum(client):
    """查询须显示各冗余组当前低于下限的情况。

    正常运行流会阻止组落到下限以下；这里直接向同一 SQLite 注入“组下限被
    历史数据抬高”的状态，验证只读查询仍如实报告，而不是隐藏低水位。
    """
    put_group(client, "p", "g", 1, ["a", "b", "c"])
    create_ticket(client, "p", "T1", ["a", "b"], -1, 40)
    assert start(client, "p", "T1", 1).status_code == 200
    coordinator = client.app.state.cutover
    with coordinator.db.write() as conn:
        conn.execute(
            "UPDATE redundancy_group SET min_available=2 WHERE product_id='p'"
        )
    body = status(client, "p")
    group = body["groups"][0]
    assert group["group_id"] == "g"
    assert group["usable_now"] == 1  # 仅扣未归还占用
    assert group["available_now"] == 1
    assert group["below_minimum"] is True
    assert group["shortfall"] == 1
    assert [g["group_id"] for g in body["groups_below_minimum"]] == ["g"]
    assert sorted(
        (x["ticket_no"], x["area_id"]) for x in body["open_occupancies"]
    ) == [("T1", "a"), ("T1", "b")]


def test_ticket_detail_shows_versions_and_return_states(client):
    create_ticket(client, "p", "T1", ["a", "b"], 10, 40)
    assert reschedule(client, "p", "T1", -1, 40).status_code == 200
    started = start(client, "p", "T1", 2).json()
    return_area(client, "p", "T1", "a", started["credential"], operator="op1")
    body = ticket(client, "p", "T1")
    assert body["version"] == 2
    assert body["start_version"] == 2
    assert body["started_at"] is not None
    areas = {a["area_id"]: a for a in body["areas"]}
    assert areas["a"]["returned"] is True and areas["a"]["returned_by"] == "op1"
    assert areas["b"]["occupied"] is True
    kinds = [e["kind"] for e in body["events"]]
    assert "cutover_reserved" in kinds
    assert "cutover_rescheduled" in kinds
    assert "cutover_started" in kinds
    assert "cutover_area_returned" in kinds


def test_existing_fault_endpoints_still_work(client):
    """保留现有故障响应接口：割接不改变告警受理与故障流程。"""
    configure_alert(client, "p", "a1", "z1")
    signal(client, "p", "a1", 1, "on")
    assert client.get(f"{P}/p/incident").json()["status"] == "open"
    assert client.post(
        f"{P}/p/areas/z1/claim", json={"team_id": "t1"}
    ).status_code == 200
    signal(client, "p", "a1", 2, "off")
    assert client.post(
        f"{P}/p/areas/z1/confirm", json={"team_id": "t1"}
    ).status_code == 200
    assert client.get(f"{P}/p/incident").json()["status"] == "ended"
    assert client.get(f"{P}/p/check").json()["problems"] == []


def test_alerts_are_still_accepted_during_cutover(client):
    create_ticket(client, "p", "T1", ["a"], -1, 40)
    assert start(client, "p", "T1", 1).status_code == 200
    # 割接占用期间告警照常受理，不能拒收
    configure_alert(client, "p", "al", "a")
    r = signal(client, "p", "al", 1, "on")
    assert r["applied"] is True
    assert client.get(f"{P}/p/incident").json()["status"] == "open"


def test_concurrent_reservations_same_slot_only_one_wins(client):
    """并发预约同一窗口/区域：只能一单成功（写事务串行化）。"""
    import threading

    put_group(client, "p", "g", 1, ["a", "b", "c"])
    barrier = threading.Barrier(6)
    results: list[tuple[str, object]] = []
    lock = threading.Lock()

    def worker(i: int) -> None:
        barrier.wait()
        resp = create_ticket(client, "p", f"T{i}", ["a"], 10, 40)
        with lock:
            results.append(
                (resp.status_code, resp.json().get("error", {}).get("code"))
            )

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    ok = [r for r in results if r[0] == 200]
    assert len(ok) == 1, results
    assert all(code == "reservation_conflict" for status, code in results if status != 200)


def test_concurrent_signal_and_reservation_are_consistent(client):
    """告警写入与预约并发：预约不看告警，告警照常受理，两者都可成功。"""
    import threading

    configure_alert(client, "p", "al", "a")
    barrier = threading.Barrier(2)
    out = {}

    def do_signal():
        barrier.wait()
        out["signal"] = signal(client, "p", "al", 1, "on")

    def do_reserve():
        barrier.wait()
        out["reserve"] = create_ticket(client, "p", "T1", ["a"], 10, 40)

    ts = [threading.Thread(target=do_signal), threading.Thread(target=do_reserve)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert out["signal"]["applied"] is True
    assert out["reserve"].status_code == 200
    # 活动告警后开工被拒（告警在预约之后提交也一致）
    assert start(client, "p", "T1", 1).status_code == 409


def test_status_marks_group_below_minimum_due_to_active_alerts(client):
    """告警照常受理，因此活动告警覆盖也可能让组低于下限，查询须显示。"""
    put_group(client, "p", "g", 1, ["a", "b", "c"])
    create_ticket(client, "p", "T1", ["a"], -1, 40)
    assert start(client, "p", "T1", 1).status_code == 200
    configure_alert(client, "p", "al1", "b")
    configure_alert(client, "p", "al2", "c")
    signal(client, "p", "al1", 1, "on")
    signal(client, "p", "al2", 1, "on")
    body = status(client, "p")
    group = body["groups"][0]
    assert group["occupied_areas"] == ["a"]
    assert group["active_alert_areas"] == ["b", "c"]
    assert group["available_now"] == 0
    assert group["below_minimum"] is True
    assert group["shortfall"] == 1
    assert [g["group_id"] for g in body["groups_below_minimum"]] == ["g"]
    # 告警并未被拒收：故障视图照常开启
    assert client.get(f"{P}/p/incident").json()["status"] == "open"


def test_group_change_ignores_past_scheduled_windows(client):
    """已全部过去的预约窗口不再约束规则变更（只保护剩余窗口）。"""
    put_group(client, "p", "g", 1, ["a", "b"])
    # 预约窗口整体在未来，先合法创建
    create_ticket(client, "p", "T1", ["a"], 60, 90)
    # 把窗口改到过去（模拟时间自然流逝），再从组里移除 b 不会被该预约阻止
    with client.app.state.cutover.db.write() as conn:
        conn.execute(
            "UPDATE cutover_ticket SET window_start='2020-01-01T00:00:00.000Z',"
            " window_end='2020-01-01T01:00:00.000Z' WHERE product_id='p'"
            " AND ticket_no='T1'"
        )
    r = put_group(client, "p", "g", 1, ["a"])
    assert r.status_code == 200, r.text
    assert r.json()["areas"] == ["a"]


def test_reschedule_records_operator_in_events(client):
    create_ticket(client, "p", "T1", ["a"], 10, 40)
    assert reschedule(client, "p", "T1", 20, 50, operator="planner-1").status_code == 200
    events = ticket(client, "p", "T1")["events"]
    rescheduled = [e for e in events if e["kind"] == "cutover_rescheduled"]
    assert rescheduled and '"operator": "planner-1"' in rescheduled[0]["detail"]
