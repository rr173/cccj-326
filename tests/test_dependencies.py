"""服务依赖维护与故障影响查询的回归测试。

覆盖：依赖批量变更（成环拒绝、整批原子性、产品存在性）、故障开立即时评估
影响、拓扑变更立即重估、影响时段的开始/结束与保留、多故障并发影响互不清除。
"""
from __future__ import annotations

import sys
import threading
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.db import Database  # noqa: E402
from app.main import create_app  # noqa: E402
from app.service import Coordinator, DependencyCoordinator, DomainError  # noqa: E402


@pytest.fixture()
def client(tmp_path):
    app = create_app(str(tmp_path / "coordinator.db"))
    with TestClient(app) as c:
        yield c


P = "/api/v1/products"
V1 = "/api/v1"


def config(client, product, alert, team="t1", area="z1"):
    r = client.put(
        f"{P}/{product}/alerts/{alert}",
        json={"team_id": team, "area_id": area},
    )
    assert r.status_code == 200, r.text
    return r.json()


def signal(client, product, alert, seq, state):
    r = client.post(
        f"{P}/{product}/alerts/{alert}/signals",
        json={"seq": seq, "state": state},
    )
    assert r.status_code == 200, r.text
    return r.json()


def apply_deps(client, add=None, remove=None):
    return client.post(
        f"{V1}/dependencies", json={"add": add or [], "remove": remove or []}
    )


def edge(dependent, dependency):
    return {"dependent": dependent, "dependency": dependency}


def impacts(client, product, status="all"):
    r = client.get(f"{P}/{product}/impacts", params={"status": status})
    assert r.status_code == 200, r.text
    return r.json()


def caused(client, product, status="all"):
    r = client.get(f"{P}/{product}/impacts/caused", params={"status": status})
    assert r.status_code == 200, r.text
    return r.json()


def incident_status(client, product):
    return client.get(f"{P}/{product}/incident").json()["status"]


# ------------------------------------------------------------------ 依赖维护
def test_create_and_list_dependencies(client):
    config(client, "web", "a1")
    config(client, "db", "a1")
    config(client, "cache", "a1")
    r = apply_deps(client, add=[edge("web", "db"), edge("web", "cache")])
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["applied"] is True
    assert {(e["dependent"], e["dependency"]) for e in body["added"]} == {
        ("web", "db"),
        ("web", "cache"),
    }
    assert body["removed"] == []

    listed = client.get(f"{V1}/dependencies").json()
    assert {(e["dependent"], e["dependency"]) for e in listed["edges"]} == {
        ("web", "db"),
        ("web", "cache"),
    }
    assert set(listed["products"]) == {"web", "db", "cache"}

    # 按相关产品过滤
    filtered = client.get(f"{V1}/dependencies", params={"product_id": "db"}).json()
    assert [(e["dependent"], e["dependency"]) for e in filtered["edges"]] == [
        ("web", "db")
    ]

    # 重复添加是幂等空操作
    again = apply_deps(client, add=[edge("web", "db")]).json()
    assert again["added"] == [] and len(again["edges"]) == 2

    # 删除存在的边；删除不存在的边是空操作
    removed = apply_deps(client, remove=[edge("web", "cache"), edge("db", "web")]).json()
    assert [(e["dependent"], e["dependency"]) for e in removed["removed"]] == [
        ("web", "cache")
    ]
    assert {(e["dependent"], e["dependency"]) for e in removed["edges"]} == {
        ("web", "db")
    }


def test_unknown_product_rejected(client):
    config(client, "web", "a1")
    r = apply_deps(client, add=[edge("web", "ghost")])
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "unknown_product"
    assert r.json()["error"]["detail"]["unknown_products"] == ["ghost"]
    # 整批不生效
    assert client.get(f"{V1}/dependencies").json()["edges"] == []


def test_self_dependency_rejected_as_cycle(client):
    config(client, "web", "a1")
    r = apply_deps(client, add=[edge("web", "web")])
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "dependency_cycle"
    assert r.json()["error"]["detail"]["cycle"] == ["web", "web"]


def test_cycle_rejected_and_batch_is_atomic(client):
    for p in ("a", "b", "c", "d", "e"):
        config(client, p, "a1")
    assert apply_deps(
        client, add=[edge("a", "b"), edge("b", "c"), edge("d", "e")]
    ).status_code == 200

    # 一批里既有合法边也有成环边：整批拒绝，一条都不落地。
    r = apply_deps(client, add=[edge("c", "a"), edge("d", "a")])
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "dependency_cycle"
    assert r.json()["error"]["detail"]["cycle"] == ["a", "b", "c", "a"]
    edges = client.get(f"{V1}/dependencies").json()["edges"]
    assert {(e["dependent"], e["dependency"]) for e in edges} == {
        ("a", "b"),
        ("b", "c"),
        ("d", "e"),
    }

    # 删除与新增混合的批次：结果成环时整批拒绝，合法的删除也不生效。
    r = apply_deps(client, add=[edge("c", "a")], remove=[edge("d", "e")])
    assert r.status_code == 409
    edges = client.get(f"{V1}/dependencies").json()["edges"]
    assert {(e["dependent"], e["dependency"]) for e in edges} == {
        ("a", "b"),
        ("b", "c"),
        ("d", "e"),
    }


# ------------------------------------------------------------------ 影响评估
def test_impact_starts_when_incident_opens_and_ends_when_it_ends(client):
    config(client, "web", "a1")
    config(client, "db", "a1")
    apply_deps(client, add=[edge("web", "db")])

    # 根产品故障开立 -> 依赖方立即出现影响时段
    sig = signal(client, "db", "a1", 1, "on")
    incident_id = sig["incident_id"]
    view = impacts(client, "web", status="active")
    assert len(view["active_impacts"]) == 1
    period = view["active_impacts"][0]
    assert period["root_product_id"] == "db"
    assert period["incident_id"] == incident_id
    assert period["started_at"] and period["ended_at"] is None
    assert period["start_reason"] == "incident_opened"
    assert period["active"] is True

    # 根产品视角：故障正影响 web
    caused_view = caused(client, "db", status="active")
    assert caused_view["affected_products"] == ["web"]
    assert caused_view["impacts"][0]["product_id"] == "web"

    # 故障结束（信号关闭、无人受理自动结案）-> 时段关闭并保留
    signal(client, "db", "a1", 2, "off")
    assert incident_status(client, "db") == "ended"
    assert impacts(client, "web", status="active")["active_impacts"] == []
    history = impacts(client, "web", status="all")["impacts"]
    assert len(history) == 1
    assert history[0]["impact_id"] == period["impact_id"]
    assert history[0]["ended_at"] is not None
    assert history[0]["end_reason"] == "incident_ended"
    assert history[0]["active"] is False


def test_transitive_impact(client):
    for p in ("web", "api", "db"):
        config(client, p, "a1")
    apply_deps(client, add=[edge("web", "api"), edge("api", "db")])

    sig = signal(client, "db", "a1", 1, "on")
    incident_id = sig["incident_id"]
    # api 直接依赖 db（直接影响）；web 通过 api 传递依赖 db（传递影响）
    for product in ("api", "web"):
        active = impacts(client, product, status="active")["active_impacts"]
        assert len(active) == 1
        assert active[0]["root_product_id"] == "db"
        assert active[0]["incident_id"] == incident_id
    # 根产品视角列出全部受影响产品
    assert caused(client, "db", status="active")["affected_products"] == ["api", "web"]


def test_dependency_added_during_incident_starts_impact(client):
    config(client, "web", "a1")
    config(client, "db", "a1")
    signal(client, "db", "a1", 1, "on")
    assert impacts(client, "web", status="active")["active_impacts"] == []

    # 故障进行中建立依赖：立即重估，影响从拓扑变更时刻开始
    r = apply_deps(client, add=[edge("web", "db")])
    assert r.json()["impacts_started"] == 1
    active = impacts(client, "web", status="active")["active_impacts"]
    assert len(active) == 1
    assert active[0]["start_reason"] == "topology_changed"
    assert active[0]["root_product_id"] == "db"


def test_dependency_removed_during_incident_ends_impact(client):
    config(client, "web", "a1")
    config(client, "db", "a1")
    apply_deps(client, add=[edge("web", "db")])
    signal(client, "db", "a1", 1, "on")
    assert len(impacts(client, "web", status="active")["active_impacts"]) == 1

    r = apply_deps(client, remove=[edge("web", "db")])
    assert r.json()["impacts_ended"] == 1
    assert impacts(client, "web", status="active")["active_impacts"] == []
    history = impacts(client, "web", status="all")["impacts"]
    assert len(history) == 1
    assert history[0]["end_reason"] == "topology_changed"
    assert history[0]["ended_at"] is not None


def test_multiple_incidents_impact_same_product_independently(client):
    config(client, "web", "a1")
    config(client, "db", "a1")
    config(client, "cache", "a1")
    apply_deps(client, add=[edge("web", "db"), edge("web", "cache")])

    signal(client, "db", "a1", 1, "on")
    signal(client, "cache", "a1", 1, "on")
    active = impacts(client, "web", status="active")["active_impacts"]
    assert {p["root_product_id"] for p in active} == {"db", "cache"}

    # 结束 db 的故障：只清除 db 造成的影响，cache 的仍在
    signal(client, "db", "a1", 2, "off")
    assert incident_status(client, "db") == "ended"
    active = impacts(client, "web", status="active")["active_impacts"]
    assert [p["root_product_id"] for p in active] == ["cache"]

    # 移除 cache 依赖：只清除 cache 造成的影响（此时 db 的已结束，不受影响）
    apply_deps(client, remove=[edge("web", "cache")])
    assert impacts(client, "web", status="active")["active_impacts"] == []
    history = impacts(client, "web", status="all")["impacts"]
    assert len(history) == 2
    by_root = {p["root_product_id"]: p for p in history}
    assert by_root["db"]["end_reason"] == "incident_ended"
    assert by_root["cache"]["end_reason"] == "topology_changed"


def test_redundant_paths_keep_impact_until_all_gone(client):
    for p in ("web", "api", "db"):
        config(client, p, "a1")
    # web 到 db 有两条路径：web->db 直连、web->api->db
    apply_deps(client, add=[edge("web", "db"), edge("web", "api"), edge("api", "db")])
    signal(client, "db", "a1", 1, "on")
    assert len(impacts(client, "web", status="active")["active_impacts"]) == 1

    # 移除直连边：仍有 web->api->db，影响保留
    apply_deps(client, remove=[edge("web", "db")])
    assert len(impacts(client, "web", status="active")["active_impacts"]) == 1

    # 再移除 web->api：所有路径消失，影响结束
    apply_deps(client, remove=[edge("web", "api")])
    assert impacts(client, "web", status="active")["active_impacts"] == []
    # api 仍直接依赖 db，其影响不受 web 边删除影响
    assert len(impacts(client, "api", status="active")["active_impacts"]) == 1


def test_ended_periods_survive_later_topology_changes(client):
    config(client, "web", "a1")
    config(client, "db", "a1")
    config(client, "api", "a1")
    apply_deps(client, add=[edge("web", "db")])
    signal(client, "db", "a1", 1, "on")
    apply_deps(client, remove=[edge("web", "db")])
    before = impacts(client, "web", status="all")["impacts"]
    assert len(before) == 1 and before[0]["ended_at"] is not None

    # 后续拓扑变化（包括重建同一条边再删掉）不能改写已结束的时段
    apply_deps(client, add=[edge("web", "api"), edge("web", "db")])
    apply_deps(client, remove=[edge("web", "db")])
    after = impacts(client, "web", status="all")["impacts"]
    first = [p for p in after if p["impact_id"] == before[0]["impact_id"]]
    assert first == before  # 历史行原样保留
    # 重建又删除产生的是新时段，与历史行并存
    assert len(after) == 2


def test_impact_reopens_as_new_period_when_path_restored(client):
    config(client, "web", "a1")
    config(client, "db", "a1")
    apply_deps(client, add=[edge("web", "db")])
    signal(client, "db", "a1", 1, "on")
    apply_deps(client, remove=[edge("web", "db")])
    first = impacts(client, "web", status="all")["impacts"][0]
    assert first["end_reason"] == "topology_changed"

    # 故障仍在进行，恢复依赖 -> 开启新时段（新 impact_id），旧时段保留
    apply_deps(client, add=[edge("web", "db")])
    active = impacts(client, "web", status="active")["active_impacts"]
    assert len(active) == 1
    assert active[0]["impact_id"] != first["impact_id"]
    assert active[0]["started_at"] >= first["ended_at"]
    history = impacts(client, "web", status="all")["impacts"]
    assert len(history) == 2


def test_new_incident_starts_fresh_impact_after_previous_ended(client):
    config(client, "web", "a1")
    config(client, "db", "a1")
    apply_deps(client, add=[edge("web", "db")])
    signal(client, "db", "a1", 1, "on")
    signal(client, "db", "a1", 2, "off")
    assert incident_status(client, "db") == "ended"

    # 同一产品再次故障：新故障 ID、新时段
    sig = signal(client, "db", "a1", 3, "on")
    history = impacts(client, "web", status="all")["impacts"]
    assert len(history) == 2
    assert {p["incident_id"] for p in history} == {1, sig["incident_id"]}
    active = [p for p in history if p["active"]]
    assert len(active) == 1 and active[0]["incident_id"] == sig["incident_id"]


# ------------------------------------------------------------------ 查询接口
def test_global_impacts_query_and_filters(client):
    config(client, "web", "a1")
    config(client, "api", "a1")
    config(client, "db", "a1")
    apply_deps(client, add=[edge("web", "db"), edge("api", "db")])
    sig = signal(client, "db", "a1", 1, "on")

    all_active = client.get(f"{V1}/impacts", params={"status": "active"}).json()
    assert {p["product_id"] for p in all_active} == {"web", "api"}

    by_product = client.get(
        f"{V1}/impacts", params={"product_id": "web"}
    ).json()
    assert len(by_product) == 1 and by_product[0]["product_id"] == "web"

    by_root = client.get(
        f"{V1}/impacts", params={"root_product_id": "db", "incident_id": sig["incident_id"]}
    ).json()
    assert len(by_root) == 2

    signal(client, "db", "a1", 2, "off")
    ended = client.get(f"{V1}/impacts", params={"status": "ended"}).json()
    assert len(ended) == 2
    assert client.get(f"{V1}/impacts", params={"status": "active"}).json() == []
    # 非法状态值
    bad = client.get(f"{V1}/impacts", params={"status": "bogus"})
    assert bad.status_code == 422


def test_impact_events_in_product_stream(client):
    config(client, "web", "a1")
    config(client, "db", "a1")
    apply_deps(client, add=[edge("web", "db")])
    signal(client, "db", "a1", 1, "on")
    signal(client, "db", "a1", 2, "off")

    kinds = [
        e["kind"] for e in client.get(f"{P}/web/events").json()
    ]
    assert "dependency_updated" in kinds
    assert "impact_started" in kinds
    assert "impact_ended" in kinds


def test_check_reports_clean_state_with_impacts(client):
    config(client, "web", "a1")
    config(client, "db", "a1")
    apply_deps(client, add=[edge("web", "db")])
    signal(client, "db", "a1", 1, "on")
    check = client.get(f"{P}/web/check").json()
    assert check["problems"] == []
    signal(client, "db", "a1", 2, "off")
    assert client.get(f"{P}/web/check").json()["problems"] == []


# ------------------------------------------------------- 既有行为不受影响
def test_alert_flow_unaffected_by_dependencies(client):
    config(client, "web", "a1", team="sre", area="pay")
    config(client, "db", "a1")
    apply_deps(client, add=[edge("web", "db")])

    # web 自身的告警-领用-结案流程照常
    signal(client, "web", "a1", 1, "on")
    r = client.post(f"{P}/web/areas/pay/claim", json={"team_id": "sre"})
    assert r.status_code == 200
    signal(client, "web", "a1", 2, "off")
    r = client.post(f"{P}/web/areas/pay/confirm", json={"team_id": "sre"})
    assert r.status_code == 200 and r.json()["incident_ended"] is True
    # web 自己的故障不影响自己（影响只沿依赖传播到其他产品）
    assert impacts(client, "web", status="all")["impacts"] == []


# ------------------------------------------------------------------ 并发
def test_concurrent_batches_serialized_and_cycle_safe(tmp_path):
    db = Database(tmp_path / "c.db")
    db.initialize()
    coord = Coordinator(db)
    deps = DependencyCoordinator(db)
    coord.put_config("a", "al", {"team_id": "t", "area_id": "z"})
    coord.put_config("b", "al", {"team_id": "t", "area_id": "z"})

    barrier = threading.Barrier(2)
    results = []
    lock = threading.Lock()

    def apply(batch):
        barrier.wait()
        try:
            deps.apply_batch({"add": [batch], "remove": []})
            with lock:
                results.append("ok")
        except DomainError as e:
            with lock:
                results.append(e.code)

    # 两个并发批次方向相反，合起来必然成环：串行提交后恰好一个成功。
    t1 = threading.Thread(target=apply, args=({"dependent": "a", "dependency": "b"},))
    t2 = threading.Thread(target=apply, args=({"dependent": "b", "dependency": "a"},))
    t1.start(); t2.start(); t1.join(); t2.join()
    assert sorted(results) == ["dependency_cycle", "ok"]
    edges = deps.list_edges()["edges"]
    assert len(edges) == 1
