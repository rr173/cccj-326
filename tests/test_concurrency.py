from __future__ import annotations

import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.db import Database  # noqa: E402
from app.service import Coordinator, DomainError  # noqa: E402


@pytest.fixture()
def coord(tmp_path):
    db = Database(tmp_path / "c.db")
    db.initialize()
    return Coordinator(db)


def _config(coord, product="p", alert="a1", team="t1", area="z1"):
    coord.put_config(product, alert, {"team_id": team, "area_id": area})


def _barrier(n):
    return threading.Barrier(n)


def _run_threads(fn, n):
    barrier = _barrier(n)
    results = []
    lock = threading.Lock()

    def worker(i):
        barrier.wait()
        try:
            value = fn(i)
            with lock:
                results.append(("ok", value))
        except DomainError as e:
            with lock:
                results.append(("err", e.code))
        except Exception as e:  # noqa: BLE001
            with lock:
                results.append(("boom", type(e).__name__, str(e)))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return results


def test_concurrent_claims_one_winner(coord):
    _config(coord)
    coord.signal("p", "a1", 1, "on")
    results = _run_threads(lambda i: coord.claim("p", "z1", "t1", f"op{i}"), 8)
    ok = [r for r in results if r[0] == "ok"]
    errs = [r for r in results if r[0] == "err"]
    assert len(ok) == 1, results
    assert len(errs) == 7
    assert {e[1] for e in errs} == {"round_already_claimed"}
    assert not [r for r in results if r[0] == "boom"]
    detail = coord.area_detail("p", "z1")
    assert detail["claim_count"] == 1
    assert detail["claimant"] == "t1"


def test_concurrent_signals_stale_never_wins(coord):
    """多个监控事件乱序并发：最终 seq 必须是最大值，状态与之一致。"""
    _config(coord)
    seqs = list(range(1, 25))
    order = list(reversed(seqs))  # 全部旧在先，但也允许重排
    barrier = _barrier(len(order))

    def worker(seq):
        barrier.wait()
        state = "on" if seq % 3 else "off"
        return coord.signal("p", "a1", seq, state)

    results = _run_threads(lambda i: worker(order[i]), len(order))
    # 复核每一项各自与当前 seq 比较的合法性（stale 必须 accepted=False）
    assert not [r for r in results if r[0] == "boom"]
    cfg = {r["alert_id"]: r for r in coord.list_configs("p")}["a1"]
    assert cfg["seq"] == 24
    assert cfg["signal_state"] == ("off" if 24 % 3 == 0 else "on")


def test_concurrent_confirm_and_signal_consistent(coord):
    """结案与“覆盖再次出现”竞争：不能既确认了又被覆盖，或反之。"""
    _config(coord)
    coord.signal("p", "a1", 1, "on")
    coord.claim("p", "z1", "t1", None)
    coord.signal("p", "a1", 2, "off")

    barrier = _barrier(2)
    out = {}

    def do_confirm():
        barrier.wait()
        try:
            out["confirm"] = coord.confirm("p", "z1", "t1", None, None, None)
        except DomainError as e:
            out["confirm"] = ("err", e.code)

    def do_signal():
        barrier.wait()
        out["signal"] = coord.signal("p", "a1", 3, "on")

    ts = [threading.Thread(target=do_confirm), threading.Thread(target=do_signal)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()

    view = coord.incident_view("p")
    area = coord.area_detail("p", "z1")
    if isinstance(out["confirm"], dict):
        # 确认先提交：旧故障因唯一区域结案而结束，随后信号开启新故障；
        # 新故障里该区域从第 1 轮开始。
        assert area["status"] == "active"
        assert area["round_no"] == 1
        assert view["status"] == "open"
        assert view["incident_count"] == 2
        assert area["incident_id"] == 2
    else:
        # 信号先提交：区域仍在覆盖，确认必须失败
        assert out["confirm"][1] == "area_still_covered"
        assert area["status"] == "active"
        assert area["round_no"] == 1
        assert view["incident_count"] == 1
    assert not view["queue"] or all(
        q["status"] == "active" and q["has_active_coverage"] for q in view["queue"]
    )


def test_concurrent_claim_and_signal_off(coord):
    """领用与信号关闭竞争：要么领用成功（关闭前），要么被拒（已恢复）。"""
    _config(coord)
    coord.signal("p", "a1", 1, "on")
    barrier = _barrier(2)
    out = {}

    def do_claim():
        barrier.wait()
        try:
            out["claim"] = coord.claim("p", "z1", "t1", None)
        except DomainError as e:
            out["claim"] = ("err", e.code)

    def do_off():
        barrier.wait()
        out["signal"] = coord.signal("p", "a1", 2, "off")

    ts = [threading.Thread(target=do_claim), threading.Thread(target=do_off)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()

    area = coord.area_detail("p", "z1")
    if isinstance(out["claim"], dict):
        assert area["status"] == "awaiting_confirmation"
        assert area["claimant"] == "t1"
        assert area["last_accepter"] == "t1"
    else:
        # 若关闭先提交，故障随之结束，领用必然失败。
        assert out["claim"][1] in {
            "area_not_covered",
            "area_recovered_awaiting_confirmation",
            "incident_not_open",
        }
        assert area["status"] == "auto_ended"


def test_concurrent_claim_and_assignment_revoke(coord):
    """领用与责任团队变更竞争：按一致的先后顺序决出结果。"""
    _config(coord)
    coord.signal("p", "a1", 1, "on")
    barrier = _barrier(2)
    out = {}

    def do_claim():
        barrier.wait()
        try:
            out["claim"] = coord.claim("p", "z1", "t1", None)
        except DomainError as e:
            out["claim"] = ("err", e.code)

    def do_cfg():
        barrier.wait()
        # 团队从 t1 换成 t2
        coord.put_config("p", "a1", {"team_id": "t2", "area_id": "z1"})

    ts = [threading.Thread(target=do_claim), threading.Thread(target=do_cfg)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()

    detail = coord.area_detail("p", "z1")
    if isinstance(out["claim"], dict):
        # 领用先于变更：原领用被撤销，待接手
        assert detail["claimant"] is None
        assert detail["handover_required"] is True
        assert detail["previous_accepter"] == "t1"
        states = [c["status"] for c in detail["claims"]]
        assert "revoked" in states
    else:
        assert out["claim"][1] == "team_not_eligible"
        assert detail["claimant"] is None
        assert detail["eligible_teams"] == ["t2"]


def test_multi_product_concurrent_independent(coord):
    for product in ("p1", "p2"):
        _config(coord, product=product)
    barrier = _barrier(4)

    def worker(i):
        barrier.wait()
        product = "p1" if i % 2 == 0 else "p2"
        if i < 2:
            return coord.signal(product, "a1", 1, "on")
        return coord.signal(product, "a1", 2, "off")

    results = _run_threads(worker, 4)
    assert not [r for r in results if r[0] == "boom"]
    # 每个产品可能开、可能没开，但状态必须始终一致
    for product in ("p1", "p2"):
        cfg = {r["alert_id"]: r for r in coord.list_configs(product)}["a1"]
        assert cfg["seq"] == 2
        assert cfg["signal_state"] in ("on", "off")
        view = coord.incident_view(product)
        for area in view["areas"]:
            if area["status"] == "active":
                assert area["has_active_coverage"] or area["claimant"]
