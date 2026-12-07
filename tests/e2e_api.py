"""End-to-end API flow: configure, alarm, stop, push/cancel, close."""

import json
import os
import threading
import time
import urllib.request
import urllib.error

BASE = os.environ.get("DRILL_BASE", "http://127.0.0.1:8099")


def call(path, payload=None, method="GET"):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        BASE + path, data=data,
        headers={"Content-Type": "application/json"},
        method=method or ("POST" if data is not None else "GET"),
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as res:
            return res.status, json.loads(res.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def wait_state(want, timeout=8):
    end = time.time() + timeout
    while time.time() < end:
        _, snap = call("/api/state")
        if snap["state"] == want:
            return snap
        time.sleep(0.05)
    _, snap = call("/api/state")
    raise AssertionError(f"state {snap['state']} != {want}: {snap.get('failure_reason')}")


def main():
    code, _ = call("/api/reset", {}, "POST")
    assert code == 200

    code, snap = call("/api/configure", {
        "countdown_s": 8,
        "close_reserve_s": 3,
        "delays": {"collector_a": 600, "collector_b": 600},
    }, "POST")
    assert code == 200, snap

    _, snap = call("/api/alarm", {}, "POST")
    assert snap["state"] == "alarmed"
    time.sleep(0.8)

    # A manual re-send is accepted while collecting.
    _, res = call("/api/push/collector_a", {"value": 25.5}, "POST")
    assert res["reading"]["status"] in ("pending", "running", "committed"), res

    # Stop A; a further push to A must be rejected.
    _, snap = call("/api/stop/collector_a", {}, "POST")
    assert snap["collectors"][0]["state"] == "draining", snap["collectors"][0]
    _, res = call("/api/push/collector_a", {"value": 26.0}, "POST")
    assert res["reading"]["status"] == "rejected", res["reading"]

    # B keeps accepting.
    _, res = call("/api/push/collector_b", {"value": 24.0}, "POST")
    assert res["reading"]["status"] != "rejected"

    # Cancel an in-flight write on B, then verify it never reaches SQLite.
    _, res = call("/api/cancel/collector_b", {}, "POST")
    cancelled_ids = res["cancelled"]
    assert cancelled_ids, res

    _, snap = call("/api/stop/collector_b", {}, "POST")
    snap = wait_state("shutting", timeout=2) if False else snap
    # Both paths eventually stop and drain.
    end = time.time() + 5
    while time.time() < end:
        _, snap = call("/api/state")
        if snap["both_stopped"]:
            break
        time.sleep(0.05)
    assert snap["both_stopped"], snap
    for c in snap["collectors"]:
        assert c["in_flight"] == [], c
    # cancelled writes were never committed, so they stay on the re-send
    # list; everything else must have landed.
    for c in snap["collectors"]:
        assert set(c["needs_resend"]) <= set(c["cancelled"]), c

    _, snap = call("/api/close", {}, "POST")
    assert snap["state"] == "closed", snap
    assert snap["closed_at"] is not None
    for c in snap["collectors"]:
        assert c["state"] == "stopped"
        assert c["stopped_at"] is not None

    _, rows = call("/api/readings")
    committed_ids = [r["reading_id"] for r in rows["committed"]]
    assert all(cid not in committed_ids for cid in cancelled_ids), \
        f"cancelled reading landed in DB: {cancelled_ids}"
    for c in rows["snapshot"]["collectors"]:
        assert set(c["committed"]) <= set(committed_ids)
    assert set(committed_ids) >= set(rows["snapshot"]["collectors"][0]["committed"])

    print("API FLOW OK")
    print("  cancelled:", cancelled_ids)
    print("  sqlite rows:", len(committed_ids))
    print("  A committed:", rows["snapshot"]["collectors"][0]["committed"])
    print("  B committed:", rows["snapshot"]["collectors"][1]["committed"])

    # -- power-cut path -----------------------------------------------------
    # Deadline arrives without a close: both paths must freeze, late pushes
    # must be refused, and the re-send lists must not move afterwards.
    code, _ = call("/api/reset", {}, "POST")
    assert code == 200
    code, _ = call("/api/configure", {
        "countdown_s": 3, "close_reserve_s": 1,
        "delays": {"collector_a": 2000, "collector_b": 2000},
    }, "POST")
    assert code == 200
    _, snap = call("/api/alarm", {}, "POST")
    time.sleep(0.3)
    _, ra = call("/api/push/collector_a", {"value": 30.0}, "POST")
    _, rb = call("/api/push/collector_b", {"value": 31.0}, "POST")
    rid_a, rid_b = ra["reading"]["id"], rb["reading"]["id"]
    assert rid_a and rid_b, (ra, rb)
    snap = wait_state("failed", timeout=8)
    lists_before = {
        c["name"]: (c["needs_resend"], c["committed"]) for c in snap["collectors"]
    }
    assert rid_a in lists_before["collector_a"][0], lists_before
    assert rid_b in lists_before["collector_b"][0], lists_before
    assert all(c["state"] in ("stopped", "halted") for c in snap["collectors"])
    _, la = call("/api/push/collector_a", {"value": 32.0}, "POST")
    _, lb = call("/api/push/collector_b", {"value": 33.0}, "POST")
    assert la["reading"]["status"] == "rejected", la
    assert lb["reading"]["status"] == "rejected", lb
    time.sleep(2.5)   # the simulated write delays have long expired
    _, snap = call("/api/state")
    for c in snap["collectors"]:
        assert (c["needs_resend"], c["committed"]) == lists_before[c["name"]], c
        assert c["in_flight"] == [], c
    _, rows = call("/api/readings")
    db_ids = {r["reading_id"] for r in rows["committed"]}
    assert rid_a not in db_ids and rid_b not in db_ids
    _, snap = call("/api/close", {}, "POST")
    assert snap["state"] == "failed" and snap["closed_at"] is None, snap

    # Reset from the failure must not wait for the old simulated delay.
    code, _ = call("/api/reset", {}, "POST")
    assert code == 200
    code, _ = call("/api/configure", {
        "countdown_s": 10, "close_reserve_s": 1,
        "delays": {"collector_a": 8000, "collector_b": 8000},
    }, "POST")
    assert code == 200
    call("/api/alarm", {}, "POST")
    time.sleep(0.3)
    started = time.time()
    code, snap = call("/api/reset", {}, "POST")
    assert code == 200 and snap["state"] == "idle", snap
    assert time.time() - started < 1.0, time.time() - started
    print("POWER-CUT FLOW OK")


if __name__ == "__main__":
    main()
