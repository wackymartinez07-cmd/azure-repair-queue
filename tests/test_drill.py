import json
import os
from pathlib import Path

from sandbox import WORK, request, storage

from src.drill import run
from src.model import canonical, digest


CASES = json.loads((Path(__file__).resolve().parent.parent / "fixtures" / "repairs.json").read_text())


def test_phase():
    phase = os.environ["LAB_PHASE"]
    run(phase)

    # These are fresh service clients and reads, not the controller's cached observations.
    table = storage("table").get_table_client("Fleet")
    rows = list(table.list_entities())
    by_key = {(row["PartitionKey"], row["RowKey"]): row for row in rows}
    containers = storage("blob").get_container_client("configs")
    queues = storage("queue")
    trace = [json.loads(line) for line in (WORK / "events.jsonl").read_text().splitlines()]
    trace = [row for row in trace if row["scenario"] == phase]
    assert all({"project", "scenario", "phase", "outcome", "elapsed_ms"} <= row.keys() for row in trace)

    counts = {state: sum(row.get("State") == state for row in rows)
              for state in ("APPLIED", "CONFLICT", "QUARANTINED")}
    status, body, _ = request("GET", "http://127.0.0.1:8080/metrics")
    assert status == 200
    signals = dict(line.split() for line in body.decode().splitlines())
    assert {key: int(value) for key, value in signals.items()} == {
        "repair_applied_total": counts["APPLIED"],
        "repair_conflicts_total": counts["CONFLICT"],
        "repair_quarantined_total": counts["QUARANTINED"],
    }
    assert queues.get_queue_client("repairs").get_queue_properties().approximate_message_count == 0
    assert queues.get_queue_client("poison").get_queue_properties().approximate_message_count == 0

    healthy = CASES["healthy"]
    healthy_row = by_key[("target:" + healthy["target"], healthy["job_id"])]
    assert healthy_row["State"] == "APPLIED"
    assert healthy_row["PayloadHash"] == digest(canonical(healthy))
    blob = containers.get_blob_client(healthy["target"])
    assert json.loads(blob.download_blob().readall()) == {"revision": 8, "job_id": healthy["job_id"], "writes": 1}

    if phase == "healthy":
        assert counts == {"APPLIED": 1, "CONFLICT": 0, "QUARANTINED": 0}
        assert any(row["phase"] == "healthy" and row["outcome"] == "verified" for row in trace)
        return

    assert phase == "incident"
    crash, stale, collision = (CASES[k] for k in ("crash", "stale", "collision"))
    target = crash["target"]
    fault_blob = containers.get_blob_client(target)
    assert json.loads(fault_blob.download_blob().readall()) == {"revision": 8, "job_id": crash["job_id"], "writes": 1}
    assert fault_blob.get_blob_properties().etag == json.loads((WORK / "winner-written.json").read_text())["etag"]
    target_group = "target:" + target
    assert by_key[(target_group, crash["job_id"])]["State"] == "APPLIED"
    assert by_key[(target_group, crash["job_id"])]["PayloadHash"] == digest(canonical(crash))
    assert by_key[(target_group, stale["job_id"])]["State"] == "CONFLICT"
    collision_key = "collision." + crash["job_id"] + "." + digest(canonical(collision))
    assert by_key[(target_group, collision_key)]["Reason"] == "job-id-reused"
    assert by_key[(target_group, collision_key)]["State"] == "CONFLICT"
    quarantines = [row for row in rows if row["PartitionKey"] == "quarantine"]
    consumed = [row for row in rows if row["PartitionKey"] == "poison-consumed"]
    assert len(quarantines) == len(consumed) == 1
    quarantine = quarantines[0]
    assert quarantine["State"] == "QUARANTINED" and quarantine["Notification"] == "SENT"
    assert quarantine["PayloadHash"] == digest(CASES["malformed"])
    assert consumed[0]["RowKey"] == quarantine["RowKey"]
    assert counts == {"APPLIED": 2, "CONFLICT": 2, "QUARANTINED": 1}

    observed = {(row["phase"], row["outcome"]) for row in trace}
    assert {("lease", "busy"), ("fault-process", "terminate"), ("worker", "killed-after-write"), ("job", "reconciled"),
            ("job", "revision-conflict"), ("job", "payload-conflict"), ("job", "duplicate"),
            ("fencing", "stale-lease-rejected"), ("fencing", "stale-etag-rejected"), ("fencing", "stale-ledger-rejected"),
            ("poison-consume", "new"), ("poison-consume", "duplicate")} <= observed
    winner_pid = next(row["pid"] for row in trace if row["phase"] == "worker-process" and row["worker"] == "worker-a")
    competitor_pid = next(row["pid"] for row in trace if row["phase"] == "worker-process" and row["worker"] == "worker-b")
    fault_pid = next(row["pid"] for row in trace if row["phase"] == "fault-process")
    assert len({winner_pid, competitor_pid}) == 2 and fault_pid != winner_pid
    attempts = [row["deliveries"] for row in trace if row["phase"] == "invalid"]
    assert attempts == [1, 2]
    quarantined = next(row for row in trace if row["phase"] == "quarantine")
    assert quarantined["deliveries"] == 3 and quarantined["message_id"] == quarantine["RowKey"]
    assert next(row for row in trace if row["phase"] == "job" and row["outcome"] == "reconciled")["worker"] == "worker-b"
    assert next(row for row in trace if row["phase"] == "recovery")["elapsed_ms"] >= 0
    assert next(row for row in trace if row["phase"] == "loss")["observed_lost_records"] == 0
    assert next(row for row in trace if row["phase"] == "incident")["observed_lost_records"] == 0
