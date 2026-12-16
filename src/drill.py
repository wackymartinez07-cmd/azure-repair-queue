"""Exercise actual queue deliveries, worker crashes, fencing, and recovery."""
import argparse
import json
import time
from pathlib import Path

from azure.core.exceptions import ResourceNotFoundError
from sandbox import WORK, check, event, metrics

from src.faults import inject_fencing, inject_stale_ledger, kill_after_write, release_delivery, run_worker, start_worker, wait_marker
from src.model import canonical, digest, partition
from src.store import Fleet


FIXTURES = Path(__file__).resolve().parent.parent / "fixtures" / "repairs.json"


def publish_metrics(fleet):
    counts = fleet.counts()
    metrics({"repair_applied_total": counts["APPLIED"],
             "repair_conflicts_total": counts["CONFLICT"],
             "repair_quarantined_total": counts["QUARANTINED"]})


def healthy(fleet, cases):
    started = time.monotonic()
    job = cases["healthy"]
    fleet.initial_target(job["target"], job["expected_revision"])
    message = fleet.submit(canonical(job))
    run_worker("healthy")
    check(fleet.row(partition(job["target"]), job["job_id"])["State"] == "APPLIED", "healthy job not recorded")
    check(fleet.read_blob(job["target"]) == {"revision": 8, "job_id": job["job_id"], "writes": 1},
          "healthy target not repaired")
    fleet.empty()
    publish_metrics(fleet)
    event("healthy", "verified", started, accepted_message=message.id)


def incident(fleet, cases):
    started = time.monotonic()
    crash, stale, collision = (cases[k] for k in ("crash", "stale", "collision"))
    target = crash["target"]
    fleet.initial_target(target, crash["expected_revision"])
    accepted = fleet.submit(canonical(crash))
    winner = start_worker("worker-a", "winner")
    try:
        leased = wait_marker("winner-leased.json")
        check(leased["message_id"] == accepted.id, "winner received a different job")
        fleet.submit(canonical(stale))
        run_worker("worker-b")
        busy = wait_marker("lease-busy.json")
        check(busy["job_id"] == stale["job_id"] and busy["worker"] == "worker-b", "second worker did not contend")
        (WORK / "winner-continue").write_text("continue")
        written = kill_after_write(winner, "winner")
        detected = time.monotonic()
        old_row = fleet.row(partition(target), crash["job_id"])
        check(old_row["State"] == "RUNNING", "crash did not precede completion")
        check(fleet.read_blob(target) == {"revision": 8, "job_id": crash["job_id"], "writes": 1},
              "crashed worker did not durably write")
        event("worker", "killed-after-write", started, job_id=crash["job_id"])
        inject_fencing(target)
        release_delivery(fleet, leased)
        # Either the released stale job or the crashed job can be delivered first.
        run_worker("worker-b")
        run_worker("worker-b")
        check(fleet.row(partition(target), crash["job_id"])["State"] == "APPLIED", "crashed job not reconciled")
        check(fleet.row(partition(target), stale["job_id"])["State"] == "CONFLICT", "stale job not rejected")
        check(fleet.read_blob(target) == {"revision": 8, "job_id": crash["job_id"], "writes": 1},
              "reconciliation repeated or lost the write")
        check(fleet.blob(target).get_blob_properties().etag == written["etag"], "recovery rewrote the blob")
        event("recovery", "verified", detected, job_id=crash["job_id"])
        inject_stale_ledger(old_row)
        check(fleet.row(partition(target), crash["job_id"])["State"] == "APPLIED", "stale ledger changed outcome")
    finally:
        if winner.poll() is None:
            winner.kill()
            winner.wait(timeout=10)

    # A completed redelivery is a no-op; a different payload under its ID is a conflict.
    fleet.submit(canonical(crash))
    run_worker("worker-b")
    fleet.submit(canonical(collision))
    run_worker("worker-b")
    collision_key = "collision." + collision["job_id"] + "." + digest(canonical(collision))
    check(fleet.row(partition(target), collision_key)["State"] == "CONFLICT", "job ID reuse not recorded")
    check(fleet.blob(target).get_blob_properties().etag == written["etag"], "duplicate or conflict changed target")

    malformed = fleet.submit(cases["malformed"])
    for delivery in (1, 2, 3):
        run_worker("worker-b")
        if delivery < 3:
            visible = list(fleet.repairs.peek_messages(max_messages=1))
            check(len(visible) == 1 and visible[0].id == malformed.id, "invalid message disappeared before quarantine")
    quarantine = fleet.row("quarantine", malformed.id)
    check(quarantine["State"] == "QUARANTINED" and quarantine["Notification"] == "SENT", "quarantine incomplete")
    # A retry after sending but before marking SENT can emit the same intent twice.
    fleet.poison.send_message(canonical({"message_id": malformed.id}))
    run_worker("poison-reader", consume_poison=True)
    fleet.empty()
    check(fleet.row("poison-consumed", malformed.id)["Source"] == malformed.id, "poison notification not consumed")

    outcomes = ((partition(target), crash["job_id"], "APPLIED"), (partition(target), stale["job_id"], "CONFLICT"),
                (partition(target), collision_key, "CONFLICT"), ("quarantine", malformed.id, "QUARANTINED"))
    lost = 0
    for group, key, expected in outcomes:
        try:
            lost += fleet.row(group, key)["State"] != expected
        except ResourceNotFoundError:
            lost += 1
    event("loss", "observed", started, observed_lost_records=lost)
    check(lost == 0, "accepted repair or quarantine outcome missing")
    publish_metrics(fleet)
    event("incident", "verified", started, observed_lost_records=lost, accepted_message=accepted.id,
          quarantined_message=malformed.id)


def run(phase):
    check(phase in ("healthy", "incident"), "unknown phase")
    cases = json.loads(FIXTURES.read_text())
    fleet = Fleet()
    fleet.prepare()
    (healthy if phase == "healthy" else incident)(fleet, cases)


def cleanup():
    Fleet().clear_owned()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=("healthy", "incident"))
    args = parser.parse_args()
    run(args.phase)


if __name__ == "__main__":
    main()
