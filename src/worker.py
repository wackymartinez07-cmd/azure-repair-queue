"""One competing consumer. A queue receipt is deleted only after a durable outcome."""
import argparse
import json
import os
import time

from azure.core import MatchConditions
from azure.core.exceptions import HttpResponseError
from sandbox import WORK, check, event, poll

from src.model import canonical, digest, parse_job, partition
from src.store import Fleet


def marker(name, value):
    path = WORK / name
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(value, sort_keys=True))
    temporary.replace(path)


def notify_poison(fleet, message, started):
    payload_hash = digest(message.content)
    key = message.id
    fleet.create({"PartitionKey": "quarantine", "RowKey": key, "State": "QUARANTINED",
                  "PayloadHash": payload_hash, "Notification": "PENDING"})
    row = fleet.row("quarantine", key)
    check(row["PayloadHash"] == payload_hash and row["State"] == "QUARANTINED", "quarantine identity mismatch")
    if row["Notification"] == "PENDING":
        # A crash after this send may duplicate the notification; the consumer deduplicates it.
        fleet.poison.send_message(canonical({"message_id": key}))
        fleet.change(row, Notification="SENT")
    fleet.repairs.delete_message(message)
    event("quarantine", "durable", started, message_id=key, deliveries=message.dequeue_count)


def consume_poison(fleet):
    started = time.monotonic()
    while message := fleet.poison.receive_message(visibility_timeout=60):
        content = json.loads(message.content)
        check(set(content) == {"message_id"} and isinstance(content["message_id"], str), "invalid poison notification")
        original = content["message_id"]
        check(fleet.row("quarantine", original)["State"] == "QUARANTINED", "notification has no quarantine record")
        created = fleet.create({"PartitionKey": "poison-consumed", "RowKey": original, "Source": original})
        fleet.poison.delete_message(message)
        event("poison-consume", "new" if created else "duplicate", started, message_id=original)


def collision(fleet, job, payload_hash, message, started):
    row_key = "collision." + job["job_id"] + "." + payload_hash
    fleet.create({"PartitionKey": partition(job["target"]), "RowKey": row_key, "State": "CONFLICT",
                  "JobId": job["job_id"], "PayloadHash": payload_hash, "Reason": "job-id-reused"})
    row = fleet.row(partition(job["target"]), row_key)
    check(row["State"] == "CONFLICT" and row["PayloadHash"] == payload_hash, "conflict identity mismatch")
    fleet.repairs.delete_message(message)
    event("job", "payload-conflict", started, job_id=job["job_id"])


def process_one(name, barrier=None):
    started = time.monotonic()
    event("worker-process", "started", started, worker=name, pid=os.getpid())
    fleet = Fleet()
    message = fleet.repairs.receive_message(visibility_timeout=120)
    if message is None:
        event("receive", "empty", started, worker=name)
        return
    try:
        job = parse_job(message.content)
    except (ValueError, TypeError):
        if message.dequeue_count < 3:
            fleet.repairs.update_message(message, visibility_timeout=0)
            event("invalid", "released", started, deliveries=message.dequeue_count, message_id=message.id)
        else:
            notify_poison(fleet, message, started)
        return

    target, job_id = job["target"], job["job_id"]
    payload_hash = digest(canonical(job))
    fleet.create({"PartitionKey": partition(target), "RowKey": job_id, "JobId": job_id,
                  "PayloadHash": payload_hash, "State": "RUNNING"})
    row = fleet.row(partition(target), job_id)
    if row["PayloadHash"] != payload_hash:
        collision(fleet, job, payload_hash, message, started)
        return
    if row["State"] in ("APPLIED", "CONFLICT"):
        fleet.repairs.delete_message(message)
        event("job", "duplicate", started, worker=name, job_id=job_id, state=row["State"])
        return
    check(row["State"] == "RUNNING", "unexpected ledger state")

    blob = fleet.blob(target)
    try:
        lease = blob.acquire_lease(lease_duration=-1)
    except HttpResponseError as exc:
        if exc.status_code != 409:
            raise
        detected_ns = time.monotonic_ns()
        fleet.repairs.update_message(message, visibility_timeout=0)
        marker("lease-busy.json", {"detected_ns": detected_ns, "worker": name, "job_id": job_id})
        event("lease", "busy", started, worker=name, job_id=job_id, detected_ns=detected_ns)
        return

    try:
        # Another delivery may have completed between the first read and acquiring the lease.
        row = fleet.row(partition(target), job_id)
        check(row["PayloadHash"] == payload_hash, "ledger changed identity")
        if row["State"] in ("APPLIED", "CONFLICT"):
            fleet.repairs.delete_message(message)
            event("job", "duplicate", started, worker=name, job_id=job_id, state=row["State"])
            return
        check(row["State"] == "RUNNING", "unexpected ledger state")
        current = fleet.read_blob(target)
        etag = blob.get_blob_properties().etag
        if barrier:
            marker(barrier + "-leased.json", {"lease_id": lease.id, "etag": etag,
                   "message_id": message.id, "pop_receipt": message.pop_receipt, "content": message.content})
            poll(lambda: (WORK / (barrier + "-continue")).exists(), timeout=60)

        if current["job_id"] == job_id and current["revision"] == job["desired_revision"]:
            result, outcome = "APPLIED", "reconciled"
        elif current["revision"] != job["expected_revision"]:
            result, outcome = "CONFLICT", "revision-conflict"
        else:
            next_value = {"job_id": job_id, "revision": job["desired_revision"], "writes": current["writes"] + 1}
            blob.upload_blob(canonical(next_value), overwrite=True, lease=lease, etag=etag,
                             match_condition=MatchConditions.IfNotModified)
            event("blob-write", "applied", started, worker=name, job_id=job_id, revision=next_value["revision"])
            if barrier:
                marker(barrier + "-written.json", {"etag": blob.get_blob_properties().etag})
                poll(lambda: (WORK / (barrier + "-finish")).exists(), timeout=60)
            result, outcome = "APPLIED", "applied"
        fleet.change(row, State=result)
        fleet.repairs.delete_message(message)
        event("job", outcome, started, worker=name, job_id=job_id, state=result)
    finally:
        lease.release()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--name", required=True)
    parser.add_argument("--barrier")
    parser.add_argument("--consume-poison", action="store_true")
    args = parser.parse_args()
    if args.consume_poison:
        consume_poison(Fleet())
    else:
        process_one(args.name, args.barrier)


if __name__ == "__main__":
    main()
