"""Fault injection against the real worker processes and local storage APIs."""
import argparse
import json
import os
import signal
import subprocess
import sys
import time

from azure.core import MatchConditions
from azure.core.exceptions import HttpResponseError
from azure.data.tables import UpdateMode
from azure.storage.blob import BlobLeaseClient
from sandbox import WORK, check, event, poll

from src.model import canonical
from src.store import Fleet


def start_worker(name, barrier=None):
    command = [sys.executable, "-m", "src.worker", "--name", name]
    if barrier:
        command.extend(("--barrier", barrier))
    return subprocess.Popen(command)


def run_worker(name, *, consume_poison=False):
    command = [sys.executable, "-m", "src.worker", "--name", name]
    if consume_poison:
        command.append("--consume-poison")
    subprocess.run(command, check=True, timeout=60)


def wait_marker(name):
    path = WORK / name
    poll(path.exists, timeout=45)
    return json.loads(path.read_text())


def kill_after_write(process, barrier):
    written = wait_marker(barrier + "-written.json")
    # The unreaped child's pidfd cannot be reused for an unrelated process.
    pidfd = os.pidfd_open(process.pid)
    try:
        subprocess.run([sys.executable, "-m", "src.faults", "kill", "--pidfd", str(pidfd)],
                       pass_fds=(pidfd,), check=True, timeout=10)
    finally:
        os.close(pidfd)
    check(process.wait(timeout=10) == -signal.SIGKILL, "worker was not killed between blob and ledger")
    return written


def release_delivery(fleet, leased):
    fleet.repairs.update_message(leased["message_id"], leased["pop_receipt"], leased["content"], visibility_timeout=0)


def prove_stale_ledger(fleet, group, key, etag, started):
    update = {"PartitionKey": group, "RowKey": key, "State": "CONFLICT"}
    try:
        fleet.table.update_entity(update, mode=UpdateMode.MERGE, etag=etag,
                                  match_condition=MatchConditions.IfNotModified)
    except HttpResponseError as exc:
        check(exc.status_code == 412, f"stale ledger: unexpected HTTP {exc.status_code}")
        event("fencing", "stale-ledger-rejected", started, status=exc.status_code)
    else:
        raise AssertionError("stale ledger update succeeded")


def prove_fencing(fleet, target, leased, written, started):
    blob = fleet.blob(target)
    before = blob.download_blob().readall()
    BlobLeaseClient(blob).break_lease(lease_break_period=0)
    current = blob.acquire_lease(lease_duration=-1)
    try:
        check(written["etag"] != leased["etag"], "write did not change ETag")
        for label, lease, etag in (("stale-lease-rejected", leased["lease_id"], written["etag"]),
                                   ("stale-etag-rejected", current, leased["etag"])):
            try:
                blob.upload_blob(canonical({"revision": 999, "job_id": "forbidden", "writes": 999}),
                                 overwrite=True, lease=lease, etag=etag, match_condition=MatchConditions.IfNotModified)
            except HttpResponseError as exc:
                check(exc.status_code == 412, f"{label}: unexpected HTTP {exc.status_code}")
                event("fencing", label, started, status=exc.status_code)
            else:
                raise AssertionError(f"{label}: stale write succeeded")
        check(blob.download_blob().readall() == before, "stale writer changed target")
    finally:
        current.release()


def inject_fencing(target):
    subprocess.run([sys.executable, "-m", "src.faults", "fence", "--target", target], check=True, timeout=30)


def inject_stale_ledger(row):
    subprocess.run([sys.executable, "-m", "src.faults", "ledger", "--group", row["PartitionKey"],
                    "--key", row["RowKey"], "--etag", row.metadata["etag"]], check=True, timeout=30)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("kill", "fence", "ledger"))
    parser.add_argument("--pidfd", type=int)
    parser.add_argument("--target")
    parser.add_argument("--group")
    parser.add_argument("--key")
    parser.add_argument("--etag")
    args = parser.parse_args()
    started = time.monotonic()
    if args.action == "kill":
        signal.pidfd_send_signal(args.pidfd, signal.SIGKILL)
        event("fault-process", "terminate", started, pid=os.getpid())
    elif args.action == "fence":
        prove_fencing(Fleet(), args.target, wait_marker("winner-leased.json"), wait_marker("winner-written.json"), started)
    else:
        prove_stale_ledger(Fleet(), args.group, args.key, args.etag, started)


if __name__ == "__main__":
    main()
