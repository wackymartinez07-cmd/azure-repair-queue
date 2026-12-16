# Azure repair queue: did the first worker finish?

[Portfolio](https://github.com/wackymartinez07-cmd/cloud-sre-index) · [Runbook](runbook.md) · [Drill](src/drill.py) · [Tests](tests/test_drill.py) · [Recorded checks](https://github.com/wackymartinez07-cmd/cloud-sre-index/blob/main/verification.json)

A worker changes `faulty-api` from revision 7 to 8 and dies. Its job still says `RUNNING`. Queue Storage delivers the repair to another worker. **What can the second worker trust?**

The blob contains both revision 8 and the job ID `crash-1`. That pair lets the replacement finish the ledger entry without writing the configuration twice.

![A worker dies after writing revision 8. Its replacement reconciles the job, rejects stale writes and quarantines malformed input.](architecture/run.png)

## Run locally

Use Linux x86-64, Python 3.11+, rootless Podman with user namespaces and delegated cgroup v2, and access to public dependencies. You need read access to both repositories, but no cloud account or existing cluster. Start in an empty parent directory:

```sh
git clone https://github.com/wackymartinez07-cmd/cloud-sre-index.git
git clone https://github.com/wackymartinez07-cmd/azure-repair-queue.git
cd cloud-sre-index
./lab prepare azure-repair-queue
./lab demo azure-repair-queue
./lab verify azure-repair-queue
```

Already have the [operator](https://github.com/wackymartinez07-cmd/cloud-sre-index#requirements)? Clone only the missing repository alongside it. Run one cluster drill at a time. Each `demo` or `verify` creates a fresh kind cluster, checks network isolation and removes the cluster at the end. The screenshot shows selected events from a local demo.

## Read the blob before retrying

The [worker](src/worker.py) takes a lease on the target blob, checks the expected revision and writes with both the lease ID and the observed ETag. It stores the job ID alongside the new revision. The Table ledger records the outcome before the worker deletes the queue message with its current receipt.

| Delivery | Evidence | Safe action |
|---|---|---|
| Same job after the crash | The blob already contains `crash-1` at revision 8 | Mark it `APPLIED` without a second blob write |
| A different job expects 7 | The current revision is 8 | Record a conflict |
| The same ID now asks for 10 | The payload hash differs | Reject the collision |
| Malformed input arrives three times | The original message ID identifies the failure | Save one quarantine record before removing the source message |

The [fault injector](src/faults.py) terminates the writer after the blob change. The drill breaks the owned lease and makes the message visible again. Look for `killed-after-write` followed by `reconciled`. The independent check compares the blob, ledger and queue with the applied, conflict and quarantine counters. Poison notifications are deduplicated on consumption.

## Local architecture

OpenTofu deploys a storage account through ARM. Crossplane manages the isolated workload. The application creates its own queues, blobs and table, then feeds them [synthetic jobs](fixtures/repairs.json). It implements the poison path itself. No worker modifies a host.

![Two workers compete for a blob lease and reconcile a Table record before acknowledging the queue message.](architecture/local.svg)

[OpenTofu](infra/main.tf) · [Crossplane composition](platform/composition.yaml) · [Diagram source](architecture/local.architecture.json) · [Interactive HTML](architecture/local.html)

## Production design — not deployed

Container Apps workers would use managed identities and private endpoints. Keep the revision and the job ID in one protected write. Scale by backlog and oldest-message age, accounting for the extra storage transactions on retries. The in-memory emulator does not demonstrate zone failover or survival of storage loss.

<details>
<summary>View the production architecture</summary>

![Zone-redundant Container Apps workers access Queue, Blob and Table through private endpoints.](architecture/production.svg)

[Diagram source](architecture/production.architecture.json) · [Interactive HTML](architecture/production.html)

</details>

Open the HTML files from the local checkout. The [runbook](runbook.md) covers escalation, recovery targets and the risks that remain.
