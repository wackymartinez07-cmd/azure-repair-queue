# Repair queue runbook

## Detect

A growing repair queue, a job left `RUNNING`, or an increase in `repair_conflicts_total` or `repair_quarantined_total` warrants investigation. The local drill exports `repair_applied_total`, `repair_conflicts_total`, and `repair_quarantined_total` from the Fleet table at `/metrics` on `127.0.0.1:8080`. These counters describe durable outcomes, not the number of deliveries. Check queue age and worker health in a production deployment as well; this local exercise does not install a monitoring stack.

## Triage

1. Find the target and job ID in the structured events. Read the `Fleet` row for that target/job and compare its payload hash and state with the request. Do not log real configuration contents.
2. Read the target Blob's revision, embedded job ID, lease state, and ETag. An embedded matching ID and desired revision with a `RUNNING` ledger row indicates a write may have completed before the worker died.
3. Inspect queue visibility and dequeue count. A stale expected revision or a reused job ID with different contents is a conflict, not a reason to overwrite. Inspect the `quarantine` row and poison notification for malformed messages.

## Mitigate and verify

Stop competing repairs for the affected target. Confirm the lease owner is dead and the lease belongs to this operation before breaking it. Do not break a live or foreign lease. Release or wait for the queue message's visibility, then let a worker reacquire the lease and reconcile the Blob against the ledger. A matching embedded job ID can be marked `APPLIED` without a second write; a different revision must become `CONFLICT`. A worker deletes a message only with its current receipt and only after the outcome is durable.

For the local lab, `./lab demo azure-repair-queue` from `cloud-sre-index` performs this sequence in disposable resources. Compare the Blob revision, job ID, write count and ETag before and after reconciliation; query the matching Table row, queue count, and `/metrics`. The recovery event measures the monotonic interval from detecting the terminated worker to the first verified good target and ledger read. The incident event reports observed lost records separately. The third malformed delivery creates one Table quarantine record before deletion and issues a poison notification. The consumer deduplicates notifications by original message ID; a crash between sending and recording the send can produce duplicate queue notifications.

Escalate to the service owner if a live owner cannot be identified, the Blob and ledger disagree in a way reconciliation cannot prove, a conditional write fails unexpectedly, queue age continues to grow, or a poison record cannot be resolved. Preserve the job ID, revision, relevant ETags, event times and non-sensitive errors. Do not force an unconditional write or delete an unresolved message to clear the alert.

## Production design — not deployed

An authenticated submitter sends jobs to Storage Queue. Zone-redundant Azure Container Apps workers compete for deliveries, use managed identities and private endpoints, and write a lease- and ETag-protected Blob configuration plus a conditional Table ledger. Blob revision and job ID remain together as the fencing authority; ledger recovery reconciles from the Blob. A poison consumer and an Azure Monitor alert route quarantine events to an on-call runbook. Separate identities limit submit, repair, and read access.

Design objectives are **99% of valid repairs settled within five minutes**, **RTO 10 minutes**, and **no lost acknowledged jobs**. They are targets, not measurements from this lab. Scale workers from queue backlog and oldest-message age, while bounding concurrent work per target. Blob lease, conditional write, queue, and Table transactions all add cost; outbox replays and long-lived contention increase it further. Retain repair and quarantine records for the operational and audit window, and test recovery after worker loss.

Residual risks include the cross-service gap between Blob, Table, and Queue; the reconciliation and idempotent poison consumer address crashes but are not an atomic transaction across those services. A lease break must be authorized and fenced by operational procedure. The local in-memory emulator does not prove production durability, identity enforcement, zone resilience, timing, or actual host remediation.
