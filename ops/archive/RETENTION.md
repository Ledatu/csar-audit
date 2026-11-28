# Thirty-day hot history and verified S3 retention

The archive operator implements separate, resumable phases. Exporting does not
permit deletion. Before the first removal in a finite cohort, every batch must
be imported into one isolated PostgreSQL database, compared in a complete read-only
snapshot and covered by an independently readable, version-pinned S3 inventory.
Archive objects have no automatic expiry. ClickHouse is not involved.

## Prerequisites

Use a compatible receiver/operator image on every writer before retirement.
Migration006 installs a compact archived-ID registry and database replay/delete
guards. New receivers retain the existing broker confirmation and quarantine
semantics. Exact archived replays succeed without reinserting hot rows; changed
contents remain conflicts. The event digest preserves PostgreSQL JSONB equality,
including object key order, numeric equality and SQL NULL versus JSON null.

Verify current bucket versioning, encryption/KMS protection, lifecycle, conditional
PUT policy, independent reader and denial of history/version deletion. Historical
provisioning receipts are not fresh configuration proof. Keep the original pinned
archive manifests and the retention inventory outside the application database.
Retain the isolated restored copy through initial removal/reclamation acceptance.
A distinct prefix or credential alone does not prove independent disaster recovery.

Credentials and source/restore DSNs belong in protected operator storage, outside
source checkouts. Configuration files and evidence are mode0600 in a0700 directory.
Never put DSNs or secrets in arguments, output, Git, logs or receipt metadata.
`AUDIT_RETENTION_DATABASE_URL` is the explicit source DSN; the operator verifies
`--source-database` (default `csar_audit`) against the actual SQL database.
`AUDIT_RESTORE_DATABASE_URL` must resolve only to localhost, database
`csar_audit_restore`, without fallback hosts. Use a separate marked PG18.6 volume,
loopback listener and bounded resources; never restore into application PG.

Both writer and independent reader configs are archive-only YAML. Keep the same
bucket/endpoint/region/prefix/environment and distinct authenticated identities.
For example, add to the existing protected writer config:

```yaml
archive:
  # Existing destination and protected auth fields are required too.
  environment: prod
  minimum_age: 720h
  retirement:
    enabled: false
    hot_window: 720h
    batch_size: 200
```

The reader config contains its own read-only credential. Source and target data,
SQL diagnostics and event contents never belong in progress reports.

## Finite cohort phases

Each mutating command requires `--execute`; `status` and `preview` are read-only.
Replace the config paths and RUN_UUID with qualified operator paths/receipts.
Set DSNs through the protected runtime mechanism before invocation.

```sh
csar-audit-archive retention begin --config /protected/writer.yaml --execute
csar-audit-archive retention status --config /protected/writer.yaml --run RUN_UUID
csar-audit-archive retention export --config /protected/writer.yaml --run RUN_UUID --max-steps 100 --execute
csar-audit-archive retention seal --config /protected/writer.yaml --run RUN_UUID --execute
csar-audit-archive retention restore --config /protected/writer.yaml --reader-config /protected/reader.yaml --run RUN_UUID --max-steps 100 --execute
```

Repeat export only while the run is exporting. Bootstrap and all jobs eligible
at its fixed database cutoff must finish before sealing succeeds. The cutoff is
720 hours before the run starts; both occurred time and known receipt time must
be older, so late-received old events remain hot for30 days. Historical NULL
receipt times remain unknown. Trigger/bootstrap reconciliation captures late
commits; it is not a timestamp high-water cursor.

Restore is resumable by batch. Every archive is downloaded with recovery-reader
credentials and fully verified before import; repeated imports are idempotent.
All batches bind to one isolated target identity. At the end the operator reads
every cohort ID again in one target snapshot, compares complete event identities
and original receipt timestamps, exports/verifies the complete S3 inventory and
only then changes state from `sealed` to `restored`. Missing, corrupted or changed
data prevents authorization. A partial successful import is not full recovery.
If the isolated target is lost/damaged before retirement preparation, the explicit
`reset-restore` phase records the previous target/progress and clears authorization
without changing any hot history. It is refused after preparation/removal starts.

Keep retirement disabled until the production restore and bucket-safeguard gates
are accepted. Then enable it only in the qualified operator config and run:

```sh
csar-audit-archive retention preview --config /protected/writer.yaml --run RUN_UUID
csar-audit-archive retention retire --config /protected/writer.yaml --reader-config /protected/reader.yaml --run RUN_UUID --max-steps 1 --execute
```

Reconcile the first bounded removal before increasing work. Each invocation
rechecks the pinned inventory; each removal re-verifies its archive. Transactions
remove at most200 exact manifest IDs, recheck age/content/first receipt, preserve
replay identities and atomically record progress. Schema expansion without an
updated codec stops retirement. The old membership FK is replaced in a short,
separate preparation transaction after full restoration, before per-event locks;
the database delete guard remains active. No DB transaction spans S3 IO.
After every cohort job is reconciled, `retention finish` marks it complete.
A new `begin` then creates the next fixed-cutoff cohort. Commands return bounded
metadata; a supervisor may repeat bounded phases, never infer the next phase from
exit0 alone. State, exact coverage and live safety gates determine progression.

Default inter-batch spacing is1s; minimum100ms and maximum1000 steps/invocation.
Tune only from actual measured latency/WAL/replica/disk budgets. PG errors,
missing objects, corruption, lost claims or uncertain receipts keep data and
progress. Reconcile status before resuming. Never downgrade writers after removal.
Do not reuse the retained registry/membership as permission for S3 expiry.

## Reclamation and observability

Measure net heap/index/TOAST plus pending/catalog/replay metadata, filesystem
free space and retained WAL on all replicas. Use targeted normal VACUUM/ANALYZE
and serial `REINDEX INDEX CONCURRENTLY` for sparse audit indexes after removal.
Normal vacuum makes heap space reusable; it usually does not shrink the heap
file. Reindex needs temporary space, has short lock phases and can leave invalid
intermediate indexes on interruption. Never kill app sessions to force progress.
A heap rewrite is a separate, rehearsed audit-only maintenance window. No
opportunistic VACUUM FULL, pg_repack install, partition migration or backup purge.

Receiver metrics expose installation, observation success, cohort events, restored
jobs, retired events, bootstrap completeness, discovered pending events and overdue
time even when the exporter is operator-managed. Pending counts remain partial
until bootstrap completes; missing counter buckets report observation failure.
Legacy archive lag is measured relative to its configured eligibility age. List
and groups report `storage_coverage` after removal begins; the admin UI explains
that earlier events may require operator-assisted restoration. It does not imply
that a PostgreSQL-only old-date query searched the S3 archive.

## Bounded periodic supervisor

`retention-runner.py` and the example systemd units are opt-in installation
artifacts, not automatically installed by building or publishing the image.
The protected JSON settings point to qualified writer/reader config, a fixed
binary and a receipt directory; the separate mode0600 systemd environment file
supplies DSNs without putting secrets in arguments. The required host health-gate
command must verify the execution packet's actual latency, replica/WAL, broker,
backup and disk budgets before each mutating phase. Absence or failure refuses
progress. A nonblocking host lock prevents duplicate supervisors.

`batch_interval_ms` controls the CLI's existing spacing between export, restore
and retirement batches. It defaults to 1000ms and accepts integer values from 100
through 60000ms. Tune it only from measured live latency/WAL/replica/disk budgets;
it preserves the 200-row bound, proof requirements and disabled-removal default.

`prod-health-gate.py` is the adapter for the qualified three-node application-PG
installation, not a generic installation default. Its protected deployment JSON
includes `release_dir` (accepted recovery-instance receipt) and `health_receipt_dir`
(existing mode0700 receipt directory). `CSAR_AUDIT_RETENTION_CONFIG_ROOT` selects
the protected directory, defaulting to `/etc/csar-audit-retention`. Peer timestamps
are compared with observation completion time; an archive finished during the
probe must not appear to be in the future. WAL age/size limits remain fail-closed.
Failures retain classified metadata in mode0600 receipts without raw provider,
Docker or SQL exception strings. The supervisor may suppress child diagnostics,
so these receipts are the authoritative failure details.

Each child receives `CSAR_AUDIT_RETENTION_TIMEOUT_SECONDS`, derived from the
remaining invocation budget with a shutdown margin. Container adapters must
enforce it inside the container (for example with `timeout` and an init process).
Stopping only the Docker client can otherwise leave the database worker running.
The initial complete snapshot comparison may need a separately bounded manual
invocation; partial comparison never authorizes removal.

The controller observes durable run state and never treats a successful bounded
export as a sealed cohort, or a partial retirement as completion. It defaults to
stopping after full restoration (`allow_retirement: false`). Keep it stopped for
the initial manual one-batch retirement canary; enable recurring removal only
after that canary and the current bucket/recovery safeguards have been accepted.
Hourly continuations resume the same active run; completed runs permit the next
fixed cutoff. Partial objects and restore fixtures are never deleted by this
controller. Maintain a qualified, bounded restore-volume capacity plan and retain
the initial full restored copy through acceptance; do not infer cleanup authority
from the presence of these unit templates.

Run the isolated supervisor checks with
`python3 -m unittest discover -s ops/archive -p 'test_retention_runner.py' -v`.
