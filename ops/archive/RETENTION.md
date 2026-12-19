# Thirty-day hot history and verified S3 retention

The archive operator implements separate, resumable phases. Exporting does not
permit deletion. Before the first removal in a finite cohort, the configured restore scope must
be verified and every batch covered by an independently readable, version-pinned
S3 inventory. The default imports every batch into isolated PostgreSQL and compares
the entire cohort in one read-only target snapshot. Explicit selected-date mode
fully imports the chosen UTC dates and verifies remaining batch contents against
original upload checksums and immutable object metadata.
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

An explicit alternative is `retention plan-restore --restore-dates auto --run
RUN_UUID --config /protected/writer.yaml --execute`, after sealing and before any
restore progress. `auto` freezes the oldest populated, busiest and latest complete
UTC dates (deduplicated); a comma-separated list of up to seven dates is also
accepted. Whole compressed batches crossing a date boundary are included. The
selection cannot change after freezing. Reports and inventory record
`restore_scope=selected_dates`, dates, actual sample counts and separate
`verified_jobs`/`restored_jobs`; this is not a full-cohort restore claim.

Selected batches undergo the same real PG import, exact replay and final complete
sample snapshot comparison. Other batches are reconstructed from bounded hot rows
in a single read-only snapshot and must match their original uncompressed archive
descriptor/checksum. Both objects must still have their original pinned versions
and exact sizes via HEAD. This avoids downloading nonselected payloads again;
every payload was already downloaded and checksum-verified during export.
Source fingerprints and receipt times are recorded separately from actual restore
fingerprints and rechecked atomically before deletion. Selected mode rechecks
object metadata before retirement; default full mode retains payload readback.
Missing/changed objects or source/target content refuse progress.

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
separate preparation transaction after the configured restore proof, before per-event locks;
the database delete guard remains active. No DB transaction spans S3 IO.
After every cohort job is reconciled, `retention finish` marks it complete.
A new `begin` then creates the next fixed-cutoff cohort. Commands return bounded
metadata; a supervisor may repeat bounded phases, never infer the next phase from
exit0 alone. State, exact coverage and live safety gates determine progression.

Export and selected-date verification support explicit `--workers 1..4` (default
one); retirement remains serial. Planning and per-job lease fencing remain active.
The supervisor accepts `workers` with the same bounds and defaults, plus explicit
`restore_scope: selected_dates` and `restore_dates: auto` (or a list). Existing
installations retain one worker and full-cohort restoration.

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
A recent successful upload does not establish that older closed segments are
caught up. The adapter also requires finite native pending-count and oldest-pending
observations, pauses above `max_pending_wal_segments` (default64), and refuses a
nonempty queue older than `max_pending_wal_age_seconds` (default120). Empty queues
ignore a residual oldest timestamp from an observation race. These checks retain
the original WAL directory, last-success/failure, disk and replica limits. Keep
phase budgets short enough to recheck before the operational five-minute alert;
tune archive workers/spacing to sustainable WAL throughput, never raise limits to
hide backlog. No recovery WAL deletion or native backup rewrite is involved.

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

### One finite daily activation

For daily processing, use the separate `csar-audit-retention-daily.service` and
`.timer` after qualification and the first manual retirement canary. Disable the
old hourly/backfill timer before enabling this pair; never run both schedules.
The example daily calendar is00:00UTC (03:00Europe/Moscow); override it for another
installation. It has no inactive/continuous trigger. Persistent calendar catchup
may start one missed activation when the host returns.

The daily service runs the existing supervisor with `--until-complete`. It begins
at most one cohort, freezes its database cutoff once, archives/verifies/removes
that cohort, then exits. A prior incomplete cohort is resumed first. Completion
never starts a second cohort within the activation, including after an uncertain
finish response. No archive/S3 calls occur between completed daily activations;
normal PG audit capture and its pending metadata continue. A daily30-day cutoff
normally leaves30–31days of hot events, plus job runtime.

This mode requires `allow_retirement: true`, enabled only after the existing
production recovery/canary gates. `max_runtime_seconds` remains the per-child
ceiling (default600s). `daily_runtime_seconds` bounds the whole activation
(default82800s, at most23h); `daily_resume_delay_seconds` is1–60s (default15).
Every mutating phase retains the same fresh health and data/proof checks.
Incomplete children are reconciled against the same durable cohort before
continuation. Health/status failure or repeated child failure without progress
stops the job; a total deadline also leaves the same cohort for continuation.
The daily service does not restart automatically. Report/refuse unresolved
failures rather than treating partial progress as completed retention.

Default periodic invocation behavior is unchanged. For future small daily cohorts,
default full restoration imports only newly archived rows into the retained
isolated target; it does not re-download previous historical cohorts. Normal
autovacuum reuses hot-table space; do not repeat the initial bulk concurrent
reindex or rewrite a heap as part of each daily archive.

### Private child failure diagnostics

Failed children, malformed success reports and uncertain timeouts retain private
credential-redacted stdout/stderr tails (at most 4096 characters per stream), truncation flags and
SHA256 hashes in the existing mode0600 attempt receipt. These are diagnostic
observations, never evidence that work did or did not commit. Reconcile the same
durable cohort before continuing. Child output is not echoed to the system
journal. Recovery, replay, retry and one-cohort completion rules are unchanged.


## Automatic continuation after WAL recovery

The daily supervisor holds its existing lock and fixed cohort while a health
check refuses progress. It checks again every 60 seconds within the existing
23-hour activation budget. Every mutating phase still requires the complete
health check. A refused check launches no archive or retirement child.
After the budget expires, the daily timer reconciles that same cohort on its
next activation. Completing a cohort ends the activation.

New WAL failures require a drained queue and continuous recovery observations
over at least 120 seconds, separated by no more than 180 seconds, with a rising
successful archive counter. Recovery evidence binds the physical system,
primary member, container, postmaster start, archiver reset and failure counter.
A new error or identity change restarts observation. Other failed checks
invalidate accumulated evidence. Existing freshness, backlog, replica, backup,
disk, audit, broker and independent restore checks apply on every attempt.
The private wal-recovery.json receipt records progress. Historical limits and
failure receipts are retained. Operators do not need to advance the accepted
failure timestamp after each recovered incident.
