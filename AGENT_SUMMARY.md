Daily audit retention waits for health recovery within its existing 23-hour
budget, checking every minute while preserving its fixed cohort and lock.
New WAL failures require 120 seconds of continuous drained observations and
increasing successful archives. Evidence binds the primary, postmaster and
archiver epoch. Other health failures invalidate it. Each mutation still
requires all guards. The next daily timer resumes work beyond the budget.

Retention supervisor failure receipts now retain bounded credential-redacted private child output
and SHA256 hashes, including partial timeout output. Normal reports are unchanged;
protected diagnostics do not establish commit outcome. Existing same-cohort
reconciliation, failure limits and one-cohort exit semantics remain unchanged.

Retirement copies the proof fingerprint only after locked-source validation,
avoiding a repeated calculation in the registry INSERT. The database delete guard
still independently recomputes it; age, receipt, membership and replay checks remain.
No identity format, schema, receiver or transport changes are required.

Optional daily units run `retention-runner.py --until-complete`: one fixed cohort
per calendar activation, child600s/activation23h bounds, durable reconciliation,
and no second cohort after completion. Retirement activation remains explicitly
gated. Existing periodic defaults are unchanged; no upstream retry/protocol change.

Retention status/sealing read the first ready timestamp before comparing the
cohort-row cutoff, and separately check assigned work through its partial index.
This avoids a correlated range choosing a full scan of recent pending history.
Existing ready/job indexes cover both unassigned and in-flight work.
Finished exports do not require scanning all recent pending rows on every scrape.
The proof, cutoff and bootstrap conditions remain unchanged; no extra index.

The qualified retention health adapter checks pending WAL count and oldest age,
even when uploads are succeeding. Defaults64segments/120s use existing native
metrics; absent/nonfinite observations refuse. Existing backup/disk/replica/WAL
limits remain active. Tune archive write rate rather than bypassing protection.

Archive worker cancellation now attempts its existing token-fenced Retry with a
separate two-second cleanup context. This cannot release superseded/completed
jobs; database failure retains lease-expiry recovery. Upstream retries are unchanged.

## Explicit selected-date retention verification

The operator keeps full-cohort restoration as its default. `plan-restore` can
freeze an explicitly requested set of UTC dates after sealing. Those compressed
batches undergo real isolated PostgreSQL import, exact replay and one final
sample-wide snapshot comparison. Remaining batches are re-encoded from bounded
hot rows against original upload checksums and checked with pinned-version/size
HEAD requests; no additional payload download. Reports/inventory distinguish
actual restored jobs from content/object-verified jobs. Retirement rechecks source
identity/receipt/age and object existence; no fabricated restored markers.
Opt-in export/selected verification concurrency is bounded to four, default one;
planner advisory locking and per-job token/lease fencing remain authoritative.
Receiver images, CSAR protocol and retry configuration are unaffected.

## Thirty-day retention implementation (activation gated)

The bounded supervisor passes a remaining child lifetime through
`CSAR_AUDIT_RETENTION_TIMEOUT_SECONDS`; container adapters must enforce it inside
the worker, in addition to the caller timeout. Initial long full comparisons
require an explicitly bounded manual invocation if they exceed the periodic
budget. This does not change receiver binaries, audit events or transport.

`ops/archive/RETENTION.md` owns the finite begin/export/seal/restore/retire/finish
operator contract. Defaults:720h minimum/hot age,200-row retirement, deletion off.
Migration006 preserves semantic event identities after removal with DB replay and
delete guards. Private canonicalization matches JSONB numeric/key/NULL equality;
shared core codecs/S3/secret clients remain reused. All cohort batches must bind
to one guarded isolated PG target, pass a final complete snapshot comparison and
independent-reader inventory verification before removal. Removal rechecks pinned
objects, exact IDs, timestamps and restored fingerprints. Incompatible schema,
partial proof, corruption or lost receipts retains hot rows. A reset is allowed
only before retirement preparation; prior target/progress metadata is retained.

Operator-managed retention has receiver metrics even with server exporter off.
Query coverage metadata/UI distinguish archived history from an empty PG result.
Current publication/deployment/restore evidence must be consulted before claiming
activation; this source change does not by itself archive or remove live rows.

## Uniform caller envelope compatibility — source only

Pins merged Core34bbe3cf so verified caller/origin envelopes can carry bounded
HTTPS client metadata identifiers without service-local validation copies.
Identity, ownership, tenant authorization and credential audiences retain their
existing checks. This is a receiver compatibility prerequisite before enabling
automatic MCP onboarding; it changes no route, feature flag or deployment.
Caller/origin/initiator investigation filters reuse Core.ValidClientID for that
field too, preserving exact parameterized matching for HTTPS metadata IDs while
other reference fields keep their prior bounds. No audit DDL change is needed.

## Caller investigation query contract —November24 source

List and groups share service-owned exact filters for initiator (origin otherwise
caller), caller and origin, all10 identity fields, operation/parent/trace/event/
receipt IDs, cache and audit phase. unknown and absent remain distinct; no Actor
or transport inference. Responses advertise caller-v1 and effective window.
New investigations default24h, max31days, cancel10s; legacy searches unchanged.
Invalid/duplicate/unknown identity filters fail400. No DDL/index/dependency change.
Native local PG tests cover list/group parity, direct-child/receipt matching,
legacy/unknown separation and cursor continuation. Publish compatible backend
before Admin UI; this source change does not authorize deployment.

# csar-audit Agent Summary

Batch staging projects only this writer's explicit columns plus received_at,
without copying destination NOT NULL constraints/defaults. New additive columns
with defaults no longer break an older compatible writer's staging table.
Native PG tests cover single/COPY51 and exact replay with an unrecognised NOT
NULL DEFAULT column, alongside restore receipt and caller tests. This cannot
retroactively fix already published writers that still use LIKE; their rollout
must account for that limitation before applying a schema expansion.

The existing30s shutdown deadline now uses csar-core/grpcserver for bounded
graceful/forced gRPC stop. Pipeline, HTTP drain, schema and ingestion semantics
are unchanged; the generic lifecycle mechanism is shared with coordinator.

Caller-aware archives use schema 2 and retain new columns through planning and
restore. Schema 1 legacy payload bytes/checksums stay unchanged; readers accept
both versions with manifest/chunk agreement. Upgrade archive readers/workers
together with receivers before activating caller-aware producers.

## W1 caller receivers (source only)

Migration 005 adds nullable caller/origin and operation/trace columns without
classifying historical rows. HTTP/gRPC/AMQP, INSERT/COPY, replay checks and raw
query responses preserve them; Actor is unchanged. Proto decoding reuses the
shared core binding. Upgrade caller-aware archive readers/workers as well as
receivers before producer activation; source changes do not apply production DDL.

## Temporary PG migration mode (October9 source)
- Startup-only `database.ingest_only`, default false, accepts confirmed
  RabbitMQ receipts with no PG pool, migrations, consumer, archive or PG probe.
- Authenticated history queries return503; broker connectivity remains required
  for ingestion readiness. Readiness explicitly reports intentional persistence
  pause and `audit_persistence_paused` is1. Archive enabled is incompatible.
- See `cmd/csar-audit/persistence.go`, configuration/HTTP tests, README activation
  gates and `ops/ingest_only_drill.py`. Published source is preparation; actual
  mode activation and production cutover require a coordinated rollout.

## Role In Prod
Central audit service for the CSAR stack. It ingests audit events, buffers them through RabbitMQ, persists them in PostgreSQL, and exposes an admin query surface through the router.

## Runtime Entry Points
- `cmd/csar-audit/main.go` starts the HTTP ingest/query server, the gRPC ingest server, the consumer loop, and the health sidecar.
- `internal/query/handler.go` serves `GET /admin/audit`.
- `internal/ingest` and `internal/consumer` own ingest buffering and persistence.

## Trust Boundary
- Browser/admin traffic comes through the csar router and uses session auth plus `admin.audit.read`.
- Service ingest comes through the router as `POST /svc/audit/ingest` with STS JWT auth.
- `gatewayctx.TrustedMiddleware` is used in-process, so deployment mTLS and router routing remain part of the trust model.

## Public And Internal Surfaces
- Public/admin surface: `GET /admin/audit`.
- Internal ingest surface: `POST /svc/audit/ingest`.
- Internal gRPC surface: `AuditIngestService` on `:9084`.

## Dependencies
- PostgreSQL for durable audit storage.
- RabbitMQ for ingest buffering and consumer fan-in.
- `csar-core` for config loading, TLS, gateway context, HTTP helpers, health, and observability.
- `csar-proto` for the audit ingest protobuf API.

## Event Identity And Replay
- Ingest prepares owned events with stable UUIDs and timestamps before queueing.
- Transaction-local staging preserves IDs for small/bulk writes; exact replays
  are idempotent, conflicting contents roll back the batch without overwrite.
- The optional gRPC event ID is field 14; deploy upgraded audit instances before
  producer upgrades. ID-less messages already queued have weaker replay guarantees.
- HTTP/gRPC success waits for persistent mandatory publication and broker confirmation.
  PG outages retain unacknowledged batches with backoff; invalid/conflicting events
  require confirmed quarantine before individual ACK. Failed receipts remain uncertain.
- Audit-only unlimited-redelivery policy is verified against RabbitMQ 4.3.6.
  Selected producer outboxes and PG/S3 archive jobs are implemented;
  partitioning and retention remain planned. Production activation is pending;
  verify compatible images, broker policy and pooler before rollout.
- Isolated SQL tests use `AUDIT_TEST_DATABASE_URL`, restricted to a local database
  named `csar_audit_test`. Check TEMP privileges/pooler affinity before deployment.

## Audit Hotspots
- Trust is deployment-sensitive because mTLS and router placement enforce ingress; prod requires client CN `csar-client`.
- gRPC reflection is enabled in prod config and should stay internal-only.
- Ingest buffering and consumer throughput are the main failure domains under load.

## First Files To Read
- `README.md`
- `cmd/csar-audit/main.go`
- `internal/config/config.go`
- `internal/query/handler.go`
- `internal/consumer/runner.go`
- `csar-configs/prod/csar-audit/config.yaml`
- `csar-configs/prod/csar/audit/routes.yaml`
- `csar-configs/prod/csar/audit-svc/routes.yaml`

## DRY / Extraction Candidates
- `internal/rmq/*` and `internal/pipeline/*` are close to the notify service equivalents and are the main cross-repo duplication candidate.
- Keep router client, buffering, and consumer plumbing aligned with `csar-core` primitives rather than growing service-local helpers.

## Required Quality Gates
- `go build ./...`
- `go test ./... -count=1`
- `golangci-lint run ./...`

## Verified logical archive (activation pending, October 8)
- `archive.enabled` is false by default and startup-only. Explicit environment,
  bucket, endpoint, region and existing secret auth are required before enabling.
  The worker uses core S3 streaming/version APIs; it has no deletion path.
- Migration 004 adds nullable canonical `received_at`; historical timestamps
  remain unknown, future inserts default to DB receipt time, exact replay never
  changes the first receipt. The physical event table is not partitioned here.
- A durable pending queue captures committed inserts via a statement trigger,
  including older/COPY writers and late UUIDs; at most200 indexed eligible IDs
  are materialized before payload joins. Known receipts retain one-hour lag.
  A READ COMMITTED locked migration installs capture before a fixed upperUUID;
  restart-safe bootstrap examines at most1000 PK rows before membership joins.
  No steady-state timestamp cursor or full-history anti-join is used. Claims override session isolation to
  READ COMMITTED and are fenced by token/180s lease; work is capped at 150s.
  Batches have at most 200 rows and 32MiB uncompressed content, with conservative
  SQL byte budgeting before fetching event payloads.
- Data upload, full pinned download verification, manifest upload and pinned
  manifest verification precede catalog advancement. Persistent states are
  planned/catalogued; uncertain intermediate IO retains planned membership.
  Conditional writes reuse original versions across retries.
- `Restore` verifies a pinned manifest and complete data before returning any
  records; it neither authorizes a caller nor imports a database. Preserves IDs,
  occurred/receipt timestamps, counts and checksums. Automatic catalog discovery/
  rebuild and authorized cold queries remain unimplemented.
- Lag collectors include unverified jobs and fail visibly on query errors.
  Lag reads32 transactionally maintained full-UUID hash counters plus indexed
  oldest pending entry. Bootstrap-complete distinguishes partial discovery
  from complete historical coverage. Completion fences/catalogues/dequeues in
  one planning-locked transaction. INSERT-only writers use fixed-search-path
  SECURITY DEFINER capture; schema ownership/CREATE restrictions are required.
  All archive workers must upgrade before activation; mixed completers cannot
  maintain the queue. Clone ingest contention/queue churn/capacity remain gates.
  FK membership protects hot rows; it is not sealed-partition retirement proof.
- Local PG 18.6 and fake SDK/IAM object endpoints test crash/lost receipt, lease
  failover, late commits and corruption. Independent copy and production capacity
  remain activation gates. No historical deletion/expiry.

## Archive operator and live preflight (October 8)
- `cmd/csar-audit-archive` has `verify`, `restore-local`, `probe`, `probe-replay`.
  It accepts archive-only configuration and a pinned receipt, enforces byte/time
  bounds, prints metadata only and never starts runtime services or broker clients.
- Imports accept only loopback `csar_audit_restore`, reject fallback hosts, pin
  localhost to 127.0.0.1 and reset schema/options. Verified chunks import atomically
  through existing store staging/deduplication. `RestoreBatch` preserves receipt
  times/NULLs and rejects receipt/content conflicts without overwrite. This tool
  is not an authorized production restore/cutover path.
- Dedicated `aurumskynet-audit-prod` is private, versioned, KMS-encrypted with a
  protected separate key and 64GiB bootstrap cap. Writer verifies versions; reader
  has version reads/listing. Both lack deletion rights; unconditional PUT is denied.
  No lifecycle expiry. Credential state is private and outside source checkouts.
- At 19:36 MSK two synthetic events passed actual Yandex upload, pinned verification,
  conditional replay with unchanged versions, recovery-reader verification and
  two isolated PG 18.6 imports with exactly two rows/IDs and preserved receipt/NULL.
  Objects are retained; no business history was uploaded. Production remains off.
- See `ops/archive/reader.example.yaml`, `bucket-policy.template.json`, README and
  `plans/2026-10-08-audit-s3-preflight.json`. The Docker image packages the CLI alongside the server.
  Compatible core/proto/image releases precede runtime activation.

## Bounded queue and optional replica operator (source follow-up)
- Pending queue uses2% vacuum/analyze factors and1000-row thresholds; clone/infra
  maintenance scheduling remains a gate. Heavy synthetic churn proved index
  cleanup matters even when candidate/metric queries produce zero temp spills.
- `csar-audit-archive replicate` verifies source before writing and destination
  afterward, rewriting destination version receipts while preserving logical
  records/batch/time. It uses archive-only configs and exclusive0600 synced
  receipt files. Same namespace/config/descriptor mismatches are rejected; partial
  uploads are retained for conditional retry using a new local receipt path.
- One existing primary bucket serves all batches. A distinct object namespace
  does not prove an independent failure domain; destination choice and actual
  replication/restore drills remain pending. No new cloud resource or activation.
