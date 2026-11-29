package archive

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ledatu/csar-core/pgutil"
)

const retentionSchema = `
ALTER TABLE audit_archive_members ADD COLUMN IF NOT EXISTS restored_digest bytea;
ALTER TABLE audit_archive_members ADD COLUMN IF NOT EXISTS restored_received_at timestamptz;

CREATE TABLE IF NOT EXISTS audit_retention_runs(
 id uuid PRIMARY KEY, cutoff timestamptz NOT NULL, minimum_age_seconds double precision NOT NULL,
 state text NOT NULL DEFAULT 'exporting' CHECK(state IN ('exporting','sealed','restored','retiring','complete')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(), sealed_at timestamptz, restored_at timestamptz,
 sealed_jobs bigint, sealed_rows bigint, inventory jsonb, restore_target uuid, prepared_at timestamptz, retired_rows bigint NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS audit_retention_archived_cutoff ON audit_retention_runs(cutoff DESC) WHERE retired_rows>0;
CREATE UNIQUE INDEX IF NOT EXISTS audit_retention_active ON audit_retention_runs((true)) WHERE state!='complete';
CREATE TABLE IF NOT EXISTS audit_retention_run_jobs(
 run_id uuid NOT NULL REFERENCES audit_retention_runs(id),
 job_id uuid PRIMARY KEY REFERENCES audit_archive_jobs(id),
 restored_at timestamptz, restore_target uuid, retired_at timestamptz
);
CREATE TABLE IF NOT EXISTS audit_retention_restore_resets(id uuid PRIMARY KEY,run_id uuid NOT NULL REFERENCES audit_retention_runs(id),previous_target uuid,verified_jobs bigint NOT NULL,reset_at timestamptz NOT NULL DEFAULT clock_timestamp());
CREATE INDEX IF NOT EXISTS audit_retention_run_members ON audit_retention_run_jobs(run_id,job_id);
CREATE INDEX IF NOT EXISTS audit_retention_restore_pending ON audit_retention_run_jobs(run_id,job_id) WHERE restored_at IS NULL;
CREATE INDEX IF NOT EXISTS audit_retention_retire_pending ON audit_retention_run_jobs(run_id,job_id) WHERE retired_at IS NULL;
`

func (j *Jobs) migrateRetention(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, retentionSchema); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, selectedSchema); err != nil {
		return err
	}
	if j.MinimumAge == 0 {
		return nil
	}
	if j.MinimumAge < 30*24*time.Hour {
		return errors.New("retention export requires at least 720h")
	}
	var existing float64
	if err := tx.QueryRow(ctx, `SELECT minimum_age_seconds FROM audit_archive_policy WHERE singleton FOR UPDATE`).Scan(&existing); err != nil {
		return err
	}
	if existing == j.MinimumAge.Seconds() {
		return nil
	}
	var untouched bool
	if err := tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM audit_archive_jobs) AND NOT EXISTS(SELECT 1 FROM audit_archive_pending) AND NOT EXISTS(SELECT 1 FROM audit_archive_queue_state WHERE cursor_id IS NOT NULL)`).Scan(&untouched); err != nil {
		return err
	}
	if !untouched {
		return errors.New("changing an active archive age requires explicit queue reconciliation")
	}
	_, err := tx.Exec(ctx, `UPDATE audit_archive_policy SET minimum_age_seconds=$1 WHERE singleton`, j.MinimumAge.Seconds())
	return err
}

// RetentionRun freezes a cutoff. Its job inventory is sealed before restoration
// can authorize removal; a partially restored cohort can never retire rows.
type RetentionRun struct {
	ID             string    `json:"id"`
	Cutoff         time.Time `json:"cutoff"`
	State          string    `json:"state"`
	Jobs           int64     `json:"jobs"`
	Rows           int64     `json:"rows"`
	RestoredJobs   int64     `json:"restored_jobs"`
	RetiredRows    int64     `json:"retired_rows"`
	ExportComplete bool      `json:"export_complete"`
	RestoreScope   string    `json:"restore_scope"`
	RestoreDates   []string  `json:"restore_dates,omitempty"`
	SampleJobs     int64     `json:"sample_jobs"`
	SampleRows     int64     `json:"sample_rows"`
	VerifiedJobs   int64     `json:"verified_jobs"`
}

func (j *Jobs) BeginRun(ctx context.Context, window time.Duration) (string, error) {
	if window < 30*24*time.Hour {
		return "", errors.New("hot retention requires at least 720h")
	}
	var id string
	err := pgutil.WithTx(ctx, j.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET TRANSACTION ISOLATION LEVEL READ COMMITTED`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(839106410825)`); err != nil {
			return err
		}
		var seconds float64
		if err := tx.QueryRow(ctx, `SELECT minimum_age_seconds FROM audit_archive_policy WHERE singleton`).Scan(&seconds); err != nil {
			return err
		}
		if seconds != window.Seconds() {
			return errors.New("run age differs from installed archive policy")
		}
		err := tx.QueryRow(ctx, `SELECT id::text FROM audit_retention_runs WHERE state!='complete'`).Scan(&id)
		if err == nil {
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		id = uuid.NewString()
		_, err = tx.Exec(ctx, `INSERT INTO audit_retention_runs(id,cutoff,minimum_age_seconds) VALUES($1,statement_timestamp()-make_interval(secs=>$2),$2)`, id, window.Seconds())
		return err
	})
	return id, err
}

// Inspect the first ready timestamp before comparing the correlated cutoff:
// an EXISTS range with a cohort-row cutoff can choose a scan of recent history.
// Assigned work must also be checked, through the existing partial job index.
const retentionPendingComplete = `NOT EXISTS(SELECT 1 FROM
 (SELECT eligible_at FROM audit_archive_pending WHERE job_id IS NULL ORDER BY eligible_at,event_id LIMIT 1) ready
 WHERE ready.eligible_at<r.cutoff+make_interval(secs=>r.minimum_age_seconds))
 AND NOT EXISTS(SELECT 1 FROM audit_archive_pending WHERE job_id IS NOT NULL AND eligible_at<r.cutoff+make_interval(secs=>r.minimum_age_seconds))`

func (j *Jobs) RunStatus(ctx context.Context, id string) (*RetentionRun, error) {
	r := &RetentionRun{ID: id, RestoreScope: FullRestoreScope}
	var selectedInstalled bool
	if err := j.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid='audit_retention_run_jobs'::regclass AND attname='verified_at' AND NOT attisdropped)`).Scan(&selectedInstalled); err != nil {
		return nil, err
	}
	query := `SELECT cutoff,state,retired_rows,
 (COALESCE(sealed_jobs,(SELECT count(*) FROM audit_retention_run_jobs WHERE run_id=r.id))),
 (COALESCE(sealed_rows,(SELECT coalesce(sum(j.rows),0) FROM audit_retention_run_jobs m JOIN audit_archive_jobs j ON j.id=m.job_id WHERE m.run_id=r.id))),
 (SELECT count(*) FROM audit_retention_run_jobs WHERE run_id=r.id AND restored_at IS NOT NULL),
 (SELECT complete FROM audit_archive_queue_state WHERE singleton)
 AND ` + retentionPendingComplete + `
 AND NOT EXISTS(SELECT 1 FROM audit_retention_run_jobs m JOIN audit_archive_jobs j ON j.id=m.job_id WHERE m.run_id=r.id AND j.state!='catalogued')`
	fields := []any{&r.Cutoff, &r.State, &r.RetiredRows, &r.Jobs, &r.Rows, &r.RestoredJobs, &r.ExportComplete}
	if selectedInstalled {
		query += `,restore_scope,restore_dates,sample_jobs,sample_rows,(SELECT count(*) FROM audit_retention_run_jobs WHERE run_id=r.id AND verified_at IS NOT NULL)`
		fields = append(fields, &r.RestoreScope, &r.RestoreDates, &r.SampleJobs, &r.SampleRows, &r.VerifiedJobs)
	}
	query += ` FROM audit_retention_runs r WHERE id=$1`
	err := j.Pool.QueryRow(ctx, query, id).Scan(fields...)
	return r, err
}

// SealRun stops new membership only after bootstrap and export coverage finish.
func (j *Jobs) SealRun(ctx context.Context, id string) error {
	return pgutil.WithTx(ctx, j.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET TRANSACTION ISOLATION LEVEL READ COMMITTED`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(839106410825)`); err != nil {
			return err
		}
		var ready bool
		if err := tx.QueryRow(ctx, `SELECT (SELECT complete FROM audit_archive_queue_state WHERE singleton)
 AND `+retentionPendingComplete+`
 AND NOT EXISTS(SELECT 1 FROM audit_retention_run_jobs m JOIN audit_archive_jobs j ON j.id=m.job_id WHERE m.run_id=r.id AND j.state!='catalogued')
 FROM audit_retention_runs r WHERE id=$1 AND state='exporting' FOR UPDATE`, id).Scan(&ready); err != nil {
			return err
		}
		if !ready {
			return errors.New("archive bootstrap or cohort export is incomplete")
		}
		_, err := tx.Exec(ctx, `UPDATE audit_retention_runs r SET state='sealed',sealed_at=clock_timestamp(),sealed_jobs=(SELECT count(*) FROM audit_retention_run_jobs WHERE run_id=r.id),sealed_rows=(SELECT coalesce(sum(j.rows),0) FROM audit_retention_run_jobs m JOIN audit_archive_jobs j ON j.id=m.job_id WHERE m.run_id=r.id) WHERE id=$1`, id)
		return err
	})
}

func (j *Jobs) NextRunJob(ctx context.Context, runID string, restore bool) (string, *ExportReceipt, error) {
	condition := "m.retired_at IS NULL"
	if restore {
		condition = "m.restored_at IS NULL"
	}
	var id string
	var raw []byte
	err := j.Pool.QueryRow(ctx, `SELECT j.id::text,j.receipt FROM audit_retention_run_jobs m JOIN audit_archive_jobs j ON j.id=m.job_id
 WHERE m.run_id=$1 AND `+condition+` AND j.state='catalogued' ORDER BY m.job_id LIMIT 1`, runID).Scan(&id, &raw)
	if err != nil {
		return "", nil, err
	}
	var receipt ExportReceipt
	if err := json.Unmarshal(raw, &receipt); err != nil {
		return "", nil, err
	}
	return id, &receipt, nil
}

type restoredIdentity struct {
	id, digest string
	received   *time.Time
}

type identityQuerier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func identities(ctx context.Context, pool identityQuerier, ids []string) ([]restoredIdentity, error) {
	rows, err := pool.Query(ctx, `SELECT id::text,encode(audit_identity_v1(e),'hex'),received_at FROM audit_events e WHERE id=ANY($1::uuid[]) ORDER BY id`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []restoredIdentity
	for rows.Next() {
		var v restoredIdentity
		if err := rows.Scan(&v.id, &v.digest, &v.received); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// RecordRestore independently compares the actual restored rows with hot source
// membership. IO and import happen before this short, receipt-only transaction.
func (j *Jobs) RecordRestore(ctx context.Context, runID, jobID string, target *pgxpool.Pool, receipt *ExportReceipt) error {
	if target == j.Pool {
		return errors.New("restore must use an isolated database")
	}
	targetID, err := restoreTargetIdentity(ctx, target)
	if err != nil {
		return err
	}
	rows, err := j.Pool.Query(ctx, `SELECT event_id::text FROM audit_archive_members WHERE job_id=$1 ORDER BY event_id`, jobID)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	if receipt == nil || len(ids) != receipt.Manifest.Chunk.Rows || digest([]byte(strings.Join(ids, "\n")+"\n")) != receipt.Manifest.Chunk.EventIDsSHA256 {
		return errors.New("restore membership differs from manifest")
	}
	source, err := identities(ctx, j.Pool, ids)
	if err != nil {
		return err
	}
	restored, err := identities(ctx, target, ids)
	if err != nil {
		return err
	}
	if len(source) != len(ids) || len(restored) != len(ids) {
		return errors.New("restore has missing rows")
	}
	for i := range source {
		a, b := source[i], restored[i]
		if a.id != b.id || a.digest != b.digest || !equalReceipt(a.received, b.received) {
			return errors.New("restored event differs from source")
		}
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	return pgutil.WithTx(ctx, j.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE audit_retention_runs SET restore_target=$2 WHERE id=$1 AND state='sealed' AND (restore_target IS NULL OR restore_target=$2)`, runID, targetID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("all batches must restore to the same isolated database")
		}
		tag, err = tx.Exec(ctx, `UPDATE audit_retention_run_jobs m SET restored_at=clock_timestamp(),restore_target=$3
 FROM audit_retention_runs r,audit_archive_jobs j WHERE m.run_id=r.id AND m.job_id=j.id
 AND r.id=$1 AND m.job_id=$2 AND r.state='sealed' AND (r.restore_scope='full' OR m.sample_required) AND j.state='catalogued' AND j.receipt=$4::jsonb`, runID, jobID, targetID, raw)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("restore receipt does not cover sealed run")
		}
		digests := make([]string, len(source))
		received := make([]*time.Time, len(source))
		for i := range source {
			digests[i] = source[i].digest
			received[i] = source[i].received
		}
		tag, err = tx.Exec(ctx, `UPDATE audit_archive_members m SET restored_digest=decode(s.digest,'hex'),restored_received_at=s.received
 FROM unnest($1::uuid[],$2::text[],$3::timestamptz[]) s(id,digest,received) WHERE m.event_id=s.id AND m.job_id=$4`, ids, digests, received, jobID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != int64(len(source)) {
			return errors.New("restore identity membership changed")
		}

		return nil
	})
}
func equalReceipt(a, b *time.Time) bool {
	return (a == nil && b == nil) || (a != nil && b != nil && a.Equal(*b))
}

// AuthorizeRun requires complete proof for the explicitly configured restore
// scope and a verified off-app inventory before any batch may be removed.
func (j *Jobs) AuthorizeRun(ctx context.Context, id string, inventory *InventoryReceipt, proof *RestoreProof) error {
	if proof == nil || !proof.verified || proof.runID != id {
		return errors.New("complete isolated database comparison required")
	}
	if inventory == nil || !inventory.verified || inventory.Manifest.RunID != id {
		return errors.New("independently readable inventory receipt required")
	}
	scope := inventory.Manifest.RestoreScope
	if scope == "" {
		scope = FullRestoreScope
	}
	if scope != proof.scope {
		return errors.New("inventory and database restore proof scopes differ")
	}
	if scope == FullRestoreScope {
		if inventory.Manifest.Jobs != proof.jobs || inventory.Manifest.Rows != proof.rows {
			return errors.New("inventory and full restore counts differ")
		}
	} else if inventory.Manifest.SampleJobs != proof.jobs || inventory.Manifest.SampleRows != proof.rows || !slices.Equal(inventory.Manifest.RestoreDates, proof.dates) {
		return errors.New("inventory and selected restore counts or dates differ")
	}

	raw, err := json.Marshal(inventory)
	if err != nil {
		return err
	}
	tag, err := j.Pool.Exec(ctx, `UPDATE audit_retention_runs r SET state='restored',restored_at=clock_timestamp(),inventory=$2
 WHERE id=$1 AND state='sealed' AND cutoff=$3 AND restore_target=$5::uuid AND sealed_jobs=$4 AND sealed_rows=$6 AND (SELECT count(*) FROM audit_retention_run_jobs WHERE run_id=r.id)=$4 AND restore_scope=$7
 AND ($7='full' OR (restore_dates=$8::text[] AND sample_jobs=$9 AND sample_rows=$10)) AND `+restoreCoverage, id, raw, inventory.Manifest.Cutoff, inventory.Manifest.Jobs, proof.targetID, inventory.Manifest.Rows, proof.scope, inventory.Manifest.RestoreDates, inventory.Manifest.SampleJobs, inventory.Manifest.SampleRows)
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("configured restore verification is incomplete")
	}
	return err
}

// PrepareRetirement replaces the old FK only after configured verification. DDL runs
// before per-event fences: taking parent table locks after event locks deadlocks
// with concurrent INSERT statements that already hold a table lock.
func (j *Jobs) PrepareRetirement(ctx context.Context, id string) error {
	return pgutil.WithTx(ctx, j.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET TRANSACTION ISOLATION LEVEL READ COMMITTED`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout='2s'`); err != nil {
			return err
		}
		var prepared bool
		if err := tx.QueryRow(ctx, `SELECT prepared_at IS NOT NULL FROM audit_retention_runs r WHERE id=$1
 AND state IN ('restored','retiring') AND inventory IS NOT NULL AND `+restoreCoverage+` FOR UPDATE`, id).Scan(&prepared); err != nil {
			return err
		}
		if err := assertEventSchema(ctx, tx); err != nil {
			return err
		}
		if prepared {
			return nil
		}
		if _, err := tx.Exec(ctx, `ALTER TABLE audit_archive_members DROP CONSTRAINT IF EXISTS audit_archive_members_event_id_fkey`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE audit_retention_runs SET prepared_at=clock_timestamp() WHERE id=$1`, id)
		return err
	})
}

// RetireJob is atomic and bounded to one already verified manifest. All source
// writers take the same per-ID fence in the database insert trigger.
func (j *Jobs) RetireJob(ctx context.Context, runID, jobID string, window time.Duration) (int64, error) {
	if window < 30*24*time.Hour {
		return 0, errors.New("retirement requires at least 720h")
	}
	ctx, cancel := context.WithTimeout(ctx, archiveDBTimeout)
	defer cancel()
	var removed int64
	err := pgutil.WithTx(ctx, j.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET TRANSACTION ISOLATION LEVEL READ COMMITTED`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout='2s'`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `LOCK TABLE audit_events IN ROW SHARE MODE`); err != nil {
			return err
		}
		if err := assertEventSchema(ctx, tx); err != nil {
			return err
		}
		var cutoff time.Time
		var count int
		var coverage string
		var verified bool
		if err := tx.QueryRow(ctx, `SELECT r.cutoff,j.rows,j.coverage_sha256,CASE WHEN r.restore_scope='full' THEN m.restored_at IS NOT NULL ELSE m.verified_at IS NOT NULL END FROM audit_retention_run_jobs m
 JOIN audit_retention_runs r ON r.id=m.run_id JOIN audit_archive_jobs j ON j.id=m.job_id
 WHERE r.id=$1 AND j.id=$2 AND r.state IN ('restored','retiring') AND r.inventory IS NOT NULL AND r.prepared_at IS NOT NULL AND j.state='catalogued' AND m.retired_at IS NULL
 AND `+restoreCoverage+`
 FOR UPDATE OF r,m`, runID, jobID).Scan(&cutoff, &count, &coverage, &verified); err != nil {
			return err
		}
		if !verified || count < 1 || count > 200 {
			return errors.New("invalid retirement batch or restore proof")
		}
		rows, err := tx.Query(ctx, `SELECT event_id::text FROM audit_archive_members WHERE job_id=$1 ORDER BY event_id`, jobID)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		if len(ids) != count || digest([]byte(strings.Join(ids, "\n")+"\n")) != coverage {
			return errors.New("retirement membership is incomplete")
		}
		// Acquire advisory fences before row locks, using the same UUID order as INSERT.
		if _, err := tx.Exec(ctx, `WITH ordered AS MATERIALIZED(SELECT id FROM unnest($1::uuid[]) selected(id) ORDER BY id)
 SELECT audit_identity_lock(id) FROM ordered`, ids); err != nil {
			return err
		}

		var valid int
		if err := tx.QueryRow(ctx, `WITH locked AS MATERIALIZED (SELECT e.* FROM audit_events e WHERE id=ANY($1::uuid[]) ORDER BY id FOR UPDATE)
 SELECT count(*) FROM locked e JOIN audit_archive_members m ON m.event_id=e.id
 WHERE m.job_id=$4 AND COALESCE(m.verified_digest,m.restored_digest)=audit_identity_v1(e)
 AND (CASE WHEN m.verified_digest IS NOT NULL THEN m.verified_received_at ELSE m.restored_received_at END) IS NOT DISTINCT FROM e.received_at
 AND e.created_at<$2 AND (e.received_at IS NULL OR e.received_at<$2)
 AND e.created_at<statement_timestamp()-make_interval(secs=>$3) AND (e.received_at IS NULL OR e.received_at<statement_timestamp()-make_interval(secs=>$3))`, ids, cutoff, window.Seconds(), jobID).Scan(&valid); err != nil {
			return err
		}
		if valid != count {
			return errors.New("retirement would remove recent or missing history")
		}
		// The locked rows already matched these proof identities above. Reuse
		// those digests; the database delete guard independently rechecks them.
		tag, err := tx.Exec(ctx, `INSERT INTO audit_retired_events(id,fingerprint,received_at,job_id)
 SELECT e.id,COALESCE(m.verified_digest,m.restored_digest),e.received_at,$2
 FROM audit_events e JOIN audit_archive_members m ON m.event_id=e.id AND m.job_id=$2
 WHERE e.id=ANY($1::uuid[]) ORDER BY e.id`, ids, jobID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != int64(count) {
			return errors.New("retirement identity count mismatch")
		}
		// The delete trigger now requires the matching durable replay identity.
		tag, err = tx.Exec(ctx, `DELETE FROM audit_events WHERE id=ANY($1::uuid[])`, ids)
		if err != nil {
			return err
		}
		removed = tag.RowsAffected()
		if removed != int64(count) {
			return errors.New("retirement removal count mismatch")
		}
		// The compact registry now owns per-ID membership. Do not keep a second
		// copy of every ID/fingerprint after its hot row has gone.
		tag, err = tx.Exec(ctx, `DELETE FROM audit_archive_members WHERE job_id=$1`, jobID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != int64(count) {
			return errors.New("retirement membership count mismatch")
		}
		if _, err := tx.Exec(ctx, `UPDATE audit_retention_run_jobs SET retired_at=clock_timestamp() WHERE job_id=$1 AND run_id=$2`, jobID, runID); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE audit_retention_runs SET state='retiring',retired_rows=retired_rows+$2 WHERE id=$1`, runID, removed)
		return err
	})
	return removed, err
}

// FinishRun never infers success from an empty SELECT or a lost commit response.
func (j *Jobs) FinishRun(ctx context.Context, id string) error {
	tag, err := j.Pool.Exec(ctx, `UPDATE audit_retention_runs r SET state='complete' WHERE id=$1 AND state IN ('restored','retiring') AND retired_rows=sealed_rows AND sealed_jobs=(SELECT count(*) FROM audit_retention_run_jobs WHERE run_id=r.id)
 AND NOT EXISTS(SELECT 1 FROM audit_retention_run_jobs m WHERE m.run_id=r.id AND m.retired_at IS NULL)`, id)
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("retirement is incomplete")
	}
	return err
}

// RestoreProof cannot be constructed from operator JSON. Scope is private
// and identifies which complete event set was compared in one isolated snapshot.
type RestoreProof struct {
	runID, targetID, scope string
	verified               bool
	jobs, rows             int64
	dates                  []string
}

func (j *Jobs) VerifyFullRestore(ctx context.Context, runID string, target *pgxpool.Pool) (*RestoreProof, error) {
	return j.verifyRestore(ctx, runID, target, FullRestoreScope)
}

// VerifySelectedDatesRestore compares every selected batch, not the whole history.
func (j *Jobs) VerifySelectedDatesRestore(ctx context.Context, runID string, target *pgxpool.Pool) (*RestoreProof, error) {
	return j.verifyRestore(ctx, runID, target, SelectedDatesRestoreScope)
}

func (j *Jobs) verifyRestore(ctx context.Context, runID string, target *pgxpool.Pool, scope string) (*RestoreProof, error) {
	var targetID string
	if err := target.QueryRow(ctx, `SELECT id::text FROM audit_restore_target WHERE singleton`).Scan(&targetID); err != nil {
		return nil, err
	}
	var ready bool
	var expectedJobs, expectedRows int64
	var restoreDates []string
	if err := j.Pool.QueryRow(ctx, `SELECT state='sealed' AND restore_scope=$3 AND restore_target=$2::uuid
 AND sealed_jobs=(SELECT count(*) FROM audit_retention_run_jobs WHERE run_id=r.id) AND `+restoreCoverage+`
 AND NOT EXISTS(SELECT 1 FROM audit_retention_run_jobs m WHERE m.run_id=r.id AND ($3='full' OR m.sample_required) AND (m.restored_at IS NULL OR m.restore_target IS DISTINCT FROM r.restore_target)),
 CASE WHEN $3='full' THEN sealed_jobs ELSE sample_jobs END,CASE WHEN $3='full' THEN sealed_rows ELSE sample_rows END,restore_dates
 FROM audit_retention_runs r WHERE id=$1`, runID, targetID, scope).Scan(&ready, &expectedJobs, &expectedRows, &restoreDates); err != nil {
		return nil, err
	}
	if !ready {
		return nil, errors.New("configured restore batches must be verified to one target")
	}
	tx, err := target.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	cursor := "00000000-0000-0000-0000-000000000000"
	var seenJobs, seenRows int64
	for {
		var jobID, coverage string
		var expectedRows int
		err := j.Pool.QueryRow(ctx, `SELECT m.job_id::text,j.rows,j.coverage_sha256 FROM audit_retention_run_jobs m JOIN audit_archive_jobs j ON j.id=m.job_id WHERE m.run_id=$1 AND m.job_id>$2::uuid AND ($3='full' OR m.sample_required) ORDER BY m.job_id LIMIT 1`, runID, cursor, scope).Scan(&jobID, &expectedRows, &coverage)
		if errors.Is(err, pgx.ErrNoRows) {
			break
		}
		if err != nil {
			return nil, err
		}
		rows, err := j.Pool.Query(ctx, `SELECT event_id::text,encode(restored_digest,'hex'),restored_received_at FROM audit_archive_members WHERE job_id=$1 ORDER BY event_id`, jobID)
		if err != nil {
			return nil, err
		}
		expected, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (restoredIdentity, error) {
			var v restoredIdentity
			err := r.Scan(&v.id, &v.digest, &v.received)
			return v, err
		})
		if err != nil {
			return nil, err
		}
		ids := make([]string, len(expected))
		for i := range expected {
			ids[i] = expected[i].id
		}
		if len(ids) != expectedRows || digest([]byte(strings.Join(ids, "\n")+"\n")) != coverage {
			return nil, errors.New("sealed restore membership is incomplete")
		}
		actual, err := identities(ctx, tx, ids)
		if err != nil {
			return nil, err
		}
		if len(actual) != len(expected) {
			return nil, errors.New("full isolated restore has missing rows")
		}
		for i := range expected {
			a, b := expected[i], actual[i]
			if a.id != b.id || a.digest != b.digest || !equalReceipt(a.received, b.received) {
				return nil, errors.New("full isolated restore has changed rows")
			}
		}
		cursor = jobID
		seenJobs++
		seenRows += int64(expectedRows)
	}
	if seenJobs != expectedJobs || seenRows != expectedRows {
		return nil, errors.New("restore sample membership changed")
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &RestoreProof{runID: runID, targetID: targetID, scope: scope, verified: true, jobs: seenJobs, rows: seenRows, dates: restoreDates}, nil
}

// ResetRestore discards authorization, never history. A lost or damaged isolated
// drill can be retried in a new target only while no retirement has begun.
func (j *Jobs) ResetRestore(ctx context.Context, id string) error {
	return pgutil.WithTx(ctx, j.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET TRANSACTION ISOLATION LEVEL READ COMMITTED`); err != nil {
			return err
		}
		var target *string
		if err := tx.QueryRow(ctx, `SELECT restore_target::text FROM audit_retention_runs WHERE id=$1 AND state IN ('sealed','restored') AND retired_rows=0 AND prepared_at IS NULL FOR UPDATE`, id).Scan(&target); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO audit_retention_restore_resets(id,run_id,previous_target,verified_jobs,object_verified_jobs,restore_scope,restore_dates)
 SELECT gen_random_uuid(),r.id,$2::uuid,(SELECT count(*) FROM audit_retention_run_jobs WHERE run_id=r.id AND restored_at IS NOT NULL),
 (SELECT count(*) FROM audit_retention_run_jobs WHERE run_id=r.id AND verified_at IS NOT NULL),restore_scope,restore_dates
 FROM audit_retention_runs r WHERE r.id=$1`, id, target); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE audit_archive_members a SET restored_digest=NULL,restored_received_at=NULL,verified_digest=NULL,verified_received_at=NULL FROM audit_retention_run_jobs m WHERE m.job_id=a.job_id AND m.run_id=$1`, id); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE audit_retention_run_jobs SET restored_at=NULL,restore_target=NULL,verified_at=NULL WHERE run_id=$1`, id); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE audit_retention_runs SET state='sealed',restore_target=NULL,restored_at=NULL,inventory=NULL WHERE id=$1`, id)
		return err
	})
}

func assertEventSchema(ctx context.Context, tx pgx.Tx) error {
	var unknown int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM pg_attribute WHERE attrelid='audit_events'::regclass AND attnum>0 AND NOT attisdropped
 AND attname NOT IN ('id','actor','action','target_type','target_id','scope_type','scope_id','before_state','after_state','metadata','created_at','service','request_id','client_ip','received_at','caller','origin_caller','operation_id','parent_operation_id','trace_id')`).Scan(&unknown); err != nil {
		return err
	}
	if unknown != 0 {
		return errors.New("archive codec must be upgraded before retiring an expanded event schema")
	}
	return nil
}

func restoreTargetIdentity(ctx context.Context, target *pgxpool.Pool) (string, error) {
	var database, targetID string
	if err := target.QueryRow(ctx, `SELECT current_database()`).Scan(&database); err != nil {
		return "", err
	}
	if database != "csar_audit_restore" && database != "csar_audit_test" {
		return "", errors.New("unexpected isolated restore database")
	}
	if _, err := target.Exec(ctx, `CREATE TABLE IF NOT EXISTS audit_restore_target(singleton boolean PRIMARY KEY CHECK(singleton),id uuid NOT NULL);
 INSERT INTO audit_restore_target SELECT true,gen_random_uuid() ON CONFLICT DO NOTHING`); err != nil {
		return "", err
	}
	err := target.QueryRow(ctx, `SELECT id::text FROM audit_restore_target WHERE singleton`).Scan(&targetID)
	return targetID, err
}

// BindRestoreTarget also covers empty cohorts, which still need a valid isolated
// target and a sealed inventory before the run can finish without removing rows.
func (j *Jobs) BindRestoreTarget(ctx context.Context, id string, target *pgxpool.Pool) error {
	targetID, err := restoreTargetIdentity(ctx, target)
	if err != nil {
		return err
	}
	tag, err := j.Pool.Exec(ctx, `UPDATE audit_retention_runs SET restore_target=$2 WHERE id=$1 AND state='sealed' AND (restore_target IS NULL OR restore_target=$2)`, id, targetID)
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("restore target differs from the sealed run")
	}
	return err
}
