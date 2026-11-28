package archive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/ledatu/csar-core/pgutil"
	"github.com/ledatu/csar-core/storage"
)

const (
	FullRestoreScope          = "full"
	SelectedDatesRestoreScope = "selected_dates"
)

const selectedSchema = `
ALTER TABLE audit_retention_runs ADD COLUMN IF NOT EXISTS restore_scope text NOT NULL DEFAULT 'full' CHECK(restore_scope IN ('full','selected_dates'));
ALTER TABLE audit_retention_runs ADD COLUMN IF NOT EXISTS restore_dates text[] NOT NULL DEFAULT '{}';
ALTER TABLE audit_retention_runs ADD COLUMN IF NOT EXISTS sample_jobs bigint NOT NULL DEFAULT 0;
ALTER TABLE audit_retention_runs ADD COLUMN IF NOT EXISTS sample_rows bigint NOT NULL DEFAULT 0;
ALTER TABLE audit_retention_run_jobs ADD COLUMN IF NOT EXISTS sample_required boolean NOT NULL DEFAULT false;
ALTER TABLE audit_retention_run_jobs ADD COLUMN IF NOT EXISTS verified_at timestamptz;
ALTER TABLE audit_archive_members ADD COLUMN IF NOT EXISTS verified_digest bytea;
ALTER TABLE audit_archive_members ADD COLUMN IF NOT EXISTS verified_received_at timestamptz;
ALTER TABLE audit_retention_restore_resets ADD COLUMN IF NOT EXISTS object_verified_jobs bigint NOT NULL DEFAULT 0;
ALTER TABLE audit_retention_restore_resets ADD COLUMN IF NOT EXISTS restore_scope text NOT NULL DEFAULT 'full';
ALTER TABLE audit_retention_restore_resets ADD COLUMN IF NOT EXISTS restore_dates text[] NOT NULL DEFAULT '{}';
CREATE INDEX IF NOT EXISTS audit_retention_verify_pending ON audit_retention_run_jobs(run_id,job_id) WHERE verified_at IS NULL;
`

// Every selected batch needs a real restore. Every other batch needs verified
// hot content and immutable object metadata; it is never labelled restored.
const restoreCoverage = `(
 (r.restore_scope='full' AND NOT EXISTS(SELECT 1 FROM audit_retention_run_jobs missing WHERE missing.run_id=r.id AND missing.restored_at IS NULL))
 OR (r.restore_scope='selected_dates' AND r.sample_jobs>0
 AND NOT EXISTS(SELECT 1 FROM audit_retention_run_jobs missing WHERE missing.run_id=r.id AND missing.verified_at IS NULL)
 AND NOT EXISTS(SELECT 1 FROM audit_retention_run_jobs missing WHERE missing.run_id=r.id AND missing.sample_required AND (missing.restored_at IS NULL OR missing.restore_target IS DISTINCT FROM r.restore_target))))`

// ObjectInspector uses HEAD through the existing shared S3 client. Requiring the
// current version to equal the receipt also rejects unexpected overwrites.
type ObjectInspector interface {
	Inspect(context.Context, string) (storage.ObjectRef, error)
}

func CheckReceiptObjects(ctx context.Context, objects ObjectInspector, receipt *ExportReceipt) error {
	if receipt == nil || !pinnedVersion(receipt.ManifestVersionID) || !pinnedVersion(receipt.Manifest.DataVersionID) {
		return errors.New("pinned archive receipt required")
	}
	body, err := json.Marshal(&receipt.Manifest)
	if err != nil {
		return err
	}
	for _, object := range []struct {
		key, version string
		size         int64
	}{
		{receipt.Manifest.DataKey, receipt.Manifest.DataVersionID, receipt.Manifest.Chunk.CompressedBytes},
		{receipt.ManifestKey, receipt.ManifestVersionID, int64(len(body))},
	} {
		ref, err := objects.Inspect(ctx, object.key)
		if err != nil {
			return err
		}
		if ref.VersionID != object.version || ref.Size != object.size || ref.Size < 1 {
			return errors.New("archive object version or size changed")
		}
	}
	return nil
}

func canonicalRestoreDates(dates []string) ([]string, error) {
	if len(dates) > 7 {
		return nil, errors.New("at most seven restore dates allowed")
	}
	out := slices.Clone(dates)
	slices.Sort(out)
	for i, day := range out {
		parsed, err := time.Parse(time.DateOnly, day)
		if err != nil || parsed.Format(time.DateOnly) != day || (i > 0 && out[i-1] == day) {
			return nil, errors.New("unique canonical UTC restore dates required")
		}
	}
	return out, nil
}

// ParseRestoreDates accepts canonical UTC dates or an explicit auto selection.
func ParseRestoreDates(value string) ([]string, error) {
	if value == "auto" {
		return nil, nil
	}
	if value == "" || len(value) > 76 {
		return nil, errors.New("canonical restore date list required")
	}
	return canonicalRestoreDates(strings.Split(value, ","))
}

// PlanSelectedRestore freezes complete selected-date batch membership before any
// verification. Nil dates choose oldest, busiest and newest complete UTC days.
func (j *Jobs) PlanSelectedRestore(ctx context.Context, id string, dates []string) error {
	dates, err := canonicalRestoreDates(dates)
	if err != nil {
		return err
	}
	return pgutil.WithTx(ctx, j.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET TRANSACTION ISOLATION LEVEL READ COMMITTED; SET LOCAL statement_timeout='60s'; SET LOCAL lock_timeout='2s'; SET LOCAL work_mem='32MB'`); err != nil {
			return err
		}
		var cutoff time.Time
		var scope string
		var existing []string
		if err := tx.QueryRow(ctx, `SELECT cutoff,restore_scope,restore_dates FROM audit_retention_runs WHERE id=$1 AND state='sealed' AND prepared_at IS NULL FOR UPDATE`, id).Scan(&cutoff, &scope, &existing); err != nil {
			return err
		}
		if scope == SelectedDatesRestoreScope {
			if len(dates) != 0 && !slices.Equal(existing, dates) {
				return errors.New("selected restore dates are already frozen")
			}
			return nil
		}
		var started bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM audit_retention_run_jobs WHERE run_id=$1 AND (restored_at IS NOT NULL OR verified_at IS NOT NULL))`, id).Scan(&started); err != nil {
			return err
		}
		if started {
			return errors.New("restore scope cannot change after verification starts")
		}
		rows, err := tx.Query(ctx, `SELECT to_char(e.created_at AT TIME ZONE 'UTC','YYYY-MM-DD'),count(*)
 FROM audit_retention_run_jobs m JOIN audit_archive_members a ON a.job_id=m.job_id JOIN audit_events e ON e.id=a.event_id
 WHERE m.run_id=$1 AND e.created_at<$2 GROUP BY 1 ORDER BY 1`, id, cutoff.UTC().Truncate(24*time.Hour))
		if err != nil {
			return err
		}
		type dayCount struct {
			day   string
			count int64
		}
		days, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (dayCount, error) {
			var d dayCount
			err := row.Scan(&d.day, &d.count)
			return d, err
		})
		if err != nil {
			return err
		}
		if len(days) == 0 {
			return errors.New("no complete eligible UTC day to restore")
		}
		if len(dates) == 0 {
			busiest := days[0]
			for _, d := range days {
				if d.count > busiest.count {
					busiest = d
				}
			}
			dates = []string{days[0].day, busiest.day, days[len(days)-1].day}
			slices.Sort(dates)
			dates = slices.Compact(dates)
			if len(dates) < 3 && len(days) > len(dates) {
				for _, d := range days[len(days)/2:] {
					if !slices.Contains(dates, d.day) {
						dates = append(dates, d.day)
						break
					}
				}
				slices.Sort(dates)
			}
		}
		for _, day := range dates {
			if !slices.ContainsFunc(days, func(d dayCount) bool { return d.day == day }) {
				return errors.New("restore date has no complete eligible cohort history")
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE audit_retention_run_jobs m SET sample_required=EXISTS(
 SELECT 1 FROM audit_archive_members a JOIN audit_events e ON e.id=a.event_id WHERE a.job_id=m.job_id
 AND to_char(e.created_at AT TIME ZONE 'UTC','YYYY-MM-DD')=ANY($2::text[])) WHERE m.run_id=$1`, id, dates); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE audit_retention_runs r SET restore_scope='selected_dates',restore_dates=$2,
 sample_jobs=(SELECT count(*) FROM audit_retention_run_jobs WHERE run_id=r.id AND sample_required),
 sample_rows=(SELECT coalesce(sum(j.rows),0) FROM audit_retention_run_jobs m JOIN audit_archive_jobs j ON j.id=m.job_id WHERE m.run_id=r.id AND m.sample_required)
 WHERE id=$1`, id, dates)
		return err
	})
}

type VerificationJob struct {
	ID      string
	Receipt ExportReceipt
	Sample  bool
}

func (j *Jobs) PendingVerificationJobs(ctx context.Context, runID string, limit int) ([]VerificationJob, error) {
	if limit < 1 || limit > 1000 {
		return nil, errors.New("verification batch budget outside bounds")
	}
	rows, err := j.Pool.Query(ctx, `SELECT j.id::text,j.receipt,m.sample_required FROM audit_retention_run_jobs m
 JOIN audit_retention_runs r ON r.id=m.run_id JOIN audit_archive_jobs j ON j.id=m.job_id
 WHERE r.id=$1 AND r.state='sealed' AND r.restore_scope='selected_dates' AND m.verified_at IS NULL AND j.state='catalogued'
 ORDER BY m.job_id LIMIT $2`, runID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (VerificationJob, error) {
		var job VerificationJob
		var raw []byte
		if err := row.Scan(&job.ID, &raw, &job.Sample); err != nil {
			return job, err
		}
		err := json.Unmarshal(raw, &job.Receipt)
		return job, err
	})
}

func (j *Jobs) NextVerificationJob(ctx context.Context, runID string) (string, *ExportReceipt, bool, error) {
	jobs, err := j.PendingVerificationJobs(ctx, runID, 1)
	if err != nil {
		return "", nil, false, err
	}
	if len(jobs) == 0 {
		return "", nil, false, pgx.ErrNoRows
	}
	return jobs[0].ID, &jobs[0].Receipt, jobs[0].Sample, nil
}

// MarkRestoredVerified preserves the distinction between actual sample imports
// and batches verified without a payload download.
func (j *Jobs) MarkRestoredVerified(ctx context.Context, runID, jobID string) error {
	tag, err := j.Pool.Exec(ctx, `UPDATE audit_retention_run_jobs m SET verified_at=clock_timestamp() FROM audit_retention_runs r
 WHERE m.run_id=r.id AND r.id=$1 AND m.job_id=$2 AND r.state='sealed' AND r.restore_scope='selected_dates'
 AND m.sample_required AND m.restored_at IS NOT NULL AND m.restore_target=r.restore_target`, runID, jobID)
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("selected batch has no actual restore proof")
	}
	return err
}

// VerifyStoredBatch proves the current bounded hot batch has the SAME encoded
// content as the already verified upload. It does not read S3 payloads. Metadata
// checks run after the read-only snapshot; no DB transaction spans S3 IO.
func (j *Jobs) VerifyStoredBatch(ctx context.Context, runID, jobID string, objects ObjectInspector, receipt *ExportReceipt) error {
	if receipt == nil {
		return errors.New("archive receipt required")
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	expected, err := j.hotBatchIdentities(ctx, runID, jobID, raw, &receipt.Manifest.Chunk)
	if err != nil {
		return err
	}
	if err := CheckReceiptObjects(ctx, objects, receipt); err != nil {
		return err
	}
	ids := make([]string, len(expected))
	digests := make([]string, len(expected))
	received := make([]*time.Time, len(expected))
	for i, identity := range expected {
		ids[i], digests[i], received[i] = identity.id, identity.digest, identity.received
	}
	return pgutil.WithTx(ctx, j.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET TRANSACTION ISOLATION LEVEL READ COMMITTED; SET LOCAL lock_timeout='2s'`); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE audit_retention_run_jobs m SET verified_at=clock_timestamp()
 FROM audit_retention_runs r,audit_archive_jobs j WHERE m.run_id=r.id AND m.job_id=j.id AND r.id=$1 AND m.job_id=$2
 AND r.state='sealed' AND r.restore_scope='selected_dates' AND NOT m.sample_required AND j.state='catalogued' AND j.receipt=$3::jsonb`, runID, jobID, raw)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("content verification no longer covers frozen batch")
		}
		tag, err = tx.Exec(ctx, `UPDATE audit_archive_members m SET verified_digest=decode(s.digest,'hex'),verified_received_at=s.received
 FROM unnest($1::uuid[],$2::text[],$3::timestamptz[]) s(id,digest,received),audit_events e
 WHERE m.event_id=s.id AND m.job_id=$4 AND e.id=s.id AND audit_identity_v1(e)=decode(s.digest,'hex') AND e.received_at IS NOT DISTINCT FROM s.received`, ids, digests, received, jobID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != int64(len(expected)) {
			return errors.New("source changed after archive content comparison")
		}
		return nil
	})
}

func (j *Jobs) hotBatchIdentities(ctx context.Context, runID, jobID string, receipt []byte, expected *Chunk) ([]restoredIdentity, error) {
	tx, err := j.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := assertEventSchema(ctx, tx); err != nil {
		return nil, err
	}
	var budget int64
	if err := tx.QueryRow(ctx, `SELECT coalesce(sum(`+recordBudgetExpression+`),0) FROM audit_archive_members a JOIN audit_events e ON e.id=a.event_id WHERE a.job_id=$1`, jobID).Scan(&budget); err != nil {
		return nil, err
	}
	if budget > MaxChunkBytes {
		return nil, errors.New("changed source exceeds bounded archive verification budget")
	}
	rows, err := tx.Query(ctx, `SELECT `+recordProjection+` FROM audit_archive_members a JOIN audit_events e ON e.id=a.event_id
 JOIN audit_archive_jobs j ON j.id=a.job_id JOIN audit_retention_run_jobs m ON m.job_id=j.id JOIN audit_retention_runs r ON r.id=m.run_id
 WHERE r.id=$1 AND j.id=$2 AND r.state='sealed' AND r.restore_scope='selected_dates' AND NOT m.sample_required
 AND j.state='catalogued' AND j.receipt=$3::jsonb ORDER BY e.created_at,e.id`, runID, jobID, receipt)
	if err != nil {
		return nil, err
	}
	records, err := scanRecords(rows)
	if err != nil {
		return nil, err
	}
	if len(records) < 1 || len(records) > 200 {
		return nil, errors.New("source batch outside retention bounds")
	}
	actual, err := Encode(ctx, io.Discard, records)
	if err != nil {
		return nil, err
	}
	// Compression implementation changes must not invalidate identical logical
	// content. The original compressed version/length are checked by HEAD.
	original := *expected
	actual.CompressedBytes, original.CompressedBytes = 0, 0
	actual.CompressedSHA256, original.CompressedSHA256 = "", ""
	a, err := json.Marshal(actual)
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(original)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(a, b) {
		return nil, errors.New("hot batch content differs from verified archive")
	}
	ids := make([]string, len(records))
	for i := range records {
		ids[i] = records[i].Event.ID
	}
	slices.Sort(ids)
	if digest([]byte(strings.Join(ids, "\n")+"\n")) != expected.EventIDsSHA256 {
		return nil, errors.New("source batch membership differs from archive")
	}
	proof, err := identities(ctx, tx, ids)
	if err != nil {
		return nil, err
	}
	if len(proof) != len(records) {
		return nil, errors.New("source snapshot has missing rows")
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return proof, nil
}
