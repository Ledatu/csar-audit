package archive

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/ledatu/csar-core/storage"
)

type scaleObjects struct{ dir string }

func (o scaleObjects) path(key string) string {
	sum := sha256.Sum256([]byte(key))
	return filepath.Join(o.dir, hex.EncodeToString(sum[:]))
}
func (o scaleObjects) Put(_ context.Context, key string, r io.ReadSeeker, _ int64, _ string) (ObjectReceipt, error) {
	f, err := os.OpenFile(o.path(key), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if os.IsExist(err) {
		return ObjectReceipt{VersionID: "fixture-v1"}, nil
	}
	if err != nil {
		return ObjectReceipt{}, err
	}
	_, copyErr := io.Copy(f, r)
	closeErr := f.Close()
	if copyErr != nil {
		return ObjectReceipt{}, copyErr
	}
	if closeErr != nil {
		return ObjectReceipt{}, closeErr
	}
	return ObjectReceipt{VersionID: "fixture-v1"}, nil
}
func (o scaleObjects) Open(_ context.Context, key, _ string, _ int64) (io.ReadCloser, error) {
	return os.Open(o.path(key))
}

func (o scaleObjects) Inspect(_ context.Context, key string) (storage.ObjectRef, error) {
	info, err := os.Stat(o.path(key))
	if err != nil {
		return storage.ObjectRef{}, err
	}
	return storage.ObjectRef{Key: key, VersionID: "fixture-v1", Size: info.Size()}, nil
}

// Explicitly opted-in native scale rehearsal. Production data and credentials
// are never inputs; each source/target uses an independently named local schema.
func TestRetentionScale(t *testing.T) {
	raw := os.Getenv("AUDIT_RETENTION_SCALE_ROWS")
	if raw == "" {
		t.Skip("scale rehearsal is explicitly enabled")
	}
	selected := os.Getenv("AUDIT_RETENTION_SCALE_SELECTED") == "1"
	count, err := strconv.Atoi(raw)
	if err != nil || count < 1000 || count > 10000000 {
		t.Fatal("scale row count outside safe fixture bound")
	}
	ctx := context.Background()
	j, _ := legacyQueueFixture(t)
	target, targetPG := jobsFixture(t)
	start := time.Now()
	for offset := 0; offset < count; offset += 1000 {
		size := min(1000, count-offset)
		_, err := j.Pool.Exec(ctx, `INSERT INTO audit_events(id,actor,action,target_type,target_id,scope_type,scope_id,service,request_id,created_at,received_at,metadata)
 SELECT gen_random_uuid(),'svc:synthetic-scale','GET /synthetic/{id}','path','/synthetic','tenant','synthetic','csar-router',gen_random_uuid()::text,
 statement_timestamp()-CASE WHEN i%100<57 THEN interval '31 days'+CASE WHEN $3 THEN make_interval(days=>i%4) ELSE interval '0 days' END ELSE interval '1 day' END,
 CASE WHEN i%100<57 THEN NULL ELSE statement_timestamp()-interval '1 day' END,
 jsonb_build_object('http_status',200,'route','GET:/synthetic/{id}','payload',repeat(md5(i::text),8))
 FROM generate_series($1::int,$1::int+$2::int-1) g(i)`, offset, size, selected)
		if err != nil {
			t.Fatal(err)
		}
	}
	insertSeconds := time.Since(start).Seconds()
	// Model older append-only production pages, which have already been vacuumed.
	if _, err := j.Pool.Exec(ctx, `VACUUM (ANALYZE,TRUNCATE OFF) audit_events`); err != nil {
		t.Fatal(err)
	}
	j.MinimumAge = 30 * 24 * time.Hour
	if err := j.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	id, err := j.BeginRun(ctx, 30*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	j.RunID = id
	objects := scaleObjects{dir: t.TempDir()}
	worker := Worker{Jobs: j, Objects: objects, Environment: "scale"}
	exportStart := time.Now()
	var iterations int
	for {
		worked, err := worker.Tick(ctx)
		if err != nil {
			t.Fatal(err)
		}
		iterations++
		if !worked {
			break
		}
		if iterations > count/100+100 {
			t.Fatal("unbounded scale export")
		}
	}
	if err := j.SealRun(ctx, id); err != nil {
		t.Fatal(err)
	}
	if selected {
		day := time.Now().UTC().AddDate(0, 0, -34).Format(time.DateOnly)
		if err := j.PlanSelectedRestore(ctx, id, []string{day}); err != nil {
			t.Fatal(err)
		}
	}
	exportSeconds := time.Since(exportStart).Seconds()
	restoreStart := time.Now()
	for {
		var jobID string
		var receipt *ExportReceipt
		var sample bool
		var err error
		if selected {
			jobID, receipt, sample, err = j.NextVerificationJob(ctx, id)
		} else {
			jobID, receipt, err = j.NextRunJob(ctx, id, true)
		}
		if err == pgx.ErrNoRows {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if selected && !sample {
			if err := j.VerifyStoredBatch(ctx, id, jobID, objects, receipt); err != nil {
				t.Fatal(err)
			}
			continue
		}
		_, records, err := Restore(ctx, objects, receipt.ManifestKey, receipt.ManifestVersionID)
		if err != nil {
			t.Fatal(err)
		}
		importRecords(t, targetPG, records)
		if err := j.RecordRestore(ctx, id, jobID, target.Pool, receipt); err != nil {
			t.Fatal(err)
		}
		if selected {
			if err := j.MarkRestoredVerified(ctx, id, jobID); err != nil {
				t.Fatal(err)
			}
		}
	}
	inventory, err := j.ExportInventory(ctx, objects, "scale", id)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyInventory(ctx, objects, inventory); err != nil {
		t.Fatal(err)
	}
	var proof *RestoreProof
	if selected {
		proof, err = j.VerifySelectedDatesRestore(ctx, id, target.Pool)
	} else {
		proof, err = j.VerifyFullRestore(ctx, id, target.Pool)
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := j.AuthorizeRun(ctx, id, inventory, proof); err != nil {
		t.Fatal(err)
	}
	restoreSeconds := time.Since(restoreStart).Seconds()
	retireStart := time.Now()
	if err := j.PrepareRetirement(ctx, id); err != nil {
		t.Fatal(err)
	}
	for {
		job, _, err := j.NextRunJob(ctx, id, false)
		if err == pgx.ErrNoRows {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if _, err := j.RetireJob(ctx, id, job, 30*24*time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.FinishRun(ctx, id); err != nil {
		t.Fatal(err)
	}
	expected := count/100*57 + min(count%100, 57)
	run, err := j.RunStatus(ctx, id)
	if err != nil || run.Rows != int64(expected) || run.RetiredRows != run.Rows {
		t.Fatalf("scale coverage %#v %v", run, err)
	}
	var hot int
	if err := j.Pool.QueryRow(ctx, `SELECT count(*) FROM audit_events`).Scan(&hot); err != nil || hot != count-expected {
		t.Fatalf("retained hot rows %d %v", hot, err)
	}
	report := map[string]any{"synthetic_rows": count, "archived_retired": expected, "restore_scope": run.RestoreScope, "actually_restored_jobs": run.RestoredJobs, "sample_rows": run.SampleRows, "hot_rows": hot, "jobs": run.Jobs, "insert_seconds": insertSeconds, "export_seconds": exportSeconds, "restore_seconds": restoreSeconds, "retire_seconds": time.Since(retireStart).Seconds()}
	b, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	t.Log(string(b))
}
