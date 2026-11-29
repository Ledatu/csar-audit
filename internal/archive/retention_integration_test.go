package archive

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/ledatu/csar-audit/internal/store"
	"github.com/ledatu/csar-core/audit"
)

func retentionFixture(t *testing.T) (*Jobs, *store.Postgres) {
	t.Helper()
	j, pg := jobsFixture(t)
	j.MinimumAge = 30 * 24 * time.Hour
	if err := j.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	return j, pg
}
func oldRecords(t *testing.T, n int) []Record {
	t.Helper()
	out := make([]Record, n)
	for i := range out {
		out[i] = sample(t)[0]
		out[i].Event.CreatedAt = time.Now().UTC().Add(-31 * 24 * time.Hour).Truncate(time.Microsecond)
		out[i].ReceivedAt = nil
	}
	return out
}
func importRecords(t *testing.T, pg *store.Postgres, records []Record) {
	t.Helper()
	events := make([]audit.Event, len(records))
	receipts := make([]*time.Time, len(records))
	for i := range records {
		events[i] = records[i].Event
		receipts[i] = records[i].ReceivedAt
	}
	if err := pg.RestoreBatch(context.Background(), events, receipts); err != nil {
		t.Fatal(err)
	}
}

func proofIdentities(t *testing.T, j *Jobs) map[string]string {
	t.Helper()
	var identities map[string]string
	err := j.Pool.QueryRow(context.Background(), `SELECT jsonb_object_agg(event_id::text,
 jsonb_build_array(encode(COALESCE(verified_digest,restored_digest),'hex'),
 CASE WHEN verified_digest IS NOT NULL THEN verified_received_at ELSE restored_received_at END)::text)
 FROM audit_archive_members`).Scan(&identities)
	if err != nil || len(identities) == 0 {
		t.Fatal("missing verified identities", err)
	}
	return identities
}

func assertRetiredIdentities(t *testing.T, j *Jobs, expected map[string]string) {
	t.Helper()
	var actual map[string]string
	err := j.Pool.QueryRow(context.Background(), `SELECT jsonb_object_agg(id::text,
 jsonb_build_array(encode(fingerprint,'hex'),received_at)::text) FROM audit_retired_events`).Scan(&actual)
	if err != nil || !reflect.DeepEqual(actual, expected) {
		t.Fatal("retired identities or receipt timestamps differ from verified proof", err)
	}
}

func exportRun(t *testing.T, j *Jobs, objects *fakeObjects) string {
	t.Helper()
	ctx := context.Background()
	id, err := j.BeginRun(ctx, 30*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	j.RunID = id
	worker := Worker{Jobs: j, Objects: objects, Environment: "prod"}
	for i := 0; i < 100; i++ {
		work, err := worker.Tick(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !work {
			break
		}
	}
	if err := j.SealRun(ctx, id); err != nil {
		t.Fatal(err)
	}
	return id
}
func TestRetentionFullRestoreBeforeAnyRemoval(t *testing.T) {
	ctx := context.Background()
	j, pg := retentionFixture(t)
	target, targetPG := jobsFixture(t)
	objects := &fakeObjects{}
	records := oldRecords(t, 201)
	importRecords(t, pg, records)
	recent := sample(t)[0]
	importRecords(t, pg, []Record{recent})
	// An old occurrence received now also remains hot for 30 days.
	late := oldRecords(t, 1)[0]
	now := time.Now().UTC().Truncate(time.Microsecond)
	late.ReceivedAt = &now
	importRecords(t, pg, []Record{late})
	id := exportRun(t, j, objects)
	status, err := j.RunStatus(ctx, id)
	if err != nil || status.Rows != 201 || status.Jobs != 2 {
		t.Fatalf("cohort %#v: %v", status, err)
	}
	first, receipt, err := j.NextRunJob(ctx, id, true)
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := j.ExportInventory(ctx, objects, "prod", id)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.AuthorizeRun(ctx, id, inventory, nil); err == nil {
		t.Fatal("unverified inventory authorized deletion")
	}
	if err := VerifyInventory(ctx, objects, inventory); err != nil {
		t.Fatal(err)
	}
	if err := j.AuthorizeRun(ctx, id, inventory, nil); err == nil {
		t.Fatal("missing full restore authorized deletion")
	}
	if _, err := j.RetireJob(ctx, id, first, 30*24*time.Hour); err == nil {
		t.Fatal("retired without restore")
	}
	manifest, decoded, err := Restore(ctx, objects, receipt.ManifestKey, receipt.ManifestVersionID)
	if err != nil || manifest.Chunk.Rows == 0 {
		t.Fatal(err)
	}
	importRecords(t, targetPG, decoded)
	if err := j.RecordRestore(ctx, id, first, target.Pool, receipt); err != nil {
		t.Fatal(err)
	}
	if err := j.AuthorizeRun(ctx, id, inventory, nil); err == nil {
		t.Fatal("partial cohort restore authorized deletion")
	}
	second, secondReceipt, err := j.NextRunJob(ctx, id, true)
	if err != nil {
		t.Fatal(err)
	}
	_, decoded, err = Restore(ctx, objects, secondReceipt.ManifestKey, secondReceipt.ManifestVersionID)
	if err != nil {
		t.Fatal(err)
	}
	importRecords(t, targetPG, decoded)
	if err := j.RecordRestore(ctx, id, second, target.Pool, secondReceipt); err != nil {
		t.Fatal(err)
	}
	proof, err := j.VerifyFullRestore(ctx, id, target.Pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.AuthorizeRun(ctx, id, inventory, proof); err != nil {
		t.Fatal(err)
	}
	if err := j.PrepareRetirement(ctx, id); err != nil {
		t.Fatal(err)
	}
	verified := proofIdentities(t, j)
	for _, job := range []string{first, second} {
		if _, err := j.RetireJob(ctx, id, job, 30*24*time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	assertRetiredIdentities(t, j, verified)
	if err := j.FinishRun(ctx, id); err != nil {
		t.Fatal(err)
	}
	var remaining int
	if err := j.Pool.QueryRow(ctx, `SELECT count(*) FROM audit_events`).Scan(&remaining); err != nil || remaining != 2 {
		t.Fatalf("recent history removed: %d %v", remaining, err)
	}
	// An exact old replay with JSONB-equivalent numeric spelling stays retired.
	records[0].Event.Metadata = json.RawMessage(`{"x":1.000e0}`)
	if err := pg.BatchInsert(ctx, []audit.Event{records[0].Event}); err != nil {
		t.Fatal(err)
	}
	if err := j.Pool.QueryRow(ctx, `SELECT count(*) FROM audit_events`).Scan(&remaining); err != nil || remaining != 2 {
		t.Fatal("retired event resurrected", err)
	}
	badReceipt := time.Now().UTC().Truncate(time.Microsecond)
	var receiptConflict *store.EventConflictError
	if err := pg.RestoreBatch(ctx, []audit.Event{records[0].Event}, []*time.Time{&badReceipt}); !errors.As(err, &receiptConflict) {
		t.Fatal("archived restore receipt conflict accepted", err)
	}
	conflict := records[0].Event
	conflict.Action = "changed"
	var conflictErr *store.EventConflictError
	if err := pg.BatchInsert(ctx, []audit.Event{conflict}); !errors.As(err, &conflictErr) {
		t.Fatal("archived conflict not classified", err)
	}
	if _, err := j.Pool.Exec(ctx, `DELETE FROM audit_events WHERE id=$1`, recent.Event.ID); err == nil {
		t.Fatal("unverified direct delete allowed")
	}
}
func TestRetentionChangedRowStopsRemoval(t *testing.T) {
	ctx := context.Background()
	j, pg := retentionFixture(t)
	target, targetPG := jobsFixture(t)
	objects := &fakeObjects{}
	records := oldRecords(t, 1)
	importRecords(t, pg, records)
	id := exportRun(t, j, objects)
	job, receipt, err := j.NextRunJob(ctx, id, true)
	if err != nil {
		t.Fatal(err)
	}
	_, decoded, err := Restore(ctx, objects, receipt.ManifestKey, receipt.ManifestVersionID)
	if err != nil {
		t.Fatal(err)
	}
	importRecords(t, targetPG, decoded)
	if err := j.RecordRestore(ctx, id, job, target.Pool, receipt); err != nil {
		t.Fatal(err)
	}
	inventory, err := j.ExportInventory(ctx, objects, "prod", id)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyInventory(ctx, objects, inventory); err != nil {
		t.Fatal(err)
	}
	proof, err := j.VerifyFullRestore(ctx, id, target.Pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.AuthorizeRun(ctx, id, inventory, proof); err != nil {
		t.Fatal(err)
	}
	if err := j.PrepareRetirement(ctx, id); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Pool.Exec(ctx, `UPDATE audit_events SET metadata='{"changed":true}'::jsonb WHERE id=$1`, records[0].Event.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := j.RetireJob(ctx, id, job, 30*24*time.Hour); err == nil {
		t.Fatal("changed source row removed")
	}
	var count int
	if err := j.Pool.QueryRow(ctx, `SELECT count(*) FROM audit_retired_events`).Scan(&count); err != nil || count != 0 {
		t.Fatal("failed removal left a retirement identity", err)
	}
}
func TestRetentionReplayRacesRemoval(t *testing.T) {
	ctx := context.Background()
	j, pg := retentionFixture(t)
	target, targetPG := jobsFixture(t)
	objects := &fakeObjects{}
	records := oldRecords(t, 20)
	importRecords(t, pg, records)
	id := exportRun(t, j, objects)
	job, receipt, err := j.NextRunJob(ctx, id, true)
	if err != nil {
		t.Fatal(err)
	}
	_, decoded, err := Restore(ctx, objects, receipt.ManifestKey, receipt.ManifestVersionID)
	if err != nil {
		t.Fatal(err)
	}
	importRecords(t, targetPG, decoded)
	if err := j.RecordRestore(ctx, id, job, target.Pool, receipt); err != nil {
		t.Fatal(err)
	}
	inventory, err := j.ExportInventory(ctx, objects, "prod", id)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyInventory(ctx, objects, inventory); err != nil {
		t.Fatal(err)
	}
	proof, err := j.VerifyFullRestore(ctx, id, target.Pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.AuthorizeRun(ctx, id, inventory, proof); err != nil {
		t.Fatal(err)
	}
	if err := j.PrepareRetirement(ctx, id); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	failures := make(chan error, 2)
	wg.Add(2)
	go func() { defer wg.Done(); _, err := j.RetireJob(ctx, id, job, 30*24*time.Hour); failures <- err }()
	go func() {
		defer wg.Done()
		events := make([]audit.Event, len(records))
		for i := range records {
			events[i] = records[i].Event
		}
		failures <- pg.BatchInsert(ctx, events)
	}()
	wg.Wait()
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatal(err)
		}
	}
	var n int
	if err := j.Pool.QueryRow(ctx, `SELECT count(*) FROM audit_events`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("concurrent replay resurrected %d: %v", n, err)
	}
}

func TestFullRestoreSnapshotRejectsChangedTarget(t *testing.T) {
	ctx := context.Background()
	j, pg := retentionFixture(t)
	target, targetPG := jobsFixture(t)
	objects := &fakeObjects{}
	records := oldRecords(t, 2)
	importRecords(t, pg, records)
	id := exportRun(t, j, objects)
	job, receipt, err := j.NextRunJob(ctx, id, true)
	if err != nil {
		t.Fatal(err)
	}
	_, decoded, err := Restore(ctx, objects, receipt.ManifestKey, receipt.ManifestVersionID)
	if err != nil {
		t.Fatal(err)
	}
	importRecords(t, targetPG, decoded)
	if err := j.RecordRestore(ctx, id, job, target.Pool, receipt); err != nil {
		t.Fatal(err)
	}
	if _, err := target.Pool.Exec(ctx, `UPDATE audit_events SET metadata='{"wrong":true}' WHERE id=$1`, records[0].Event.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := j.VerifyFullRestore(ctx, id, target.Pool); err == nil {
		t.Fatal("changed target passed full-cohort verification")
	}
	if err := j.ResetRestore(ctx, id); err != nil {
		t.Fatal(err)
	}
	status, err := j.RunStatus(ctx, id)
	if err != nil || status.RestoredJobs != 0 || status.RetiredRows != 0 || status.State != "sealed" {
		t.Fatal("reset left removal authorization", err)
	}
}

func TestRunRejectsMixingRestoreDatabases(t *testing.T) {
	ctx := context.Background()
	j, pg := retentionFixture(t)
	target, targetPG := jobsFixture(t)
	other, otherPG := jobsFixture(t)
	objects := &fakeObjects{}
	importRecords(t, pg, oldRecords(t, 201))
	id := exportRun(t, j, objects)
	job, receipt, err := j.NextRunJob(ctx, id, true)
	if err != nil {
		t.Fatal(err)
	}
	_, decoded, err := Restore(ctx, objects, receipt.ManifestKey, receipt.ManifestVersionID)
	if err != nil {
		t.Fatal(err)
	}
	importRecords(t, targetPG, decoded)
	if err := j.RecordRestore(ctx, id, job, target.Pool, receipt); err != nil {
		t.Fatal(err)
	}
	job, receipt, err = j.NextRunJob(ctx, id, true)
	if err != nil {
		t.Fatal(err)
	}
	_, decoded, err = Restore(ctx, objects, receipt.ManifestKey, receipt.ManifestVersionID)
	if err != nil {
		t.Fatal(err)
	}
	importRecords(t, otherPG, decoded)
	if err := j.RecordRestore(ctx, id, job, other.Pool, receipt); err == nil {
		t.Fatal("split restore targets were accepted as one full restore")
	}
}

func TestEmptyRetentionCohortCanFinishSafely(t *testing.T) {
	ctx := context.Background()
	j, _ := retentionFixture(t)
	target, _ := jobsFixture(t)
	objects := &fakeObjects{}
	id := exportRun(t, j, objects)
	if err := j.BindRestoreTarget(ctx, id, target.Pool); err != nil {
		t.Fatal(err)
	}
	proof, err := j.VerifyFullRestore(ctx, id, target.Pool)
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := j.ExportInventory(ctx, objects, "prod", id)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyInventory(ctx, objects, inventory); err != nil {
		t.Fatal(err)
	}
	if err := j.AuthorizeRun(ctx, id, inventory, proof); err != nil {
		t.Fatal(err)
	}
	if err := j.FinishRun(ctx, id); err != nil {
		t.Fatal(err)
	}
	status, err := j.RunStatus(ctx, id)
	if err != nil || status.Rows != 0 || status.RetiredRows != 0 || status.State != "complete" {
		t.Fatal("empty cohort did not finish safely", err)
	}
}

func TestRetentionConfiguredBatchCap(t *testing.T) {
	j, pg := retentionFixture(t)
	j.BatchSize = 1
	objects := &fakeObjects{}
	importRecords(t, pg, oldRecords(t, 3))
	id := exportRun(t, j, objects)
	status, err := j.RunStatus(context.Background(), id)
	if err != nil || status.Jobs != 3 || status.Rows != 3 {
		t.Fatalf("batch cap ignored: %#v %v", status, err)
	}
}
