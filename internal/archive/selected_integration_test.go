package archive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/ledatu/csar-core/audit"
	"github.com/ledatu/csar-core/storage"
)

type metadataObjects struct {
	*fakeObjects
	wrongVersion bool
	wrongSize    bool
	missing      bool
	heads        int
}

func (o *metadataObjects) Inspect(_ context.Context, key string) (storage.ObjectRef, error) {
	o.heads++
	if o.missing {
		return storage.ObjectRef{}, errors.New("missing object")
	}
	for i := len(o.puts) - 1; i >= 0; i-- {
		if o.puts[i] != key {
			continue
		}
		version := fmt.Sprintf("v%d", i+1)
		size := int64(len(o.versions[key+"@"+version]))
		if o.wrongVersion {
			version = "unexpected-version"
		}
		if o.wrongSize {
			size++
		}
		return storage.ObjectRef{Key: key, VersionID: version, Size: size}, nil
	}
	return storage.ObjectRef{}, errors.New("unknown key")
}

func TestRestoreDateSyntax(t *testing.T) {
	for _, value := range []string{"", "2026-1-01", "2026-02-30", "2026-01-01,2026-01-01", " 2026-01-01", strings.Repeat("x", 77)} {
		if _, err := ParseRestoreDates(value); err == nil {
			t.Fatal("invalid date list accepted", value)
		}
	}
	got, err := ParseRestoreDates("2026-02-01,2026-01-01")
	if err != nil || !slices.Equal(got, []string{"2026-01-01", "2026-02-01"}) {
		t.Fatal(got, err)
	}
	if got, err := ParseRestoreDates("auto"); err != nil || got != nil {
		t.Fatal(got, err)
	}
}

func TestSelectedDatesProofAndRetirementWithoutOtherPayloadDownloads(t *testing.T) {
	ctx := context.Background()
	j, pg := retentionFixture(t)
	target, targetPG := jobsFixture(t)
	objects := &metadataObjects{fakeObjects: &fakeObjects{}}
	days := make([]string, 4)
	for i := range days {
		at := time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, -60+i*7)
		days[i] = at.Format(time.DateOnly)
		records := oldRecords(t, 200)
		for k := range records {
			records[k].Event.CreatedAt = at.Add(time.Hour)
		}
		importRecords(t, pg, records)
	}
	recent := sample(t)[0]
	late := oldRecords(t, 1)[0]
	now := time.Now().UTC().Truncate(time.Microsecond)
	late.ReceivedAt = &now
	importRecords(t, pg, []Record{recent, late})
	id := exportRun(t, j, objects.fakeObjects)
	if err := j.PlanSelectedRestore(ctx, id, []string{days[0], days[3]}); err != nil {
		t.Fatal(err)
	}
	if err := j.PlanSelectedRestore(ctx, id, []string{days[1]}); err == nil {
		t.Fatal("changed a frozen date selection")
	}
	if err := j.BindRestoreTarget(ctx, id, target.Pool); err != nil {
		t.Fatal(err)
	}
	before := len(objects.opens)
	var unselectedJob string
	for {
		jobID, receipt, selected, err := j.NextVerificationJob(ctx, id)
		if errors.Is(err, pgx.ErrNoRows) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if selected {
			_, records, err := Restore(ctx, objects, receipt.ManifestKey, receipt.ManifestVersionID)
			if err != nil {
				t.Fatal(err)
			}
			importRecords(t, targetPG, records)
			importRecords(t, targetPG, records)
			if err := j.RecordRestore(ctx, id, jobID, target.Pool, receipt); err != nil {
				t.Fatal(err)
			}
			if err := j.MarkRestoredVerified(ctx, id, jobID); err != nil {
				t.Fatal(err)
			}
		} else {
			unselectedJob = jobID
			if err := j.MarkRestoredVerified(ctx, id, jobID); err == nil {
				t.Fatal("metadata-only batch claimed real restore")
			}
			if err := j.VerifyStoredBatch(ctx, id, jobID, objects, receipt); err != nil {
				t.Fatal(err)
			}
		}
	}
	status, err := j.RunStatus(ctx, id)
	if err != nil || status.RestoredJobs != 2 || status.VerifiedJobs != 4 || status.SampleJobs != 2 || status.SampleRows != 400 {
		t.Fatalf("incorrect proof scope: %#v %v", status, err)
	}
	if len(objects.opens)-before != 4 || objects.heads != 4 {
		t.Fatal("downloaded nonselected payloads", len(objects.opens)-before, objects.heads)
	}
	var count int
	if err := target.Pool.QueryRow(ctx, `SELECT count(*) FROM audit_events`).Scan(&count); err != nil || count != 400 {
		t.Fatal("restore was not limited to chosen dates", count, err)
	}
	if _, err := j.VerifyFullRestore(ctx, id, target.Pool); err == nil {
		t.Fatal("selected proof misreported as full-cohort restoration")
	}
	inventory, err := j.ExportInventory(ctx, objects, "prod", id)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyInventory(ctx, objects, inventory); err != nil {
		t.Fatal(err)
	}
	_, err = j.VerifySelectedDatesRestore(ctx, id, target.Pool)
	if err != nil {
		t.Fatal(err)
	}
	// Changed content in an actually imported sample invalidates its proof.
	var restoredID, restoredAction string
	if err := target.Pool.QueryRow(ctx, `SELECT id::text,action FROM audit_events LIMIT 1`).Scan(&restoredID, &restoredAction); err != nil {
		t.Fatal(err)
	}
	if _, err := target.Pool.Exec(ctx, `UPDATE audit_events SET action='corrupt-restored-row' WHERE id=$1`, restoredID); err != nil {
		t.Fatal(err)
	}
	if _, err := j.VerifySelectedDatesRestore(ctx, id, target.Pool); err == nil {
		t.Fatal("changed selected row accepted")
	}
	if _, err := target.Pool.Exec(ctx, `UPDATE audit_events SET action=$2 WHERE id=$1`, restoredID, restoredAction); err != nil {
		t.Fatal(err)
	}
	proof, err := j.VerifySelectedDatesRestore(ctx, id, target.Pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.AuthorizeRun(ctx, id, inventory, proof); err != nil {
		t.Fatal(err)
	}
	if err := j.PrepareRetirement(ctx, id); err != nil {
		t.Fatal(err)
	}
	sourceRows, err := j.Pool.Query(ctx, `SELECT `+recordProjection+` FROM audit_archive_members a JOIN audit_events e ON e.id=a.event_id WHERE a.job_id=$1 ORDER BY e.created_at,e.id`, unselectedJob)
	if err != nil {
		t.Fatal(err)
	}
	original, err := scanRecords(sourceRows)
	if err != nil || len(original) != 200 {
		t.Fatal("source fixture coverage", err)
	}
	changedID := original[0].Event.ID
	if _, err := j.Pool.Exec(ctx, `UPDATE audit_events SET action='changed-after-proof' WHERE id=$1`, changedID); err != nil {
		t.Fatal(err)
	}
	if _, err := j.RetireJob(ctx, id, unselectedJob, 30*24*time.Hour); err == nil {
		t.Fatal("changed hot content retired")
	}
	if _, err := j.Pool.Exec(ctx, `UPDATE audit_events SET action=$2 WHERE id=$1`, changedID, original[0].Event.Action); err != nil {
		t.Fatal(err)
	}
	before = len(objects.opens)
	verified := proofIdentities(t, j)
	for {
		job, receipt, err := j.NextRunJob(ctx, id, false)
		if errors.Is(err, pgx.ErrNoRows) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := CheckReceiptObjects(ctx, objects, receipt); err != nil {
			t.Fatal(err)
		}
		if _, err := j.RetireJob(ctx, id, job, 30*24*time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	assertRetiredIdentities(t, j, verified)
	if len(objects.opens) != before {
		t.Fatal("retirement downloaded other date payloads")
	}
	if err := j.FinishRun(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := j.Pool.QueryRow(ctx, `SELECT count(*) FROM audit_events`).Scan(&count); err != nil || count != 2 {
		t.Fatal("recent or late received history removed", count, err)
	}
	if err := j.Pool.QueryRow(ctx, `SELECT count(*) FROM audit_retired_events`).Scan(&count); err != nil || count != 800 {
		t.Fatal("lost archived replay identities", count, err)
	}
	replay := original[0].Event
	if err := pg.BatchInsert(ctx, []audit.Event{replay}); err != nil {
		t.Fatal(err)
	}
	if err := j.Pool.QueryRow(ctx, `SELECT count(*) FROM audit_events`).Scan(&count); err != nil || count != 2 {
		t.Fatal("archived replay resurrected hot history", count, err)
	}
	replay.Action = "conflicting-archived-replay"
	if err := pg.BatchInsert(ctx, []audit.Event{replay}); err == nil {
		t.Fatal("changed archived replay accepted")
	}

}

func TestSelectedContentAndMetadataFailuresRetainHistory(t *testing.T) {
	for _, failure := range []string{"changed", "oversize", "version", "size", "missing"} {
		t.Run(failure, func(t *testing.T) {
			ctx := context.Background()
			j, pg := retentionFixture(t)
			objects := &metadataObjects{fakeObjects: &fakeObjects{}}
			for _, age := range []int{-60, -40} {
				record := oldRecords(t, 1)[0]
				record.Event.CreatedAt = time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, age)
				importRecords(t, pg, []Record{record})
			}
			j.BatchSize = 1
			id := exportRun(t, j, objects.fakeObjects)
			date := time.Now().UTC().AddDate(0, 0, -60).Format(time.DateOnly)
			if err := j.PlanSelectedRestore(ctx, id, []string{date}); err != nil {
				t.Fatal(err)
			}
			var jobID string
			var raw []byte
			if err := j.Pool.QueryRow(ctx, `SELECT j.id::text,j.receipt FROM audit_archive_jobs j JOIN audit_retention_run_jobs m ON m.job_id=j.id WHERE m.run_id=$1 AND NOT m.sample_required`, id).Scan(&jobID, &raw); err != nil {
				t.Fatal(err)
			}
			var receipt ExportReceipt
			if err := json.Unmarshal(raw, &receipt); err != nil {
				t.Fatal(err)
			}
			switch failure {
			case "changed":
				_, err := j.Pool.Exec(ctx, `UPDATE audit_events SET action='changed' WHERE id IN(SELECT event_id FROM audit_archive_members WHERE job_id=$1)`, jobID)
				if err != nil {
					t.Fatal(err)
				}
			case "oversize":
				_, err := j.Pool.Exec(ctx, `UPDATE audit_events SET metadata=jsonb_build_object('large',repeat('x',6*1024*1024)) WHERE id IN(SELECT event_id FROM audit_archive_members WHERE job_id=$1)`, jobID)
				if err != nil {
					t.Fatal(err)
				}
			case "version":
				objects.wrongVersion = true
			case "size":
				objects.wrongSize = true
			case "missing":
				objects.missing = true
			}
			before := len(objects.opens)
			if err := j.VerifyStoredBatch(ctx, id, jobID, objects, &receipt); err == nil {
				t.Fatal("invalid source/object proof accepted")
			}
			status, err := j.RunStatus(ctx, id)
			if err != nil || status.VerifiedJobs != 0 || status.RetiredRows != 0 || len(objects.opens) != before {
				t.Fatal("failed proof changed progress or downloaded data", status, err)
			}
		})
	}
}

func TestSelectedAutoDatesLegacyStatusAndReset(t *testing.T) {
	ctx := context.Background()
	j, pg := retentionFixture(t)
	objects := &metadataObjects{fakeObjects: &fakeObjects{}}
	days := make([]string, 4)
	for i, n := range []int{1, 3, 1, 1} {
		at := time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, -65+i*10)
		days[i] = at.Format(time.DateOnly)
		records := oldRecords(t, n)
		for k := range records {
			records[k].Event.CreatedAt = at
		}
		importRecords(t, pg, records)
	}
	j.BatchSize = 1
	id := exportRun(t, j, objects.fakeObjects)
	// A new receiver/status reader must keep observing the old metadata schema.
	if _, err := j.Pool.Exec(ctx, `ALTER TABLE audit_retention_run_jobs DROP COLUMN verified_at`); err != nil {
		t.Fatal(err)
	}
	status, err := j.RunStatus(ctx, id)
	if err != nil || status.Rows != 6 || status.RestoreScope != FullRestoreScope {
		t.Fatal("legacy status compatibility", status, err)
	}
	if err := j.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := j.PlanSelectedRestore(ctx, id, []string{"2000-01-01"}); err == nil {
		t.Fatal("absent date selected")
	}
	if err := j.PlanSelectedRestore(ctx, id, nil); err != nil {
		t.Fatal(err)
	}
	status, err = j.RunStatus(ctx, id)
	if err != nil || !slices.Equal(status.RestoreDates, []string{days[0], days[1], days[3]}) || status.SampleJobs != 5 || status.SampleRows != 5 {
		t.Fatal("representative date selection", status, err)
	}
	var job string
	var raw []byte
	if err := j.Pool.QueryRow(ctx, `SELECT j.id::text,j.receipt FROM audit_archive_jobs j JOIN audit_retention_run_jobs m ON m.job_id=j.id WHERE m.run_id=$1 AND NOT m.sample_required`, id).Scan(&job, &raw); err != nil {
		t.Fatal(err)
	}
	var receipt ExportReceipt
	if err := json.Unmarshal(raw, &receipt); err != nil {
		t.Fatal(err)
	}
	if err := j.VerifyStoredBatch(ctx, id, job, objects, &receipt); err != nil {
		t.Fatal(err)
	}
	if err := j.PrepareRetirement(ctx, id); err == nil {
		t.Fatal("partial date verification prepared removal")
	}
	if err := j.ResetRestore(ctx, id); err != nil {
		t.Fatal(err)
	}
	status, err = j.RunStatus(ctx, id)
	if err != nil || status.VerifiedJobs != 0 || status.RestoredJobs != 0 || status.RetiredRows != 0 || status.RestoreScope != SelectedDatesRestoreScope {
		t.Fatal("reset retained verification authority", status, err)
	}
}
