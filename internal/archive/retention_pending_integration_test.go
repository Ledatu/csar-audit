package archive

import (
	"context"
	"testing"
	"time"
)

func TestRetentionPendingCoverageIncludesReadyAndPlannedWork(t *testing.T) {
	ctx := context.Background()
	j, pg := retentionFixture(t)
	old := oldRecords(t, 1)
	importRecords(t, pg, old)
	importRecords(t, pg, sample(t))
	id, err := j.BeginRun(ctx, 30*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	j.RunID = id
	for {
		progress, err := j.Backfill(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !progress {
			break
		}
	}
	assertIncomplete := func() {
		t.Helper()
		var pendingComplete bool
		if err := j.Pool.QueryRow(ctx, `SELECT `+retentionPendingComplete+` FROM audit_retention_runs r WHERE id=$1`, id).Scan(&pendingComplete); err != nil || pendingComplete {
			t.Fatalf("pending coverage ignored eligible work: %v, %v", pendingComplete, err)
		}
		status, err := j.RunStatus(ctx, id)
		if err != nil || status.ExportComplete {
			t.Fatalf("eligible pending work was ignored: %#v, %v", status, err)
		}
		if err := j.SealRun(ctx, id); err == nil {
			t.Fatal("sealed with eligible pending work")
		}
	}
	assertIncomplete() // Ready index must cover unassigned work.
	job, err := j.Claim(ctx, "prod")
	if err != nil || job == nil {
		t.Fatal("claim", err)
	}
	assertIncomplete() // The job index must also cover assigned work.
	records, err := j.Load(ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := Export(ctx, &fakeObjects{}, job.Environment, job.ID, job.PlannedAt, records)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Complete(ctx, job, receipt); err != nil {
		t.Fatal(err)
	}
	status, err := j.RunStatus(ctx, id)
	if err != nil || !status.ExportComplete || status.Rows != 1 {
		t.Fatalf("recent pending work blocked completion: %#v, %v", status, err)
	}
	if err := j.SealRun(ctx, id); err != nil {
		t.Fatal(err)
	}
}
