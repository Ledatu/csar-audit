package archive

import (
	"context"
	"encoding/json"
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

func TestRetentionPendingCoverageDoesNotScanRecentHistory(t *testing.T) {
	ctx := context.Background()
	j, _ := retentionFixture(t)
	id, err := j.BeginRun(ctx, 30*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	// Use bounded INSERTs because the replay trigger takes per-event fences.
	for range 10 {
		if _, err := j.Pool.Exec(ctx, `INSERT INTO audit_events(id,actor,action,target_type,target_id,scope_type,service,created_at,received_at)
 SELECT gen_random_uuid(),'synthetic','test.pending-plan','synthetic','recent','platform','synthetic-retention-plan',statement_timestamp(),statement_timestamp()
 FROM generate_series(1,1000)`); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := j.Pool.Exec(ctx, `ANALYZE audit_archive_pending`); err != nil {
		t.Fatal(err)
	}
	var raw []byte
	// Keep the cohort-row correlation: a literal cutoff gives a different plan.
	if err := j.Pool.QueryRow(ctx, `EXPLAIN(FORMAT JSON) SELECT `+retentionPendingComplete+` FROM audit_retention_runs r WHERE id=$1`, id).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var plan any
	if err := json.Unmarshal(raw, &plan); err != nil {
		t.Fatal(err)
	}
	var visit func(any)
	visit = func(value any) {
		switch node := value.(type) {
		case map[string]any:
			if node["Relation Name"] == "audit_archive_pending" && node["Node Type"] == "Seq Scan" {
				t.Fatal("correlated completion check scans recent pending history")
			}
			for _, child := range node {
				visit(child)
			}
		case []any:
			for _, child := range node {
				visit(child)
			}
		}
	}
	visit(plan)
}
