package archive

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ledatu/csar-core/audit"
	"golang.org/x/sync/errgroup"
)

func TestBoundedConcurrentExportPreservesClaimsAndIngestion(t *testing.T) {
	ctx := context.Background()
	j, pg := retentionFixture(t)
	importRecords(t, pg, oldRecords(t, 2400))
	id, err := j.BeginRun(ctx, 30*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	j.RunID, j.MaxActiveExports = id, 4
	var mu sync.Mutex
	var claims []*Job
	var group errgroup.Group
	for range 8 {
		group.Go(func() error {
			job, err := j.Claim(ctx, "prod")
			if job != nil {
				mu.Lock()
				claims = append(claims, job)
				mu.Unlock()
			}
			return err
		})
	}
	if err := group.Wait(); err != nil {
		t.Fatal(err)
	}
	if len(claims) != 4 {
		t.Fatal("active lease cap not enforced", len(claims))
	}
	seen := map[string]bool{}
	for _, job := range claims {
		if seen[job.ID] {
			t.Fatal("live lease reclaimed")
		}
		seen[job.ID] = true
	}
	objects := scaleObjects{dir: t.TempDir()}
	for _, job := range claims {
		group.Go(func() error {
			records, err := j.Load(ctx, job)
			if err != nil {
				return err
			}
			receipt, err := Export(ctx, objects, job.Environment, job.ID, job.PlannedAt, records)
			if err != nil {
				return err
			}
			return j.Complete(ctx, job, receipt)
		})
	}
	if err := group.Wait(); err != nil {
		t.Fatal(err)
	}
	recent := make([]audit.Event, 20)
	for i := range recent {
		recent[i] = sample(t)[0].Event
	}
	group.Go(func() error { return pg.BatchInsert(ctx, recent) })
	for range 4 {
		group.Go(func() error {
			worker := Worker{Jobs: j, Objects: objects, Environment: "prod"}
			for range 30 {
				worked, err := worker.Tick(ctx)
				if err != nil {
					return err
				}
				if !worked {
					return nil
				}
			}
			return fmt.Errorf("unbounded fixture export")
		})
	}
	if err := group.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := j.SealRun(ctx, id); err != nil {
		t.Fatal(err)
	}
	status, err := j.RunStatus(ctx, id)
	if err != nil || status.Rows != 2400 || status.Jobs != 12 {
		t.Fatalf("wrong coverage: %#v %v", status, err)
	}
	var hot, members, distinct int
	if err := j.Pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM audit_events),count(*),count(DISTINCT event_id) FROM audit_archive_members`).Scan(&hot, &members, &distinct); err != nil {
		t.Fatal(err)
	}
	if hot != 2420 || members != 2400 || distinct != 2400 {
		t.Fatal("concurrent ingestion or exact coverage changed", hot, members, distinct)
	}
}
