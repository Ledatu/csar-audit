package archive

import (
	"context"
	"errors"
	"io"
	"testing"
)

type cancelUpload struct {
	*fakeObjects
	cancel context.CancelFunc
}

func (o cancelUpload) Put(ctx context.Context, _ string, _ io.ReadSeeker, _ int64, _ string) (ObjectReceipt, error) {
	o.cancel()
	return ObjectReceipt{}, ctx.Err()
}

func TestCanceledArchiveReleasesOnlyItsOwnPlannedLease(t *testing.T) {
	j, pg := jobsFixture(t)
	insertHistorical(t, j, pg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	worker := Worker{Jobs: j, Objects: cancelUpload{fakeObjects: &fakeObjects{}, cancel: cancel}, Environment: "prod"}
	worked, err := worker.Tick(ctx)
	if !worked || !errors.Is(err, context.Canceled) {
		t.Fatal("expected upload cancellation", worked, err)
	}
	var released bool
	if err := j.Pool.QueryRow(context.Background(), `SELECT state='planned' AND lease_token IS NULL AND lease_until IS NULL AND next_attempt>clock_timestamp() FROM audit_archive_jobs`).Scan(&released); err != nil || !released {
		t.Fatal("cancellation left its own lease active", released, err)
	}
}

func TestRetryCannotReleaseSupersededOrCompletedLease(t *testing.T) {
	j, pg := jobsFixture(t)
	ctx := context.Background()
	insertHistorical(t, j, pg)
	old, err := j.Claim(ctx, "prod")
	if err != nil || old == nil {
		t.Fatal(err)
	}
	if _, err := j.Pool.Exec(ctx, `UPDATE audit_archive_jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1`, old.ID); err != nil {
		t.Fatal(err)
	}
	current, err := j.Claim(ctx, "prod")
	if err != nil || current == nil {
		t.Fatal(err)
	}
	if err := j.Retry(ctx, old); !errors.Is(err, ErrArchiveLeaseLost) {
		t.Fatal("stale cleanup released another owner", err)
	}
	records, err := j.Load(ctx, current)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := Export(ctx, &fakeObjects{}, current.Environment, current.ID, current.PlannedAt, records)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Complete(ctx, current, receipt); err != nil {
		t.Fatal(err)
	}
	if err := j.Retry(ctx, current); !errors.Is(err, ErrArchiveLeaseLost) {
		t.Fatal("cleanup changed committed export", err)
	}
	var verified bool
	if err := j.Pool.QueryRow(ctx, `SELECT state='catalogued' AND receipt IS NOT NULL FROM audit_archive_jobs WHERE id=$1`, current.ID).Scan(&verified); err != nil || !verified {
		t.Fatal(verified, err)
	}
}
