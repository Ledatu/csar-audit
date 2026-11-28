package archive

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestRetentionMetricsExposePartialBootstrapAndObservationFailure(t *testing.T) {
	j, _ := retentionFixture(t)
	ctx := context.Background()
	if _, err := j.Pool.Exec(ctx, `UPDATE audit_archive_queue_state SET complete=false`); err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewRegistry()
	if err := j.RegisterRetentionMetrics(reg); err != nil {
		t.Fatal(err)
	}
	gather := func() map[string]float64 {
		t.Helper()
		families, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		values := map[string]float64{}
		for _, family := range families {
			values[family.GetName()] = family.Metric[0].GetGauge().GetValue()
		}
		return values
	}
	values := gather()
	if values["audit_retention_scrape_success"] != 1 || values["audit_retention_bootstrap_complete"] != 0 || values["audit_retention_pending_events"] != 0 {
		t.Fatalf("partial reconciliation hidden: %v", values)
	}
	// A corrupt/missing counter bucket is unavailable, never a reported zero.
	if _, err := j.Pool.Exec(ctx, `DELETE FROM audit_archive_pending_counts WHERE bucket=0`); err != nil {
		t.Fatal(err)
	}
	values = gather()
	if values["audit_retention_scrape_success"] != 0 {
		t.Fatalf("observation failure hidden: %v", values)
	}
	if _, found := values["audit_retention_pending_events"]; found {
		t.Fatal("unknown pending count reported as zero")
	}
}
