package archive

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type retentionCollector struct {
	jobs                                             *Jobs
	installed, success, rows, restored, retired, age *prometheus.Desc
	bootstrap, pending                               *prometheus.Desc
}

// RegisterRetentionMetrics is independent of S3 credentials or the background
// exporter. Operator-managed retention must remain visible to normal monitoring.
func (j *Jobs) RegisterRetentionMetrics(reg prometheus.Registerer) error {
	return reg.Register(&retentionCollector{jobs: j,
		installed: prometheus.NewDesc("audit_retention_installed", "Whether durable retention state is installed", nil, nil),
		success:   prometheus.NewDesc("audit_retention_scrape_success", "Whether bounded retention observation succeeded", nil, nil),
		rows:      prometheus.NewDesc("audit_retention_cohort_events", "Events in the latest finite retention cohort", nil, nil),
		restored:  prometheus.NewDesc("audit_retention_restored_jobs", "Jobs with actual isolated PG restore proof in the latest cohort", nil, nil),
		retired:   prometheus.NewDesc("audit_retention_retired_events", "Events removed under verified restore proof in the latest cohort", nil, nil),
		age:       prometheus.NewDesc("audit_retention_overdue_seconds", "Time past the configured archive age of the oldest pending event", nil, nil),
		bootstrap: prometheus.NewDesc("audit_retention_bootstrap_complete", "Whether all pre-trigger history has been reconciled; pending counts are partial until complete", nil, nil),
		pending:   prometheus.NewDesc("audit_retention_pending_events", "Discovered events awaiting archival; includes events still within the hot window", nil, nil)})
}
func (c *retentionCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.installed, c.success, c.rows, c.restored, c.retired, c.age, c.bootstrap, c.pending} {
		ch <- d
	}
}
func (c *retentionCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fail := func() { ch <- prometheus.MustNewConstMetric(c.success, prometheus.GaugeValue, 0) }
	var installed bool
	if err := c.jobs.Pool.QueryRow(ctx, `SELECT to_regclass('audit_retention_runs') IS NOT NULL`).Scan(&installed); err != nil {
		fail()
		return
	}
	if !installed {
		ch <- prometheus.MustNewConstMetric(c.installed, prometheus.GaugeValue, 0)
		ch <- prometheus.MustNewConstMetric(c.success, prometheus.GaugeValue, 1)
		return
	}
	var id *string
	var overdue, bootstrap, pending float64
	if err := c.jobs.Pool.QueryRow(ctx, `SELECT (SELECT id::text FROM audit_retention_runs ORDER BY created_at DESC LIMIT 1),
 coalesce(greatest(extract(epoch FROM statement_timestamp()-(SELECT eligible_at FROM audit_archive_pending WHERE job_id IS NULL ORDER BY eligible_at,event_id LIMIT 1)),0),0)::float8,
 (SELECT complete::int FROM audit_archive_queue_state WHERE singleton),
 (SELECT CASE WHEN count(*)=32 THEN sum(events) END FROM audit_archive_pending_counts)`).Scan(&id, &overdue, &bootstrap, &pending); err != nil {
		fail()
		return
	}
	var rows, restored, retired int64
	if id != nil {
		run, err := c.jobs.RunStatus(ctx, *id)
		if err != nil {
			fail()
			return
		}
		rows, restored, retired = run.Rows, run.RestoredJobs, run.RetiredRows
	}
	for _, v := range []struct {
		d *prometheus.Desc
		n float64
	}{{c.installed, 1}, {c.success, 1}, {c.rows, float64(rows)}, {c.restored, float64(restored)}, {c.retired, float64(retired)}, {c.age, overdue}, {c.bootstrap, bootstrap}, {c.pending, pending}} {
		ch <- prometheus.MustNewConstMetric(v.d, prometheus.GaugeValue, v.n)
	}
}
