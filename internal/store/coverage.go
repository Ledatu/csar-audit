package store

import (
	"context"
	"time"
)

// StorageCoverage prevents a successful PG-only query being mistaken for a
// complete search of event history that has already moved to verified archives.
type StorageCoverage struct {
	HotWindowHours      float64   `json:"hot_window_hours"`
	MayBeArchivedBefore time.Time `json:"may_be_archived_before"`
	Retrieval           string    `json:"retrieval"`
}

func (s *Postgres) StorageCoverage(ctx context.Context) (*StorageCoverage, error) {
	var installed bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass('audit_retention_runs') IS NOT NULL`).Scan(&installed); err != nil {
		return nil, err
	}
	if !installed {
		return nil, nil
	}
	var cutoff *time.Time
	var seconds float64
	err := s.pool.QueryRow(ctx, `SELECT (SELECT cutoff FROM audit_retention_runs WHERE retired_rows>0 ORDER BY cutoff DESC LIMIT 1), minimum_age_seconds FROM audit_archive_policy WHERE singleton`).Scan(&cutoff, &seconds)
	if err != nil {
		return nil, err
	}
	if cutoff == nil {
		return nil, nil
	}
	return &StorageCoverage{HotWindowHours: seconds / 3600, MayBeArchivedBefore: *cutoff, Retrieval: "operator_restore"}, nil
}
