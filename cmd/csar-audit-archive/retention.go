package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"os"
	"reflect"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ledatu/csar-audit/internal/archive"
	"github.com/ledatu/csar-audit/internal/config"
	"github.com/ledatu/csar-audit/internal/store"
	"github.com/ledatu/csar-core/audit"
	"github.com/ledatu/csar-core/s3store"
	"golang.org/x/sync/errgroup"
)

type retentionOperator struct {
	jobs           *archive.Jobs
	source         *pgxpool.Pool
	writer, reader archive.S3Objects
	cfg            *config.ArchiveConfig
	logger         *slog.Logger
}

func runRetention(ctx context.Context, args []string, output io.Writer) error {
	if len(args) == 0 {
		return errors.New("retention phase required")
	}
	phase := args[0]
	switch phase {
	case "begin", "export", "seal", "restore", "retire", "finish", "status", "preview", "reset-restore", "plan-restore":
	default:
		return errors.New("unknown retention phase")
	}
	flags := flag.NewFlagSet("retention", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	configPath := flags.String("config", "", "archive-only writer config")
	readerPath := flags.String("reader-config", "", "independent recovery-reader config")
	sourceDatabase := flags.String("source-database", "csar_audit", "explicit source database identity")
	runID := flags.String("run", "", "existing retention run UUID")
	execute := flags.Bool("execute", false, "permit this explicit phase to mutate its scoped state")
	maxSteps := flags.Int("max-steps", 1, "bounded work before returning a resumable report")
	interval := flags.Duration("interval", time.Second, "minimum delay between batches")
	workers := flags.Int("workers", 1, "bounded export or selected-date verification workers")
	restoreDateValue := flags.String("restore-dates", "auto", "selected UTC dates or auto; only for plan-restore")
	if err := flags.Parse(args[1:]); err != nil || flags.NArg() != 0 || *configPath == "" || *sourceDatabase == "" || *maxSteps < 1 || *maxSteps > 1000 || *interval < 100*time.Millisecond || *workers < 1 || *workers > 4 {
		return errors.New("invalid explicit retention arguments")
	}
	if *workers != 1 && phase != "export" && phase != "restore" {
		return errors.New("workers apply only to export and selected restore verification")
	}
	if phase != "status" && phase != "preview" && !*execute {
		return errors.New("retention mutation requires explicit --execute")
	}
	if phase != "begin" {
		id, err := uuid.Parse(*runID)
		if err != nil || id == uuid.Nil || id.String() != *runID {
			return errors.New("canonical retention run UUID required")
		}
	}
	var restoreDates []string
	if phase == "plan-restore" {
		var parseErr error
		restoreDates, parseErr = archive.ParseRestoreDates(*restoreDateValue)
		if parseErr != nil {
			return parseErr
		}
	} else if *restoreDateValue != "auto" {
		return errors.New("restore dates require plan-restore")
	}
	cfg, err := loadArchiveConfig(*configPath)
	if err != nil {
		return errors.New("archive-only writer config invalid")
	}
	cfg.DefaultRetention()
	if err := cfg.ValidateRetention(); err != nil {
		return err
	}
	if phase == "retire" && !cfg.Retirement.Enabled {
		return errors.New("retirement remains disabled in configuration")
	}
	// Reject unsafe restoration before accessing production or cloud state.
	var targetConfig *pgxpool.Config
	if phase == "restore" {
		targetConfig, err = restoreConfig(os.Getenv("AUDIT_RESTORE_DATABASE_URL"))
		if err != nil {
			return err
		}
	}
	sourceDSN := os.Getenv("AUDIT_RETENTION_DATABASE_URL")
	if sourceDSN == "" {
		return errors.New("explicit retention source DSN required")
	}
	sourceConfig, err := pgxpool.ParseConfig(sourceDSN)
	if err != nil || sourceConfig.ConnConfig.Database != *sourceDatabase {
		return errors.New("explicit retention source DSN/database mismatch")
	}
	sourceConfig.MaxConns = 2
	sourceConfig.MinConns = 0
	sourceConfig.ConnConfig.RuntimeParams["statement_timeout"] = "15000"
	sourceConfig.ConnConfig.RuntimeParams["lock_timeout"] = "2000"
	source, err := pgxpool.NewWithConfig(ctx, sourceConfig)
	if err != nil {
		return errors.New("retention source connection failed")
	}
	defer source.Close()
	var actualDatabase string
	if err := source.QueryRow(ctx, `SELECT current_database()`).Scan(&actualDatabase); err != nil || actualDatabase != *sourceDatabase {
		return errors.New("retention source SQL identity mismatch")
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	op := &retentionOperator{jobs: &archive.Jobs{Pool: source, MinimumAge: cfg.MinimumAge.Std(), BatchSize: cfg.Retirement.BatchSize, RunID: *runID}, source: source, cfg: cfg, logger: logger}
	switch phase {
	case "begin":
		if err := store.NewPostgres(source, logger).Migrate(ctx); err != nil {
			return errors.New("retention receiver migration failed")
		}
		if err := op.jobs.Migrate(ctx); err != nil {
			return errors.New("retention archive migration failed")
		}
		*runID, err = op.jobs.BeginRun(ctx, cfg.MinimumAge.Std())
		if err != nil {
			return errors.New("retention run creation failed")
		}
	case "plan-restore":
		if err := op.jobs.Migrate(ctx); err != nil {
			return errors.New("retention metadata migration failed")
		}
		err = op.jobs.PlanSelectedRestore(ctx, *runID, restoreDates)
	case "reset-restore":
		err = op.jobs.ResetRestore(ctx, *runID)
	case "seal":
		err = op.jobs.SealRun(ctx, *runID)
	case "finish":
		err = op.jobs.FinishRun(ctx, *runID)
	case "status", "preview":
	default:
		writer, clientErr := archiveClient(cfg, logger)
		if clientErr != nil {
			return errors.New("archive writer unavailable")
		}
		defer func() { _ = writer.Close() }()
		op.writer = archive.S3Objects{Client: writer}
		if phase == "restore" || phase == "retire" {
			readerCfg, loadErr := loadArchiveConfig(*readerPath)
			if loadErr != nil {
				return errors.New("recovery-reader configuration unavailable")
			}
			if !sameArchiveLocation(cfg, readerCfg) || reflect.DeepEqual(cfg.Auth, readerCfg.Auth) {
				return errors.New("independent reader must use the same archive and a distinct identity")
			}
			reader, clientErr := archiveClient(readerCfg, logger)
			if clientErr != nil {
				return errors.New("recovery reader unavailable")
			}
			defer func() { _ = reader.Close() }()
			op.reader = archive.S3Objects{Client: reader}
		}
		switch phase {
		case "export":
			err = op.export(ctx, *maxSteps, *interval, *workers)
		case "restore":
			err = op.restore(ctx, *runID, targetConfig, *maxSteps, *interval, *workers)
		case "retire":
			err = op.retire(ctx, *runID, *maxSteps, *interval)
		}
	}
	if err != nil {
		return errors.New("retention " + phase + " incomplete; history and progress retained; inspect metadata before resuming")
	}
	report, err := op.jobs.RunStatus(ctx, *runID)
	if err != nil {
		return errors.New("retention status unavailable; commit outcome may require reconciliation")
	}
	return json.NewEncoder(output).Encode(struct {
		Phase string                `json:"phase"`
		Run   *archive.RetentionRun `json:"run"`
	}{phase, report})
}

func sameArchiveLocation(a, b *config.ArchiveConfig) bool {
	return a.Bucket == b.Bucket && a.Endpoint == b.Endpoint && a.Region == b.Region && a.Prefix == b.Prefix && a.Environment == b.Environment
}
func archiveClient(cfg *config.ArchiveConfig, logger *slog.Logger) (*s3store.Client, error) {
	return s3store.NewClient(&s3store.Config{Bucket: cfg.Bucket, Endpoint: cfg.Endpoint, Region: cfg.Region, Prefix: cfg.Prefix, Auth: cfg.Auth}, logger)
}
func retentionWait(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
func (op *retentionOperator) export(ctx context.Context, steps int, interval time.Duration, workers int) error {
	op.jobs.MaxActiveExports = workers
	worker := archive.Worker{Jobs: op.jobs, Objects: op.writer, Environment: op.cfg.Environment}
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(workers)
	var done atomic.Bool
	for range steps {
		if ctx.Err() != nil || done.Load() {
			break
		}
		group.Go(func() error {
			if ctx.Err() != nil || done.Load() {
				return ctx.Err()
			}
			worked, err := worker.Tick(ctx)
			if err != nil {
				return err
			}
			if !worked {
				done.Store(true)
				return nil
			}
			return retentionWait(ctx, interval)
		})
	}
	return group.Wait()
}
func (op *retentionOperator) restore(ctx context.Context, id string, cfg *pgxpool.Config, steps int, interval time.Duration, workers int) error {
	// All S3 records are read with recovery credentials, not the writer's rights.
	target, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer target.Close()
	pg := store.NewPostgres(target, op.logger)
	if err := pg.Migrate(ctx); err != nil {
		return err
	}
	if err := op.jobs.BindRestoreTarget(ctx, id, target); err != nil {
		return err
	}
	status, err := op.jobs.RunStatus(ctx, id)
	if err != nil {
		return err
	}
	selected := status.RestoreScope == archive.SelectedDatesRestoreScope
	if selected && workers > 1 {
		jobs, err := op.jobs.PendingVerificationJobs(ctx, id, steps)
		if err != nil {
			return err
		}
		if len(jobs) == 0 {
			return op.authorize(ctx, id, target)
		}
		group, ctx := errgroup.WithContext(ctx)
		group.SetLimit(workers)
		for i := range jobs {
			job := &jobs[i]
			if ctx.Err() != nil {
				break
			}
			group.Go(func() error {
				if !job.Sample {
					if err := op.jobs.VerifyStoredBatch(ctx, id, job.ID, op.reader, &job.Receipt); err != nil {
						return err
					}
				} else {
					if err := op.restoreJob(ctx, id, job.ID, &job.Receipt, pg, target, true); err != nil {
						return err
					}
				}
				return retentionWait(ctx, interval)
			})
		}
		return group.Wait()
	}
	for range steps {
		var jobID string
		var receipt *archive.ExportReceipt
		var sample bool
		var err error
		if selected {
			jobID, receipt, sample, err = op.jobs.NextVerificationJob(ctx, id)
		} else {
			jobID, receipt, err = op.jobs.NextRunJob(ctx, id, true)
		}
		if errors.Is(err, pgx.ErrNoRows) {
			return op.authorize(ctx, id, target)
		}
		if err != nil {
			return err
		}
		if selected && !sample {
			if err := op.jobs.VerifyStoredBatch(ctx, id, jobID, op.reader, receipt); err != nil {
				return err
			}
			if err := retentionWait(ctx, interval); err != nil {
				return err
			}
			continue
		}
		if err := op.restoreJob(ctx, id, jobID, receipt, pg, target, selected); err != nil {
			return err
		}
		if err := retentionWait(ctx, interval); err != nil {
			return err
		}
	}
	return nil
}
func (op *retentionOperator) restoreJob(ctx context.Context, id, jobID string, receipt *archive.ExportReceipt, pg *store.Postgres, target *pgxpool.Pool, selected bool) error {
	manifest, records, err := archive.Restore(ctx, op.reader, receipt.ManifestKey, receipt.ManifestVersionID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(*manifest, receipt.Manifest) {
		return errors.New("restore manifest differs from catalog")
	}
	events := make([]audit.Event, len(records))
	receipts := make([]*time.Time, len(records))
	for i := range records {
		events[i] = records[i].Event
		receipts[i] = records[i].ReceivedAt
	}
	if err := pg.RestoreBatch(ctx, events, receipts); err != nil {
		return err
	}
	// Repeat an import to exercise the real exact-replay path for every batch.
	if err := pg.RestoreBatch(ctx, events, receipts); err != nil {
		return err
	}
	if err := op.jobs.RecordRestore(ctx, id, jobID, target, receipt); err != nil {
		return err
	}
	if selected {
		if err := op.jobs.MarkRestoredVerified(ctx, id, jobID); err != nil {
			return err
		}
	}

	return nil
}
func (op *retentionOperator) authorize(ctx context.Context, id string, target *pgxpool.Pool) error {
	status, err := op.jobs.RunStatus(ctx, id)
	if err != nil {
		return err
	}
	var proof *archive.RestoreProof
	if status.RestoreScope == archive.SelectedDatesRestoreScope {
		proof, err = op.jobs.VerifySelectedDatesRestore(ctx, id, target)
	} else {
		proof, err = op.jobs.VerifyFullRestore(ctx, id, target)
	}
	if err != nil {
		return err
	}
	inventory, err := op.jobs.ExportInventory(ctx, op.writer, op.cfg.Environment, id)
	if err != nil {
		return err
	}
	if err := archive.VerifyInventory(ctx, op.reader, inventory); err != nil {
		return err
	}
	return op.jobs.AuthorizeRun(ctx, id, inventory, proof)
}
func (op *retentionOperator) retire(ctx context.Context, id string, steps int, interval time.Duration) error {
	status, err := op.jobs.RunStatus(ctx, id)
	if err != nil {
		return err
	}
	selected := status.RestoreScope == archive.SelectedDatesRestoreScope
	var raw []byte
	if err := op.source.QueryRow(ctx, `SELECT inventory FROM audit_retention_runs WHERE id=$1 AND state IN ('restored','retiring')`, id).Scan(&raw); err != nil {
		return err
	}
	var inventory archive.InventoryReceipt
	if err := json.Unmarshal(raw, &inventory); err != nil {
		return err
	}
	if err := archive.VerifyInventory(ctx, op.reader, &inventory); err != nil {
		return err
	}
	if err := op.jobs.PrepareRetirement(ctx, id); err != nil {
		return err
	}
	for range steps {
		jobID, receipt, err := op.jobs.NextRunJob(ctx, id, false)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if receipt.Manifest.Chunk.Rows > op.cfg.Retirement.BatchSize {
			return errors.New("existing chunk exceeds configured retirement batch cap")
		}
		if selected {
			if err := archive.CheckReceiptObjects(ctx, op.reader, receipt); err != nil {
				return err
			}
		} else {
			manifest, _, err := archive.Restore(ctx, op.reader, receipt.ManifestKey, receipt.ManifestVersionID)
			if err != nil {
				return err
			}
			if !reflect.DeepEqual(*manifest, receipt.Manifest) {
				return errors.New("retirement archive differs from restored manifest")
			}
		}
		if _, err := op.jobs.RetireJob(ctx, id, jobID, op.cfg.Retirement.HotWindow.Std()); err != nil {
			return err
		}
		if err := retentionWait(ctx, interval); err != nil {
			return err
		}
	}
	return nil
}
