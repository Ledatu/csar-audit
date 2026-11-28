package archive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const inventoryPageSize = 500
const maxInventoryBytes = 4 << 20

type InventoryPart struct {
	Key     string `json:"key"`
	Version string `json:"version"`
	SHA256  string `json:"sha256"`
	Bytes   int    `json:"bytes"`
	Jobs    int    `json:"jobs"`
	Rows    int64  `json:"rows"`
}
type InventoryManifest struct {
	Version      int             `json:"version"`
	RunID        string          `json:"run_id"`
	Environment  string          `json:"environment"`
	Cutoff       time.Time       `json:"cutoff"`
	Jobs         int64           `json:"jobs"`
	Rows         int64           `json:"rows"`
	Parts        []InventoryPart `json:"parts"`
	RestoreScope string          `json:"restore_scope,omitempty"`
	RestoreDates []string        `json:"restore_dates,omitempty"`
	SampleJobs   int64           `json:"sample_jobs,omitempty"`
	SampleRows   int64           `json:"sample_rows,omitempty"`
}
type InventoryReceipt struct {
	Key           string            `json:"key"`
	ObjectVersion string            `json:"object_version"`
	Manifest      InventoryManifest `json:"manifest"`
	verified      bool
}

func verifiedJSON(ctx context.Context, objects Objects, key string, value any) (ObjectReceipt, []byte, error) {
	body, err := json.Marshal(value)
	if err != nil {
		return ObjectReceipt{}, nil, err
	}
	if len(body) > maxInventoryBytes {
		return ObjectReceipt{}, nil, errors.New("inventory object exceeds bound")
	}
	ref, err := objects.Put(ctx, key, bytes.NewReader(body), int64(len(body)), "application/json")
	if err != nil {
		return ref, nil, err
	}
	got, err := readInventory(ctx, objects, key, ref.VersionID, len(body))
	if err != nil {
		return ref, nil, err
	}
	if !bytes.Equal(body, got) {
		return ref, nil, errors.New("inventory pinned bytes differ")
	}
	return ref, body, nil
}
func readInventory(ctx context.Context, objects Objects, key, version string, size int) ([]byte, error) {
	if size < 0 || size > maxInventoryBytes || !pinnedVersion(version) {
		return nil, errors.New("inventory bounds or version invalid")
	}
	r, err := objects.Open(ctx, key, version, int64(size))
	if err != nil {
		return nil, err
	}
	b, readErr := io.ReadAll(io.LimitReader(r, int64(size)+1))
	closeErr := r.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if len(b) != size {
		return nil, errors.New("inventory object length differs")
	}
	return b, nil
}
func inventoryPrefix(environment, id string) (string, error) {
	parsed, err := uuid.Parse(id)
	if err != nil || parsed == uuid.Nil || parsed.String() != id {
		return "", errors.New("inventory run ID invalid")
	}
	if _, err := batchPrefix(environment, id, time.Now()); err != nil {
		return "", err
	}
	return "audit/retention/v1/" + environment + "/" + id + "/", nil
}

func inventoryManifestPrefix(manifest *InventoryManifest) (string, error) {
	prefix, err := inventoryPrefix(manifest.Environment, manifest.RunID)
	if err != nil {
		return "", err
	}
	if manifest.RestoreScope == SelectedDatesRestoreScope {
		dates, err := canonicalRestoreDates(manifest.RestoreDates)
		if err != nil || len(dates) == 0 {
			return "", errors.New("selected inventory dates required")
		}
		encoded, err := json.Marshal(dates)
		if err != nil {
			return "", err
		}
		prefix += "selected-dates/" + digest(encoded) + "/"
	}
	return prefix, nil
}

// ExportInventory publishes an independently discoverable, bounded manifest
// tree. Sealed membership makes replay deterministic after a lost receipt.
func (j *Jobs) ExportInventory(ctx context.Context, objects Objects, environment, runID string) (*InventoryReceipt, error) {
	run, err := j.RunStatus(ctx, runID)
	if err != nil {
		return nil, err
	}
	if run.State != "sealed" {
		return nil, errors.New("inventory requires sealed run")
	}
	root := InventoryManifest{Version: 1, RunID: runID, Environment: environment, Cutoff: run.Cutoff, Jobs: run.Jobs, Rows: run.Rows}
	if run.RestoreScope == SelectedDatesRestoreScope {
		root.RestoreScope, root.RestoreDates = run.RestoreScope, run.RestoreDates
		root.SampleJobs, root.SampleRows = run.SampleJobs, run.SampleRows
	}
	prefix, err := inventoryManifestPrefix(&root)
	if err != nil {
		return nil, err
	}
	cursor := "00000000-0000-0000-0000-000000000000"
	var jobs, total int64
	for {
		rows, err := j.Pool.Query(ctx, `SELECT j.id::text,j.receipt FROM audit_retention_run_jobs m JOIN audit_archive_jobs j ON j.id=m.job_id
 WHERE m.run_id=$1 AND j.id>$2::uuid AND j.state='catalogued' ORDER BY j.id LIMIT $3`, runID, cursor, inventoryPageSize)
		if err != nil {
			return nil, err
		}
		type entry struct {
			id   string
			body []byte
		}
		entries, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (entry, error) { var e entry; err := r.Scan(&e.id, &e.body); return e, err })
		if err != nil {
			return nil, err
		}
		if len(entries) == 0 {
			break
		}
		page := make([]ExportReceipt, 0, len(entries))
		var pageRows int64
		for _, e := range entries {
			var receipt ExportReceipt
			if err := json.Unmarshal(e.body, &receipt); err != nil {
				return nil, err
			}
			page = append(page, receipt)
			pageRows += int64(receipt.Manifest.Chunk.Rows)
			cursor = e.id
		}
		key := fmt.Sprintf("%sparts/%08d.json", prefix, len(root.Parts))
		ref, body, err := verifiedJSON(ctx, objects, key, page)
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(body)
		root.Parts = append(root.Parts, InventoryPart{Key: key, Version: ref.VersionID, SHA256: hex.EncodeToString(sum[:]), Bytes: len(body), Jobs: len(page), Rows: pageRows})
		jobs += int64(len(page))
		total += pageRows
	}
	if jobs != run.Jobs || total != run.Rows {
		return nil, errors.New("inventory does not cover full sealed cohort")
	}
	key := prefix + "manifest.json"
	ref, _, err := verifiedJSON(ctx, objects, key, root)
	if err != nil {
		return nil, err
	}
	return &InventoryReceipt{Key: key, ObjectVersion: ref.VersionID, Manifest: root}, nil
}

// VerifyInventory uses the recovery reader and verifies every inventory page;
// event objects are fully verified/imported separately before authorization.
func VerifyInventory(ctx context.Context, objects Objects, receipt *InventoryReceipt) error {
	if receipt == nil {
		return errors.New("inventory receipt required")
	}
	receipt.verified = false
	prefix, err := inventoryManifestPrefix(&receipt.Manifest)
	if err != nil {
		return err
	}
	if receipt.Manifest.Version != 1 || receipt.Key != prefix+"manifest.json" {
		return errors.New("inventory identity invalid")
	}
	if receipt.Manifest.RestoreScope == "" && (len(receipt.Manifest.RestoreDates) > 0 || receipt.Manifest.SampleJobs != 0 || receipt.Manifest.SampleRows != 0) {
		return errors.New("full inventory has unexpected selected-date metadata")
	}
	if receipt.Manifest.RestoreScope != "" {
		m := &receipt.Manifest
		dates, err := canonicalRestoreDates(m.RestoreDates)
		if err != nil || m.RestoreScope != SelectedDatesRestoreScope || len(dates) == 0 || !slices.Equal(dates, m.RestoreDates) || m.SampleJobs < 1 || m.SampleJobs > m.Jobs || m.SampleRows < 1 || m.SampleRows > m.Rows {
			return errors.New("inventory restore scope invalid")
		}
	}
	expected, err := json.Marshal(receipt.Manifest)
	if err != nil {
		return err
	}
	body, err := readInventory(ctx, objects, receipt.Key, receipt.ObjectVersion, len(expected))
	if err != nil {
		return err
	}
	if !bytes.Equal(body, expected) {
		return errors.New("inventory root differs")
	}
	var jobs, total int64
	previous := ""
	for i, p := range receipt.Manifest.Parts {
		if p.Key != fmt.Sprintf("%sparts/%08d.json", prefix, i) || p.Jobs < 1 || p.Jobs > inventoryPageSize {
			return errors.New("inventory page identity invalid")
		}
		raw, err := readInventory(ctx, objects, p.Key, p.Version, p.Bytes)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(raw)
		if hex.EncodeToString(sum[:]) != p.SHA256 {
			return errors.New("inventory page checksum differs")
		}
		var page []ExportReceipt
		if err := json.Unmarshal(raw, &page); err != nil {
			return err
		}
		var n int64
		if len(page) != p.Jobs {
			return errors.New("inventory page count differs")
		}
		for index := range page {
			v := &page[index]
			if v.Manifest.Environment != receipt.Manifest.Environment {
				return errors.New("inventory environment differs")
			}
			if v.Manifest.BatchID <= previous {
				return errors.New("duplicate inventory job")
			}
			previous = v.Manifest.BatchID
			n += int64(v.Manifest.Chunk.Rows)
		}
		if n != p.Rows {
			return errors.New("inventory page row count differs")
		}
		jobs += int64(len(page))
		total += n
	}
	if jobs != receipt.Manifest.Jobs || total != receipt.Manifest.Rows {
		return errors.New("inventory totals differ")
	}
	receipt.verified = true
	return nil
}
