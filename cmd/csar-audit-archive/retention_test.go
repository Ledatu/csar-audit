package main

import (
	"context"
	"io"
	"strings"
	"testing"
)

func TestRetentionRefusesMutationWithoutExecute(t *testing.T) {
	for _, phase := range []string{"begin", "export", "seal", "restore", "retire", "finish", "plan-restore"} {
		err := run(context.Background(), []string{"retention", phase, "--config", "missing"}, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "--execute") {
			t.Fatal("mutation was not refused before access", phase, err)
		}
	}
}
func TestRetentionRejectsUnsafeArguments(t *testing.T) {
	for _, args := range [][]string{
		{"retention", "not-a-phase"},
		{"retention", "export", "--config", "missing", "--workers", "0", "--execute"},
		{"retention", "export", "--config", "missing", "--workers", "5", "--execute"},
		{"retention", "retire", "--config", "missing", "--workers", "4", "--execute"},
		{"retention", "export", "--config", "missing", "--run", "not-a-uuid", "--execute"},
		{"retention", "export", "--config", "missing", "--run", "00000000-0000-0000-0000-000000000000", "--execute"},
		{"retention", "begin", "--config", "missing", "--max-steps", "0", "--execute"},
		{"retention", "begin", "--config", "missing", "--interval", "0s", "--execute"},
		{"retention", "plan-restore", "--config", "missing", "--run", "00000000-0000-4000-8000-000000000001", "--restore-dates", "2026-02-30", "--execute"},
		{"retention", "plan-restore", "--config", "missing", "--run", "00000000-0000-4000-8000-000000000001", "--restore-dates", "2026-01-01,2026-01-01", "--execute"},
	} {
		if err := run(context.Background(), args, io.Discard); err == nil {
			t.Fatal("unsafe arguments accepted")
		}
	}
}
