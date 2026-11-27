package companion

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

func TestWorkerFailureKeepsStageAndSQLiteCodeInBothLogs(t *testing.T) {
	s := operationsTestService(t)
	_, err := s.Store.DB.Exec("SELECT secret_fixture_column FROM private_fixture_table")
	if err == nil {
		t.Fatal("expected SQLite failure")
	}
	var stderr, spool bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(&operationsLogHandler{
		base: slog.NewJSONHandler(&stderr, nil),
		sink: &operationsLogSink{writer: &spool, role: RuntimeBotParser, boot: "failure"},
	}))
	defer slog.SetDefault(old)
	logWorkerFailure(context.Background(), slog.LevelWarn, "contact worker retry scheduled", "contacts", "contact_step",
		&workerStageError{stage: "select_due_mutual_scan", cause: errors.Join(ErrContactPersistence, err)})
	for _, log := range []string{stderr.String(), spool.String()} {
		for _, field := range []string{"\"stage\":\"select_due_mutual_scan\"", "\"kind\":\"sqlite_1\"", "\"sqlite_code\":1", "\"sqlite_detail\":", "\"pid\":"} {
			if !strings.Contains(log, field) {
				t.Fatalf("missing %s in diagnostic %s", field, log)
			}
		}
		if strings.Contains(log, "private_fixture_table") || strings.Contains(log, "secret_fixture_column") {
			t.Fatal("database error text leaked")
		}
	}
}
