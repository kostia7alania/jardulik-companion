package companion

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"path/filepath"
	"testing"
	"time"
)

func TestContactStepIdleDoesNotNeedSQLiteWriter(t *testing.T) {
	f := newContactWorkerFixture(t)
	s := f.service
	ctx := context.Background()
	if did, err := s.ContactStep(ctx, f.now); !did || err != nil {
		t.Fatalf("prepare daily schedule: did=%v err=%v", did, err)
	}
	other, err := sql.Open("sqlite", filepath.Join(s.Config.DataDir, "jardulik.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	tx, err := other.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "INSERT INTO meta(key,value) VALUES('contact_lock_fixture','held')"); err != nil {
		t.Fatal(err)
	}

	probe, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if did, err := s.contactStep(probe, f.now); did || err != nil || f.count() != 2 {
		t.Fatalf("idle contact poll needed the writer or repeated source calls: did=%v err=%v calls=%d", did, err, f.count())
	}
}

func TestOperationsDeliveryTimeoutDoesNotEnqueueAnotherAlert(t *testing.T) {
	f := newOperationsFixture(t)
	f.ready(t)
	f.addEvent(t)
	if did, err := f.step(t); !did || err != nil {
		t.Fatalf("initial alert delivery: did=%v err=%v", did, err)
	}
	if _, err := f.s.Store.DB.Exec("UPDATE operations_events SET state='pending',occurrence_count=2"); err != nil {
		t.Fatal(err)
	}
	var stderr, spool bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(&operationsLogHandler{
		base: slog.NewJSONHandler(&stderr, nil),
		sink: &operationsLogSink{writer: &spool, role: RuntimePoster, boot: "delivery"},
	}))
	defer slog.SetDefault(prev)
	f.respond = func(*http.Request, string, map[string]json.RawMessage) (*http.Response, error) {
		return nil, context.DeadlineExceeded
	}
	if did, err := f.step(t); !did || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout should reach delivery bookkeeping: did=%v err=%v", did, err)
	}
	if !bytes.Contains(stderr.Bytes(), []byte("network_timeout")) || spool.Len() != 0 {
		t.Fatalf("expected only a local diagnostic: stderr=%s spool=%s", &stderr, &spool)
	}
	var state string
	var next int64
	if err := f.s.Store.DB.QueryRow("SELECT state,next_attempt FROM operations_events").Scan(&state, &next); err != nil || state != "pending" || next <= f.now.UnixMilli() {
		t.Fatalf("retry was not recorded: state=%s next=%d err=%v", state, next, err)
	}
	f.respond = nil
	f.now = time.UnixMilli(next)
	if did, err := f.step(t); !did || err != nil {
		t.Fatalf("edit should recover after timeout: did=%v err=%v", did, err)
	}
	var posted int
	if err := f.s.Store.DB.QueryRow("SELECT state,posted_count FROM operations_events").Scan(&state, &posted); err != nil || state != "sent" || posted != 2 {
		t.Fatalf("alert was not updated: state=%s posted=%d err=%v", state, posted, err)
	}
}

func TestTelegramPollingBackoffAndRetryAfter(t *testing.T) {
	var backoff, delay time.Duration
	for _, want := range []time.Duration{5, 10, 20, 40, 60, 60} {
		backoff, delay = nextTelegramPollDelay(backoff, 0)
		if want *= time.Second; backoff != want || delay != want {
			t.Fatalf("backoff=%s, delay=%s, want %s", backoff, delay, want)
		}
	}
	if backoff, delay = nextTelegramPollDelay(0, 90); backoff != 5*time.Second || delay != 90*time.Second {
		t.Fatalf("Telegram retry_after was ignored: backoff=%s, delay=%s", backoff, delay)
	}
}
