package companion

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"

	"modernc.org/sqlite"
)

var (
	errBusinessSessionDecrypt = errors.New("business contact session decryption failed")
	errBusinessSessionBinding = errors.New("invalid business contact session binding")
)

type workerStageError struct {
	stage string
	cause error
}

func (e *workerStageError) Error() string { return e.stage + ": " + e.cause.Error() }
func (e *workerStageError) Unwrap() error { return e.cause }

func LogRuntimeFailure(role RuntimeRole, stage string, err error) {
	logWorkerFailure(context.Background(), slog.LevelError, "runtime failed", string(role), stage, err)
}

func logWorkerFailure(ctx context.Context, level slog.Level, message, component, stage string, err error) {
	var at *workerStageError
	if errors.As(err, &at) {
		stage = at.stage
	}
	kind := safeError(err)
	var dbErr interface{ Code() int }
	var upstream *UpstreamError
	var telegram *TelegramError
	attrs := []any{"component", component, "stage", stage, "pid", os.Getpid()}
	switch {
	case errors.As(err, &dbErr):
		code := dbErr.Code()
		kind = fmt.Sprintf("sqlite_%d", code)
		attrs = append(attrs, "sqlite_code", code)
		if detail := sqlite.ErrorCodeString[code]; detail != "" {
			attrs = append(attrs, "sqlite_detail", detail)
		}
	case errors.As(err, &upstream):
		attrs = append(attrs, "source", "Jardulik", "method", upstream.Method, "requested_stage", upstream.Endpoint, "http_status", upstream.Status)
	case errors.As(err, &telegram):
		attrs = append(attrs, "source", "Telegram", "http_status", telegram.Code, "retry_after", telegram.RetryAfter)
	case errors.Is(err, errBusinessSessionDecrypt):
		kind = "session_decryption_failed"
	case errors.Is(err, errBusinessSessionBinding):
		kind = "invalid_session_binding"
	case errors.Is(err, sql.ErrConnDone):
		kind = "sqlite_connection_closed"
	case errors.Is(err, sql.ErrTxDone):
		kind = "sqlite_transaction_closed"
	case errors.Is(err, context.DeadlineExceeded):
		kind = "context_deadline"
	case errors.Is(err, context.Canceled):
		kind = "context_cancelled"
	case errors.Is(err, os.ErrPermission):
		kind = "permission_denied"
	case errors.Is(err, syscall.ENOSPC):
		kind = "disk_full"
	case errors.Is(err, syscall.EWOULDBLOCK):
		kind = "runtime_lock_busy"
	default:
		if kind == "operation_failed" {
			kind = "unclassified_error"
			attrs = append(attrs, "error_type", fmt.Sprintf("%T", err))
		}
	}
	slog.Log(ctx, level, message, append(attrs, "kind", kind)...)
}

func workerPanicOrigin() string {
	var pcs [24]uintptr
	n := runtime.Callers(2, pcs[:])
	frames := runtime.CallersFrames(pcs[:n])
	for {
		frame, more := frames.Next()
		if strings.Contains(frame.Function, "/internal/companion.") && !strings.Contains(frame.Function, ".runBackground.") && !strings.HasSuffix(frame.Function, "workerPanicOrigin") {
			return fmt.Sprintf("%s:%d", filepath.Base(frame.File), frame.Line)
		}
		if !more {
			return ""
		}
	}
}
