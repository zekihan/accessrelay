package collector

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zekihan/accessrelay/internal/config"
	"github.com/zekihan/accessrelay/internal/source"
)

func TestTruncatedGatehouseAccessLeavesWindowUncommitted(t *testing.T) {
	input := config.Input{
		Cluster:   "fixture",
		Namespace: "gatehouse",
		Container: "gatehouse",
		Format:    config.GatehouseJSON,
	}
	f := newFixtureWithRuntimeDir(t, "runtime", input)
	row := func(stamp, message string) map[string]string {
		row := f.row(stamp, "pod-a")
		row["cluster"] = input.Cluster
		row["kubernetes.namespace_name"] = input.Namespace
		row["kubernetes.container_name"] = input.Container
		row["_msg"] = message
		return row
	}
	const access = `{"time":"2026-10-01T00:01:00.123456789Z","request_id":"first","listener":8443,"status":200,"duration_ms":3}`
	f.rows = []map[string]string{row("2026-10-01T00:01:00.123456789Z", access)}
	f.window(t)
	start := time.Date(2026, time.October, 1, 0, 5, 0, 0, time.UTC).UnixNano()
	end := start + int64(5*time.Minute)
	var lastSuccess float64
	if err := f.c.Store.Get("last_success", &lastSuccess); err != nil || lastSuccess == 0 {
		t.Fatalf("baseline last_success = %v, %v", lastSuccess, err)
	}
	baselineReplay := f.replay(t)
	valid := row("2026-10-01T00:06:00.123456789Z", access)
	truncated := row("2026-10-01T00:06:00.123456790Z", strings.TrimSuffix(access, "}"))
	const diagnostic = `{"time":"2026-10-01T00:05:30Z","level":"INFO","msg":"listener started"}`
	f.rows = []map[string]string{
		row("2026-10-01T00:05:30Z", diagnostic),
		valid,
		valid,
		truncated,
	}
	err := f.c.Window(t.Context(), start, end, true)
	var queryErr *source.QueryError
	if !errors.As(err, &queryErr) || queryErr.Reason != "invalid_record" || queryErr.Split {
		t.Fatalf("window error = %v, want non-splittable invalid_record", err)
	}
	var cursor int64
	if err = f.c.Store.Get("cursor", &cursor); err != nil || cursor != start {
		t.Fatalf("cursor = %d, %v; want %d", cursor, err, start)
	}
	var success float64
	if err = f.c.Store.Get("last_success", &success); err != nil || success != lastSuccess {
		t.Fatalf("last_success = %v, %v; want %v", success, err, lastSuccess)
	}
	f.counts(t, 1, 1)
	if replay := f.replay(t); replay != baselineReplay {
		t.Fatalf("failed window changed replay: %q", replay)
	}
	if stages, err := filepath.Glob(
		filepath.Join(f.config.RuntimeDir, "window-*"),
	); err != nil ||
		len(stages) != 0 {
		t.Fatalf("failed window left stages: %v, %v", stages, err)
	}
	truncated["_msg"] = access
	if err = f.c.Window(t.Context(), start, end, true); err != nil {
		t.Fatal(err)
	}
	if err = f.c.Store.Get("cursor", &cursor); err != nil || cursor != end {
		t.Fatalf("retry cursor = %d, %v; want %d", cursor, err, end)
	}
	if err = f.c.Store.Get("last_success", &success); err != nil || success <= lastSuccess {
		t.Fatalf("retry last_success = %v, %v; want greater than %v", success, err, lastSuccess)
	}
	if status := f.c.Snapshot(); status.CommittedWindows != 2 ||
		status.SkippedOperationalLastWindow != 1 {
		t.Fatalf(
			"committed windows = %d, skipped operational = %d",
			status.CommittedWindows,
			status.SkippedOperationalLastWindow,
		)
	}
	f.counts(t, 3, 4)
	if err = f.c.Window(t.Context(), start, end, true); err != nil {
		t.Fatal(err)
	}
	f.counts(t, 3, 4)
	if replay := f.replay(t); replay != strings.Repeat(baselineReplay, 4) {
		t.Fatalf("retry replay = %q", replay)
	}
}
