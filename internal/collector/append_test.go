package collector

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zekihan/accessrelay/internal/source"
)

type publishingConsumer struct {
	consumer

	published string
}

func (r *publishingConsumer) Stop(ctx context.Context) error {
	if r.ready {
		r.published = r.generation
	}
	return r.consumer.Stop(ctx)
}

func TestFailedAppendPreservesLastCompleteReport(t *testing.T) {
	f := newFixture(t)
	r := &publishingConsumer{published: "previous"}
	f.c.Consumer = r
	f.c.Config.Limits.MaxReplayBytes = 1 << 20
	if err := f.c.Export(t.Context()); err != nil {
		t.Fatal(err)
	}
	// The first event flushes complete lines to the consumer before the
	// second event exceeds the replay budget.
	_, err := f.c.Store.DB.Exec(`INSERT INTO events(digest,time_ns,message,occurrences)
		VALUES(x'01',1,?,4096),(x'02',2,?,4096);
		INSERT INTO changes(event_id,copies) VALUES(1,4096),(2,4096)`, line, line)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.c.Export(t.Context()); err == nil || err.Error() != "export_failed" {
		t.Fatalf("append = %v, want export_failed", err)
	}
	if n := strings.Count(f.replay(t), "\n"); n == 0 || n >= 8192 {
		t.Fatalf("expected a partially written append, got %d lines", n)
	}
	f.counts(t, 2, 8192)
	if r.ready || r.published != "previous" || f.c.exported != 0 {
		t.Fatalf("ready=%t published=%q exported=%d", r.ready, r.published, f.c.exported)
	}
	f.c.renderRetry = time.Time{}
	f.c.Config.Limits.MaxReplayBytes *= 2
	if err = f.c.Export(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(f.replay(t), "\n"); n != 8192 {
		t.Fatalf("rebuild wrote %d lines, want 8192", n)
	}
}

func TestAppendWaitsForInitialSnapshot(t *testing.T) {
	f := newFixture(t)
	if err := f.c.Export(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.r.ready = false
	f.rows = []map[string]string{f.row("2026-10-01T00:01:00Z", "a")}
	f.window(t)
	f.counts(t, 1, 1)
	if f.replay(t) != "" || f.c.exported != 0 {
		t.Fatal("append changed the replay during the initial parse")
	}
	f.r.ready = true
	for range 2 {
		if err := f.c.Export(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if f.replay(t) != line+"\n" {
		t.Fatal("deferred append was lost or repeated")
	}
}

// GoAccess captures the HTML at its first EOF. Later appends only update
// connected viewers until the next startup or graceful stop.
type startupConsumer struct {
	consumer
	runtime string
	initial string
}

func (r *startupConsumer) Start(ctx context.Context, generation string) error {
	if err := r.consumer.Start(ctx, generation); err != nil {
		return err
	}
	data, err := os.ReadFile(filepath.Join(r.runtime, "generations", generation, "access.log"))
	r.initial = string(data)
	r.ready = false
	return err
}

func TestStartupSnapshotIncludesDeferredChangesOnce(t *testing.T) {
	f := newFixture(t)
	r := &startupConsumer{runtime: f.config.RuntimeDir}
	f.c.Consumer = r
	row := f.row("2026-10-01T00:01:00.123456789Z", "a")
	f.rows = []map[string]string{row}
	f.window(t)
	initial := f.c.Generation
	f.rows = append(f.rows, row, f.row("2026-10-01T00:01:00.123456790Z", "a"))
	f.window(t)
	f.window(t)
	f.counts(t, 2, 3)
	if f.c.Generation != initial || f.replay(t) != line+"\n" {
		t.Fatal("changed the replay before the initial snapshot was ready")
	}
	r.ready = true
	if err := f.c.Export(t.Context()); err != nil {
		t.Fatal(err)
	}
	if r.initial != strings.Repeat(line+"\n", 3) || r.starts != 2 {
		t.Fatalf("startup snapshot has %d lines after %d starts, want 3 after 2",
			strings.Count(r.initial, "\n"), r.starts)
	}
	// Keep collecting while the replacement starts. Continuous arrivals must
	// not keep restarting the renderer.
	f.rows = append(f.rows, row)
	f.window(t)
	r.ready = true
	for range 2 {
		if err := f.c.Export(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	f.counts(t, 2, 4)
	if r.starts != 2 || f.replay(t) != strings.Repeat(line+"\n", 4) {
		t.Fatalf("expected four replayed occurrences and two starts, got %d starts", r.starts)
	}
}

func TestStartupSnapshotIgnoresDuplicateOnlyWindows(t *testing.T) {
	f := newFixture(t)
	r := &startupConsumer{runtime: f.config.RuntimeDir}
	f.c.Consumer = r
	f.rows = []map[string]string{f.row("2026-10-01T00:01:00Z", "a")}
	f.window(t)
	f.window(t)
	r.ready = true
	if err := f.c.Export(t.Context()); err != nil {
		t.Fatal(err)
	}
	if r.starts != 1 || f.replay(t) != line+"\n" {
		t.Fatal("a duplicate-only window changed the replay or restarted the renderer")
	}
}

func TestStartupRefreshRetryPreservesForwardFailure(t *testing.T) {
	f := newFixture(t)
	r := &startupConsumer{runtime: f.config.RuntimeDir}
	f.c.Consumer = r
	f.c.Config.Collection.BackfillWindow = "1h"
	f.c.Config.Collection.IngestionDelay = "1s"
	f.c.Config.Collection.PollInterval = "1s"
	f.rows = []map[string]string{f.row("2026-10-01T00:01:00Z", "a")}
	if _, err := f.c.Tick(t.Context(), f.now); err != nil {
		t.Fatal(err)
	}
	f.c.timeReconcile = f.now.Add(time.Hour)
	f.c.Backend = &failFirstBackend{Backend: f.client}
	now := f.now.Add(2 * time.Second)
	if _, err := f.c.Tick(t.Context(), now); err == nil || err.Error() != "backend_request" {
		t.Fatalf("forward poll = %v, want backend_request", err)
	}

	r.ready, r.fail = true, true
	if err := f.c.Export(t.Context()); err == nil || err.Error() != "renderer_start" {
		t.Fatalf("refresh = %v, want renderer_start", err)
	}
	r.fail = false
	f.c.renderRetry = time.Time{}
	if err := f.c.Export(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.c.Refresh(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	f.counts(t, 1, 1)
	s := f.c.Snapshot()
	if r.initial != line+"\n" || s.CommittedWindows != 1 || s.ExportFailures != 1 {
		t.Fatal("retry did not replay the single committed window after one failed export")
	}
	if s.Cursor == nil || *s.Cursor != source.Timestamp(f.now.Add(-time.Second).UnixNano()) {
		t.Fatal("retry moved the forward cursor past the successful poll")
	}
	if s.Error == nil || *s.Error != "backend_request" {
		t.Fatal("successful renderer retry hid the failed forward poll")
	}
}
