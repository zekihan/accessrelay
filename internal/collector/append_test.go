package collector

import (
	"context"
	"strings"
	"testing"
	"time"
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
