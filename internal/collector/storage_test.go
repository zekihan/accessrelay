package collector

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/zekihan/accessrelay/internal/store"
)

func TestDatabaseBudgetSurvivesWriterReplacement(t *testing.T) {
	cfg := identityConfig(t.TempDir())
	cfg.Limits.MaxDatabaseBytes = 1 << 20
	if err := os.Mkdir(cfg.StateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// An inherited database can use a different page size from a fresh store.
	db, err := sql.Open("sqlite", filepath.Join(cfg.StateDir, "events.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("PRAGMA page_size=8192;" + store.Schema); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	c, err := New(cfg, nil, &consumer{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Store.Close()
	conn, err := c.Store.DB.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	err = conn.Raw(func(any) error { return driver.ErrBadConn })
	if !errors.Is(err, driver.ErrBadConn) {
		t.Fatal(err)
	}
	_ = conn.Close()
	var pages int64
	if err = c.Store.DB.QueryRow("PRAGMA max_page_count").Scan(&pages); err != nil {
		t.Fatal(err)
	}
	if want := cfg.Limits.MaxDatabaseBytes / 8192; pages != want {
		t.Errorf("replacement page limit = %d, want %d", pages, want)
	}
	stage := filepath.Join(t.TempDir(), "window.sqlite")
	window, err := sql.Open("sqlite", stage)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = window.Exec(`CREATE TABLE records AS SELECT x'01' AS digest,
		1 AS time_ns, 'fixture' AS source, zeroblob(?) AS message, 1 AS copies`,
		cfg.Limits.MaxDatabaseBytes); err != nil {
		t.Fatal(err)
	}
	if err = window.Close(); err != nil {
		t.Fatal(err)
	}
	err = c.Store.CommitWindow(t.Context(), stage, 2, true, 1)
	if err == nil || err.Error() != "database_transaction" {
		t.Errorf("oversized window = %v, want database_transaction", err)
	}
	if err = c.Store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := New(cfg, nil, &consumer{})
	if err != nil {
		t.Fatal("cannot reopen at the original budget:", err)
	}
	defer reopened.Store.Close()
	if events, _, err := reopened.Store.Counts(); err != nil || events != 0 {
		t.Fatalf("events=%d err=%v, want no committed rows", events, err)
	}
	var cursor int64
	if err := reopened.Store.Get("cursor", &cursor); err != nil || cursor != 0 {
		t.Fatalf("cursor=%d err=%v, want no advancement", cursor, err)
	}
}

func TestWindowHonorsSymlinkedRuntimeLimit(t *testing.T) {
	f := newFixture(t)
	runtime := f.config.RuntimeDir
	target := runtime + "-target"
	if err := os.Rename(runtime, target); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Base(target), runtime); err != nil {
		t.Fatal(err)
	}
	const limit = 2 << 20
	f.c.Config.Limits.MaxRuntimeBytes = limit
	f.c.Config.Limits.MaxReplayBytes = limit / 2
	used := filepath.Join(target, "cache")
	if err := os.WriteFile(used, make([]byte, limit), 0o600); err != nil {
		t.Fatal(err)
	}
	f.rows = []map[string]string{f.row("2026-10-01T00:01:00Z", "a")}

	start := HistoryStart(f.now, f.config.Report.HistoryDays)
	if err := f.c.Window(
		t.Context(),
		start,
		start+int64(5*time.Minute),
		true,
	); err == nil ||
		err.Error() != "runtime_limit" {
		t.Fatalf("window at runtime limit = %v, want runtime_limit", err)
	}
	if queries := f.c.Snapshot().Queries; queries != 0 {
		t.Fatalf("queried the backend %d times at runtime limit", queries)
	}
	var cursor int64
	if err := f.c.Store.Get("cursor", &cursor); err != nil || cursor != 0 {
		t.Fatalf("cursor = %d, %v; want unset", cursor, err)
	}

	// A link inside runtime does not count the data it points to elsewhere.
	outside := filepath.Join(filepath.Dir(target), "external-cache")
	if err := os.Rename(used, outside); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, used); err != nil {
		t.Fatal(err)
	}
	f.window(t)
	f.counts(t, 1, 1)
}
