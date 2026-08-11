package durable

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type harness struct {
	t      *testing.T
	path   string
	store  *WALStore
	client *Client
	worker *Worker
	cancel context.CancelFunc
}

func newHarness(t *testing.T, reg *Registry) *harness {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.wal")
	h := &harness{t: t, path: path}
	h.open(reg)
	t.Cleanup(h.stop)
	return h
}

func (h *harness) open(reg *Registry) {
	store, err := OpenWALStore(h.path, WALOptions{NoSync: true})
	if err != nil {
		h.t.Fatalf("open store: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := NewWorker(store, reg, WorkerOptions{
		Logger:       quietLogger(),
		PollInterval: 5 * time.Millisecond,
	})
	w.Start(ctx)
	h.store, h.client, h.worker, h.cancel = store, NewClient(store), w, cancel
}

// stop simulates a process dying: workers halt, the file is closed, only the
// WAL survives.
func (h *harness) stop() {
	if h.cancel == nil {
		return
	}
	h.cancel()
	h.worker.Stop()
	_ = h.store.Close()
	h.cancel = nil
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// ---------------------------------------------------------------------------

// The core promise: however many times the workflow is replayed, each activity
// command runs exactly once.
func TestActivityRunsExactlyOncePerCommand(t *testing.T) {
	var calls int64
	reg := NewRegistry()
	RegisterActivity(reg, "Step", func(_ context.Context, n int) (int, error) {
		atomic.AddInt64(&calls, 1)
		return n * 2, nil
	})
	RegisterWorkflow(reg, "Chain", func(c *Ctx, start int) (int, error) {
		v := start
		for i := 0; i < 5; i++ {
			out, err := Execute[int](c, "Step", v)
			if err != nil {
				return 0, err
			}
			v = out
		}
		return v, nil
	})

	h := newHarness(t, reg)
	ctx := context.Background()
	if _, err := h.client.StartWorkflow(ctx, StartOptions{InstanceID: "x", Workflow: "Chain"}, 1); err != nil {
		t.Fatal(err)
	}

	var got int
	awaitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := h.client.Await(awaitCtx, "x", &got); err != nil {
		t.Fatal(err)
	}
	if got != 32 {
		t.Fatalf("expected 32, got %d", got)
	}
	// The workflow body was replayed 6+ times, but each Step command ran once.
	if n := atomic.LoadInt64(&calls); n != 5 {
		t.Fatalf("expected exactly 5 activity executions, got %d", n)
	}
}

// Retries are bounded by the policy and the failure surfaces to the workflow.
func TestActivityRetryThenGiveUp(t *testing.T) {
	var calls int64
	reg := NewRegistry()
	RegisterActivity(reg, "Flaky", func(_ context.Context, _ struct{}) (struct{}, error) {
		atomic.AddInt64(&calls, 1)
		return struct{}{}, errors.New("boom")
	})
	RegisterWorkflow(reg, "W", func(c *Ctx, _ struct{}) (string, error) {
		_, err := Execute[struct{}](c, "Flaky", struct{}{},
			WithRetry(RetryPolicy{MaxAttempts: 3, InitialInterval: time.Millisecond, BackoffCoefficient: 1}))
		if err != nil {
			return "handled", nil // the workflow decides what to do about it
		}
		return "unexpected", nil
	})

	h := newHarness(t, reg)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := h.client.StartWorkflow(ctx, StartOptions{InstanceID: "r", Workflow: "W"}, struct{}{}); err != nil {
		t.Fatal(err)
	}
	var got string
	if err := h.client.Await(ctx, "r", &got); err != nil {
		t.Fatal(err)
	}
	if got != "handled" {
		t.Fatalf("expected the workflow to handle the failure, got %q", got)
	}
	if n := atomic.LoadInt64(&calls); n != 3 {
		t.Fatalf("expected 3 attempts, got %d", n)
	}
}

// A non-retryable error must fail on the first attempt.
func TestNonRetryableSkipsRetries(t *testing.T) {
	var calls int64
	reg := NewRegistry()
	RegisterActivity(reg, "Invalid", func(_ context.Context, _ struct{}) (struct{}, error) {
		atomic.AddInt64(&calls, 1)
		return struct{}{}, NonRetryable(errors.New("bad input"))
	})
	RegisterWorkflow(reg, "W", func(c *Ctx, _ struct{}) (string, error) {
		_, err := Execute[struct{}](c, "Invalid", struct{}{},
			WithRetry(RetryPolicy{MaxAttempts: 10, InitialInterval: time.Millisecond}))
		return "done", err
	})

	h := newHarness(t, reg)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := h.client.StartWorkflow(ctx, StartOptions{InstanceID: "n", Workflow: "W"}, struct{}{}); err != nil {
		t.Fatal(err)
	}
	if err := h.client.Await(ctx, "n", nil); err == nil {
		t.Fatal("expected the workflow to fail")
	}
	if n := atomic.LoadInt64(&calls); n != 1 {
		t.Fatalf("expected exactly 1 attempt, got %d", n)
	}
}

// Starting twice with the same instance ID is a no-op, not a duplicate run.
func TestIdempotentStart(t *testing.T) {
	var calls int64
	reg := NewRegistry()
	RegisterActivity(reg, "Charge", func(_ context.Context, _ struct{}) (struct{}, error) {
		atomic.AddInt64(&calls, 1)
		return struct{}{}, nil
	})
	RegisterWorkflow(reg, "Pay", func(c *Ctx, _ struct{}) (string, error) {
		_, err := Execute[struct{}](c, "Charge", struct{}{})
		return "ok", err
	})

	h := newHarness(t, reg)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for i := 0; i < 4; i++ {
		created, err := h.client.StartWorkflow(ctx, StartOptions{InstanceID: "order-7", Workflow: "Pay"}, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 != created {
			t.Fatalf("start %d: created=%v", i, created)
		}
	}
	if err := h.client.Await(ctx, "order-7", nil); err != nil {
		t.Fatal(err)
	}
	if n := atomic.LoadInt64(&calls); n != 1 {
		t.Fatalf("expected 1 charge, got %d", n)
	}
}

// Kill the process mid-workflow; a fresh worker on the recovered WAL must pick
// up exactly where the old one stopped, without repeating completed work.
func TestCrashRecoveryResumesWithoutRepeatingWork(t *testing.T) {
	var before, after int64
	counter := &before

	reg := NewRegistry()
	RegisterActivity(reg, "Work", func(_ context.Context, n int) (int, error) {
		atomic.AddInt64(counter, 1)
		return n + 1, nil
	})
	RegisterWorkflow(reg, "Long", func(c *Ctx, _ struct{}) (int, error) {
		v := 0
		for i := 0; i < 3; i++ {
			out, err := Execute[int](c, "Work", v)
			if err != nil {
				return 0, err
			}
			v = out
		}
		// Park here until an external signal arrives.
		if err := c.ReceiveSignal("finish", nil); err != nil {
			return 0, err
		}
		out, err := Execute[int](c, "Work", v)
		if err != nil {
			return 0, err
		}
		return out, nil
	})

	h := newHarness(t, reg)
	ctx := context.Background()
	if _, err := h.client.StartWorkflow(ctx, StartOptions{InstanceID: "c1", Workflow: "Long"}, struct{}{}); err != nil {
		t.Fatal(err)
	}

	// Wait until the workflow is parked on the signal.
	waitFor(t, 5*time.Second, "workflow to park on signal", func() bool {
		return atomic.LoadInt64(&before) == 3
	})

	h.stop() // crash

	counter = &after
	h.open(reg) // recover
	defer h.stop()

	awaitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := h.client.Signal(awaitCtx, "c1", "finish", nil); err != nil {
		t.Fatal(err)
	}
	var got int
	if err := h.client.Await(awaitCtx, "c1", &got); err != nil {
		t.Fatal(err)
	}
	if got != 4 {
		t.Fatalf("expected 4, got %d", got)
	}
	// Only the one remaining activity ran after recovery; the three completed
	// before the crash were served from history.
	if n := atomic.LoadInt64(&after); n != 1 {
		t.Fatalf("expected 1 activity after recovery, got %d", n)
	}
}

// Several workers on one store must not double-execute anything.
func TestConcurrentWorkersNoDuplicateWork(t *testing.T) {
	var calls int64
	reg := NewRegistry()
	RegisterActivity(reg, "Step", func(_ context.Context, n int) (int, error) {
		atomic.AddInt64(&calls, 1)
		time.Sleep(5 * time.Millisecond)
		return n + 1, nil
	})
	RegisterWorkflow(reg, "Chain", func(c *Ctx, _ struct{}) (int, error) {
		v := 0
		for i := 0; i < 4; i++ {
			out, err := Execute[int](c, "Step", v)
			if err != nil {
				return 0, err
			}
			v = out
		}
		return v, nil
	})

	path := filepath.Join(t.TempDir(), "concurrent.wal")
	store, err := OpenWALStore(path, WALOptions{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	ctx, cancel := context.WithCancel(context.Background())
	var workers []*Worker
	for i := 0; i < 4; i++ {
		w := NewWorker(store, reg, WorkerOptions{Logger: quietLogger(), PollInterval: 2 * time.Millisecond})
		w.Start(ctx)
		workers = append(workers, w)
	}

	client := NewClient(store)
	const n = 6
	for i := 0; i < n; i++ {
		if _, err := client.StartWorkflow(ctx, StartOptions{
			InstanceID: fmt.Sprintf("wf-%d", i), Workflow: "Chain",
		}, struct{}{}); err != nil {
			t.Fatal(err)
		}
	}

	awaitCtx, acancel := context.WithTimeout(ctx, 10*time.Second)
	defer acancel()
	for i := 0; i < n; i++ {
		var got int
		if err := client.Await(awaitCtx, fmt.Sprintf("wf-%d", i), &got); err != nil {
			t.Fatalf("wf-%d: %v", i, err)
		}
		if got != 4 {
			t.Fatalf("wf-%d: expected 4, got %d", i, got)
		}
	}
	cancel()
	for _, w := range workers {
		w.Stop()
	}

	if c := atomic.LoadInt64(&calls); c != n*4 {
		t.Fatalf("expected %d activity executions, got %d", n*4, c)
	}
}

// A crash in the middle of a WAL write leaves a torn record. Recovery must
// discard it and keep every complete record before it.
func TestTornWALTailIsTruncated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "torn.wal")

	store, err := OpenWALStore(path, WALOptions{})
	if err != nil {
		t.Fatal(err)
	}
	client := NewClient(store)
	for i := 0; i < 3; i++ {
		if _, err := client.StartWorkflow(context.Background(), StartOptions{
			InstanceID: fmt.Sprintf("i-%d", i), Workflow: "W",
		}, i); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	sizeBefore := fileSize(t, path)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"op":"txn","iid":"i-3","ev":[{"seq":0,"ty`); err != nil {
		t.Fatal(err)
	}
	f.Close()

	recovered, err := OpenWALStore(path, WALOptions{})
	if err != nil {
		t.Fatalf("recovery should tolerate a torn tail: %v", err)
	}
	defer recovered.Close()

	insts, err := recovered.ListInstances()
	if err != nil {
		t.Fatal(err)
	}
	if len(insts) != 3 {
		t.Fatalf("expected 3 instances after recovery, got %d", len(insts))
	}
	if got := fileSize(t, path); got != sizeBefore {
		t.Fatalf("expected the log truncated back to %d bytes, got %d", sizeBefore, got)
	}
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Size()
}

// Durable timers must still fire across a restart.
func TestTimerSurvivesRestart(t *testing.T) {
	reg := NewRegistry()
	RegisterWorkflow(reg, "Sleeper", func(c *Ctx, _ struct{}) (string, error) {
		c.Sleep(300 * time.Millisecond)
		return "awake", nil
	})

	h := newHarness(t, reg)
	ctx := context.Background()
	if _, err := h.client.StartWorkflow(ctx, StartOptions{InstanceID: "s1", Workflow: "Sleeper"}, struct{}{}); err != nil {
		t.Fatal(err)
	}

	waitFor(t, 2*time.Second, "timer to be scheduled", func() bool {
		ev, _, err := h.store.LoadHistory("s1")
		if err != nil {
			return false
		}
		for _, e := range ev {
			if e.Type == EventTimerStarted {
				return true
			}
		}
		return false
	})

	h.stop()
	h.open(reg)
	defer h.stop()

	awaitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var got string
	if err := h.client.Await(awaitCtx, "s1", &got); err != nil {
		t.Fatal(err)
	}
	if got != "awake" {
		t.Fatalf("expected awake, got %q", got)
	}
}
