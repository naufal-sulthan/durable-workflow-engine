package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"
)

type WorkerOptions struct {
	// PollInterval is how long a poller idles when there is no work.
	PollInterval time.Duration
	// Lease is how long a polled task is hidden from other workers.
	Lease time.Duration
	// ActivityConcurrency is the number of activity pollers.
	ActivityConcurrency int
	// WorkflowConcurrency is the number of workflow-task pollers.
	WorkflowConcurrency int
	// MaxWorkflowTaskAttempts bounds retries of an *infrastructure* failure
	// (panic, nondeterminism) before the instance is marked failed. Set high:
	// the point of retrying is to give you time to deploy a fix.
	MaxWorkflowTaskAttempts int
	Logger                  *slog.Logger
}

func (o WorkerOptions) withDefaults() WorkerOptions {
	if o.PollInterval <= 0 {
		o.PollInterval = 20 * time.Millisecond
	}
	if o.Lease <= 0 {
		o.Lease = 30 * time.Second
	}
	if o.ActivityConcurrency <= 0 {
		o.ActivityConcurrency = 4
	}
	if o.WorkflowConcurrency <= 0 {
		o.WorkflowConcurrency = 2
	}
	if o.MaxWorkflowTaskAttempts <= 0 {
		o.MaxWorkflowTaskAttempts = 10
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return o
}

// Worker polls the store and drives workflows forward. Run as many as you
// like, on as many machines as you like: correctness comes from the store's
// leases and optimistic commits, not from there being a single worker.
type Worker struct {
	store Store
	reg   *Registry
	opts  WorkerOptions
	log   *slog.Logger
	wg    sync.WaitGroup
}

func NewWorker(store Store, reg *Registry, opts WorkerOptions) *Worker {
	opts = opts.withDefaults()
	return &Worker{store: store, reg: reg, opts: opts, log: opts.Logger}
}

// Start launches the poll loops and returns immediately.
func (w *Worker) Start(ctx context.Context) {
	for i := 0; i < w.opts.WorkflowConcurrency; i++ {
		w.spawn(ctx, TaskWorkflow, w.handleWorkflowTask)
	}
	for i := 0; i < w.opts.ActivityConcurrency; i++ {
		w.spawn(ctx, TaskActivity, w.handleActivityTask)
	}
	w.spawn(ctx, TaskTimer, w.handleTimerTask)
}

// Stop waits for in-flight pollers to finish. Cancel the context passed to
// Start first.
func (w *Worker) Stop() { w.wg.Wait() }

func (w *Worker) spawn(ctx context.Context, kind TaskKind, h func(context.Context, *Task)) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		timer := time.NewTimer(w.opts.PollInterval)
		defer timer.Stop()
		for {
			if ctx.Err() != nil {
				return
			}
			t, err := w.store.PollTask(kind, w.opts.Lease, time.Now().UTC())
			if err != nil {
				w.log.Error("poll failed", "kind", kind, "err", err)
			}
			if t == nil {
				timer.Reset(w.opts.PollInterval)
				select {
				case <-ctx.Done():
					return
				case <-timer.C:
				}
				continue
			}
			h(ctx, t)
		}
	}()
}

// ---------------------------------------------------------------------------
// Workflow tasks
// ---------------------------------------------------------------------------

func (w *Worker) handleWorkflowTask(_ context.Context, t *Task) {
	inst, err := w.store.GetInstance(t.InstanceID)
	if err != nil {
		w.log.Error("loading instance", "instance", t.InstanceID, "err", err)
		return
	}
	history, maxSeq, err := w.store.LoadHistory(t.InstanceID)
	if err != nil {
		w.log.Error("loading history", "instance", t.InstanceID, "err", err)
		return
	}
	if inst.Status.Terminal() {
		// Stale wakeup; just drop the task.
		_ = w.store.CommitWorkflowTask(CommitRequest{
			InstanceID: t.InstanceID, ExpectedMaxSeq: maxSeq, DeleteTaskID: t.ID,
		})
		return
	}

	fn, ok := w.reg.workflow(inst.Workflow)
	if !ok {
		// The worker that owns this workflow type may not be up yet. Back off
		// instead of failing the instance.
		w.backoffWorkflowTask(t, fmt.Errorf("%w: workflow %q", ErrNotRegistered, inst.Workflow), maxSeq)
		return
	}

	cmds, err := newCtx(inst, history, fn, w.log).execute()
	if err != nil {
		w.backoffWorkflowTask(t, err, maxSeq)
		return
	}

	req := buildCommit(t, maxSeq, cmds)
	if err := w.store.CommitWorkflowTask(req); err != nil {
		if errors.Is(err, ErrConcurrentModification) {
			// History moved under us. The task was released; the next poll
			// replays against the newer history. This is expected, not an error.
			w.log.Debug("workflow task raced, retrying", "instance", t.InstanceID)
			return
		}
		w.log.Error("commit failed", "instance", t.InstanceID, "err", err)
	}
}

// backoffWorkflowTask defers a workflow task after an infrastructure failure,
// and gives up only after MaxWorkflowTaskAttempts.
func (w *Worker) backoffWorkflowTask(t *Task, cause error, maxSeq int64) {
	attempt := t.Attempt + 1
	if attempt >= w.opts.MaxWorkflowTaskAttempts {
		w.log.Error("workflow task exhausted retries, failing instance",
			"instance", t.InstanceID, "err", cause)
		_ = w.store.CommitWorkflowTask(CommitRequest{
			InstanceID:     t.InstanceID,
			ExpectedMaxSeq: maxSeq,
			DeleteTaskID:   t.ID,
			Events:         []Event{{Type: EventWorkflowFailed, Error: cause.Error()}},
			Status:         StatusFailed,
			Error:          cause.Error(),
		})
		return
	}
	w.log.Warn("workflow task failed, backing off",
		"instance", t.InstanceID, "attempt", attempt, "err", cause)
	delay := DefaultRetryPolicy.Delay(t.Attempt)
	_ = w.store.RescheduleTask(t.ID, time.Now().UTC().Add(delay), attempt)
}

// buildCommit turns decisions into durable facts: every command becomes a
// history event, and the ones that need external work also become a task.
func buildCommit(t *Task, maxSeq int64, cmds []Command) CommitRequest {
	req := CommitRequest{
		InstanceID:     t.InstanceID,
		ExpectedMaxSeq: maxSeq,
		DeleteTaskID:   t.ID,
	}
	now := time.Now().UTC()
	for _, cmd := range cmds {
		switch cmd.Type {
		case CommandScheduleActivity:
			req.Events = append(req.Events, Event{
				Type: EventActivityScheduled, CmdID: cmd.CmdID, Name: cmd.Name, Payload: cmd.Input,
			})
			req.AddTasks = append(req.AddTasks, Task{
				ID:         fmt.Sprintf("ac:%s:%d", t.InstanceID, cmd.CmdID),
				Kind:       TaskActivity,
				InstanceID: t.InstanceID,
				CmdID:      cmd.CmdID,
				Name:       cmd.Name,
				Input:      cmd.Input,
				Retry:      cmd.Retry,
				Timeout:    cmd.Timeout,
				VisibleAt:  now,
			})
		case CommandStartTimer:
			req.Events = append(req.Events, Event{
				Type: EventTimerStarted, CmdID: cmd.CmdID, FireAt: cmd.FireAt,
			})
			req.AddTasks = append(req.AddTasks, Task{
				ID:         fmt.Sprintf("tm:%s:%d", t.InstanceID, cmd.CmdID),
				Kind:       TaskTimer,
				InstanceID: t.InstanceID,
				CmdID:      cmd.CmdID,
				VisibleAt:  cmd.FireAt,
			})
		case CommandRecordSideEffect:
			req.Events = append(req.Events, Event{
				Type: EventSideEffect, CmdID: cmd.CmdID, Payload: cmd.Result,
			})
		case CommandComplete:
			req.Events = append(req.Events, Event{Type: EventWorkflowCompleted, Payload: cmd.Result})
			req.Status = StatusCompleted
			req.Result = cmd.Result
		case CommandFail:
			req.Events = append(req.Events, Event{Type: EventWorkflowFailed, Error: cmd.Error})
			req.Status = StatusFailed
			req.Error = cmd.Error
		}
	}
	return req
}

// ---------------------------------------------------------------------------
// Activity tasks
// ---------------------------------------------------------------------------

func (w *Worker) handleActivityTask(ctx context.Context, t *Task) {
	fn, ok := w.reg.activity(t.Name)
	if !ok {
		w.log.Warn("activity not registered, backing off", "activity", t.Name)
		_ = w.store.RescheduleTask(t.ID, time.Now().UTC().Add(time.Second), t.Attempt)
		return
	}

	timeout := t.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	actx, cancel := context.WithTimeout(ctx, timeout)
	out, err := invokeActivity(actx, fn, t.Input)
	cancel()

	if err == nil {
		raw, merr := json.Marshal(out)
		if merr != nil {
			err = NonRetryable(fmt.Errorf("marshalling result of %q: %w", t.Name, merr))
		} else {
			_ = w.store.AppendEvents(t.InstanceID, []Event{{
				Type: EventActivityCompleted, CmdID: t.CmdID, Name: t.Name,
				Payload: raw, Attempt: t.Attempt,
			}}, t.ID)
			return
		}
	}

	var nonRetryable *NonRetryableError
	retryable := !errors.As(err, &nonRetryable)
	policy := t.Retry.normalize()
	if retryable && t.Attempt+1 < policy.MaxAttempts {
		delay := policy.Delay(t.Attempt)
		w.log.Warn("activity failed, retrying",
			"activity", t.Name, "attempt", t.Attempt+1, "in", delay, "err", err)
		_ = w.store.RescheduleTask(t.ID, time.Now().UTC().Add(delay), t.Attempt+1)
		return
	}

	w.log.Error("activity failed permanently", "activity", t.Name, "err", err)
	_ = w.store.AppendEvents(t.InstanceID, []Event{{
		Type: EventActivityFailed, CmdID: t.CmdID, Name: t.Name,
		Error: err.Error(), Attempt: t.Attempt,
	}}, t.ID)
}

// invokeActivity isolates user code: a panic in an activity must not take the
// worker down, it becomes an ordinary retryable failure.
func invokeActivity(ctx context.Context, fn ActivityFunc, in json.RawMessage) (out any, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("activity panicked: %v\n%s", r, debug.Stack())
		}
	}()
	return fn(ctx, in)
}

// ---------------------------------------------------------------------------
// Timers
// ---------------------------------------------------------------------------

func (w *Worker) handleTimerTask(_ context.Context, t *Task) {
	_ = w.store.AppendEvents(t.InstanceID, []Event{{
		Type: EventTimerFired, CmdID: t.CmdID,
	}}, t.ID)
}
