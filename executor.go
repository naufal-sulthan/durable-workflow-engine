package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"
)

// ---------------------------------------------------------------------------
// How replay works
//
// A workflow function is ordinary, blocking Go code. It is never "resumed"
// from a snapshot -- it is re-executed from the top every time the engine has
// new information. Each call that reaches outside the workflow (an activity,
// a timer, a signal, a side effect) consumes one deterministic command ID.
// Those IDs are matched against the history:
//
//   - result already in history  -> return it immediately (fast-forward)
//   - command in history, no result yet -> block
//   - command not in history at all -> emit it, then block
//
// Because the user code is deterministic, replaying it against the same
// history always produces the same command IDs, so the matching is stable.
//
// "Blocking" is implemented with a coroutine: the workflow runs in its own
// goroutine and hands control back to the dispatcher the moment it cannot
// proceed. The dispatcher then closes the resume channel, which makes the
// coroutine panic with a private sentinel and unwind cleanly -- no goroutine
// is left behind between workflow tasks.
// ---------------------------------------------------------------------------

type abortSentinel struct{}

type yieldKind int

const (
	yieldBlocked yieldKind = iota
	yieldDone
	yieldAborted
	yieldPanicked
)

type yieldMsg struct {
	kind   yieldKind
	result any
	err    error
	panic  any
	stack  []byte
}

type blockKind int

const (
	blockNone blockKind = iota
	blockActivity
	blockTimer
	blockSignal
)

// Ctx is the handle passed to workflow code. Every method on it is
// deterministic and replay-safe; anything that is not (wall clock, random
// numbers, remote calls) must go through Activity or SideEffect.
type Ctx struct {
	instanceID string
	workflow   string
	input      json.RawMessage
	fn         WorkflowFunc
	log        *slog.Logger

	nextID   int64
	commands []Command

	// Indexes derived from history.
	scheduled    map[int64]string
	results      map[int64]Event
	timerStarted map[int64]time.Time
	timerFired   map[int64]bool
	sideEffects  map[int64]json.RawMessage
	signals      map[string][]json.RawMessage
	sigCursor    map[string]int

	pending   int // scheduled activities + started timers still awaiting a result
	replaying bool
	blockedOn blockKind
	fatal     error

	yieldCh chan yieldMsg
	resume  chan struct{}
}

func newCtx(inst Instance, history []Event, fn WorkflowFunc, log *slog.Logger) *Ctx {
	c := &Ctx{
		instanceID:   inst.ID,
		workflow:     inst.Workflow,
		input:        inst.Input,
		fn:           fn,
		log:          log.With("instance", inst.ID, "workflow", inst.Workflow),
		scheduled:    map[int64]string{},
		results:      map[int64]Event{},
		timerStarted: map[int64]time.Time{},
		timerFired:   map[int64]bool{},
		sideEffects:  map[int64]json.RawMessage{},
		signals:      map[string][]json.RawMessage{},
		sigCursor:    map[string]int{},
		replaying:    true,
		yieldCh:      make(chan yieldMsg, 2),
		resume:       make(chan struct{}),
	}
	for _, e := range history {
		switch e.Type {
		case EventActivityScheduled:
			c.scheduled[e.CmdID] = e.Name
			c.pending++
		case EventActivityCompleted, EventActivityFailed:
			c.results[e.CmdID] = e
			c.pending--
		case EventTimerStarted:
			c.timerStarted[e.CmdID] = e.FireAt
			c.pending++
		case EventTimerFired:
			c.timerFired[e.CmdID] = true
			c.pending--
		case EventSignalReceived:
			c.signals[e.Name] = append(c.signals[e.Name], e.Payload)
		case EventSideEffect:
			c.sideEffects[e.CmdID] = e.Payload
		}
	}
	return c
}

// execute runs one workflow task and returns the commands it decided on.
//
// A returned error means an *infrastructure* failure (bad code, panic,
// nondeterminism); the task should be retried, not the workflow failed. A
// workflow that returns an error from user code is a *business* failure and
// comes back as a CommandFail.
func (c *Ctx) execute() ([]Command, error) {
	go c.coroutine()

	msg := <-c.yieldCh
	switch msg.kind {
	case yieldDone:
		if msg.err != nil {
			c.commands = append(c.commands, Command{Type: CommandFail, Error: msg.err.Error()})
			return c.commands, nil
		}
		raw, err := json.Marshal(msg.result)
		if err != nil {
			return nil, fmt.Errorf("marshalling workflow result: %w", err)
		}
		c.commands = append(c.commands, Command{Type: CommandComplete, Result: raw})
		return c.commands, nil

	case yieldPanicked:
		return nil, fmt.Errorf("workflow panicked: %v\n%s", msg.panic, msg.stack)

	case yieldAborted:
		return nil, c.fatal

	case yieldBlocked:
		close(c.resume) // makes the coroutine unwind
		<-c.yieldCh     // and wait for it, so nothing leaks
		if c.fatal != nil {
			return nil, c.fatal
		}
		if len(c.commands) == 0 && c.pending == 0 && c.blockedOn != blockSignal {
			return nil, ErrDeadlock
		}
		return c.commands, nil
	}
	return nil, errors.New("durable: unreachable dispatcher state")
}

func (c *Ctx) coroutine() {
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(abortSentinel); ok {
				c.yieldCh <- yieldMsg{kind: yieldAborted}
				return
			}
			c.yieldCh <- yieldMsg{kind: yieldPanicked, panic: r, stack: debug.Stack()}
		}
	}()
	out, err := c.fn(c, c.input)
	c.yieldCh <- yieldMsg{kind: yieldDone, result: out, err: err}
}

// block hands control to the dispatcher. It never returns: the dispatcher
// always unwinds the coroutine, and progress resumes on the next replay.
func (c *Ctx) block() {
	c.yieldCh <- yieldMsg{kind: yieldBlocked}
	<-c.resume
	panic(abortSentinel{})
}

// fail aborts the workflow task with an infrastructure error.
func (c *Ctx) fail(err error) {
	c.fatal = err
	panic(abortSentinel{})
}

func (c *Ctx) nextCmdID() int64 {
	id := c.nextID
	c.nextID++
	return id
}

// ---------------------------------------------------------------------------
// Public workflow API
// ---------------------------------------------------------------------------

func (c *Ctx) InstanceID() string   { return c.instanceID }
func (c *Ctx) WorkflowName() string { return c.workflow }

// IsReplaying reports whether the engine is fast-forwarding through history
// rather than making new decisions. Useful to suppress duplicate logging.
func (c *Ctx) IsReplaying() bool { return c.replaying }

// Logger returns a logger that silently drops output during replay, so a
// workflow that has been replayed fifty times does not log fifty times.
func (c *Ctx) Logger() *slog.Logger {
	if c.replaying {
		return slog.New(discardHandler{})
	}
	return c.log
}

type activityOpts struct {
	retry   RetryPolicy
	timeout time.Duration
}

type ActivityOption func(*activityOpts)

// WithRetry overrides the retry policy for a single activity call.
func WithRetry(p RetryPolicy) ActivityOption {
	return func(o *activityOpts) { o.retry = p }
}

// WithTimeout bounds a single attempt of the activity.
func WithTimeout(d time.Duration) ActivityOption {
	return func(o *activityOpts) { o.timeout = d }
}

// Future is a handle to an activity result. Schedule several before calling
// Get on any of them to run them in parallel.
type Future struct {
	c     *Ctx
	cmdID int64
}

// Activity schedules an activity and returns immediately.
func (c *Ctx) Activity(name string, input any, opts ...ActivityOption) *Future {
	o := activityOpts{retry: DefaultRetryPolicy, timeout: 30 * time.Second}
	for _, fn := range opts {
		fn(&o)
	}
	id := c.nextCmdID()

	if prev, ok := c.scheduled[id]; ok {
		if prev != name {
			c.fail(&NondeterminismError{CmdID: id, Expected: prev, Actual: name})
		}
		return &Future{c: c, cmdID: id}
	}

	raw, err := json.Marshal(input)
	if err != nil {
		c.fail(fmt.Errorf("marshalling input for activity %q: %w", name, err))
	}
	c.commands = append(c.commands, Command{
		Type:    CommandScheduleActivity,
		CmdID:   id,
		Name:    name,
		Input:   raw,
		Retry:   o.retry.normalize(),
		Timeout: o.timeout,
	})
	c.scheduled[id] = name
	c.pending++
	c.replaying = false
	return &Future{c: c, cmdID: id}
}

func (f *Future) ready() bool {
	_, ok := f.c.results[f.cmdID]
	return ok
}

// Get blocks until the activity finishes, decoding its result into out.
// Pass nil for out to ignore the result.
func (f *Future) Get(out any) error {
	for {
		if ev, ok := f.c.results[f.cmdID]; ok {
			if ev.Type == EventActivityFailed {
				return errors.New(ev.Error)
			}
			if out != nil && len(ev.Payload) > 0 {
				return json.Unmarshal(ev.Payload, out)
			}
			return nil
		}
		f.c.blockedOn = blockActivity
		f.c.block()
	}
}

// Sleep is a durable timer. The workflow may be evicted from memory, the
// process may be restarted; the sleep still ends at the right time.
func (c *Ctx) Sleep(d time.Duration) {
	id := c.nextCmdID()
	if c.timerFired[id] {
		return
	}
	if _, started := c.timerStarted[id]; !started {
		c.startTimer(id, d)
	}
	c.blockedOn = blockTimer
	c.block()
}

func (c *Ctx) startTimer(id int64, d time.Duration) {
	fireAt := time.Now().UTC().Add(d)
	c.commands = append(c.commands, Command{Type: CommandStartTimer, CmdID: id, FireAt: fireAt})
	c.timerStarted[id] = fireAt
	c.pending++
	c.replaying = false
}

// ReceiveSignal blocks until a signal with the given name arrives, decoding
// its payload into out. Signals are queued per name, so none are lost if they
// arrive before the workflow asks for them.
func (c *Ctx) ReceiveSignal(name string, out any) error {
	for {
		q := c.signals[name]
		i := c.sigCursor[name]
		if i < len(q) {
			c.sigCursor[name] = i + 1
			if out != nil && len(q[i]) > 0 {
				return json.Unmarshal(q[i], out)
			}
			return nil
		}
		c.blockedOn = blockSignal
		c.block()
	}
}

// SideEffect runs fn exactly once and records its result in history, so later
// replays reuse the recorded value instead of calling fn again. Use it for
// cheap local nondeterminism (UUIDs, random numbers, the clock). Anything that
// can fail or is slow belongs in an activity.
func SideEffect[T any](c *Ctx, fn func() T) T {
	id := c.nextCmdID()
	var zero T
	if recorded, ok := c.sideEffects[id]; ok {
		if err := json.Unmarshal(recorded, &zero); err != nil {
			c.fail(fmt.Errorf("decoding recorded side effect %d: %w", id, err))
		}
		return zero
	}
	v := fn()
	raw, err := json.Marshal(v)
	if err != nil {
		c.fail(fmt.Errorf("marshalling side effect %d: %w", id, err))
	}
	c.sideEffects[id] = raw
	c.commands = append(c.commands, Command{Type: CommandRecordSideEffect, CmdID: id, Result: raw})
	c.replaying = false
	return v
}

// Now returns a replay-safe wall clock reading.
func (c *Ctx) Now() time.Time {
	return SideEffect(c, func() time.Time { return time.Now().UTC() })
}

// ---------------------------------------------------------------------------
// Selector: wait for whichever comes first
// ---------------------------------------------------------------------------

type branchKind int

const (
	branchFuture branchKind = iota
	branchSignal
	branchTimer
)

type branch struct {
	kind   branchKind
	future *Future
	name   string
	cmdID  int64
	onF    func(*Future)
	onS    func(json.RawMessage)
	onT    func()
}

// Selector waits for the first of several events. Branches are evaluated in
// registration order, which keeps the choice deterministic across replays.
type Selector struct {
	c        *Ctx
	branches []branch
}

func (c *Ctx) Select() *Selector { return &Selector{c: c} }

func (s *Selector) OnFuture(f *Future, cb func(*Future)) *Selector {
	s.branches = append(s.branches, branch{kind: branchFuture, future: f, onF: cb})
	return s
}

func (s *Selector) OnSignal(name string, cb func(json.RawMessage)) *Selector {
	s.branches = append(s.branches, branch{kind: branchSignal, name: name, onS: cb})
	return s
}

// OnTimeout adds a durable timer branch. The timer is started as soon as the
// selector is built, so the deadline is measured from here, not from Wait.
func (s *Selector) OnTimeout(d time.Duration, cb func()) *Selector {
	c := s.c
	id := c.nextCmdID()
	if !c.timerFired[id] {
		if _, started := c.timerStarted[id]; !started {
			c.startTimer(id, d)
		}
	}
	s.branches = append(s.branches, branch{kind: branchTimer, cmdID: id, onT: cb})
	return s
}

// Wait blocks until exactly one branch is ready and runs its callback.
func (s *Selector) Wait() {
	c := s.c
	hasSignal := false
	for _, b := range s.branches {
		if b.kind == branchSignal {
			hasSignal = true
		}
	}
	for {
		for _, b := range s.branches {
			switch b.kind {
			case branchFuture:
				if b.future.ready() {
					b.onF(b.future)
					return
				}
			case branchSignal:
				q := c.signals[b.name]
				if i := c.sigCursor[b.name]; i < len(q) {
					c.sigCursor[b.name] = i + 1
					b.onS(q[i])
					return
				}
			case branchTimer:
				if c.timerFired[b.cmdID] {
					b.onT()
					return
				}
			}
		}
		if hasSignal {
			c.blockedOn = blockSignal
		} else {
			c.blockedOn = blockTimer
		}
		c.block()
	}
}

// ---------------------------------------------------------------------------

type discardHandler struct{}

func (discardHandler) Enabled(context.Context, slog.Level) bool  { return false }
func (discardHandler) Handle(context.Context, slog.Record) error { return nil }
func (h discardHandler) WithAttrs([]slog.Attr) slog.Handler      { return h }
func (h discardHandler) WithGroup(string) slog.Handler           { return h }
