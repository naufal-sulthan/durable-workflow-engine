package durable

import (
	"encoding/json"
	"errors"
	"math"
	"time"
)

// ---------------------------------------------------------------------------
// History events
//
// The event log is the single source of truth for a workflow instance. Every
// state transition -- for the engine and for user code -- is derived by
// replaying these events. Nothing else is persisted about "where" a workflow
// is; there is no mutable position pointer to corrupt.
// ---------------------------------------------------------------------------

type EventType string

const (
	EventWorkflowStarted   EventType = "WorkflowStarted"
	EventWorkflowCompleted EventType = "WorkflowCompleted"
	EventWorkflowFailed    EventType = "WorkflowFailed"
	EventActivityScheduled EventType = "ActivityScheduled"
	EventActivityCompleted EventType = "ActivityCompleted"
	EventActivityFailed    EventType = "ActivityFailed"
	EventTimerStarted      EventType = "TimerStarted"
	EventTimerFired        EventType = "TimerFired"
	EventSignalReceived    EventType = "SignalReceived"
	EventSideEffect        EventType = "SideEffect"
)

// Event is one immutable record in an instance's history.
type Event struct {
	Seq       int64           `json:"seq"`
	Type      EventType       `json:"type"`
	CmdID     int64           `json:"cmd_id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Error     string          `json:"error,omitempty"`
	FireAt    time.Time       `json:"fire_at,omitempty"`
	Attempt   int             `json:"attempt,omitempty"`
	Timestamp time.Time       `json:"ts"`
}

// ---------------------------------------------------------------------------
// Instances
// ---------------------------------------------------------------------------

type Status string

const (
	StatusRunning   Status = "RUNNING"
	StatusCompleted Status = "COMPLETED"
	StatusFailed    Status = "FAILED"
)

func (s Status) Terminal() bool { return s == StatusCompleted || s == StatusFailed }

type Instance struct {
	ID        string          `json:"id"`
	Workflow  string          `json:"workflow"`
	Input     json.RawMessage `json:"input,omitempty"`
	Status    Status          `json:"status"`
	Result    json.RawMessage `json:"result,omitempty"`
	Error     string          `json:"error,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
	UpdatedAt time.Time       `json:"updated_at"`
}

// ---------------------------------------------------------------------------
// Retry policy
// ---------------------------------------------------------------------------

type RetryPolicy struct {
	MaxAttempts        int           `json:"max_attempts"`
	InitialInterval    time.Duration `json:"initial_interval"`
	BackoffCoefficient float64       `json:"backoff_coefficient"`
	MaxInterval        time.Duration `json:"max_interval"`
}

var DefaultRetryPolicy = RetryPolicy{
	MaxAttempts:        3,
	InitialInterval:    200 * time.Millisecond,
	BackoffCoefficient: 2.0,
	MaxInterval:        30 * time.Second,
}

func (p RetryPolicy) normalize() RetryPolicy {
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = DefaultRetryPolicy.MaxAttempts
	}
	if p.InitialInterval <= 0 {
		p.InitialInterval = DefaultRetryPolicy.InitialInterval
	}
	if p.BackoffCoefficient < 1 {
		p.BackoffCoefficient = DefaultRetryPolicy.BackoffCoefficient
	}
	if p.MaxInterval <= 0 {
		p.MaxInterval = DefaultRetryPolicy.MaxInterval
	}
	return p
}

// Delay returns the backoff before the given (zero-based) attempt number.
func (p RetryPolicy) Delay(attempt int) time.Duration {
	p = p.normalize()
	d := float64(p.InitialInterval) * math.Pow(p.BackoffCoefficient, float64(attempt))
	if d > float64(p.MaxInterval) {
		return p.MaxInterval
	}
	return time.Duration(d)
}

// ---------------------------------------------------------------------------
// Tasks
//
// A task is a unit of work waiting to be picked up by a worker. Task IDs are
// derived deterministically from (instance, command) so that re-delivering the
// same command can never create a duplicate task.
// ---------------------------------------------------------------------------

type TaskKind string

const (
	TaskWorkflow TaskKind = "workflow"
	TaskActivity TaskKind = "activity"
	TaskTimer    TaskKind = "timer"
)

type Task struct {
	ID          string          `json:"id"`
	Kind        TaskKind        `json:"kind"`
	InstanceID  string          `json:"instance_id"`
	CmdID       int64           `json:"cmd_id,omitempty"`
	Name        string          `json:"name,omitempty"`
	Input       json.RawMessage `json:"input,omitempty"`
	Retry       RetryPolicy     `json:"retry,omitempty"`
	Timeout     time.Duration   `json:"timeout,omitempty"`
	Attempt     int             `json:"attempt,omitempty"`
	VisibleAt   time.Time       `json:"visible_at"`
	LockedUntil time.Time       `json:"-"` // volatile: leases are rebuilt after restart
}

func workflowTaskID(instanceID string) string { return "wf:" + instanceID }

// ---------------------------------------------------------------------------
// Commands
//
// Commands are what a workflow task *decides* to do. They are pure values
// produced by replaying user code, then translated into events + tasks and
// committed atomically.
// ---------------------------------------------------------------------------

type CommandType string

const (
	CommandScheduleActivity CommandType = "ScheduleActivity"
	CommandStartTimer       CommandType = "StartTimer"
	CommandRecordSideEffect CommandType = "RecordSideEffect"
	CommandComplete         CommandType = "Complete"
	CommandFail             CommandType = "Fail"
)

type Command struct {
	Type    CommandType
	CmdID   int64
	Name    string
	Input   json.RawMessage
	Retry   RetryPolicy
	Timeout time.Duration
	FireAt  time.Time
	Result  json.RawMessage
	Error   string
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

var (
	// ErrConcurrentModification is returned when a workflow task tries to
	// commit against a history that changed underneath it.
	ErrConcurrentModification = errors.New("durable: history changed during workflow task")

	ErrInstanceNotFound = errors.New("durable: instance not found")
	ErrNotRegistered    = errors.New("durable: handler not registered")
	ErrDeadlock         = errors.New("durable: workflow is blocked with nothing pending")
)

// NonRetryableError marks an activity failure that must not be retried.
type NonRetryableError struct{ Err error }

func (e *NonRetryableError) Error() string { return e.Err.Error() }
func (e *NonRetryableError) Unwrap() error { return e.Err }

// NonRetryable wraps err so the worker fails the activity immediately.
func NonRetryable(err error) error { return &NonRetryableError{Err: err} }

// NondeterminismError is raised when replayed user code issues a command that
// does not match what the history recorded at the same position.
type NondeterminismError struct {
	CmdID    int64
	Expected string
	Actual   string
}

func (e *NondeterminismError) Error() string {
	return "durable: nondeterministic workflow at command " +
		itoa(e.CmdID) + ": history has " + e.Expected + ", code produced " + e.Actual
}

func itoa(i int64) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	p := len(b)
	for i > 0 {
		p--
		b[p] = byte('0' + i%10)
		i /= 10
	}
	return string(b[p:])
}
