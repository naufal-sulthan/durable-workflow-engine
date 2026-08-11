package durable

import (
	"encoding/json"
	"time"
)

// CommitRequest is the atomic unit of progress for a workflow.
//
// Everything a workflow task decided -- new history events, new tasks to
// dispatch, the terminal status -- lands in one transaction, guarded by an
// optimistic check on ExpectedMaxSeq. If any other actor (an activity result,
// a signal) appended to the history while we were deciding, the commit is
// rejected and the workflow task is retried against fresh history. This is
// what makes "exactly one decision per history state" hold without holding a
// long lock across user code.
type CommitRequest struct {
	InstanceID     string
	ExpectedMaxSeq int64
	Events         []Event // Seq is assigned by the store
	AddTasks       []Task
	DeleteTaskID   string
	Status         Status
	Result         json.RawMessage
	Error          string
}

// Store is the persistence contract. Any backend that can provide atomic
// append + conditional commit works: the WAL store here, Postgres, SQLite,
// FoundationDB.
type Store interface {
	// CreateInstance registers a new instance, writes its first event and
	// enqueues the initial workflow task. Returns false if the ID already
	// exists (this is how idempotent Start works).
	CreateInstance(inst Instance, first Event) (created bool, err error)

	GetInstance(id string) (Instance, error)

	// LoadHistory returns the full event log plus the highest sequence
	// number, which the caller feeds back as CommitRequest.ExpectedMaxSeq.
	LoadHistory(id string) (events []Event, maxSeq int64, err error)

	// CommitWorkflowTask applies a decision atomically, or returns
	// ErrConcurrentModification.
	CommitWorkflowTask(req CommitRequest) error

	// AppendEvents records events produced outside a workflow task (activity
	// results, fired timers, external signals), removes the task that
	// produced them (if any) and ensures a workflow task exists so the
	// instance can make progress.
	AppendEvents(instanceID string, events []Event, deleteTaskID string) error

	// PollTask leases the earliest visible task of the given kind.
	// Returns (nil, nil) when there is nothing to do.
	PollTask(kind TaskKind, lease time.Duration, now time.Time) (*Task, error)

	// ReleaseTask makes a leased task immediately pollable again.
	ReleaseTask(taskID string) error

	// RescheduleTask defers a task (activity retry backoff, workflow task
	// backoff after an infrastructure error).
	RescheduleTask(taskID string, visibleAt time.Time, attempt int) error

	// ListInstances is a convenience for tooling and tests.
	ListInstances() ([]Instance, error)

	Close() error
}
