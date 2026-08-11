package durable

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"sync"
	"time"
)

// WALStore is a single-node store built on an append-only write-ahead log.
//
// All reads are served from memory; every mutation is appended to the log as
// one JSON record and fsynced before it is acknowledged. Recovery is a replay
// of the log, so the in-memory state after a restart is byte-identical to the
// state before the crash. A torn final record (the classic crash-during-write)
// is detected and truncated.
//
// This is deliberately dependency-free. Swapping in Postgres or SQLite means
// implementing the same Store interface; nothing above this layer changes.
type WALStore struct {
	mu        sync.Mutex
	f         *os.File
	sync      bool
	instances map[string]*Instance
	history   map[string][]Event
	nextSeq   map[string]int64
	tasks     map[string]*Task
}

type walRecord struct {
	Op         string          `json:"op"`
	Instance   *Instance       `json:"inst,omitempty"`
	InstanceID string          `json:"iid,omitempty"`
	Events     []Event         `json:"ev,omitempty"`
	AddTasks   []Task          `json:"add,omitempty"`
	DelTaskID  string          `json:"del,omitempty"`
	Status     Status          `json:"st,omitempty"`
	Result     json.RawMessage `json:"res,omitempty"`
	Error      string          `json:"err,omitempty"`
	TaskID     string          `json:"tid,omitempty"`
	VisibleAt  time.Time       `json:"vat,omitempty"`
	Attempt    int             `json:"att,omitempty"`
	At         time.Time       `json:"at"`
}

type WALOptions struct {
	// NoSync skips fsync on every append. Faster, but a machine crash can
	// lose the tail of the log. Fine for tests; never for production.
	NoSync bool
}

// OpenWALStore opens (and recovers) a store at path.
func OpenWALStore(path string, opts WALOptions) (*WALStore, error) {
	s := &WALStore{
		sync:      !opts.NoSync,
		instances: map[string]*Instance{},
		history:   map[string][]Event{},
		nextSeq:   map[string]int64{},
		tasks:     map[string]*Task{},
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	s.f = f
	if err := s.recover(); err != nil {
		f.Close()
		return nil, err
	}
	return s, nil
}

// recover replays the log into memory and truncates a torn tail.
func (s *WALStore) recover() error {
	if _, err := s.f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	// Records are newline-framed, so "good" is always an exact record
	// boundary. A trailing line without its newline is a torn write.
	rd := bufio.NewReader(s.f)
	var good int64
	for {
		line, err := rd.ReadBytes('\n')
		if err != nil {
			if !errors.Is(err, io.EOF) {
				return fmt.Errorf("reading wal: %w", err)
			}
			if len(line) > 0 {
				// Partial record from a crash mid-write.
				if err := s.f.Truncate(good); err != nil {
					return fmt.Errorf("truncating torn wal: %w", err)
				}
			}
			break
		}
		var r walRecord
		if err := json.Unmarshal(line[:len(line)-1], &r); err != nil {
			// A complete line we cannot parse means the log is corrupt from
			// here on; keep everything before it.
			if err := s.f.Truncate(good); err != nil {
				return fmt.Errorf("truncating corrupt wal: %w", err)
			}
			break
		}
		s.apply(r)
		good += int64(len(line))
	}
	if _, err := s.f.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	// Leases are volatile; after a restart every task is immediately pollable.
	for _, t := range s.tasks {
		t.LockedUntil = time.Time{}
	}
	return nil
}

// apply mutates in-memory state. Used both for live writes and for recovery,
// so there is exactly one implementation of "what a record means".
func (s *WALStore) apply(r walRecord) {
	switch r.Op {
	case "txn":
		if r.Instance != nil {
			cp := *r.Instance
			s.instances[cp.ID] = &cp
		}
		for _, e := range r.Events {
			s.history[e2iid(r, e)] = append(s.history[e2iid(r, e)], e)
			if e.Seq >= s.nextSeq[r.InstanceID] {
				s.nextSeq[r.InstanceID] = e.Seq + 1
			}
		}
		if r.Status != "" {
			if inst := s.instances[r.InstanceID]; inst != nil {
				inst.Status = r.Status
				inst.Result = r.Result
				inst.Error = r.Error
				inst.UpdatedAt = r.At
			}
		}
		if r.DelTaskID != "" {
			delete(s.tasks, r.DelTaskID)
		}
		for i := range r.AddTasks {
			t := r.AddTasks[i]
			if _, exists := s.tasks[t.ID]; !exists {
				s.tasks[t.ID] = &t
			}
		}
	case "reschedule":
		if t := s.tasks[r.TaskID]; t != nil {
			t.VisibleAt = r.VisibleAt
			t.Attempt = r.Attempt
			t.LockedUntil = time.Time{}
		}
	}
}

func e2iid(r walRecord, _ Event) string { return r.InstanceID }

// append writes one record durably, then applies it. Write-ahead: if we crash
// between the two, recovery replays the record and reaches the same state.
func (s *WALStore) append(r walRecord) error {
	r.At = time.Now().UTC()
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	if _, err := s.f.Write(b); err != nil {
		return err
	}
	if s.sync {
		if err := s.f.Sync(); err != nil {
			return err
		}
	}
	s.apply(r)
	return nil
}

func (s *WALStore) CreateInstance(inst Instance, first Event) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.instances[inst.ID]; exists {
		return false, nil
	}
	first.Seq = 0
	if first.Timestamp.IsZero() {
		first.Timestamp = time.Now().UTC()
	}
	err := s.append(walRecord{
		Op:         "txn",
		Instance:   &inst,
		InstanceID: inst.ID,
		Events:     []Event{first},
		AddTasks: []Task{{
			ID:         workflowTaskID(inst.ID),
			Kind:       TaskWorkflow,
			InstanceID: inst.ID,
			VisibleAt:  time.Now().UTC(),
		}},
	})
	return err == nil, err
}

func (s *WALStore) GetInstance(id string) (Instance, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	inst, ok := s.instances[id]
	if !ok {
		return Instance{}, ErrInstanceNotFound
	}
	return *inst, nil
}

func (s *WALStore) ListInstances() ([]Instance, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Instance, 0, len(s.instances))
	for _, i := range s.instances {
		out = append(out, *i)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].CreatedAt.Before(out[b].CreatedAt) })
	return out, nil
}

func (s *WALStore) LoadHistory(id string) ([]Event, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.instances[id]; !ok {
		return nil, 0, ErrInstanceNotFound
	}
	h := s.history[id]
	out := make([]Event, len(h))
	copy(out, h)
	var maxSeq int64 = -1
	if len(out) > 0 {
		maxSeq = out[len(out)-1].Seq
	}
	return out, maxSeq, nil
}

func (s *WALStore) CommitWorkflowTask(req CommitRequest) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	inst, ok := s.instances[req.InstanceID]
	if !ok {
		return ErrInstanceNotFound
	}

	// Optimistic concurrency: reject if anyone appended while we were deciding.
	var cur int64 = -1
	if h := s.history[req.InstanceID]; len(h) > 0 {
		cur = h[len(h)-1].Seq
	}
	if cur != req.ExpectedMaxSeq {
		if t := s.tasks[req.DeleteTaskID]; t != nil {
			t.LockedUntil = time.Time{} // let it be re-polled at once
		}
		return ErrConcurrentModification
	}
	if inst.Status.Terminal() {
		// Drop the task so it is not polled forever.
		if req.DeleteTaskID != "" {
			return s.append(walRecord{Op: "txn", InstanceID: req.InstanceID, DelTaskID: req.DeleteTaskID})
		}
		return nil
	}

	now := time.Now().UTC()
	seq := s.nextSeq[req.InstanceID]
	events := make([]Event, 0, len(req.Events))
	for _, e := range req.Events {
		e.Seq = seq
		seq++
		if e.Timestamp.IsZero() {
			e.Timestamp = now
		}
		events = append(events, e)
	}

	return s.append(walRecord{
		Op:         "txn",
		InstanceID: req.InstanceID,
		Events:     events,
		AddTasks:   req.AddTasks,
		DelTaskID:  req.DeleteTaskID,
		Status:     req.Status,
		Result:     req.Result,
		Error:      req.Error,
	})
}

func (s *WALStore) AppendEvents(instanceID string, events []Event, deleteTaskID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	inst, ok := s.instances[instanceID]
	if !ok {
		return ErrInstanceNotFound
	}
	// Late results for a finished workflow are dropped, not errors.
	if inst.Status.Terminal() {
		if deleteTaskID != "" {
			return s.append(walRecord{Op: "txn", InstanceID: instanceID, DelTaskID: deleteTaskID})
		}
		return nil
	}

	now := time.Now().UTC()
	seq := s.nextSeq[instanceID]
	out := make([]Event, 0, len(events))
	for _, e := range events {
		e.Seq = seq
		seq++
		if e.Timestamp.IsZero() {
			e.Timestamp = now
		}
		out = append(out, e)
	}

	// Wake the workflow. The task ID is derived from the instance, so this is
	// a no-op if a workflow task is already pending -- and the optimistic
	// check in CommitWorkflowTask guarantees the in-flight decision will be
	// retried against this new history rather than losing the wakeup.
	wake := Task{
		ID:         workflowTaskID(instanceID),
		Kind:       TaskWorkflow,
		InstanceID: instanceID,
		VisibleAt:  now,
	}
	return s.append(walRecord{
		Op:         "txn",
		InstanceID: instanceID,
		Events:     out,
		AddTasks:   []Task{wake},
		DelTaskID:  deleteTaskID,
	})
}

func (s *WALStore) PollTask(kind TaskKind, lease time.Duration, now time.Time) (*Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var best *Task
	for _, t := range s.tasks {
		if t.Kind != kind || t.VisibleAt.After(now) || t.LockedUntil.After(now) {
			continue
		}
		if best == nil || t.VisibleAt.Before(best.VisibleAt) ||
			(t.VisibleAt.Equal(best.VisibleAt) && t.ID < best.ID) {
			best = t
		}
	}
	if best == nil {
		return nil, nil
	}
	best.LockedUntil = now.Add(lease) // leases stay in memory only
	cp := *best
	return &cp, nil
}

func (s *WALStore) ReleaseTask(taskID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t := s.tasks[taskID]; t != nil {
		t.LockedUntil = time.Time{}
	}
	return nil
}

func (s *WALStore) RescheduleTask(taskID string, visibleAt time.Time, attempt int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.tasks[taskID]; !ok {
		return nil
	}
	return s.append(walRecord{
		Op:        "reschedule",
		TaskID:    taskID,
		VisibleAt: visibleAt.UTC(),
		Attempt:   attempt,
	})
}

func (s *WALStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.f.Close()
}
