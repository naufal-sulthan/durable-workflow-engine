package durable

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
)

// WorkflowFunc and ActivityFunc are the untyped shapes the engine runs.
// User code registers typed functions and generics do the JSON plumbing.
type WorkflowFunc func(*Ctx, json.RawMessage) (any, error)
type ActivityFunc func(context.Context, json.RawMessage) (any, error)

type Registry struct {
	mu         sync.RWMutex
	workflows  map[string]WorkflowFunc
	activities map[string]ActivityFunc
}

func NewRegistry() *Registry {
	return &Registry{
		workflows:  map[string]WorkflowFunc{},
		activities: map[string]ActivityFunc{},
	}
}

// RegisterWorkflow adds a typed workflow. In and Out are marshalled to JSON by
// the engine, so handlers stay free of encoding boilerplate.
func RegisterWorkflow[In, Out any](r *Registry, name string, fn func(*Ctx, In) (Out, error)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.workflows[name] = func(c *Ctx, raw json.RawMessage) (any, error) {
		var in In
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &in); err != nil {
				return nil, fmt.Errorf("decoding input for workflow %q: %w", name, err)
			}
		}
		return fn(c, in)
	}
}

// RegisterActivity adds a typed activity.
func RegisterActivity[In, Out any](r *Registry, name string, fn func(context.Context, In) (Out, error)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.activities[name] = func(ctx context.Context, raw json.RawMessage) (any, error) {
		var in In
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &in); err != nil {
				return nil, NonRetryable(fmt.Errorf("decoding input for activity %q: %w", name, err))
			}
		}
		return fn(ctx, in)
	}
}

func (r *Registry) workflow(name string) (WorkflowFunc, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	f, ok := r.workflows[name]
	return f, ok
}

func (r *Registry) activity(name string) (ActivityFunc, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	f, ok := r.activities[name]
	return f, ok
}

// Execute schedules an activity and waits for its typed result.
func Execute[Out any](c *Ctx, name string, input any, opts ...ActivityOption) (Out, error) {
	return Get[Out](c.Activity(name, input, opts...))
}

// Get waits on a Future and decodes the typed result.
func Get[Out any](f *Future) (Out, error) {
	var out Out
	err := f.Get(&out)
	return out, err
}
