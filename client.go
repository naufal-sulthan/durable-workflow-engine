package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Client is the outside world's handle on the engine.
type Client struct{ store Store }

func NewClient(store Store) *Client { return &Client{store: store} }

type StartOptions struct {
	// InstanceID doubles as the idempotency key. Derive it from a business
	// identifier ("order-1043") and starting twice is a no-op instead of a
	// duplicate charge.
	InstanceID string
	Workflow   string
}

// StartWorkflow creates an instance. started is false when the ID already
// existed, which is a success, not an error.
func (c *Client) StartWorkflow(_ context.Context, opts StartOptions, input any) (started bool, err error) {
	if opts.InstanceID == "" || opts.Workflow == "" {
		return false, errors.New("durable: InstanceID and Workflow are required")
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return false, fmt.Errorf("marshalling workflow input: %w", err)
	}
	now := time.Now().UTC()
	return c.store.CreateInstance(
		Instance{
			ID:        opts.InstanceID,
			Workflow:  opts.Workflow,
			Input:     raw,
			Status:    StatusRunning,
			CreatedAt: now,
			UpdatedAt: now,
		},
		Event{Type: EventWorkflowStarted, Name: opts.Workflow, Payload: raw, Timestamp: now},
	)
}

// Signal delivers an external event to a running workflow.
func (c *Client) Signal(_ context.Context, instanceID, name string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshalling signal %q: %w", name, err)
	}
	return c.store.AppendEvents(instanceID, []Event{{
		Type: EventSignalReceived, Name: name, Payload: raw,
	}}, "")
}

func (c *Client) Describe(_ context.Context, instanceID string) (Instance, error) {
	return c.store.GetInstance(instanceID)
}

func (c *Client) History(_ context.Context, instanceID string) ([]Event, error) {
	ev, _, err := c.store.LoadHistory(instanceID)
	return ev, err
}

func (c *Client) List(_ context.Context) ([]Instance, error) {
	return c.store.ListInstances()
}

// Await polls until the workflow reaches a terminal state, then decodes its
// result. A failed workflow returns its business error.
func (c *Client) Await(ctx context.Context, instanceID string, out any) error {
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		inst, err := c.store.GetInstance(instanceID)
		if err != nil {
			return err
		}
		switch inst.Status {
		case StatusCompleted:
			if out != nil && len(inst.Result) > 0 {
				return json.Unmarshal(inst.Result, out)
			}
			return nil
		case StatusFailed:
			return fmt.Errorf("workflow %s failed: %s", instanceID, inst.Error)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
