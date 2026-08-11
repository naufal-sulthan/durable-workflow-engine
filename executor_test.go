package durable

import (
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"
)

func runTask(history []Event, fn WorkflowFunc) ([]Command, error) {
	inst := Instance{ID: "i-1", Workflow: "w", Input: json.RawMessage(`null`)}
	return newCtx(inst, history, fn, slog.New(discardHandler{})).execute()
}

func scheduled(cmdID int64, name string) Event {
	return Event{Type: EventActivityScheduled, CmdID: cmdID, Name: name}
}

func completed(cmdID int64, name string, payload string) Event {
	return Event{Type: EventActivityCompleted, CmdID: cmdID, Name: name, Payload: json.RawMessage(payload)}
}

// A workflow with no history should emit its first command and then block.
func TestFirstTaskEmitsCommand(t *testing.T) {
	cmds, err := runTask(nil, func(c *Ctx, _ json.RawMessage) (any, error) {
		var out string
		return nil, c.Activity("Greet", "hi").Get(&out)
	})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(cmds) != 1 || cmds[0].Type != CommandScheduleActivity || cmds[0].Name != "Greet" {
		t.Fatalf("unexpected commands: %+v", cmds)
	}
}

// Replaying against a history that already holds the result must fast-forward
// straight through the activity call and complete the workflow.
func TestReplayFastForwards(t *testing.T) {
	history := []Event{scheduled(0, "Greet"), completed(0, "Greet", `"halo"`)}
	cmds, err := runTask(history, func(c *Ctx, _ json.RawMessage) (any, error) {
		var out string
		if err := c.Activity("Greet", "hi").Get(&out); err != nil {
			return nil, err
		}
		return out + " dunia", nil
	})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(cmds) != 1 || cmds[0].Type != CommandComplete {
		t.Fatalf("expected completion, got %+v", cmds)
	}
	if string(cmds[0].Result) != `"halo dunia"` {
		t.Fatalf("unexpected result: %s", cmds[0].Result)
	}
}

// Two activities scheduled before either is awaited must both be emitted in
// the same task -- that is what makes them run in parallel.
func TestParallelScheduling(t *testing.T) {
	cmds, err := runTask(nil, func(c *Ctx, _ json.RawMessage) (any, error) {
		f1 := c.Activity("A", nil)
		f2 := c.Activity("B", nil)
		_ = f1.Get(nil)
		_ = f2.Get(nil)
		return nil, nil
	})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(cmds) != 2 || cmds[0].Name != "A" || cmds[1].Name != "B" {
		t.Fatalf("expected A and B scheduled together, got %+v", cmds)
	}
}

// Changing workflow code so it issues a different command at the same
// position must be caught, not silently corrupt the run.
func TestNondeterminismDetected(t *testing.T) {
	history := []Event{scheduled(0, "OldActivity")}
	_, err := runTask(history, func(c *Ctx, _ json.RawMessage) (any, error) {
		return nil, c.Activity("NewActivity", nil).Get(nil)
	})
	var nd *NondeterminismError
	if !errors.As(err, &nd) {
		t.Fatalf("expected NondeterminismError, got %v", err)
	}
	if nd.Expected != "OldActivity" || nd.Actual != "NewActivity" {
		t.Fatalf("unexpected detail: %+v", nd)
	}
}

// A side effect is executed once and recorded; on replay the recorded value
// is reused even though the function would return something different.
func TestSideEffectRecordedOnce(t *testing.T) {
	calls := 0
	fn := func(c *Ctx, _ json.RawMessage) (any, error) {
		v := SideEffect(c, func() string {
			calls++
			return "generated"
		})
		return v, nil
	}

	cmds, err := runTask(nil, fn)
	if err != nil {
		t.Fatalf("first run: %v", err)
	}
	if calls != 1 {
		t.Fatalf("expected 1 call, got %d", calls)
	}
	var recorded json.RawMessage
	for _, c := range cmds {
		if c.Type == CommandRecordSideEffect {
			recorded = c.Result
		}
	}
	if string(recorded) != `"generated"` {
		t.Fatalf("side effect not recorded: %s", recorded)
	}

	// Replay with the recorded value; fn must not run the closure again.
	history := []Event{{Type: EventSideEffect, CmdID: 0, Payload: recorded}}
	cmds, err = runTask(history, fn)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if calls != 1 {
		t.Fatalf("closure re-executed on replay: %d calls", calls)
	}
	if string(cmds[len(cmds)-1].Result) != `"generated"` {
		t.Fatalf("replay produced a different value: %s", cmds[len(cmds)-1].Result)
	}
}

// A signal that arrived before the workflow asked for it must be queued.
func TestSignalQueuedBeforeReceive(t *testing.T) {
	history := []Event{{Type: EventSignalReceived, Name: "approve", Payload: json.RawMessage(`{"by":"budi"}`)}}
	cmds, err := runTask(history, func(c *Ctx, _ json.RawMessage) (any, error) {
		var got struct {
			By string `json:"by"`
		}
		if err := c.ReceiveSignal("approve", &got); err != nil {
			return nil, err
		}
		return got.By, nil
	})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if cmds[0].Type != CommandComplete || string(cmds[0].Result) != `"budi"` {
		t.Fatalf("unexpected: %+v", cmds)
	}
}

// Waiting on a signal forever is legitimate and must not look like a deadlock.
func TestBlockedOnSignalIsNotDeadlock(t *testing.T) {
	_, err := runTask(nil, func(c *Ctx, _ json.RawMessage) (any, error) {
		return nil, c.ReceiveSignal("never", nil)
	})
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
}

// Blocking with nothing outstanding is a real deadlock and must be reported.
func TestDeadlockDetected(t *testing.T) {
	_, err := runTask(nil, func(c *Ctx, _ json.RawMessage) (any, error) {
		c.Select().Wait() // no branches: can never become ready
		return nil, nil
	})
	if !errors.Is(err, ErrDeadlock) {
		t.Fatalf("expected ErrDeadlock, got %v", err)
	}
}

// The selector must take the timer branch once the timer has fired.
func TestSelectorTimerBranch(t *testing.T) {
	history := []Event{
		{Type: EventTimerStarted, CmdID: 0, FireAt: time.Now()},
		{Type: EventTimerFired, CmdID: 0},
	}
	cmds, err := runTask(history, func(c *Ctx, _ json.RawMessage) (any, error) {
		picked := ""
		c.Select().
			OnTimeout(time.Second, func() { picked = "timeout" }).
			OnSignal("go", func(json.RawMessage) { picked = "signal" }).
			Wait()
		return picked, nil
	})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if string(cmds[0].Result) != `"timeout"` {
		t.Fatalf("expected timeout branch, got %s", cmds[0].Result)
	}
}

// A signal that is already queued must win over a timer that has not fired.
func TestSelectorSignalWins(t *testing.T) {
	history := []Event{
		{Type: EventTimerStarted, CmdID: 0, FireAt: time.Now().Add(time.Hour)},
		{Type: EventSignalReceived, Name: "go", Payload: json.RawMessage(`1`)},
	}
	cmds, err := runTask(history, func(c *Ctx, _ json.RawMessage) (any, error) {
		picked := ""
		c.Select().
			OnTimeout(time.Hour, func() { picked = "timeout" }).
			OnSignal("go", func(json.RawMessage) { picked = "signal" }).
			Wait()
		return picked, nil
	})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if string(cmds[0].Result) != `"signal"` {
		t.Fatalf("expected signal branch, got %s", cmds[0].Result)
	}
}

// An error returned by user code is a business failure: the workflow fails,
// the task does not.
func TestBusinessErrorFailsWorkflow(t *testing.T) {
	cmds, err := runTask(nil, func(c *Ctx, _ json.RawMessage) (any, error) {
		return nil, errors.New("stok habis")
	})
	if err != nil {
		t.Fatalf("task should not error: %v", err)
	}
	if cmds[0].Type != CommandFail || cmds[0].Error != "stok habis" {
		t.Fatalf("unexpected: %+v", cmds)
	}
}

// A panic is an infrastructure failure: the task errors so it can be retried
// after a fix is deployed, and the workflow is left running.
func TestPanicIsInfrastructureError(t *testing.T) {
	_, err := runTask(nil, func(c *Ctx, _ json.RawMessage) (any, error) {
		panic("bug in workflow code")
	})
	if err == nil {
		t.Fatal("expected an error from the panicking workflow")
	}
}
