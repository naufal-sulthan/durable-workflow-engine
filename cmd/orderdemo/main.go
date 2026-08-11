package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/naufal-sulthan/durable-workflow-engine"
	"github.com/naufal-sulthan/durable-workflow-engine/orderapp"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	dir, _ := os.MkdirTemp("", "durable-demo-*")
	defer os.RemoveAll(dir)
	walPath := dir + "/engine.wal"

	reg := durable.NewRegistry()
	orderapp.RegisterAll(reg)

	store, err := durable.OpenWALStore(walPath, durable.WALOptions{})
	must(err)
	client := durable.NewClient(store)

	ctx, cancel := context.WithCancel(context.Background())
	worker := durable.NewWorker(store, reg, durable.WorkerOptions{Logger: logger})
	worker.Start(ctx)

	section("1. Happy path: parallel activities, flaky payment retried, signal received")
	_, err = client.StartWorkflow(ctx, durable.StartOptions{
		InstanceID: "order-1001", Workflow: "OrderFulfillment",
	}, orderapp.Order{ID: "1001", CustomerID: "cust-a", Amount: 250, SKU: "kbd-01", Qty: 1})
	must(err)

	// Idempotent start: same ID, no second instance.
	started, err := client.StartWorkflow(ctx, durable.StartOptions{
		InstanceID: "order-1001", Workflow: "OrderFulfillment",
	}, orderapp.Order{ID: "1001"})
	must(err)
	fmt.Printf("   duplicate start created a new instance? %v\n", started)

	time.Sleep(400 * time.Millisecond) // let it get past payment
	must(client.Signal(ctx, "order-1001", "shipment_confirmed", orderapp.Shipment{Tracking: "JNE-99887"}))

	var r1 orderapp.Result
	must(client.Await(ctx, "order-1001", &r1))
	fmt.Printf("   result: %+v\n", r1)

	section("2. Timeout path: warehouse never confirms, saga compensates")
	_, err = client.StartWorkflow(ctx, durable.StartOptions{
		InstanceID: "order-1002", Workflow: "OrderFulfillment",
	}, orderapp.Order{ID: "1002", CustomerID: "cust-b", Amount: 90, SKU: "mouse-7", Qty: 2})
	must(err)
	var r2 orderapp.Result
	must(client.Await(ctx, "order-1002", &r2))
	fmt.Printf("   result: %+v\n", r2)

	section("3. Business failure: invalid order, non-retryable, workflow fails")
	_, err = client.StartWorkflow(ctx, durable.StartOptions{
		InstanceID: "order-1003", Workflow: "OrderFulfillment",
	}, orderapp.Order{ID: "1003", CustomerID: "cust-c", Amount: 0, SKU: "x", Qty: 0})
	must(err)
	err = client.Await(ctx, "order-1003", nil)
	fmt.Printf("   terminal error: %v\n", err)

	section("4. Crash recovery: kill the worker mid-flight, reopen from the WAL")
	_, err = client.StartWorkflow(ctx, durable.StartOptions{
		InstanceID: "order-1004", Workflow: "OrderFulfillment",
	}, orderapp.Order{ID: "1004", CustomerID: "cust-d", Amount: 410, SKU: "dock-2", Qty: 1})
	must(err)
	time.Sleep(120 * time.Millisecond) // in the middle of the saga

	cancel()
	worker.Stop()
	must(store.Close())
	fmt.Println("   worker killed and store closed mid-workflow")

	inst, _ := reopenAndDescribe(walPath, "order-1004")
	fmt.Printf("   state on disk: %s, %d events in history\n", inst.Status, inst.eventCount)

	store2, err := durable.OpenWALStore(walPath, durable.WALOptions{})
	must(err)
	defer store2.Close()
	client2 := durable.NewClient(store2)
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	worker2 := durable.NewWorker(store2, reg, durable.WorkerOptions{Logger: logger})
	worker2.Start(ctx2)
	fmt.Println("   fresh worker started against the recovered log")

	time.Sleep(400 * time.Millisecond)
	must(client2.Signal(ctx2, "order-1004", "shipment_confirmed", orderapp.Shipment{Tracking: "SICEPAT-4412"}))
	var r4 orderapp.Result
	must(client2.Await(ctx2, "order-1004", &r4))
	fmt.Printf("   resumed and finished: %+v\n", r4)

	section("5. The audit trail (order-1002)")
	events, err := client2.History(ctx2, "order-1002")
	must(err)
	for _, e := range events {
		fmt.Printf("   %3d  %-18s cmd=%-3s %s\n", e.Seq, e.Type, dashIf(e.CmdID), detail(e))
	}
}

type described struct {
	durable.Instance
	eventCount int
}

func reopenAndDescribe(path, id string) (described, error) {
	s, err := durable.OpenWALStore(path, durable.WALOptions{})
	if err != nil {
		return described{}, err
	}
	defer s.Close()
	inst, err := s.GetInstance(id)
	if err != nil {
		return described{}, err
	}
	ev, _, _ := s.LoadHistory(id)
	return described{Instance: inst, eventCount: len(ev)}, nil
}

func detail(e durable.Event) string {
	switch {
	case e.Error != "":
		return "error=" + e.Error
	case e.Name != "":
		return "name=" + e.Name
	case len(e.Payload) > 0:
		p := string(e.Payload)
		if len(p) > 60 {
			p = p[:57] + "..."
		}
		return p
	}
	return ""
}

func dashIf(v int64) string {
	if v == 0 {
		return "-"
	}
	return fmt.Sprint(v)
}

func section(s string) { fmt.Printf("\n=== %s ===\n", s) }

func must(err error) {
	if err != nil {
		panic(err)
	}
}
