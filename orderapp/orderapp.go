// Package orderapp is the order-fulfillment sample domain shared by the CLI
// demo (cmd/orderdemo) and the web dashboard (cmd/webui). It exists so both
// entry points drive the exact same workflow instead of two copies drifting
// apart.
package orderapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/naufal-sulthan/durable-workflow-engine"
)

// ---------------------------------------------------------------------------
// Domain
// ---------------------------------------------------------------------------

type Order struct {
	ID         string  `json:"id"`
	CustomerID string  `json:"customer_id"`
	Amount     float64 `json:"amount"`
	SKU        string  `json:"sku"`
	Qty        int     `json:"qty"`
}

type Reservation struct {
	ID  string `json:"id"`
	SKU string `json:"sku"`
	Qty int    `json:"qty"`
}

type Charge struct {
	ID     string  `json:"id"`
	Amount float64 `json:"amount"`
}

type FraudScore struct {
	Score float64 `json:"score"`
}

type Shipment struct {
	Tracking string `json:"tracking"`
}

type Result struct {
	Outcome     string `json:"outcome"`
	ChargeID    string `json:"charge_id,omitempty"`
	Tracking    string `json:"tracking,omitempty"`
	Compensated bool   `json:"compensated,omitempty"`
}

type empty struct{}

// ---------------------------------------------------------------------------
// The workflow
//
// Read it as ordinary sequential code. Every line survives a process restart:
// if the machine dies at any point, a new worker replays the history and
// carries on from the same place.
// ---------------------------------------------------------------------------

func OrderFulfillment(ctx *durable.Ctx, order Order) (Result, error) {
	log := ctx.Logger()

	// A stable idempotency key, recorded once and reused on every replay.
	idemKey := durable.SideEffect(ctx, func() string {
		return fmt.Sprintf("idem-%s-%d", order.ID, time.Now().UnixNano())
	})
	log.Info("order received", "amount", order.Amount, "idem", idemKey)

	if _, err := durable.Execute[empty](ctx, "ValidateOrder", order); err != nil {
		return Result{Outcome: "rejected"}, err
	}

	// Two independent activities, in parallel: schedule both, then wait.
	fReserve := ctx.Activity("ReserveInventory", order)
	fFraud := ctx.Activity("CheckFraud", order)

	reservation, err := durable.Get[Reservation](fReserve)
	if err != nil {
		return Result{Outcome: "out_of_stock"}, err
	}
	fraud, err := durable.Get[FraudScore](fFraud)
	if err != nil {
		return Result{Outcome: "fraud_check_failed"}, err
	}
	if fraud.Score > 0.9 {
		_, _ = durable.Execute[empty](ctx, "ReleaseInventory", reservation)
		return Result{Outcome: "fraud_blocked", Compensated: true}, nil
	}

	// Payment is flaky; the retry policy is declared at the call site.
	charge, err := durable.Execute[Charge](ctx, "ChargePayment",
		map[string]any{"order": order, "idem": idemKey},
		durable.WithRetry(durable.RetryPolicy{
			MaxAttempts:        5,
			InitialInterval:    50 * time.Millisecond,
			BackoffCoefficient: 2,
		}),
		durable.WithTimeout(2*time.Second),
	)
	if err != nil {
		_, _ = durable.Execute[empty](ctx, "ReleaseInventory", reservation)
		return Result{Outcome: "payment_failed", Compensated: true}, err
	}
	log.Info("charged", "charge", charge.ID)

	// Wait for the warehouse, but not forever. Whichever happens first wins.
	var shipment Shipment
	timedOut := false
	ctx.Select().
		OnSignal("shipment_confirmed", func(raw json.RawMessage) {
			_ = json.Unmarshal(raw, &shipment)
		}).
		OnTimeout(1500*time.Millisecond, func() {
			timedOut = true
		}).
		Wait()

	if timedOut {
		// Saga compensation, in reverse order of the forward path.
		log.Warn("warehouse never confirmed, compensating")
		_, _ = durable.Execute[empty](ctx, "RefundPayment", charge)
		_, _ = durable.Execute[empty](ctx, "ReleaseInventory", reservation)
		return Result{Outcome: "cancelled_timeout", ChargeID: charge.ID, Compensated: true}, nil
	}

	if _, err := durable.Execute[empty](ctx, "SendReceipt",
		map[string]any{"customer": order.CustomerID, "charge": charge.ID}); err != nil {
		// A receipt is not worth unwinding a successful order.
		log.Warn("receipt failed, ignoring", "err", err)
	}

	return Result{Outcome: "fulfilled", ChargeID: charge.ID, Tracking: shipment.Tracking}, nil
}

// ---------------------------------------------------------------------------
// Activities
// ---------------------------------------------------------------------------

// paymentAttempts makes the demo reproducible: the first attempt for an order
// always fails, the second succeeds. Stands in for a flaky PSP.
var paymentAttempts sync.Map

// RegisterAll registers the OrderFulfillment workflow and all its activities
// on r. Call once per registry, shared by every entry point that wants to
// run this workflow.
func RegisterAll(r *durable.Registry) {
	durable.RegisterWorkflow(r, "OrderFulfillment", OrderFulfillment)

	durable.RegisterActivity(r, "ValidateOrder",
		func(_ context.Context, o Order) (empty, error) {
			if o.Amount <= 0 || o.Qty <= 0 {
				// Bad input never gets better by retrying.
				return empty{}, durable.NonRetryable(errors.New("invalid order: amount and qty must be positive"))
			}
			return empty{}, nil
		})

	durable.RegisterActivity(r, "ReserveInventory",
		func(_ context.Context, o Order) (Reservation, error) {
			time.Sleep(30 * time.Millisecond)
			return Reservation{ID: "res-" + o.ID, SKU: o.SKU, Qty: o.Qty}, nil
		})

	durable.RegisterActivity(r, "CheckFraud",
		func(_ context.Context, o Order) (FraudScore, error) {
			time.Sleep(20 * time.Millisecond)
			if o.Amount > 5000 {
				return FraudScore{Score: 0.95}, nil
			}
			return FraudScore{Score: 0.05}, nil
		})

	durable.RegisterActivity(r, "ChargePayment",
		func(_ context.Context, in struct {
			Order Order  `json:"order"`
			Idem  string `json:"idem"`
		}) (Charge, error) {
			n, _ := paymentAttempts.LoadOrStore(in.Idem, new(int))
			c := n.(*int)
			*c++
			if *c == 1 {
				return Charge{}, errors.New("payment gateway timeout")
			}
			return Charge{ID: "ch-" + in.Order.ID, Amount: in.Order.Amount}, nil
		})

	durable.RegisterActivity(r, "RefundPayment",
		func(_ context.Context, c Charge) (empty, error) { return empty{}, nil })

	durable.RegisterActivity(r, "ReleaseInventory",
		func(_ context.Context, r Reservation) (empty, error) { return empty{}, nil })

	durable.RegisterActivity(r, "SendReceipt",
		func(_ context.Context, in map[string]any) (empty, error) { return empty{}, nil })
}
