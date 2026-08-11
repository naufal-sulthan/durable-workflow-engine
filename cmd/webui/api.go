package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"time"

	"github.com/naufal-sulthan/durable-workflow-engine"
	"github.com/naufal-sulthan/durable-workflow-engine/orderapp"
)

type api struct {
	client *durable.Client
	log    *slog.Logger
}

// instanceDetail is what GET /api/instances/{id} returns: the instance
// itself plus its full deterministic event history.
type instanceDetail struct {
	durable.Instance
	History []durable.Event `json:"history"`
}

func (a *api) listInstances(w http.ResponseWriter, r *http.Request) {
	instances, err := a.client.List(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	sort.Slice(instances, func(i, j int) bool {
		return instances[i].CreatedAt.After(instances[j].CreatedAt)
	})
	writeJSON(w, http.StatusOK, instances)
}

func (a *api) getInstance(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	inst, err := a.client.Describe(r.Context(), id)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	history, err := a.client.History(r.Context(), id)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, instanceDetail{Instance: inst, History: history})
}

// newOrderRequest is the body of POST /api/instances: enough fields to start
// an OrderFulfillment instance from the "New Order" form.
type newOrderRequest struct {
	CustomerID string  `json:"customer_id"`
	Amount     float64 `json:"amount"`
	SKU        string  `json:"sku"`
	Qty        int     `json:"qty"`
}

func (a *api) startInstance(w http.ResponseWriter, r *http.Request) {
	var req newOrderRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("decoding request: %w", err))
		return
	}
	id := fmt.Sprintf("order-%d", time.Now().UnixNano())
	order := orderapp.Order{
		ID:         id,
		CustomerID: req.CustomerID,
		Amount:     req.Amount,
		SKU:        req.SKU,
		Qty:        req.Qty,
	}
	started, err := a.client.StartWorkflow(r.Context(), durable.StartOptions{
		InstanceID: id,
		Workflow:   "OrderFulfillment",
	}, order)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"id": id, "started": started})
}

// signalRequest is the body of POST /api/instances/{id}/signal.
type signalRequest struct {
	Name    string          `json:"name"`
	Payload json.RawMessage `json:"payload"`
}

func (a *api) signalInstance(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req signalRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("decoding request: %w", err))
		return
	}
	if req.Name == "" {
		writeError(w, http.StatusBadRequest, errors.New("signal name is required"))
		return
	}
	if err := a.client.Signal(r.Context(), id, req.Name, req.Payload); err != nil {
		writeStoreError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// stream is a Server-Sent Events endpoint: every 500ms, while the client
// stays connected, it pushes the current instance list as one JSON event.
func (a *api) stream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, errors.New("streaming unsupported"))
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	push := func() bool {
		instances, err := a.client.List(r.Context())
		if err != nil {
			return true
		}
		sort.Slice(instances, func(i, j int) bool {
			return instances[i].CreatedAt.After(instances[j].CreatedAt)
		})
		raw, err := json.Marshal(instances)
		if err != nil {
			return true
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", raw); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}

	if !push() {
		return
	}
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			if !push() {
				return
			}
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

func writeStoreError(w http.ResponseWriter, err error) {
	if errors.Is(err, durable.ErrInstanceNotFound) {
		writeError(w, http.StatusNotFound, err)
		return
	}
	writeError(w, http.StatusInternalServerError, err)
}
