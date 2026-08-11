// Command webui serves a live dashboard for the durable workflow engine: it
// runs the OrderFulfillment sample workflow (see orderapp) behind a worker
// and exposes an HTTP API + embedded web UI to start orders, watch them
// progress in real time, signal them, and inspect their event history.
package main

import (
	"context"
	"embed"
	"flag"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/naufal-sulthan/durable-workflow-engine"
	"github.com/naufal-sulthan/durable-workflow-engine/orderapp"
)

//go:embed web
var webFS embed.FS

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	data := flag.String("data", "webui-data/engine.wal", "path to the WAL file")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	if dir := filepath.Dir(*data); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			logger.Error("creating data dir", "err", err)
			os.Exit(1)
		}
	}

	store, err := durable.OpenWALStore(*data, durable.WALOptions{})
	if err != nil {
		logger.Error("opening store", "err", err)
		os.Exit(1)
	}
	defer store.Close()

	reg := durable.NewRegistry()
	orderapp.RegisterAll(reg)
	client := durable.NewClient(store)

	ctx, cancel := context.WithCancel(context.Background())
	worker := durable.NewWorker(store, reg, durable.WorkerOptions{Logger: logger})
	worker.Start(ctx)

	static, err := fs.Sub(webFS, "web")
	if err != nil {
		logger.Error("mounting embedded web assets", "err", err)
		os.Exit(1)
	}

	api := &api{client: client, log: logger}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/instances", api.listInstances)
	mux.HandleFunc("POST /api/instances", api.startInstance)
	mux.HandleFunc("GET /api/instances/{id}", api.getInstance)
	mux.HandleFunc("POST /api/instances/{id}/signal", api.signalInstance)
	mux.HandleFunc("GET /api/stream", api.stream)
	mux.Handle("/", http.FileServer(http.FS(static)))

	srv := &http.Server{Addr: *addr, Handler: mux}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-stop
		logger.Info("shutting down")
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelShutdown()
		_ = srv.Shutdown(shutdownCtx)
		cancel()
		worker.Stop()
	}()

	logger.Info("listening", "url", "http://localhost"+*addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Error("server error", "err", err)
		os.Exit(1)
	}
}
