package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// api wraps the scheduler with HTTP handlers.
type api struct {
	sched *Scheduler
}

// submitRequest is the JSON body accepted by POST /jobs.
type submitRequest struct {
	Payload string `json:"payload"`
}

func (a *api) routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", a.handleHealth)
	mux.HandleFunc("POST /jobs", a.handleSubmit)
	mux.HandleFunc("GET /jobs", a.handleList)
	mux.HandleFunc("GET /jobs/{id}", a.handleGet)
	return mux
}

func (a *api) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// handleSubmit queues a new job and returns it with a 202 Accepted,
// the correct status code for "received, will process asynchronously".
func (a *api) handleSubmit(w http.ResponseWriter, r *http.Request) {
	var req submitRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.Payload) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "payload is required"})
		return
	}
	job, err := a.sched.Submit(req.Payload)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusAccepted, job)
}

func (a *api) handleGet(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	job, ok := a.sched.Get(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "job not found"})
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (a *api) handleList(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, a.sched.List())
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// envInt reads an integer from an environment variable with a fallback,
// so workers/queue size/port are configurable at deploy time.
func envInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func main() {
	workers := envInt("WORKERS", 4)
	queueSize := envInt("QUEUE_SIZE", 100)
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	// Root context cancelled on SIGINT/SIGTERM for graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	sched := NewScheduler(workers, queueSize)
	sched.Start(ctx)

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           (&api{sched: sched}).routes(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("job scheduler listening on :%s (workers=%d, queue=%d)", port, workers, queueSize)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	<-ctx.Done() // block until a shutdown signal arrives
	log.Println("shutting down: draining in-flight jobs...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx) // stop accepting HTTP requests
	sched.Shutdown()              // close queue and wait for workers
	log.Println("clean shutdown complete")
}
