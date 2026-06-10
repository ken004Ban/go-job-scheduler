package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// JobStatus is the lifecycle state of a job.
// A job moves: Queued -> Running -> (Completed | Failed).
type JobStatus string

const (
	StatusQueued    JobStatus = "queued"
	StatusRunning   JobStatus = "running"
	StatusCompleted JobStatus = "completed"
	StatusFailed    JobStatus = "failed"
)

// Job is a unit of work submitted to the scheduler.
// We keep timestamps so the status endpoint can show how long a job
// waited in the queue and how long it took to run.
type Job struct {
	ID          string    `json:"id"`
	Payload     string    `json:"payload"`
	Status      JobStatus `json:"status"`
	SubmittedAt time.Time `json:"submitted_at"`
	StartedAt   time.Time `json:"started_at,omitempty"`
	FinishedAt  time.Time `json:"finished_at,omitempty"`
	Error       string    `json:"error,omitempty"`
}

// Scheduler runs a fixed pool of worker goroutines that pull jobs off a
// buffered channel (the queue) and process them concurrently.
//
// Key Go concepts on display here:
//   - goroutines: each worker is a goroutine started in Start().
//   - channels:   the job queue is a buffered channel; closing it tells
//     every worker to stop once the queue is drained.
//   - sync.RWMutex: protects the shared jobs map from concurrent access.
//   - context:    cancelling the context triggers a graceful shutdown.
type Scheduler struct {
	workerCount int

	queue chan *Job // buffered channel acting as the job queue

	mu   sync.RWMutex    // guards the jobs map below
	jobs map[string]*Job // id -> job, our in-memory status store

	wg     sync.WaitGroup // waits for all workers to finish on shutdown
	closed atomic.Bool    // true once Shutdown has been called
	seq    atomic.Int64   // monotonic counter used to build job IDs
}

// NewScheduler creates a scheduler with the given number of workers and
// a queue that can hold queueSize pending jobs before Submit blocks.
func NewScheduler(workerCount, queueSize int) *Scheduler {
	if workerCount < 1 {
		workerCount = 1
	}
	if queueSize < 1 {
		queueSize = 1
	}
	return &Scheduler{
		workerCount: workerCount,
		queue:       make(chan *Job, queueSize),
		jobs:        make(map[string]*Job),
	}
}

// Start launches the worker goroutines. They run until the queue is
// closed (via Shutdown) or the context is cancelled.
func (s *Scheduler) Start(ctx context.Context) {
	for i := 1; i <= s.workerCount; i++ {
		s.wg.Add(1)
		go s.worker(ctx, i)
	}
}

// Submit registers a new job and places it on the queue.
// It returns an error if the scheduler is shutting down or the queue is full.
func (s *Scheduler) Submit(payload string) (Job, error) {
	if s.closed.Load() {
		return Job{}, fmt.Errorf("scheduler is shutting down")
	}

	id := fmt.Sprintf("job-%d", s.seq.Add(1))
	job := &Job{
		ID:          id,
		Payload:     payload,
		Status:      StatusQueued,
		SubmittedAt: time.Now(),
	}

	// Record the job before queuing so a status lookup right after
	// submission always finds it.
	s.mu.Lock()
	s.jobs[id] = job
	s.mu.Unlock()

	// Non-blocking send: if the queue is full we reject rather than
	// hang the HTTP request. This is a deliberate back-pressure choice.
	select {
	case s.queue <- job:
		return s.snapshot(id), nil
	default:
		s.mu.Lock()
		job.Status = StatusFailed
		job.Error = "queue full"
		s.mu.Unlock()
		return s.snapshot(id), fmt.Errorf("queue full, try again later")
	}
}

// snapshot returns a value copy of a job taken under the read lock.
// Returning copies (never the stored pointer) is what keeps readers
// race-free while workers mutate jobs in place.
func (s *Scheduler) snapshot(id string) Job {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return *s.jobs[id]
}

// Get returns a race-safe copy of a single job.
func (s *Scheduler) Get(id string) (Job, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	job, ok := s.jobs[id]
	if !ok {
		return Job{}, false
	}
	return *job, true
}

// List returns copies of all jobs the scheduler knows about.
func (s *Scheduler) List() []Job {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Job, 0, len(s.jobs))
	for _, j := range s.jobs {
		out = append(out, *j)
	}
	return out
}

// Shutdown stops accepting new jobs, closes the queue, and waits for
// in-flight jobs to finish so nothing is lost mid-process.
func (s *Scheduler) Shutdown() {
	if s.closed.Swap(true) {
		return // already shutting down
	}
	close(s.queue)
	s.wg.Wait()
}

// worker is the body of each worker goroutine. It ranges over the queue
// channel; the loop ends automatically when the channel is closed and
// drained, which is how Shutdown unwinds the pool cleanly.
func (s *Scheduler) worker(ctx context.Context, id int) {
	defer s.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return // context cancelled: stop promptly
		case job, ok := <-s.queue:
			if !ok {
				return // queue closed and drained
			}
			s.process(job)
		}
	}
}

// process runs a single job. Here the "work" is simulated, but this is
// the seam where real work (running a command, calling a service,
// transforming data) would plug in.
func (s *Scheduler) process(job *Job) {
	s.mu.Lock()
	job.Status = StatusRunning
	job.StartedAt = time.Now()
	s.mu.Unlock()

	// Simulated work. A payload of "fail" lets us exercise the error path.
	err := doWork(job.Payload)

	s.mu.Lock()
	job.FinishedAt = time.Now()
	if err != nil {
		job.Status = StatusFailed
		job.Error = err.Error()
	} else {
		job.Status = StatusCompleted
	}
	s.mu.Unlock()
}

// doWork stands in for actual job execution.
func doWork(payload string) error {
	time.Sleep(200 * time.Millisecond) // pretend the task takes time
	if payload == "fail" {
		return fmt.Errorf("job intentionally failed")
	}
	return nil
}
