package main

import (
	"context"
	"sync"
	"testing"
	"time"
)

// waitForStatus polls a job until it reaches want or the timeout elapses.
func waitForStatus(t *testing.T, s *Scheduler, id string, want JobStatus) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if job, ok := s.Get(id); ok && job.Status == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("job %s did not reach status %q in time", id, want)
}

func TestJobCompletes(t *testing.T) {
	s := NewScheduler(2, 10)
	s.Start(context.Background())
	defer s.Shutdown()

	job, err := s.Submit("hello")
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}
	if job.Status != StatusQueued {
		t.Fatalf("expected queued on submit, got %q", job.Status)
	}
	waitForStatus(t, s, job.ID, StatusCompleted)
}

func TestJobFailsOnFailPayload(t *testing.T) {
	s := NewScheduler(1, 10)
	s.Start(context.Background())
	defer s.Shutdown()

	job, _ := s.Submit("fail")
	waitForStatus(t, s, job.ID, StatusFailed)

	got, _ := s.Get(job.ID)
	if got.Error == "" {
		t.Fatal("expected an error message on a failed job")
	}
}

// TestConcurrentSubmissions checks the worker pool processes many jobs
// submitted from many goroutines without races or lost jobs.
// Run with: go test -race
func TestConcurrentSubmissions(t *testing.T) {
	s := NewScheduler(4, 200)
	s.Start(context.Background())
	defer s.Shutdown()

	const n = 100
	var wg sync.WaitGroup
	ids := make([]string, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if job, err := s.Submit("work"); err == nil {
				ids[i] = job.ID
			}
		}(i)
	}
	wg.Wait()

	for _, id := range ids {
		if id != "" {
			waitForStatus(t, s, id, StatusCompleted)
		}
	}
}
