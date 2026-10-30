package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

type Job struct {
	ID int
}

type Result struct {
	ID  int
	Out string
	Err error
}

func process(ctx context.Context, job Job) (string, error) {
	select {
	case <-time.After(time.Duration(job.ID) * time.Second):
		if job.ID == 7 {
			return "", fmt.Errorf("error processing job %d", job.ID)
		}
		return fmt.Sprintf("processed job %d", job.ID), nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func RunPool(ctx context.Context, jobs []Job, workerCount int) []Result {
	results := make([]Result, len(jobs))
	sem := make(chan struct{}, workerCount)
	var wg sync.WaitGroup

	for i, j := range jobs {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			results[i] = Result{ID: j.ID, Out: "", Err: ctx.Err()}
			continue
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()

			out, err := process(ctx, j)
			results[i] = Result{ID: j.ID, Out: out, Err: err}
		}()
	}

	wg.Wait()
	return results
}
