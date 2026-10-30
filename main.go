package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"
)

func main() {
	cmd := "pool"
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}

	switch cmd {
	case "pool":
		runPool()
	case "pipeline":
		runPipeline()
	case "fanin":
		runFanIn()
	case "rate":
		runRate()
	case "serve":
		if err := Serve(":8080", 3, 5*time.Second); err != nil {
			log.Fatal(err)
		}
	default:
		fmt.Fprintf(os.Stderr, "usage: %s [pool|pipeline|fanin|rate|serve]\n", os.Args[0])
		os.Exit(2)
	}
}

func runPool() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	jobs := make([]Job, 10)
	for i := range jobs {
		jobs[i] = Job{ID: i + 1}
	}
	for _, r := range RunPool(ctx, jobs, 3) {
		fmt.Printf("%2d %-7q %v\n", r.ID, r.Out, r.Err)
	}
}

func runPipeline() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	squares := Stage(ctx, Generate(ctx, 1, 2, 3, 4, 5), func(n int) int { return n * n })
	labels := Stage(ctx, squares, func(n int) string { return fmt.Sprintf("sq=%d", n) })
	for s := range labels {
		fmt.Println(s)
	}
}

func runFanIn() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	merged := Merge(ctx,
		Generate(ctx, "a1", "a2", "a3"),
		Generate(ctx, "b1", "b2"),
		Generate(ctx, "c1", "c2", "c3", "c4"),
	)
	n := 0
	for v := range merged {
		fmt.Println(v)
		n++
	}
	fmt.Println("total", n)
}

func runRate() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()

	fmt.Println("ticker, 1 per 200ms:")
	for v := range Paced(ctx, Generate(ctx, 1, 2, 3, 4, 5), 200*time.Millisecond) {
		fmt.Printf("  %d at %v\n", v, time.Since(start).Round(10*time.Millisecond))
	}

	fmt.Println("token bucket, burst 3, refill 1 per 200ms:")
	start = time.Now()
	b := NewTokenBucket(ctx, 200*time.Millisecond, 3)
	for i := range 6 {
		if err := b.Wait(ctx); err != nil {
			fmt.Println("  ", err)
			return
		}
		fmt.Printf("  %d at %v\n", i+1, time.Since(start).Round(10*time.Millisecond))
	}
}
