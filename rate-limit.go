package main

import (
	"context"
	"time"
)

func Paced[T any](ctx context.Context, in <-chan T, every time.Duration) <-chan T {
	out := make(chan T)
	go func() {
		defer close(out)
		t := time.NewTicker(every)
		defer t.Stop()

		for v := range in {
			select {
			case <-t.C:
			case <-ctx.Done():
				return
			}
			select {
			case out <- v:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out
}

type TokenBucket struct {
	tokens chan struct{}
}

func NewTokenBucket(ctx context.Context, every time.Duration, burst int) *TokenBucket {
	b := &TokenBucket{tokens: make(chan struct{}, burst)}
	for range burst {
		b.tokens <- struct{}{}
	}

	go func() {
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				select {
				case b.tokens <- struct{}{}:
				default:
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	return b
}

func (b *TokenBucket) Wait(ctx context.Context) error {
	select {
	case <-b.tokens:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
