package main

import (
	"context"
	"time"
)

// schedule records arrivals independently of generation and durable writes.
// Two pending slots absorb brief stalls while limiting catch-up after a pause.
// Dropped ticks and a full slot queue reduce actual offered rate.
func schedule(ctx context.Context, duration, gap time.Duration) <-chan time.Time {
	slots := make(chan time.Time, 2)
	ticker := time.NewTicker(gap)
	end := time.NewTimer(duration)
	maxSlots := duration / gap
	go func() {
		defer close(slots)
		defer ticker.Stop()
		defer end.Stop()
		var delivered time.Duration
		for delivered < maxSlots {
			select {
			case <-ctx.Done():
				return
			case <-end.C:
				return
			case arrival := <-ticker.C:
				select {
				case slots <- arrival:
					delivered++
				default:
				}
			}
		}
	}()
	return slots
}
