package worker

import (
	"context"
	"log/slog"
	"time"
)

func Wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func Poll(ctx context.Context, name string, work func(context.Context) (bool, error)) {
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		progress, err := work(attempt)
		cancel()
		switch {
		case err != nil:
			if ctx.Err() == nil {
				slog.Warn("background operation will retry", "worker", name, "error", err)
			}
			Wait(ctx, time.Second)
		case !progress:
			Wait(ctx, 100*time.Millisecond)
		}
	}
}
