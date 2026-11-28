package engine

import (
	"context"
	"sync"
	"time"
)

// AIMDLimiter coordinates per-provider concurrency and rate-limit cooldowns across workers.
type AIMDLimiter struct {
	mu            sync.Mutex
	maxLimit      int
	curLimit      int
	inFlight      int
	successStreak int
	cooldownUntil time.Time
	notify        chan struct{}
}

// NewAIMDLimiter creates an Additive-Increase Multiplicative-Decrease concurrency limiter.
func NewAIMDLimiter(maxLimit int) *AIMDLimiter {
	if maxLimit < 1 {
		maxLimit = 1
	}
	return &AIMDLimiter{
		maxLimit: maxLimit,
		curLimit: maxLimit,
		notify:   make(chan struct{}),
	}
}

// Acquire blocks until a concurrency slot is available and any active cooldown has elapsed.
func (l *AIMDLimiter) Acquire(ctx context.Context) error {
	for {
		l.mu.Lock()
		now := time.Now()
		wait := l.cooldownUntil.Sub(now)
		if wait <= 0 && l.inFlight < l.curLimit {
			l.inFlight++
			l.mu.Unlock()
			return nil
		}
		ch := l.notify
		l.mu.Unlock()

		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			case <-ch:
				timer.Stop()
			}
			continue
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

// Release frees an acquired concurrency slot.
func (l *AIMDLimiter) Release() {
	l.mu.Lock()
	if l.inFlight > 0 {
		l.inFlight--
	}
	l.broadcastLocked()
	l.mu.Unlock()
}

// OnRateLimit halves concurrency (min 1) and enforces a shared cooldown honoring retryAfter.
func (l *AIMDLimiter) OnRateLimit(retryAfter time.Duration) {
	if retryAfter <= 0 {
		retryAfter = time.Second
	}
	l.mu.Lock()
	if l.curLimit > 1 {
		l.curLimit = max(1, l.curLimit/2)
	}
	l.successStreak = 0
	until := time.Now().Add(retryAfter)
	if until.After(l.cooldownUntil) {
		l.cooldownUntil = until
	}
	l.broadcastLocked()
	l.mu.Unlock()
}

// OnSuccess gradually restores concurrency after sustained successful requests.
func (l *AIMDLimiter) OnSuccess() {
	l.mu.Lock()
	l.successStreak++
	threshold := max(4, l.curLimit*2)
	if l.successStreak >= threshold && l.curLimit < l.maxLimit {
		l.curLimit++
		l.successStreak = 0
		l.broadcastLocked()
	}
	l.mu.Unlock()
}

// Limit returns the current dynamic concurrency limit (useful for diagnostics/tests).
func (l *AIMDLimiter) Limit() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.curLimit
}

func (l *AIMDLimiter) broadcastLocked() {
	close(l.notify)
	l.notify = make(chan struct{})
}
