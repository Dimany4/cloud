// Copyright 2025 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package datastore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"hanzo.ai/cloud/sdk/breaker"
)

// BreakerConfig tunes the shared ClickHouse / datastore availability circuit
// breaker so overloaded or unreachable OLAP peers fail fast across event
// ingestion, o11y telemetry, and audit mirroring rather than piling up concurrent
// query storms and log spam.
type BreakerConfig struct {
	BaseCooldown time.Duration
	MaxCooldown  time.Duration
	ProbeTimeout time.Duration
	JitterRatio  float64
	LogInterval  time.Duration
	Now          func() time.Time
}

func defaultBreakerConfig() BreakerConfig {
	return BreakerConfig{
		BaseCooldown: 1 * time.Second,
		MaxCooldown:  30 * time.Second,
		ProbeTimeout: 30 * time.Second,
		JitterRatio:  0.25,
		LogInterval:  10 * time.Second,
		Now:          time.Now,
	}
}

// ErrBreakerOpen indicates a datastore write was short-circuited while the
// shared availability breaker is cooling down.
type ErrBreakerOpen struct {
	Wait time.Duration
}

func (e *ErrBreakerOpen) Error() string {
	return fmt.Sprintf("datastore breaker open: cooling down for %s", e.Wait.Round(time.Millisecond))
}

// Breaker coordinates shared datastore availability across subsystems on top
// of the single canonical cloud.Breaker state machine.
type Breaker struct {
	core *breaker.Breaker
	cfg  BreakerConfig

	mu         sync.Mutex
	lastLog    time.Time
	suppressed int64
}

// NewBreaker constructs a datastore availability circuit breaker.
func NewBreaker(cfg BreakerConfig) *Breaker {
	def := defaultBreakerConfig()
	if cfg.BaseCooldown <= 0 {
		cfg.BaseCooldown = def.BaseCooldown
	}
	if cfg.MaxCooldown < cfg.BaseCooldown {
		cfg.MaxCooldown = max(def.MaxCooldown, cfg.BaseCooldown)
	}
	if cfg.ProbeTimeout <= 0 {
		cfg.ProbeTimeout = def.ProbeTimeout
	}
	if cfg.JitterRatio < 0 || cfg.JitterRatio > 0.9 {
		cfg.JitterRatio = def.JitterRatio
	}
	if cfg.LogInterval <= 0 {
		cfg.LogInterval = def.LogInterval
	}
	if cfg.Now == nil {
		cfg.Now = def.Now
	}
	return &Breaker{
		cfg: cfg,
		core: breaker.New(breaker.Config{
			Threshold:         1,
			BaseCooldown:      cfg.BaseCooldown,
			MaxCooldown:       cfg.MaxCooldown,
			MinCooldown:       100 * time.Millisecond,
			ProbeTimeout:      cfg.ProbeTimeout,
			HalfOpenRetryWait: 250 * time.Millisecond,
			JitterRatio:       cfg.JitterRatio,
			MaxShift:          10,
			Now:               cfg.Now,
		}),
	}
}

var sharedBreaker = NewBreaker(defaultBreakerConfig())

// DefaultBreaker returns the process-wide shared datastore circuit breaker.
func DefaultBreaker() *Breaker {
	return sharedBreaker
}

// IsAvailabilityError reports whether err reflects datastore overload or
// connectivity failure rather than a deterministic caller/schema error.
func IsAvailabilityError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "code: 202") ||
		strings.Contains(msg, "too_many_simultaneous_queries") ||
		strings.Contains(msg, "too many simultaneous queries") ||
		strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "i/o timeout") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "eof") ||
		strings.Contains(msg, "503") ||
		strings.Contains(msg, "service unavailable") ||
		strings.Contains(msg, "broken pipe")
}

// Allow reports whether a caller may send a datastore write/query.
// While open, all callers fail fast; when cooldown expires, one caller is
// admitted as a half-open probe while concurrent callers wait.
func (b *Breaker) Allow() error {
	if b == nil {
		return nil
	}
	if ok, wait := b.core.Allow(); !ok {
		return &ErrBreakerOpen{Wait: wait}
	}
	return nil
}

// RecordSuccess resets the breaker after a successful datastore write/query.
func (b *Breaker) RecordSuccess() {
	if b == nil {
		return
	}
	b.core.RecordSuccess()
	b.mu.Lock()
	b.suppressed = 0
	b.mu.Unlock()
}

// RecordFailure records a datastore error, tripping jittered exponential backoff
// for overload/availability failures and gating warning log emission.
func (b *Breaker) RecordFailure(err error) (tripped bool, shouldLog bool, suppressed int64, cooldown time.Duration) {
	if b == nil || err == nil {
		return false, true, 0, 0
	}
	now := b.cfg.Now()

	if !IsAvailabilityError(err) {
		b.core.ReleaseProbe()
		b.mu.Lock()
		defer b.mu.Unlock()
		return false, b.canLogLocked(now), b.takeSuppressedLocked(), 0
	}

	tripped, cooldown = b.core.RecordFailure()

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.canLogLocked(now) {
		shouldLog = true
		suppressed = b.takeSuppressedLocked()
	} else {
		b.suppressed++
	}
	return tripped, shouldLog, suppressed, cooldown
}

func (b *Breaker) canLogLocked(now time.Time) bool {
	if b.lastLog.IsZero() || now.Sub(b.lastLog) >= b.cfg.LogInterval {
		b.lastLog = now
		return true
	}
	return false
}

func (b *Breaker) takeSuppressedLocked() int64 {
	s := b.suppressed
	b.suppressed = 0
	return s
}
