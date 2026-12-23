// Copyright 2025 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package datastore

import (
	"errors"
	"testing"
	"time"
)

func TestBreakerTripsAndRecoversWithRateLimitedLogging(t *testing.T) {
	now := time.Unix(1_790_000_000, 0)
	b := NewBreaker(BreakerConfig{
		BaseCooldown: 1 * time.Second,
		MaxCooldown:  30 * time.Second,
		JitterRatio:  0,
		LogInterval:  10 * time.Second,
		Now:          func() time.Time { return now },
	})

	if err := b.Allow(); err != nil {
		t.Fatalf("closed breaker refused first call: %v", err)
	}

	overloadErr := errors.New("code: 202, message: Too many simultaneous queries. Maximum: 100")
	tripped, shouldLog, sup, cd := b.RecordFailure(overloadErr)
	if !tripped || !shouldLog || sup != 0 || cd != time.Second {
		t.Fatalf("unexpected first trip: tripped=%v log=%v sup=%d cd=%s", tripped, shouldLog, sup, cd)
	}

	// Open breaker rejects calls cleanly.
	var openErr *ErrBreakerOpen
	if err := b.Allow(); !errors.As(err, &openErr) {
		t.Fatalf("expected ErrBreakerOpen, got %v", err)
	}

	// Subsequent failures within 10s suppress log lines and double cooldown up to 30s.
	var lastCD time.Duration
	for i := 0; i < 6; i++ {
		_, logNow, _, nextCD := b.RecordFailure(overloadErr)
		if logNow {
			t.Fatalf("expected log suppression inside LogInterval at iter %d", i)
		}
		lastCD = nextCD
	}
	if lastCD != 30*time.Second {
		t.Fatalf("expected cooldown capped at 30s, got %s", lastCD)
	}

	// Advance past cooldown -> exactly one caller admitted as half-open probe.
	now = now.Add(31 * time.Second)
	if err := b.Allow(); err != nil {
		t.Fatalf("expected half-open probe to be admitted, got %v", err)
	}
	if err := b.Allow(); !errors.As(err, &openErr) {
		t.Fatalf("expected concurrent second caller blocked during half-open probe, got %v", err)
	}

	// Log interval also elapsed; if probe fails, suppressed count surfaces once.
	_, logNow, sup, _ := b.RecordFailure(overloadErr)
	if !logNow || sup != 6 {
		t.Fatalf("expected log after interval with suppressed=6, got log=%v sup=%d", logNow, sup)
	}

	// Advance cooldown and recover.
	now = now.Add(31 * time.Second)
	if err := b.Allow(); err != nil {
		t.Fatalf("expected half-open probe after recovery window, got %v", err)
	}
	b.RecordSuccess()
	if err := b.Allow(); err != nil {
		t.Fatalf("expected closed breaker after RecordSuccess, got %v", err)
	}
}

func TestBreakerReleasesHalfOpenProbeOnNonAvailabilityError(t *testing.T) {
	now := time.Unix(1_790_000_000, 0)
	b := NewBreaker(BreakerConfig{
		BaseCooldown: 1 * time.Second,
		MaxCooldown:  10 * time.Second,
		ProbeTimeout: 30 * time.Second,
		JitterRatio:  0,
		LogInterval:  10 * time.Second,
		Now:          func() time.Time { return now },
	})

	overloadErr := errors.New("connection refused")
	b.RecordFailure(overloadErr)

	now = now.Add(2 * time.Second)
	if err := b.Allow(); err != nil {
		t.Fatalf("expected half-open probe admitted, got %v", err)
	}

	// Non-availability error must release the half-open slot without tripping.
	tripped, _, _, cd := b.RecordFailure(errors.New("code: 47, unknown identifier"))
	if tripped || cd != 0 {
		t.Fatalf("non-availability error must not trip breaker: tripped=%v cd=%s", tripped, cd)
	}

	if err := b.Allow(); err != nil {
		t.Fatalf("expected immediate re-admission after non-availability error in half-open, got %v", err)
	}
	b.RecordSuccess()
	if err := b.Allow(); err != nil {
		t.Fatalf("expected closed breaker after RecordSuccess, got %v", err)
	}
}

func TestBreakerHalfOpenProbeExpiresAfterTimeout(t *testing.T) {
	now := time.Unix(1_790_000_000, 0)
	b := NewBreaker(BreakerConfig{
		BaseCooldown: 1 * time.Second,
		MaxCooldown:  10 * time.Second,
		ProbeTimeout: 5 * time.Second,
		JitterRatio:  0,
		LogInterval:  10 * time.Second,
		Now:          func() time.Time { return now },
	})

	b.RecordFailure(errors.New("connection refused"))

	now = now.Add(2 * time.Second)
	if err := b.Allow(); err != nil {
		t.Fatalf("expected first half-open probe admitted, got %v", err)
	}

	// Simulate panic/early return: probe neither calls RecordSuccess nor RecordFailure.
	var openErr *ErrBreakerOpen
	if err := b.Allow(); !errors.As(err, &openErr) {
		t.Fatalf("expected concurrent caller blocked before ProbeTimeout, got %v", err)
	}

	now = now.Add(6 * time.Second)
	if err := b.Allow(); err != nil {
		t.Fatalf("expected stuck half-open probe to expire after ProbeTimeout, got %v", err)
	}
	b.RecordSuccess()
	if err := b.Allow(); err != nil {
		t.Fatalf("expected closed breaker after recovery, got %v", err)
	}
}
