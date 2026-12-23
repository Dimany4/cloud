// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package event

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dsdriver "hanzo.ai/cloud/internal/driver/datastore"
)

func TestWarehouseWriterBreakerBoundsClickHouseOverload(t *testing.T) {
	var clockMu sync.Mutex
	now := time.Unix(1_790_000_000, 0)
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	prevExec := warehouseExec
	prevBreaker := warehouseBreaker
	t.Cleanup(func() {
		warehouseExec = prevExec
		warehouseBreaker = prevBreaker
	})

	warehouseBreaker = dsdriver.NewBreaker(dsdriver.BreakerConfig{
		BaseCooldown: 1 * time.Second,
		MaxCooldown:  10 * time.Second,
		JitterRatio:  0,
		LogInterval:  10 * time.Second,
		Now: func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		},
	})

	var (
		fail     atomic.Bool
		execHits atomic.Int64
	)
	fail.Store(true)
	warehouseExec = func(_ context.Context, _ string, _ ...any) error {
		execHits.Add(1)
		if fail.Load() {
			return errors.New("code: 202, message: Too many simultaneous queries. Maximum: 100")
		}
		return nil
	}

	w := writer{signal: signalAct, table: occurrence}
	batch := []message{
		{Signal: string(signalAct), Org: "acme", Time: time.Now().UTC(), ID: "1", Name: "ok"},
		{Signal: string(signalAct), Org: "acme", Time: time.Now().UTC(), ID: "2", Name: "ok"},
	}

	// 100 write attempts during ClickHouse Code: 202 should trigger only 1 actual INSERT.
	for i := 0; i < 100; i++ {
		err := w.writeBatch(context.Background(), batch)
		if err == nil {
			t.Fatalf("expected error on iter %d during outage", i)
		}
		if i > 0 {
			var bo *dsdriver.ErrBreakerOpen
			if !errors.As(err, &bo) {
				t.Fatalf("expected ErrBreakerOpen on iter %d, got %v", i, err)
			}
		}
	}
	if hits := execHits.Load(); hits != 1 {
		t.Fatalf("expected 1 warehouseExec call across 100 attempts while breaker open, got %d", hits)
	}

	// Advance past cooldown and restore ClickHouse -> half-open probe succeeds and resets breaker.
	fail.Store(false)
	advance(2 * time.Second)
	for i := 0; i < 10; i++ {
		if err := w.writeBatch(context.Background(), batch); err != nil {
			t.Fatalf("post-recovery writeBatch(%d): %v", i, err)
		}
	}
	if hits := execHits.Load(); hits != 11 {
		t.Fatalf("expected 10 successful post-recovery execs (total 11), got %d", hits)
	}
}

func TestWarehouseUnattributedBatchDoesNotWedgeHalfOpenBreaker(t *testing.T) {
	now := time.Unix(1_790_000_000, 0)
	prevExec := warehouseExec
	prevBreaker := warehouseBreaker
	t.Cleanup(func() {
		warehouseExec = prevExec
		warehouseBreaker = prevBreaker
	})

	warehouseBreaker = dsdriver.NewBreaker(dsdriver.BreakerConfig{
		BaseCooldown: 1 * time.Second,
		MaxCooldown:  10 * time.Second,
		ProbeTimeout: 30 * time.Second,
		JitterRatio:  0,
		LogInterval:  10 * time.Second,
		Now:          func() time.Time { return now },
	})
	warehouseExec = func(_ context.Context, _ string, _ ...any) error { return nil }

	warehouseBreaker.RecordFailure(errors.New("connection refused"))
	now = now.Add(2 * time.Second)

	w := writer{signal: signalAct, table: occurrence}
	bad := []message{{Signal: string(signalAct), Org: "   ", Time: time.Now().UTC(), ID: "bad", Name: "x"}}
	if err := w.writeBatch(context.Background(), bad); err == nil {
		t.Fatal("expected unattributed fact error")
	}

	good := []message{{Signal: string(signalAct), Org: "acme", Time: time.Now().UTC(), ID: "good", Name: "ok"}}
	if err := w.writeBatch(context.Background(), good); err != nil {
		t.Fatalf("expected valid batch to proceed immediately after unattributed refusal, got %v", err)
	}
}
