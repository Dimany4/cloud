// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package datastore

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"time"

	ds "github.com/hanzo-ds/go"
	"github.com/hanzo-ds/go/lib/driver"
	"hanzo.ai/backoff"

	dsdriver "hanzo.ai/cloud/internal/driver/datastore"
	ormds "hanzo.ai/orm/datastore"
)

// mtlsWarehouse connects to Hanzo Datastore over PQ mTLS 1.3 (:9440 native TCP
// or :8443 HTTPS with X-ClickHouse-SSL-Certificate-Auth: on), mirroring
// hanzo.ai/orm/datastore.Conn lifecycle (non-blocking background dial,
// exponential backoff, idempotent database provisioning).
type mtlsWarehouse struct {
	opts     *ds.Options
	addr     string
	database string
	log      *slog.Logger
	disabled bool

	mu     sync.RWMutex
	conn   driver.Conn
	closed bool

	ready chan struct{}
	stop  chan struct{}
}

func buildWarehouseOptions(cfg ormds.Config) (*ds.Options, string, error) {
	addr := strings.TrimSpace(cfg.Addr)
	if addr == "" {
		return nil, "", fmt.Errorf("empty datastore address")
	}
	db := strings.TrimSpace(cfg.Database)
	if db == "" {
		db = "hanzo"
	}
	dialTimeout := cfg.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = 5 * time.Second
	}

	var opts *ds.Options
	if strings.Contains(addr, "://") {
		var err error
		opts, err = dsdriver.ParseDSNForRole(addr, "cloud")
		if err != nil {
			return nil, "", err
		}
		if opts.Auth.Database == "" {
			opts.Auth.Database = db
		}
		if opts.Auth.Username == "" {
			opts.Auth.Username = cfg.User
		}
		if opts.Auth.Password == "" {
			opts.Auth.Password = cfg.Password
		}
		if opts.DialTimeout <= 0 {
			opts.DialTimeout = dialTimeout
		}
		if opts.TLS == nil {
			if err := dsdriver.ConfigureOptions(addr, opts, true, dsdriver.TLSOptions{Role: "cloud"}); err != nil {
				return nil, "", err
			}
		} else if len(opts.TLS.Certificates) > 0 && opts.TLS.Certificates[0].Leaf != nil {
			dsdriver.ApplyAuthForMTLS(&opts.Auth, strings.TrimSpace(opts.TLS.Certificates[0].Leaf.Subject.CommonName))
		}
	} else {
		dialAddr, ztDial := dsdriver.PrepareAddr(addr)
		opts = &ds.Options{
			Addr: []string{dialAddr},
			Auth: ds.Auth{
				Database: db,
				Username: cfg.User,
				Password: cfg.Password,
			},
			DialContext: ztDial,
			DialTimeout: dialTimeout,
		}
		if dsdriver.IsHTTPAddr(addr) {
			opts.Protocol = ds.HTTP
		}
		if err := dsdriver.ConfigureOptions(addr, opts, true, dsdriver.TLSOptions{Role: "cloud"}); err != nil {
			return nil, "", err
		}
	}

	if opts.Auth.Database == "" {
		opts.Auth.Database = db
	}
	if !identSQL(opts.Auth.Database) {
		return nil, "", fmt.Errorf("database %q is not a bare identifier", opts.Auth.Database)
	}
	return opts, opts.Auth.Database, nil
}

func openMTLSWarehouse(cfg ormds.Config) *mtlsWarehouse {
	log := cfg.Log
	if log == nil {
		log = slog.Default()
	}
	w := &mtlsWarehouse{
		addr:  strings.TrimSpace(cfg.Addr),
		log:   log,
		ready: make(chan struct{}),
		stop:  make(chan struct{}),
	}
	opts, db, err := buildWarehouseOptions(cfg)
	if err != nil {
		w.disabled = true
		log.Error("datastore pq-mtls disabled", "addr", w.addr, "reason", err)
		return w
	}
	w.opts = opts
	w.database = db
	go w.connect()
	return w
}

func (w *mtlsWarehouse) live() driver.Conn {
	if w == nil {
		return nil
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		return nil
	}
	return w.conn
}

func (w *mtlsWarehouse) Ready() bool { return w.live() != nil }

func (w *mtlsWarehouse) Wait(ctx context.Context) error {
	if w == nil || w.disabled {
		return ormds.ErrUnavailable
	}
	select {
	case <-w.ready:
		if w.Ready() {
			return nil
		}
		return ormds.ErrUnavailable
	case <-w.stop:
		return ormds.ErrUnavailable
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *mtlsWarehouse) Exec(ctx context.Context, stmt string, args ...any) error {
	c := w.live()
	if c == nil {
		return ormds.ErrUnavailable
	}
	return c.Exec(ctx, stmt, args...)
}

func (w *mtlsWarehouse) Query(ctx context.Context, query string, args ...any) ([]map[string]any, error) {
	c := w.live()
	if c == nil {
		return nil, ormds.ErrUnavailable
	}
	rows, err := c.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	cols := rows.Columns()
	types := rows.ColumnTypes()
	out := make([]map[string]any, 0, 16)
	for rows.Next() {
		dest := make([]any, len(cols))
		for i := range dest {
			dest[i] = reflect.New(types[i].ScanType()).Interface()
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("datastore scan: %w", err)
		}
		row := make(map[string]any, len(cols))
		for i, name := range cols {
			row[name] = reflect.ValueOf(dest[i]).Elem().Interface()
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("datastore rows: %w", err)
	}
	return out, nil
}

func (w *mtlsWarehouse) Close() error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	c := w.conn
	w.conn = nil
	w.mu.Unlock()
	close(w.stop)
	if c != nil {
		return c.Close()
	}
	return nil
}

func (w *mtlsWarehouse) connect() {
	step := backoff.NewStepper(backoff.Policy{
		Initial: 2 * time.Second,
		Max:     30 * time.Second,
		Factor:  2,
	})
	for {
		c, err := w.dial()
		if err == nil {
			pctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if perr := c.Exec(pctx, "CREATE DATABASE IF NOT EXISTS "+w.database); perr != nil {
				w.log.Warn("datastore pq-mtls ensure database", "database", w.database, "err", perr)
			}
			cancel()

			w.mu.Lock()
			if w.closed {
				w.mu.Unlock()
				_ = c.Close()
				return
			}
			w.conn = c
			w.mu.Unlock()
			close(w.ready)
			w.log.Info("datastore pq-mtls connected (TLS 1.3)",
				"addr", w.addr,
				"protocol", w.opts.Protocol.String(),
				"user", w.opts.Auth.Username,
				"database", w.database)
			return
		}
		delay := step.Next()
		w.log.Warn("datastore pq-mtls connect failed", "addr", w.addr, "retry_in", delay, "err", err)
		t := time.NewTimer(delay)
		select {
		case <-t.C:
		case <-w.stop:
			t.Stop()
			return
		}
	}
}

func (w *mtlsWarehouse) dial() (driver.Conn, error) {
	c, err := ds.Open(w.opts)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Ping(ctx); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}
