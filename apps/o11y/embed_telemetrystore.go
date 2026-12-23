// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package o11y

import (
	"context"
	"fmt"

	datastore "github.com/hanzo-ds/go"
	"github.com/hanzo-ds/go/lib/driver"
	dsdriver "hanzo.ai/cloud/internal/driver/datastore"
	"hanzo.ai/o11y/pkg/alertmanager"
	"hanzo.ai/o11y/pkg/analytics"
	"hanzo.ai/o11y/pkg/auditor"
	"hanzo.ai/o11y/pkg/authz"
	"hanzo.ai/o11y/pkg/authz/iamauthz"
	"hanzo.ai/o11y/pkg/authz/localauthz"
	"hanzo.ai/o11y/pkg/cache"
	"hanzo.ai/o11y/pkg/community"
	"hanzo.ai/o11y/pkg/factory"
	"hanzo.ai/o11y/pkg/flagger"
	"hanzo.ai/o11y/pkg/gateway"
	"hanzo.ai/o11y/pkg/gateway/noopgateway"
	"hanzo.ai/o11y/pkg/global"
	"hanzo.ai/o11y/pkg/licensing"
	"hanzo.ai/o11y/pkg/licensing/nooplicensing"
	"hanzo.ai/o11y/pkg/meterreporter"
	"hanzo.ai/o11y/pkg/modules/cloudintegration"
	"hanzo.ai/o11y/pkg/modules/cloudintegration/implcloudintegration"
	"hanzo.ai/o11y/pkg/modules/dashboard"
	"hanzo.ai/o11y/pkg/modules/dashboard/impldashboard"
	"hanzo.ai/o11y/pkg/modules/metricreductionrule"
	"hanzo.ai/o11y/pkg/modules/metricreductionrule/implmetricreductionrule"
	"hanzo.ai/o11y/pkg/modules/organization"
	"hanzo.ai/o11y/pkg/modules/retention"
	"hanzo.ai/o11y/pkg/modules/rulestatehistory"
	"hanzo.ai/o11y/pkg/modules/serviceaccount"
	"hanzo.ai/o11y/pkg/modules/tag"
	o11yrt "hanzo.ai/o11y/pkg/o11y"
	"hanzo.ai/o11y/pkg/prometheus"
	"hanzo.ai/o11y/pkg/querier"
	"hanzo.ai/o11y/pkg/query-service/app"
	"hanzo.ai/o11y/pkg/queryparser"
	"hanzo.ai/o11y/pkg/ruler"
	"hanzo.ai/o11y/pkg/ruler/o11yruler"
	"hanzo.ai/o11y/pkg/sqlstore"
	"hanzo.ai/o11y/pkg/telemetrystore"
	"hanzo.ai/o11y/pkg/telemetrystore/datastoretelemetrystore"
	"hanzo.ai/o11y/pkg/telemetrystore/telemetrystorehook"
	"hanzo.ai/o11y/pkg/types/telemetrystoretypes"
	"hanzo.ai/o11y/pkg/types/telemetrytypes"
	"hanzo.ai/o11y/pkg/zeus"
	"hanzo.ai/o11y/pkg/zeus/noopzeus"
)

// buildEmbeddedServer delegates straight to community.NewServer for legacy
// plaintext DSNs, and swaps in the PQ mTLS 1.3 TelemetryStore provider
// whenever the DSN targets a secure Datastore endpoint (:9440, :8443,
// https://, secure=true, tls_cert=...) so the in-process o11y runtime
// authenticates via CN=o11y client certificates.
func buildEmbeddedServer(ctx context.Context, cfg o11yrt.Config) (*app.Server, *o11yrt.O11y, error) {
	if !dsdriver.NeedsTLS(cfg.TelemetryStore.Datastore.DSN, dsdriver.TLSOptions{Role: "o11y"}) {
		return community.NewServer(ctx, cfg)
	}
	sn, err := o11yrt.New(
		ctx,
		cfg,
		zeus.Config{},
		noopzeus.NewProviderFactory(),
		licensing.Config{},
		func(_ sqlstore.SQLStore, _ zeus.Zeus, _ organization.Getter, _ analytics.Analytics) factory.ProviderFactory[licensing.Licensing, licensing.Config] {
			return nooplicensing.NewFactory()
		},
		o11yrt.NewEmailingProviderFactories(),
		o11yrt.NewCacheProviderFactories(),
		o11yrt.NewWebProviderFactories(cfg.Global),
		community.SQLSchemaProviderFactories,
		community.SQLStoreProviderFactories(),
		newPQMTLSTelemetryStoreProviderFactories(),
		func(_ context.Context, sqlstore sqlstore.SQLStore, config authz.Config, _ licensing.Licensing, _ []authz.OnBeforeRoleDelete) (factory.ProviderFactory[authz.AuthZ, authz.Config], error) {
			if config.Provider == "local" {
				return localauthz.NewProviderFactory(sqlstore), nil
			}
			return iamauthz.NewProviderFactory(sqlstore), nil
		},
		func(store sqlstore.SQLStore, settings factory.ProviderSettings, analytics analytics.Analytics, orgGetter organization.Getter, queryParser queryparser.QueryParser, _ querier.Querier, _ licensing.Licensing, tagModule tag.Module) dashboard.Module {
			return impldashboard.NewModule(impldashboard.NewStore(store), settings, analytics, orgGetter, queryParser, tagModule)
		},
		func(_ licensing.Licensing) factory.ProviderFactory[gateway.Gateway, gateway.Config] {
			return noopgateway.NewProviderFactory()
		},
		func(_ licensing.Licensing) factory.NamedMap[factory.ProviderFactory[auditor.Auditor, auditor.Config]] {
			return o11yrt.NewAuditorProviderFactories()
		},
		func(_ context.Context, _ factory.ProviderSettings, _ flagger.Flagger, _ licensing.Licensing, _ telemetrystore.TelemetryStore, _ retention.Getter, _ organization.Getter, _ zeus.Zeus) (factory.NamedMap[factory.ProviderFactory[meterreporter.Reporter, meterreporter.Config]], string) {
			return o11yrt.NewMeterReporterProviderFactories(), "noop"
		},
		func(ps factory.ProviderSettings, q querier.Querier, a analytics.Analytics) querier.Handler {
			return querier.NewHandler(ps, q, a)
		},
		func(_ sqlstore.SQLStore, _ dashboard.Module, _ global.Global, _ zeus.Zeus, _ gateway.Gateway, _ licensing.Licensing, _ serviceaccount.Module, _ cloudintegration.Config) (cloudintegration.Module, error) {
			return implcloudintegration.NewModule(), nil
		},
		func(_ sqlstore.SQLStore, _ telemetrystore.TelemetryStore, _ dashboard.Module, _ queryparser.QueryParser, _ licensing.Licensing, _ flagger.Flagger, _ telemetrytypes.MetadataStore, _ factory.ProviderSettings, _ int) metricreductionrule.Module {
			return implmetricreductionrule.NewModule()
		},
		func(c cache.Cache, am alertmanager.Alertmanager, ss sqlstore.SQLStore, ts telemetrystore.TelemetryStore, ms telemetrytypes.MetadataStore, p prometheus.Prometheus, og organization.Getter, rsh rulestatehistory.Module, q querier.Querier, qp queryparser.QueryParser) factory.NamedMap[factory.ProviderFactory[ruler.Ruler, ruler.Config]] {
			return factory.MustNewNamedMap(o11yruler.NewFactory(c, am, ss, ts, ms, p, og, rsh, q, qp, nil, nil))
		},
	)
	if err != nil {
		return nil, nil, err
	}
	server, err := app.NewServer(cfg, sn)
	if err != nil {
		return nil, nil, err
	}
	return server, sn, nil
}

func newPQMTLSTelemetryStoreProviderFactories() factory.NamedMap[factory.ProviderFactory[telemetrystore.TelemetryStore, telemetrystore.Config]] {
	return factory.MustNewNamedMap(
		newPQMTLSTelemetryStoreFactory(
			telemetrystorehook.NewLoggingFactory(),
			telemetrystorehook.NewInstrumentationFactory(),
			telemetrystorehook.NewSettingsFactory(),
		),
	)
}

func newPQMTLSTelemetryStoreFactory(hookFactories ...factory.ProviderFactory[telemetrystore.TelemetryStoreHook, telemetrystore.Config]) factory.ProviderFactory[telemetrystore.TelemetryStore, telemetrystore.Config] {
	return factory.NewProviderFactory(factory.MustNewName("datastore"), func(ctx context.Context, providerSettings factory.ProviderSettings, config telemetrystore.Config) (telemetrystore.TelemetryStore, error) {
		return newPQMTLSTelemetryStore(ctx, providerSettings, config, hookFactories...)
	})
}

type pqMTLSTelemetryStore struct {
	conn    datastore.Conn
	cluster string
	hooks   []telemetrystore.TelemetryStoreHook
}

func newPQMTLSTelemetryStore(ctx context.Context, providerSettings factory.ProviderSettings, config telemetrystore.Config, hookFactories ...factory.ProviderFactory[telemetrystore.TelemetryStoreHook, telemetrystore.Config]) (telemetrystore.TelemetryStore, error) {
	options, err := dsdriver.ParseDSNForRole(config.Datastore.DSN, "o11y")
	if err != nil {
		return nil, fmt.Errorf("o11y telemetrystore pq-mtls dsn: %w", err)
	}
	if config.Connection.MaxIdleConns > 0 {
		options.MaxIdleConns = config.Connection.MaxIdleConns
	}
	if config.Connection.MaxOpenConns > 0 {
		options.MaxOpenConns = config.Connection.MaxOpenConns
	}
	if config.Connection.DialTimeout > 0 {
		options.DialTimeout = config.Connection.DialTimeout
	}
	if options.Settings == nil {
		options.Settings = datastore.Settings{}
	}
	options.Settings["output_format_native_write_json_as_string"] = 1

	chConn, err := datastore.Open(options)
	if err != nil {
		return nil, err
	}

	hooks := make([]telemetrystore.TelemetryStoreHook, len(hookFactories))
	for i, hf := range hookFactories {
		h, err := hf.New(ctx, providerSettings, config)
		if err != nil {
			_ = chConn.Close()
			return nil, err
		}
		hooks[i] = h
	}
	return &pqMTLSTelemetryStore{
		conn:    chConn,
		cluster: config.Datastore.Cluster,
		hooks:   hooks,
	}, nil
}

func (p *pqMTLSTelemetryStore) Datastore() datastore.Conn { return p }
func (p *pqMTLSTelemetryStore) Cluster() string           { return p.cluster }
func (p *pqMTLSTelemetryStore) Close() error              { return p.conn.Close() }
func (p *pqMTLSTelemetryStore) Ping(ctx context.Context) error {
	return p.conn.Ping(ctx)
}
func (p *pqMTLSTelemetryStore) Stats() driver.Stats { return p.conn.Stats() }
func (p *pqMTLSTelemetryStore) ServerVersion() (*driver.ServerVersion, error) {
	return p.conn.ServerVersion()
}
func (p *pqMTLSTelemetryStore) Contributors() []string { return p.conn.Contributors() }

func (p *pqMTLSTelemetryStore) Estimate(ctx context.Context, stmt string, args ...any) ([]telemetrystoretypes.EstimateEntry, error) {
	return datastoretelemetrystore.RunExplainEstimate(ctx, p, stmt, args...)
}

func (p *pqMTLSTelemetryStore) Plan(ctx context.Context, stmt string, args ...any) error {
	return datastoretelemetrystore.RunExplainPlan(ctx, p, stmt, args...)
}

func (p *pqMTLSTelemetryStore) Indexes(ctx context.Context, stmt string, args ...any) (telemetrystoretypes.Granules, bool, error) {
	return datastoretelemetrystore.RunExplainIndexes(ctx, p, stmt, args...)
}

func (p *pqMTLSTelemetryStore) Query(ctx context.Context, query string, args ...any) (driver.Rows, error) {
	ev := telemetrystore.NewQueryEvent(query, args)
	ctx = telemetrystore.WrapBeforeQuery(p.hooks, ctx, ev)
	rows, err := p.conn.Query(ctx, query, args...)
	if err != nil {
		ev.Err = err
		telemetrystore.WrapAfterQuery(p.hooks, ctx, ev)
		return nil, err
	}
	return &pqMTLSRows{Rows: rows, onClose: func(rerr error) {
		ev.Err = rerr
		telemetrystore.WrapAfterQuery(p.hooks, ctx, ev)
	}}, nil
}

func (p *pqMTLSTelemetryStore) QueryRow(ctx context.Context, query string, args ...any) driver.Row {
	ev := telemetrystore.NewQueryEvent(query, args)
	ctx = telemetrystore.WrapBeforeQuery(p.hooks, ctx, ev)
	row := p.conn.QueryRow(ctx, query, args...)
	if row != nil {
		ev.Err = row.Err()
	}
	telemetrystore.WrapAfterQuery(p.hooks, ctx, ev)
	return row
}

func (p *pqMTLSTelemetryStore) Select(ctx context.Context, dest any, query string, args ...any) error {
	ev := telemetrystore.NewQueryEvent(query, args)
	ctx = telemetrystore.WrapBeforeQuery(p.hooks, ctx, ev)
	err := p.conn.Select(ctx, dest, query, args...)
	ev.Err = err
	telemetrystore.WrapAfterQuery(p.hooks, ctx, ev)
	return err
}

func (p *pqMTLSTelemetryStore) Exec(ctx context.Context, query string, args ...any) error {
	ev := telemetrystore.NewQueryEvent(query, args)
	ctx = telemetrystore.WrapBeforeQuery(p.hooks, ctx, ev)
	err := p.conn.Exec(ctx, query, args...)
	ev.Err = err
	telemetrystore.WrapAfterQuery(p.hooks, ctx, ev)
	return err
}

func (p *pqMTLSTelemetryStore) AsyncInsert(ctx context.Context, query string, wait bool, args ...any) error {
	ev := telemetrystore.NewQueryEvent(query, args)
	ctx = telemetrystore.WrapBeforeQuery(p.hooks, ctx, ev)
	err := p.conn.Exec(datastore.Context(ctx, datastore.WithAsync(wait)), query, args...)
	ev.Err = err
	telemetrystore.WrapAfterQuery(p.hooks, ctx, ev)
	return err
}

func (p *pqMTLSTelemetryStore) PrepareBatch(ctx context.Context, query string, opts ...driver.PrepareBatchOption) (driver.Batch, error) {
	ev := telemetrystore.NewQueryEvent(query, nil)
	ctx = telemetrystore.WrapBeforeQuery(p.hooks, ctx, ev)
	batch, err := p.conn.PrepareBatch(ctx, query, opts...)
	ev.Err = err
	telemetrystore.WrapAfterQuery(p.hooks, ctx, ev)
	return batch, err
}

type pqMTLSRows struct {
	driver.Rows
	onClose func(error)
	closed  bool
}

func (r *pqMTLSRows) Close() error {
	if r.closed {
		return r.Rows.Close()
	}
	r.closed = true
	err := r.Rows.Close()
	if rerr := r.Rows.Err(); rerr != nil {
		err = rerr
	}
	r.onClose(err)
	return err
}
