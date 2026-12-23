package pubsub

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	luxlog "lux.network/log"

	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/bus"
	"hanzo.ai/cloud/sdk/env"
	cloudzt "hanzo.ai/cloud/sdk/zt"
	"hanzo.ai/ha"
	psembed "hanzo.ai/pubsub/embed"
	"hanzo.ai/pubsub/quasarha"
	"hanzo.ai/pubsub/server"
)

const (
	defaultReadyTimeout              = 15 * time.Second
	defaultTLSHandshakeFirstFallback = 500 * time.Millisecond
	defaultPQTLSPath                 = "/etc/hanzo/pq-zap-tls"
	defaultHanzodRPCTimeout          = 3 * time.Second
)

// embeddedBroker wraps a running in-process hanzoai/pubsub server (either via
// embed.Open for simple single-node boots, or hanzo.ai/pubsub/server +
// hanzo.ai/pubsub/quasarha for clustered Pure-PQ mTLS 1.3 + Quasar HA boots).
type embeddedBroker struct {
	embedSrv *psembed.Server
	natsSrv  *server.Server
	stopHA   func()
}

func (b *embeddedBroker) NATS() *server.Server {
	if b == nil {
		return nil
	}
	if b.embedSrv != nil {
		return b.embedSrv.NATS()
	}
	return b.natsSrv
}

func (b *embeddedBroker) ClientURL() string {
	if b == nil {
		return ""
	}
	if b.embedSrv != nil {
		return b.embedSrv.ClientURL()
	}
	if b.natsSrv != nil {
		return b.natsSrv.ClientURL()
	}
	return ""
}

func (b *embeddedBroker) Shutdown() {
	if b == nil {
		return
	}
	if b.stopHA != nil {
		b.stopHA()
		b.stopHA = nil
	}
	if b.embedSrv != nil {
		b.embedSrv.Shutdown()
		b.embedSrv = nil
		return
	}
	if b.natsSrv != nil {
		b.natsSrv.Shutdown()
		b.natsSrv.WaitForShutdown()
		b.natsSrv = nil
	}
}

// shouldEmbed reports whether this cloud process must start an in-process
// hanzoai/pubsub broker. Single-node / laptop boots (no CLOUD_PUBSUB_URL) always
// embed; multi-pod deployments opt in explicitly via CLOUD_PUBSUB_EMBED=true or
// CLOUD_PUBSUB_CONFIG so each cloud pod hosts the clustered broker natively while
// child plugins still dial CLOUD_PUBSUB_URL.
func shouldEmbed() bool {
	if !bus.Remote() {
		return true
	}
	if env.Bool("CLOUD_PUBSUB_EMBED", false) {
		return true
	}
	return strings.TrimSpace(env.Or("CLOUD_PUBSUB_CONFIG", "")) != ""
}

// needsClusterBroker reports whether advanced production features (config file,
// 3-node JetStream route mesh, Pure-PQ mTLS 1.3, HTTP monitor, or native hanzod
// Quasar HA) are enabled and require configuring hanzo.ai/pubsub/server directly.
func needsClusterBroker() bool {
	if strings.TrimSpace(env.Or("CLOUD_PUBSUB_CONFIG", "")) != "" {
		return true
	}
	if strings.TrimSpace(env.Or("CLOUD_PUBSUB_CLUSTER_PORT", "")) != "" {
		return true
	}
	if strings.TrimSpace(env.Or("CLOUD_PUBSUB_ROUTES", "")) != "" {
		return true
	}
	if strings.TrimSpace(env.Or("CLOUD_PUBSUB_HTTP_PORT", "")) != "" {
		return true
	}
	if env.Bool("CLOUD_PUBSUB_PQ_TLS", false) || env.Bool("PUBSUB_PQ_TLS", false) {
		return true
	}
	if env.Bool("CLOUD_PUBSUB_HA_ENABLED", false) || env.Bool("PUBSUB_HA_ENABLED", false) {
		return true
	}
	return false
}

type brokerParams struct {
	Host       string
	Port       int
	ServerName string
	StoreDir   string
	MaxPayload int32
}

func openBroker(p brokerParams, log luxlog.Logger) (*embeddedBroker, error) {
	if !needsClusterBroker() {
		if p.Port > 0 {
			if err := claimable(p.Host, p.Port); err != nil {
				return nil, fmt.Errorf("cannot bind %s (fail-closed): %w", net.JoinHostPort(p.Host, strconv.Itoa(p.Port)), err)
			}
		}
		s, err := psembed.Open(psembed.Options{
			Host:       p.Host,
			Port:       p.Port,
			ServerName: p.ServerName,
			StoreDir:   p.StoreDir,
			MaxPayload: p.MaxPayload,
		})
		if err != nil {
			return nil, fmt.Errorf("open embedded server (fail-closed): %w", err)
		}
		return &embeddedBroker{embedSrv: s}, nil
	}
	return openClusterBroker(p, log)
}

func openClusterBroker(p brokerParams, log luxlog.Logger) (*embeddedBroker, error) {
	// Start from a clean server.Options before ProcessConfigFile so directives
	// inside server.conf (such as jetstream.store_dir) never trigger duplicate
	// configuration errors; defaults and explicit env overrides apply afterwards.
	opts := &server.Options{
		NoSigs: true,
	}

	if cfgPath := strings.TrimSpace(env.Or("CLOUD_PUBSUB_CONFIG", "")); cfgPath != "" {
		if err := opts.ProcessConfigFile(cfgPath); err != nil {
			return nil, fmt.Errorf("process config %s: %w", cfgPath, err)
		}
	}
	opts.NoSigs = true
	opts.JetStream = true

	// Explicit env overrides win over config file defaults so each pod can bind
	// its own identity, store path, and ports cleanly.
	if v := strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_HOST")); v != "" {
		opts.Host = v
	} else if opts.Host == "" {
		opts.Host = cmp.Or(p.Host, "0.0.0.0")
	}
	if strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_PORT")) != "" || opts.Port == 0 {
		opts.Port = p.Port
	}
	if v := strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_SERVER_NAME")); v != "" {
		opts.ServerName = v
	} else if opts.ServerName == "" || strings.HasPrefix(opts.ServerName, "$") {
		opts.ServerName = p.ServerName
	}
	if strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_STORE_DIR")) != "" || opts.StoreDir == "" {
		opts.StoreDir = p.StoreDir
	}
	if err := os.MkdirAll(opts.StoreDir, 0o755); err != nil {
		return nil, fmt.Errorf("store dir %s: %w", opts.StoreDir, err)
	}
	if p.MaxPayload > 0 {
		opts.MaxPayload = p.MaxPayload
	} else if opts.MaxPayload == 0 {
		opts.MaxPayload = psembed.DefaultMaxPayload
	}

	if v := strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_HTTP_PORT")); v != "" {
		hp, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("bad CLOUD_PUBSUB_HTTP_PORT %q: %w", v, err)
		}
		opts.HTTPPort = hp
	}
	if opts.HTTPPort > 0 && opts.HTTPHost == "" {
		opts.HTTPHost = env.Or("CLOUD_PUBSUB_HTTP_HOST", "0.0.0.0")
	}

	// 3-node JetStream cluster mesh (:6222).
	if v := strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_CLUSTER_PORT")); v != "" {
		cp, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("bad CLOUD_PUBSUB_CLUSTER_PORT %q: %w", v, err)
		}
		opts.Cluster.Port = cp
	}
	if routesStr := strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_ROUTES")); routesStr != "" {
		opts.Routes = server.RoutesFromStr(routesStr)
	}
	clustered := opts.Cluster.Port != 0 || opts.Cluster.ListenStr != "" || len(opts.Routes) > 0
	if clustered {
		if opts.Cluster.Host == "" {
			opts.Cluster.Host = env.Or("CLOUD_PUBSUB_CLUSTER_HOST", "0.0.0.0")
		}
		if opts.Cluster.Name == "" {
			opts.Cluster.Name = env.Or("CLOUD_PUBSUB_CLUSTER_NAME", "hanzo-pubsub")
		}
		if adv := strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_CLUSTER_ADVERTISE")); adv != "" {
			opts.Cluster.Advertise = adv
		}
		if opts.Cluster.ConnectRetries <= 0 {
			opts.Cluster.ConnectRetries = 60
		}
	}

	// Pure-PQ mTLS 1.3 (MLKEM1024 + FIPS 204 ML-DSA-65) on client and cluster ports.
	pqEnabled := env.Bool("CLOUD_PUBSUB_PQ_TLS", false) || env.Bool("PUBSUB_PQ_TLS", false)
	if pqEnabled || opts.TLSConfig != nil {
		if err := configureBrokerPurePQTLS(opts, clustered); err != nil {
			return nil, fmt.Errorf("configure Pure-PQ mTLS 1.3 (fail-closed): %w", err)
		}
	}

	// Standalone non-clustered Quasar HA enables R3->R1 stream compatibility.
	haEnabled := env.Bool("CLOUD_PUBSUB_HA_ENABLED", false) || env.Bool("PUBSUB_HA_ENABLED", false)
	if haEnabled && !clustered {
		opts.QuasarHA = true
	}

	if opts.Port > 0 {
		if err := claimable(opts.Host, opts.Port); err != nil {
			return nil, fmt.Errorf("cannot bind client %s (fail-closed): %w", net.JoinHostPort(opts.Host, strconv.Itoa(opts.Port)), err)
		}
	}
	if opts.Cluster.Port > 0 {
		if err := claimable(opts.Cluster.Host, opts.Cluster.Port); err != nil {
			return nil, fmt.Errorf("cannot bind cluster %s (fail-closed): %w", net.JoinHostPort(opts.Cluster.Host, strconv.Itoa(opts.Cluster.Port)), err)
		}
	}

	ns, err := server.NewServer(opts)
	if err != nil {
		return nil, fmt.Errorf("new pubsub server (fail-closed): %w", err)
	}
	ns.ConfigureLogger()
	ns.Start()
	if !ns.ReadyForConnections(defaultReadyTimeout) {
		ns.Shutdown()
		return nil, fmt.Errorf("pubsub server not ready within %s (fail-closed)", defaultReadyTimeout)
	}

	var stopHA func()
	if haEnabled {
		stopHA, err = startEmbeddedQuasarHA(ns, opts, clustered, log)
		if err != nil {
			ns.Shutdown()
			ns.WaitForShutdown()
			return nil, fmt.Errorf("start Quasar HA supervisor (fail-closed): %w", err)
		}
	}

	log.Info("pubsub clustered broker ready",
		"server_name", opts.ServerName,
		"client_url", ns.ClientURL(),
		"cluster", opts.Cluster.Name,
		"cluster_port", opts.Cluster.Port,
		"routes", len(opts.Routes),
		"pq_tls", opts.TLSConfig != nil,
		"quasar_ha", haEnabled,
		"store_dir", opts.StoreDir)

	return &embeddedBroker{natsSrv: ns, stopHA: stopHA}, nil
}

func resolveBrokerTLSFiles() quasarha.TLSFiles {
	dir := strings.TrimSpace(os.Getenv("HANZO_PQ_TLS_DIR"))
	if dir == "" {
		dir = defaultPQTLSPath
	}
	certFile := cmp.Or(strings.TrimSpace(os.Getenv("HANZO_ZAP_TLS_CERT")), filepath.Join(dir, "tls.crt"))
	keyFile := cmp.Or(strings.TrimSpace(os.Getenv("HANZO_ZAP_TLS_KEY")), filepath.Join(dir, "tls.key"))
	caFile := cmp.Or(strings.TrimSpace(os.Getenv("HANZO_ZAP_TLS_CA")), filepath.Join(dir, "ca.crt"))
	return quasarha.TLSFiles{
		CertFile:          certFile,
		KeyFile:           keyFile,
		CAFile:            caFile,
		RequireClientCert: true,
		StrictPurePQ:      true,
	}
}

func configureBrokerPurePQTLS(opts *server.Options, clustered bool) error {
	files := resolveBrokerTLSFiles()
	cfg, err := quasarha.LoadPQTLSConfig(files)
	if err != nil {
		return err
	}
	opts.TLSConfig = quasarha.PurePQTLSConfig(cfg)
	opts.TLSVerify = true
	opts.AllowNonTLS = false
	opts.TLSHandshakeFirst = true
	opts.TLSHandshakeFirstFallback = defaultTLSHandshakeFirstFallback
	if opts.TLSTimeout <= 0 {
		opts.TLSTimeout = 5
	}
	if clustered {
		clusterCfg, err := quasarha.LoadPQTLSConfig(files)
		if err != nil {
			return fmt.Errorf("cluster TLS: %w", err)
		}
		// Route peers connect to pod IPs resolved from headless DNS; verify the
		// shared mesh internal SAN on hanzo-pq-zap-tls.
		clusterCfg.ServerName = env.Or("CLOUD_PUBSUB_TLS_SERVER_NAME", cloudzt.MeshInternalSNI)
		opts.Cluster.TLSConfig = quasarha.PurePQTLSConfig(clusterCfg)
		opts.Cluster.TLSTimeout = 5
	}
	return opts.SetTLSPolicy(enforcePurePQTLS)
}

func enforcePurePQTLS(o *server.Options) error {
	if o.AllowNonTLS || o.Websocket.NoTLS {
		return fmt.Errorf("strict PubSub TLS forbids plaintext")
	}
	clustered := o.Cluster.Port != 0 || o.Cluster.ListenStr != "" || len(o.Routes) != 0 || o.RoutesStr != ""
	for _, ep := range []struct {
		name   string
		active bool
		cfg    *tls.Config
	}{
		{"client", true, o.TLSConfig},
		{"cluster", clustered, o.Cluster.TLSConfig},
	} {
		if ep.cfg == nil && !ep.active {
			continue
		}
		if ep.cfg == nil || len(ep.cfg.Certificates) == 0 || ep.cfg.ClientCAs == nil || ep.cfg.InsecureSkipVerify {
			return fmt.Errorf("strict %s TLS requires static Pure-PQ certificates, client CA and peer verification", ep.name)
		}
		if ep.name == "cluster" && ep.cfg.RootCAs == nil {
			return fmt.Errorf("strict cluster TLS requires route trust roots")
		}
		for _, pair := range ep.cfg.Certificates {
			if len(pair.Certificate) == 0 || pair.PrivateKey == nil {
				return fmt.Errorf("strict %s TLS requires a key pair", ep.name)
			}
			for i, der := range pair.Certificate {
				cert, err := x509.ParseCertificate(der)
				if err != nil {
					return fmt.Errorf("strict %s TLS: %w", ep.name, err)
				}
				if err := quasarha.VerifyPurePQChainEntry(cert, i); err != nil {
					return fmt.Errorf("strict %s TLS: %w", ep.name, err)
				}
			}
		}
	}
	o.TLSHandshakeFirst = true
	if o.TLSHandshakeFirstFallback <= 0 {
		o.TLSHandshakeFirstFallback = defaultTLSHandshakeFirstFallback
	}
	if o.TLSConfig != nil {
		o.TLSConfig = quasarha.PurePQTLSConfig(o.TLSConfig)
	}
	if o.Cluster.TLSConfig != nil {
		o.Cluster.TLSConfig = quasarha.PurePQTLSConfig(o.Cluster.TLSConfig)
	}
	return nil
}

func startEmbeddedQuasarHA(ns *server.Server, opts *server.Options, clustered bool, log luxlog.Logger) (func(), error) {
	endpointsCSV := cmp.Or(
		strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_HA_ENDPOINTS")),
		strings.TrimSpace(os.Getenv("HA_ENDPOINTS")),
		strings.TrimSpace(os.Getenv("PUBSUB_HA_ENDPOINTS")),
	)
	var endpoints []string
	for _, ep := range strings.Split(endpointsCSV, ",") {
		if ep = strings.TrimSpace(ep); ep != "" {
			endpoints = append(endpoints, ep)
		}
	}
	if len(endpoints) == 0 {
		return nil, fmt.Errorf("HA_ENDPOINTS or CLOUD_PUBSUB_HA_ENDPOINTS is required when Quasar HA is enabled")
	}

	token := cmp.Or(strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_HA_TOKEN")), strings.TrimSpace(os.Getenv("HA_TOKEN")))
	tokenFile := cmp.Or(strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_HA_TOKEN_FILE")), strings.TrimSpace(os.Getenv("HA_TOKEN_FILE")))
	leaseKey := cmp.Or(
		strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_HA_LEASE_KEY")),
		strings.TrimSpace(os.Getenv("PUBSUB_HA_LEASE_KEY")),
		quasarha.DefaultLeaseKey,
	)
	nodeID := cmp.Or(
		strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_HA_NODE_ID")),
		strings.TrimSpace(os.Getenv("CLOUD_POD_NAME")),
		strings.TrimSpace(os.Getenv("POD_NAME")),
		opts.ServerName,
	)
	nodeAddr := cmp.Or(
		strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_HA_NODE_ADDR")),
		strings.TrimSpace(os.Getenv("PUBSUB_HA_NODE_ADDR")),
	)
	if nodeAddr == "" {
		if ip := strings.TrimSpace(os.Getenv("POD_IP")); ip != "" && opts.Port > 0 {
			nodeAddr = net.JoinHostPort(ip, strconv.Itoa(opts.Port))
		} else {
			nodeAddr = ns.ClientURL()
		}
	}

	slogger := slog.Default().With("subsystem", "pubsub-quasarha")

	useZAP := false
	for _, ep := range endpoints {
		lep := strings.ToLower(strings.TrimSpace(ep))
		if strings.HasPrefix(lep, "zap+pq://") || strings.HasPrefix(lep, "zap+purepq://") || strings.HasPrefix(lep, "zap://") || strings.HasSuffix(lep, ":9182") {
			useZAP = true
			break
		}
	}

	var (
		httpClient *http.Client
		storeTLS   *tls.Config
	)
	if useZAP {
		cfg, err := quasarha.LoadPQTLSConfig(resolveBrokerTLSFiles())
		if err != nil {
			return nil, fmt.Errorf("pubsub quasarha Pure-PQ ZAP TLS: %w", err)
		}
		cfg.ServerName = cmp.Or(
			strings.TrimSpace(os.Getenv("HANZO_ZAP_TLS_SERVER_NAME")),
			strings.TrimSpace(os.Getenv("HANZO_HA_TLS_SERVER_NAME")),
			cloudzt.MeshInternalSNI,
		)
		storeTLS = quasarha.PurePQTLSConfig(cfg)
	} else {
		for _, ep := range endpoints {
			if _, isZT := cloudzt.ServiceName(ep); isZT || strings.Contains(ep, cloudzt.Suffix) {
				httpClient = cloudzt.HTTPClient(defaultHanzodRPCTimeout)
				base := httpClient.Transport
				if base == nil {
					base = http.DefaultTransport
				}
				httpClient.Transport = &ztLoopbackHostTransport{base: base}
				break
			}
		}
	}

	store, err := quasarha.NewHanzodStore(quasarha.HanzodStoreConfig{
		Endpoints:    endpoints,
		Service:      quasarha.DefaultService,
		Token:        token,
		TokenFile:    tokenFile,
		TLSConfig:    storeTLS,
		RequirePQ:    useZAP,
		StrictPurePQ: useZAP,
		RPCTimeout:   defaultHanzodRPCTimeout,
		HTTPClient:   httpClient,
	})
	if err != nil {
		return nil, fmt.Errorf("hanzod store: %w", err)
	}

	podName := cmp.Or(strings.TrimSpace(os.Getenv("POD_NAME")), strings.TrimSpace(os.Getenv("CLOUD_POD_NAME")))
	podNS := cmp.Or(strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_HA_POD_NAMESPACE")), strings.TrimSpace(os.Getenv("POD_NAMESPACE")))
	labelKey := cmp.Or(strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_HA_K8S_LABEL_KEY")), quasarha.DefaultK8sLabelKey)
	var labeler *quasarha.PodRoleLabeler
	if podName != "" && podNS != "" {
		if l, lerr := quasarha.NewPodRoleLabeler(quasarha.PodRoleLabelerConfig{
			Namespace: podNS,
			PodName:   podName,
			LabelKey:  labelKey,
			Logger:    slogger,
		}); lerr != nil {
			log.Warn("pubsub quasarha pod labeler disabled", "error", lerr)
		} else {
			labeler = l
		}
	}

	setPodRole := func(role string) {
		if labeler == nil {
			return
		}
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := labeler.SetRole(ctx, role); err != nil {
				log.Warn("pubsub quasarha pod role label failed", "role", role, "error", err)
			}
		}()
	}

	sup, err := quasarha.NewSupervisor(quasarha.SupervisorConfig{
		Store:    store,
		LeaseKey: leaseKey,
		Self:     ha.Member{ID: nodeID, Addr: nodeAddr},
		Logger:   slogger,
		OnPromote: func(l ha.Lease) {
			log.Info("pubsub quasarha promoted to primary", "node", nodeID, "epoch", uint64(l.Round), "lease", leaseKey)
			setPodRole("primary")
		},
		OnDemote: func(reason string) {
			log.Warn("pubsub quasarha demoted to standby", "node", nodeID, "reason", reason, "clustered", clustered)
			setPodRole("standby")
		},
	})
	if err != nil {
		store.Close()
		return nil, err
	}

	haCtx, haCancel := context.WithCancel(context.Background())
	setPodRole("standby")
	go sup.Run(haCtx)

	if probeAddr := strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_HA_PROBE_ADDR")); probeAddr != "" {
		ln, err := net.Listen("tcp", probeAddr)
		if err != nil {
			haCancel()
			sup.Close()
			store.Close()
			return nil, fmt.Errorf("bind Quasar HA probe %s: %w", probeAddr, err)
		}
		go func() {
			if err := sup.ServeProbes(haCtx, ln, nil); err != nil {
				log.Warn("pubsub quasarha probe server stopped", "error", err)
			}
		}()
	}

	return func() {
		if sup.IsPrimary() {
			sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = sup.StepDown(sctx, 15*time.Second)
			cancel()
		}
		haCancel()
		sup.Close()
		store.Close()
	}, nil
}

// ztLoopbackHostTransport rewrites the HTTP Host header to loopback for *.zt
// requests tunneled to hanzod's loopback-only HTTP listener (:3690), while
// keeping req.URL.Host intact so sdk/zt.HTTPTransport dials the ZT service.
type ztLoopbackHostTransport struct {
	base http.RoundTripper
}

func (t *ztLoopbackHostTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL != nil && strings.HasSuffix(strings.ToLower(req.URL.Hostname()), cloudzt.Suffix) {
		clone := req.Clone(req.Context())
		if port := req.URL.Port(); port != "" {
			clone.Host = net.JoinHostPort("127.0.0.1", port)
		} else {
			clone.Host = "127.0.0.1"
		}
		return t.base.RoundTrip(clone)
	}
	return t.base.RoundTrip(req)
}

// defaultServerName derives a unique NATS server name per pod or brand.
func defaultServerName() string {
	if v := strings.TrimSpace(os.Getenv("CLOUD_PUBSUB_SERVER_NAME")); v != "" {
		return v
	}
	if pod := cmp.Or(strings.TrimSpace(os.Getenv("CLOUD_POD_NAME")), strings.TrimSpace(os.Getenv("POD_NAME"))); pod != "" {
		return "cloud-pubsub-" + pod
	}
	return "cloud-pubsub-" + cmp.Or(strings.TrimSpace(cloud.Brand()), "hanzo")
}
