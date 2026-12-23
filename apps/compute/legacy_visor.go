// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

// legacy_visor.go is the explicit, opt-in rollback backend for the zero-downtime
// cutover off deploy/visor. It is selected ONLY when COMPUTE_BACKEND=visor (or
// when legacy COMPUTE_URL/VISOR_URL is set without COMPUTE_BACKEND=native).
// Once deploy/visor is retired and COMPUTE_URL/VISOR_URL are removed from
// deployment env, delete this file cleanly in one commit.
package compute

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"hanzo.ai/cloud/sdk/env"
	"hanzo.ai/cloud/sdk/text"
	cloudzt "hanzo.ai/cloud/sdk/zt"
	"zap-proto.io/zip"
)

var identityHeaders = []string{"X-Org-Id", "X-User-Id", "X-User-Email", "X-Project-Id", "X-App-Id"}

const (
	defaultLegacyVisorBase = "http://visor.zt:19000"
	maxBody                = 8 << 20
)

func serviceClientID() string     { return env.Or("COMPUTE_CLIENT_ID", "") }
func serviceClientSecret() string { return env.Or("COMPUTE_CLIENT_SECRET", "") }

type legacyVisorBackend struct {
	target string
	cc     *http.Client
}

func newLegacyVisorBackend(target string) *legacyVisorBackend {
	return &legacyVisorBackend{
		target: strings.TrimRight(target, "/"),
		cc: &http.Client{
			Timeout:   30 * time.Second,
			Transport: cloudzt.HTTPTransport(nil),
		},
	}
}

func (cl *legacyVisorBackend) Mode() string   { return "visor" }
func (cl *legacyVisorBackend) Target() string { return cl.target }

type envelope struct {
	Status string          `json:"status"`
	Msg    string          `json:"msg"`
	Data   json.RawMessage `json:"data"`
}

func (cl *legacyVisorBackend) issue(c *zip.Ctx, method, path, query string, body any, extra map[string]string) (*upstream, error) {
	u := cl.target + path
	if query != "" {
		u += "?" + query
	}
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, zip.Errorf(http.StatusInternalServerError, "visor: encode request: %v", err)
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(c.Context(), method, u, rdr)
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "visor: build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	authorize(req, c)
	for _, h := range identityHeaders {
		if v := c.Header(h); v != "" {
			req.Header.Set(h, v)
		}
	}
	for k, v := range extra {
		req.Header.Set(k, v)
	}
	resp, err := cl.cc.Do(req)
	if err != nil {
		return nil, zip.Errorf(http.StatusBadGateway, "visor: unreachable: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	return &upstream{status: resp.StatusCode, contentType: resp.Header.Get("Content-Type"), body: raw}, nil
}

func (cl *legacyVisorBackend) do(c *zip.Ctx, method, path, query string, body any) ([]byte, error) {
	u, err := cl.issue(c, method, path, query, body, nil)
	if err != nil {
		return nil, err
	}
	if u.status < 200 || u.status >= 300 {
		return nil, zip.Errorf(u.status, "visor: upstream %d: %s", u.status, snippet(u.body))
	}
	return u.body, nil
}

func (cl *legacyVisorBackend) call(c *zip.Ctx, method, path, query string, body any, out any) error {
	raw, err := cl.do(c, method, path, query, body)
	if err != nil {
		return err
	}
	var env envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return zip.Errorf(http.StatusBadGateway, "visor: decode envelope: %v", err)
	}
	if env.Status != "" && env.Status != "ok" {
		msg := cmp.Or(strings.TrimSpace(env.Msg), "upstream error")
		if isVisorNotFound(msg) {
			return zip.ErrNotFound("visor: " + msg)
		}
		return zip.Errorf(http.StatusBadGateway, "visor: %s", msg)
	}
	if out != nil && len(env.Data) > 0 && string(env.Data) != "null" {
		if err := json.Unmarshal(env.Data, out); err != nil {
			return zip.Errorf(http.StatusBadGateway, "visor: decode data: %v", err)
		}
	}
	return nil
}

func (cl *legacyVisorBackend) op(c *zip.Ctx, method, path, query string, body any, out any) error {
	raw, err := cl.do(c, method, path, query, body)
	if err != nil {
		return err
	}
	if out == nil || len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return zip.Errorf(http.StatusBadGateway, "visor: decode %s: %v", path, err)
	}
	return nil
}

func notFound(err error) bool {
	var he *zip.HTTPError
	return errors.As(err, &he) && he.Status == http.StatusNotFound
}

// isVisorNotFound recognizes Visor's HTTP 200 error-envelope phrasing for a
// missing resource (for example "no machine evo in hanzo" or "machine not found")
// so callers can map it to 404 instead of 502 bad_gateway (hanzo-inc/cloud#1443).
func isVisorNotFound(msg string) bool {
	lower := strings.ToLower(strings.TrimSpace(msg))
	if strings.Contains(lower, "not found") || strings.Contains(lower, "does not exist") {
		return true
	}
	for _, prefix := range []string{"no machine ", "no cluster ", "no pool ", "no node "} {
		if strings.HasPrefix(lower, prefix) && strings.Contains(lower, " in ") {
			return true
		}
	}
	return false
}

func authorize(req *http.Request, c *zip.Ctx) {
	if id, secret := serviceClientID(), serviceClientSecret(); id != "" && secret != "" {
		req.SetBasicAuth(id, secret)
		return
	}
	if a := c.Header("Authorization"); a != "" {
		req.Header.Set("Authorization", a)
	}
}

func q(pairs ...string) string {
	v := url.Values{}
	for i := 0; i+1 < len(pairs); i += 2 {
		if pairs[i+1] != "" {
			v.Set(pairs[i], pairs[i+1])
		}
	}
	return v.Encode()
}

func snippet(b []byte) string { return text.Cut(strings.TrimSpace(string(b)), 200) }

// ---- computeBackend implementation ----

func (cl *legacyVisorBackend) ListMachines(_ context.Context, c *zip.Ctx, org string) ([]visorMachine, error) {
	var out []visorMachine
	if err := cl.call(c, http.MethodGet, "/v1/machines", q("owner", org), nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (cl *legacyVisorBackend) GetMachine(_ context.Context, c *zip.Ctx, org, name string) (visorMachine, bool, error) {
	var m visorMachine
	if err := cl.call(c, http.MethodGet, machine(org, name), "", nil, &m); err != nil {
		if notFound(err) {
			return visorMachine{}, false, nil
		}
		return visorMachine{}, false, err
	}
	if strings.TrimSpace(m.Name) == "" && strings.TrimSpace(m.Id) == "" {
		return visorMachine{}, false, nil
	}
	return m, true, nil
}

func (cl *legacyVisorBackend) LaunchMachine(_ context.Context, c *zip.Ctx, org string, req launchReq) (launchOutcome, error) {
	var payload any = req
	if strings.EqualFold(strings.TrimSpace(req.Kind), "bot") {
		payload = map[string]any{
			"name":   req.Name,
			"size":   cmp.Or(req.Size, req.InstanceType),
			"region": req.Region,
			"kind":   "bot",
			"dryRun": req.DryRun,
		}
	}
	var data json.RawMessage
	if err := cl.call(c, http.MethodPost, "/v1/machines", q("owner", org), payload, &data); err != nil {
		return launchOutcome{}, err
	}
	if req.DryRun {
		var quote any
		if len(data) > 0 {
			_ = json.Unmarshal(data, &quote)
		}
		return launchOutcome{Quote: quote}, nil
	}
	var wrap struct {
		Machine visorMachine `json:"machine"`
	}
	_ = json.Unmarshal(data, &wrap)
	if wrap.Machine.Name == "" && wrap.Machine.Id == "" {
		_ = json.Unmarshal(data, &wrap.Machine)
	}
	return launchOutcome{Machine: wrap.Machine}, nil
}

func (cl *legacyVisorBackend) DeleteMachine(_ context.Context, c *zip.Ctx, org, name string) error {
	return cl.call(c, http.MethodDelete, machine(org, name), "", nil, nil)
}

func (cl *legacyVisorBackend) ListRegions(_ context.Context, c *zip.Ctx) (catalogList, error) {
	var data catalogList
	if err := cl.call(c, http.MethodGet, "/v1/regions", "", nil, &data); err != nil {
		return nil, err
	}
	return data, nil
}

func (cl *legacyVisorBackend) ListSizes(_ context.Context, c *zip.Ctx) (catalogList, error) {
	var data catalogList
	if err := cl.call(c, http.MethodGet, "/v1/sizes", "", nil, &data); err != nil {
		return nil, err
	}
	return data, nil
}

func (cl *legacyVisorBackend) ListNodePools(_ context.Context, c *zip.Ctx, org string) ([]visorNodePool, error) {
	var pools []visorNodePool
	if err := cl.call(c, http.MethodGet, "/v1/pools", q("owner", org), nil, &pools); err != nil {
		return nil, err
	}
	return pools, nil
}

func (cl *legacyVisorBackend) CreateNodePool(_ context.Context, c *zip.Ctx, org string, in *poolCreate) (visorNodePool, error) {
	spec := map[string]any{
		"name": strings.TrimSpace(in.Name), "size": strings.TrimSpace(in.Size), "count": in.Count,
		"minNodes": in.MinNodes, "maxNodes": in.MaxNodes, "autoScale": in.AutoScale,
	}
	var created visorNodePool
	if err := cl.call(c, http.MethodPost, "/v1/pools",
		q("owner", org, "provider", strings.TrimSpace(in.Provider), "clusterId", strings.TrimSpace(in.ClusterID)),
		spec, &created); err != nil {
		return visorNodePool{}, err
	}
	return created, nil
}

func (cl *legacyVisorBackend) ScaleNodePool(_ context.Context, c *zip.Ctx, org string, in *poolScale) (visorNodePool, error) {
	var scaled visorNodePool
	if err := cl.call(c, http.MethodPut, pool(org, strings.TrimSpace(in.PoolID))+"/size",
		q("count", strconv.Itoa(in.Count)), nil, &scaled); err != nil {
		return visorNodePool{}, err
	}
	return scaled, nil
}

func (cl *legacyVisorBackend) DeleteNodePool(_ context.Context, c *zip.Ctx, org string, in *poolRef) error {
	return cl.call(c, http.MethodDelete, pool(org, strings.TrimSpace(in.PoolID)), "", nil, nil)
}

func (cl *legacyVisorBackend) ListK8sClusters(_ context.Context, c *zip.Ctx, org string) ([]visorKubernetesCluster, error) {
	var clusters []visorKubernetesCluster
	if err := cl.call(c, http.MethodGet, "/v1/k8s/clusters", q("owner", org), nil, &clusters); err != nil {
		return nil, err
	}
	return clusters, nil
}

func (cl *legacyVisorBackend) GetK8sCluster(_ context.Context, c *zip.Ctx, org, id string) (visorKubernetesClusterDetail, bool, error) {
	var d visorKubernetesClusterDetail
	if err := cl.call(c, http.MethodGet, "/v1/k8s/clusters/"+id, q("owner", org), nil, &d); err != nil {
		if notFound(err) {
			return visorKubernetesClusterDetail{}, false, nil
		}
		return visorKubernetesClusterDetail{}, false, err
	}
	if d.ID == "" && d.Name == "" {
		return visorKubernetesClusterDetail{}, false, nil
	}
	return d, true, nil
}

func (cl *legacyVisorBackend) CreateK8sCluster(_ context.Context, c *zip.Ctx, org string, req createClusterReq) (visorKubernetesCluster, error) {
	var kc visorKubernetesCluster
	if err := cl.call(c, http.MethodPost, "/v1/k8s/clusters", q("owner", org), req, &kc); err != nil {
		return visorKubernetesCluster{}, err
	}
	return kc, nil
}

func (cl *legacyVisorBackend) DeleteK8sCluster(_ context.Context, c *zip.Ctx, org, id string) error {
	return cl.call(c, http.MethodDelete, "/v1/k8s/clusters/"+id, q("owner", org), nil, nil)
}

func (cl *legacyVisorBackend) ListK8sNodes(_ context.Context, c *zip.Ctx, org string) ([]visorMachine, bool, error) {
	var res visorNodes
	if err := cl.op(c, http.MethodGet, "/v1/k8s/nodes", q("owner", org), nil, &res); err != nil {
		return nil, false, err
	}
	if res.Nodes == nil {
		return nil, false, nil
	}
	return res.Nodes, true, nil
}

func (cl *legacyVisorBackend) ListAgents(_ context.Context, c *zip.Ctx, org string) ([]agentBinding, error) {
	var out bindingList
	if err := cl.op(c, http.MethodGet, "/v1/machines/agents", q("owner", org), nil, &out); err != nil {
		return nil, err
	}
	if out.AgentBindings == nil {
		return []agentBinding{}, nil
	}
	return out.AgentBindings, nil
}

func (cl *legacyVisorBackend) BindAgent(_ context.Context, c *zip.Ctx, org, machineID, agentName, botVersion string) (agentBinding, error) {
	var binding agentBinding
	if err := cl.op(c, http.MethodPut, machine(org, machineID)+"/agent", "",
		map[string]any{"agentName": agentName, "botVersion": botVersion}, &binding); err != nil {
		return agentBinding{}, err
	}
	return binding, nil
}

func (cl *legacyVisorBackend) GetAgent(_ context.Context, c *zip.Ctx, org, machineID string) (agentBinding, bool, error) {
	var binding agentBinding
	if err := cl.op(c, http.MethodGet, machine(org, machineID)+"/agent", "", nil, &binding); err != nil {
		if notFound(err) {
			return agentBinding{}, false, nil
		}
		return agentBinding{}, false, err
	}
	if !binding.identifies() {
		return agentBinding{}, false, nil
	}
	return binding, true, nil
}

func (cl *legacyVisorBackend) UnbindAgent(_ context.Context, c *zip.Ctx, org, machineID string) error {
	return cl.op(c, http.MethodDelete, machine(org, machineID)+"/agent", "", nil, nil)
}

func (cl *legacyVisorBackend) ComputerAction(_ context.Context, c *zip.Ctx, org, machineID string, payload any, extra map[string]string) (*upstream, error) {
	return cl.issue(c, http.MethodPost, machine(org, machineID)+"/computer", "", payload, extra)
}
