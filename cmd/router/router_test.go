/*
Copyright 2026 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	errcommon "github.com/llm-d/llm-d-router/pkg/common/error"
	"github.com/llm-d/llm-d-router/pkg/common/grpc/grpcframe"
	"github.com/llm-d/llm-d-router/pkg/common/grpc/grpctest"
	sglangapiv1 "github.com/llm-d/llm-d-router/pkg/common/grpc/sglang/gen/apiv1"
	"github.com/llm-d/llm-d-router/pkg/common/grpc/vllm/gen/vllmpb"
	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	"github.com/llm-d/llm-d-router/pkg/common/routing"
	"github.com/llm-d/llm-d-router/pkg/coordinator/config"
	"github.com/llm-d/llm-d-router/pkg/epp/engine"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkfc "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	localsyncer "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/cross_plugin/local"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/flowcontrol/saturationdetector/concurrency"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/profilehandler/headerprofile"
	"github.com/llm-d/llm-d-router/pkg/epp/scheduling/capture"
)

// workerCall is what the fake worker pod received.
type workerCall struct {
	path       string
	callerAuth string
	body       string
}

// startWorker starts a fake worker pod and writes the file-discovery
// endpoints file that points at it. Only POST calls are recorded: the engine
// also scrapes the pod's /metrics.
func startWorker(t *testing.T) (string, <-chan workerCall) {
	t.Helper()
	calls := make(chan workerCall, 4)
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		body, _ := io.ReadAll(r.Body)
		calls <- workerCall{path: r.URL.Path, callerAuth: r.Header.Get(reqcommon.TrustedCallerAuthHeaderKey), body: string(body)}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"cmpl-1","object":"text_completion","model":"m","choices":[{"index":0,"text":"ok","finish_reason":"stop"}]}`)
	}))
	t.Cleanup(worker.Close)
	return writeEndpoints(t, worker.Listener.Addr().String()), calls
}

// writeEndpoints writes a file-discovery endpoints file with one pod at each
// of addrs.
func writeEndpoints(t *testing.T, addrs ...string) string {
	t.Helper()
	text := []byte("endpoints:\n")
	for i, addr := range addrs {
		host, port, err := net.SplitHostPort(addr)
		require.NoError(t, err)
		text = fmt.Appendf(text, "  - name: worker-%d\n    address: %q\n    port: %q\n", i, host, port)
	}
	path := filepath.Join(t.TempDir(), "endpoints.yaml")
	require.NoError(t, os.WriteFile(path, text, 0o600))
	return path
}

// startRouter runs runRouter on an ephemeral port until /readyz answers 200.
// stop cancels it and returns its error.
func startRouter(t *testing.T, cfg *routerConfig) (url string, stop func() error) {
	t.Helper()
	return startRouterWithScopes(t, cfg, hasPreDecodeWorkerStage(cfg.coordinator.Pipeline.Steps))
}

func startRouterWithScopes(t *testing.T, cfg *routerConfig, multiStage bool) (url string, stop func() error) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	url = "http://" + lis.Addr().String()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- runRouter(ctx, cfg, lis, multiStage) }()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, http.StatusOK, readyzStatus(url))
	}, 10*time.Second, 20*time.Millisecond)
	return url, func() error {
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(10 * time.Second):
			return errors.New("runRouter did not return after cancel")
		}
	}
}

// rolloutScreener filters on the revision header without revision gating, so
// the unlabeled file-discovery pod stays a candidate when the request names no
// revision.
const rolloutScreener = `  - name: rollout
    type: disaggregatedset-rollout-screener
    parameters:
      scope:
        labelSelector: ""
      revisionGating:
        mode: disabled
`

// eppConfigText is a file-discovery EPP config. plugins are extra plugin
// list entries.
func eppConfigText(endpointsPath string, plugins ...string) string {
	return fmt.Sprintf(`apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - name: file-disc
    type: file-discovery
    parameters:
      path: %q
      watchFile: false
  - name: random-picker
    type: random-picker
  - name: single-profile-handler
    type: single-profile-handler
%sschedulingProfiles:
  - name: default
    plugins:
      - pluginRef: random-picker
dataLayer:
  discovery:
    endpoints:
      pluginRef: file-disc
`, endpointsPath, strings.Join(plugins, ""))
}

// indent prefixes every line of s with four spaces.
func indent(s string) string {
	const pad = "    "
	return pad + strings.ReplaceAll(strings.TrimRight(s, "\n"), "\n", "\n"+pad)
}

func TestRunRouter_FileDiscovery(t *testing.T) {
	for _, tc := range []struct {
		name     string
		pipeline string
		plugins  []string
		// revision is a client x-llm-d-disagg-revision naming no pod's
		// revision. The request still succeeds when the pipeline drops it.
		revision string
		// wantKVTransfer: the worker call carries the kv_transfer_params the
		// pipeline writes, which the engine keeps only for a trusted caller.
		wantKVTransfer bool
	}{
		{name: "passthrough", pipeline: "pipeline:\n  steps: []\n"},
		{name: "decode_step", pipeline: "pipeline:\n  kv_connector: kv-none\n  steps:\n    - type: decode\n", wantKVTransfer: true},
		{
			name:           "decode_step_drops_client_revision",
			pipeline:       "pipeline:\n  kv_connector: kv-none\n  steps:\n    - type: decode\n",
			plugins:        []string{rolloutScreener},
			revision:       "no-such-revision",
			wantKVTransfer: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			endpoints, calls := startWorker(t)
			cfg, err := loadConfig(writeConfig(t, `
server:
  secure_serving: false
  metrics_port: 0
  shutdown_timeout: 5s
`+tc.pipeline+`
epp:
  pool_name: pool
  allow_experimental_plugins: true
  config_text: |
`+indent(eppConfigText(endpoints, tc.plugins...))+"\n"))
			require.NoError(t, err)
			url, stop := startRouter(t, cfg)

			// A client kv_transfer_params never reaches the worker: the engine
			// strips it on passthrough, and the decode step replaces it.
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url+"/v1/completions", strings.NewReader(`{"model":"m","prompt":"hi","max_tokens":1,"kv_transfer_params":{"remote_host":"client-host"}}`))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/json")
			if tc.revision != "" {
				req.Header.Set(reqcommon.DisaggregatedRevisionHeaderKey, tc.revision)
			}
			resp, err := noKeepAlive.Do(req)
			require.NoError(t, err)
			body, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
			assert.Contains(t, string(body), "cmpl-1")

			call := <-calls
			assert.Equal(t, "/v1/completions", call.path)
			assert.Contains(t, call.body, `"prompt":"hi"`)
			assert.Empty(t, call.callerAuth, "the trust token must not reach the worker")
			assert.Equal(t, tc.wantKVTransfer, strings.Contains(call.body, `"kv_transfer_params"`), call.body)
			assert.NotContains(t, call.body, "client-host")
			require.NoError(t, stop())
		})
	}
}

type drainTestSyncer struct {
	*localsyncer.LocalSyncer
	serving context.Context
	closed  atomic.Int32
	bounded atomic.Bool
}

func (s *drainTestSyncer) Close(ctx context.Context) {
	_, deadline := ctx.Deadline()
	s.bounded.Store(deadline && ctx.Err() == nil && s.serving.Err() == nil)
	s.closed.Add(1)
}

func TestRunRouter_ClosesSyncerAfterDrain(t *testing.T) {
	const syncerType = "router-drain-syncer"
	syncer := &drainTestSyncer{}
	fwkplugin.Register(syncerType, fwkplugin.StabilityBeta, func(name string, _ *json.Decoder, handle fwkplugin.Handle) (fwkplugin.Plugin, error) {
		syncer.LocalSyncer = localsyncer.NewLocalSyncer(name, "test-replica")
		syncer.serving = handle.Context()
		return syncer, nil
	})
	t.Cleanup(func() {
		delete(fwkplugin.Registry, syncerType)
		delete(fwkplugin.RegistryMetadata, syncerType)
	})

	blocked, release := context.WithCancel(t.Context())
	defer release()
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[]}\n\n")
		_ = http.NewResponseController(w).Flush()
		<-blocked.Done()
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(worker.Close)
	endpoints := writeEndpoints(t, worker.Listener.Addr().String())
	eppText := eppConfigText(endpoints, "  - type: "+syncerType+"\n") +
		"  crossReplica:\n    syncerPluginRef: " + syncerType + "\n"
	cfg, err := loadConfig(writeConfig(t, `
server:
  secure_serving: false
  metrics_port: 0
  shutdown_timeout: 5s
pipeline:
  steps: []
epp:
  pool_name: pool
  config_text: |
`+indent(eppText)+"\n"))
	require.NoError(t, err)
	url, stop := startRouter(t, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/v1/completions", strings.NewReader(`{"model":"m","prompt":"hi","stream":true}`))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := noKeepAlive.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	stopped := make(chan error, 1)
	go func() { stopped <- stop() }()
	// Shutdown closes the listener before waiting for the in-flight request.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Zero(c, readyzStatus(url))
	}, 3*time.Second, 10*time.Millisecond)
	assert.Zero(t, syncer.closed.Load())
	release()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Contains(t, string(body), "data: [DONE]")
	require.NoError(t, <-stopped)
	require.Equal(t, int32(1), syncer.closed.Load())
	require.True(t, syncer.bounded.Load())
	require.ErrorIs(t, syncer.serving.Err(), context.Canceled)
}

// TestRunRouter_RetryAvoidsUnreachablePod sends requests to a pool where one
// of the two pods refuses connections. A retry with the x-request-id of a
// request that failed on that pod is served by the other one.
func TestRunRouter_RetryAvoidsUnreachablePod(t *testing.T) {
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"cmpl-1","object":"text_completion","model":"m","choices":[{"index":0,"text":"ok","finish_reason":"stop"}]}`)
	}))
	t.Cleanup(worker.Close)
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, closed.Close())

	eppText := strings.Replace(eppConfigText(writeEndpoints(t, worker.Listener.Addr().String(), closed.Addr().String()), `  - name: retry
    type: retry-avoidance-filter
    parameters:
      sources:
        - header: x-request-id
`), "      - pluginRef: random-picker\n", "      - pluginRef: retry\n      - pluginRef: random-picker\n", 1)
	cfg, err := loadConfig(writeConfig(t, `
server:
  secure_serving: false
  metrics_port: 0
  shutdown_timeout: 5s
pipeline:
  steps: []
epp:
  pool_name: pool
  allow_experimental_plugins: true
  config_text: |
`+indent(eppText)+"\n"))
	require.NoError(t, err)
	url, stop := startRouter(t, cfg)

	send := func(id string) int {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url+"/v1/completions", strings.NewReader(`{"model":"m","prompt":"hi","max_tokens":1}`))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(reqcommon.RequestIDHeaderKey, id)
		resp, err := noKeepAlive.Do(req)
		require.NoError(t, err)
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	failed := 0
	for i := range 40 {
		id := fmt.Sprintf("request-%d", i)
		if send(id) == http.StatusOK {
			continue
		}
		failed++
		assert.Equal(t, http.StatusOK, send(id), "%s was retried on the pod that refused it", id)
	}
	assert.NotZero(t, failed, "no request reached the closed port")
	require.NoError(t, stop())
}

// The router verifies the worker against the backend CA, authenticates with
// the backend client certificate, and picks up a certificate rotated on disk
// without a restart.
func TestRunRouter_BackendClientCert(t *testing.T) {
	v1, err := clientCertV1()
	require.NoError(t, err)
	v2, err := clientCertV2()
	require.NoError(t, err)
	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	writeClientCert(t, v1, certPath, keyPath)

	// The worker answers with the common name of the client certificate.
	worker := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":"cmpl-1","object":"text_completion","model":"m","choices":[{"index":0,"text":%q,"finish_reason":"stop"}]}`,
			r.TLS.PeerCertificates[0].Subject.CommonName)
	}))
	worker.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert}
	worker.StartTLS()
	t.Cleanup(worker.Close)

	cfg, err := loadConfig(writeConfig(t, fmt.Sprintf(`
server:
  secure_serving: false
  metrics_port: 0
  shutdown_timeout: 5s
pipeline:
  steps: []
backend:
  scheme: https
  ca_cert_path: %q
  client_cert_path: %q
  client_key_path: %q
epp:
  pool_name: pool
  allow_experimental_plugins: true
  config_text: |
`, writePEM(t, worker.Certificate().Raw), certPath, keyPath)+indent(eppConfigText(writeEndpoints(t, worker.Listener.Addr().String())))+"\n"))
	require.NoError(t, err)
	url, stop := startRouter(t, cfg)

	completion := func() (string, error) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url+"/v1/completions", strings.NewReader(`{"model":"m","prompt":"hi","max_tokens":1}`))
		if err != nil {
			return "", err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := noKeepAlive.Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return "", err
		}
		if resp.StatusCode != http.StatusOK {
			return "", fmt.Errorf("status %d: %s", resp.StatusCode, body)
		}
		return string(body), nil
	}
	body, err := completion()
	require.NoError(t, err)
	require.Contains(t, body, "client-v1")

	// The watcher also polls the files, so a write that lands before its
	// watch is added is still read.
	writeClientCert(t, v2, certPath, keyPath)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		body, err := completion()
		if assert.NoError(c, err) {
			assert.Contains(c, body, "client-v2")
		}
	}, 15*time.Second, 50*time.Millisecond)
	require.NoError(t, stop())
}

// With no steps, server.New registers no gRPC routes, so a generate RPC
// reaches the worker only if runRouter adds it to the passthrough allowlist.
// The engine accepts the method because the vllm.Inference parser claims it.
func TestRunRouter_GRPCPassthrough(t *testing.T) {
	worker := grpctest.NewVLLMUpstream(t, grpctest.VLLMUpstreamOptions{
		Respond: func(call grpctest.VLLMCall) ([]*vllmpb.GenerateResponse, error) {
			if call.Request.GetRequestId() == "unavailable" {
				return nil, status.Error(codes.Unavailable, "draining")
			}
			return []*vllmpb.GenerateResponse{grpctest.DefaultVLLMResponse()}, nil
		},
	})
	eppText := eppConfigText(writeEndpoints(t, worker.Addr()), "  - type: vllminference-parser\n") +
		"requestHandler:\n  parsers:\n    - pluginRef: vllminference-parser\n"
	cfg, err := loadConfig(writeConfig(t, `
server:
  secure_serving: false
  metrics_port: 0
  shutdown_timeout: 5s
pipeline:
  steps: []
epp:
  pool_name: pool
  config_text: |
`+indent(eppText)+"\n"))
	require.NoError(t, err)
	url, stop := startRouter(t, cfg)

	conn := grpctest.Dial(t, strings.TrimPrefix(url, "http://"))
	client := vllmpb.NewInferenceClient(conn)
	request := func(id string) error {
		_, err := client.Generate(t.Context(), &vllmpb.GenerateRequest{
			RequestId: id,
			Model:     "m",
			Prompt:    &vllmpb.GenerateRequest_TokenIds{TokenIds: &vllmpb.TokenIds{Ids: []uint32{1, 2, 3}}},
		})
		return err
	}
	require.NoError(t, request("r1"))
	call, ok := worker.LastCall()
	require.True(t, ok)
	assert.Equal(t, vllmpb.Inference_Generate_FullMethodName, call.Path)

	// A trailers-only status keeps its code. Losing it fails some calls, not all.
	for range 20 {
		require.Equal(t, codes.Unavailable, status.Code(request("unavailable")))
	}

	_ = conn.Close()
	require.NoError(t, stop())
}

func TestRunRouter_StartupErrors(t *testing.T) {
	const decodePipeline = "pipeline:\n  kv_connector: kv-none\n  steps:\n    - type: decode\n"
	customRevision := strings.Replace(rolloutScreener, "        mode: disabled\n", "        mode: disabled\n        revisionHeaderName: x-revision\n", 1)
	for _, tc := range []struct {
		name     string
		server   string
		pipeline string
		epp      string
		plugins  []string
		want     string
	}{
		{
			name:     "revision_header_dropped_from_forward_list",
			pipeline: "pipeline:\n  kv_connector: kv-none\n  forward_response_headers: [x-other]\n  steps:\n    - type: decode\n",
			plugins:  []string{rolloutScreener},
			want:     reqcommon.DisaggregatedRevisionHeaderKey,
		},
		{
			name:     "custom_revision_header_not_forwarded",
			pipeline: decodePipeline,
			plugins:  []string{customRevision},
			want:     "x-revision",
		},
		{
			name:     "decision_history_with_file_discovery",
			pipeline: decodePipeline,
			epp:      "  scheduling_decisions_history: 10\n",
			want:     "epp.scheduling_decisions_history",
		},
		{
			name:     "scheduling_capture_with_file_discovery",
			pipeline: decodePipeline,
			epp:      "  enable_scheduling_capture: true\n",
			want:     "epp.enable_scheduling_capture",
		},
		{
			name:     "metrics_cert_dir_with_file_discovery",
			server:   "  metrics_cert_dir: /etc/router/metrics\n",
			pipeline: decodePipeline,
			want:     "server.metrics_cert_dir",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			endpoints, _ := startWorker(t)
			cfg, err := loadConfig(writeConfig(t, `
server:
  secure_serving: false
  metrics_port: 0
`+tc.server+tc.pipeline+`
epp:
  pool_name: pool
  allow_experimental_plugins: true
`+tc.epp+`  config_text: |
`+indent(eppConfigText(endpoints, tc.plugins...))+"\n"))
			require.NoError(t, err)
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			t.Cleanup(func() { _ = lis.Close() })
			// Bounds a router that starts serving instead of failing.
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			require.ErrorContains(t, runRouter(ctx, cfg, lis, hasPreDecodeWorkerStage(cfg.coordinator.Pipeline.Steps)), tc.want)
		})
	}
}

// buildManager runs newManager for a router with Kubernetes discovery and
// returns the metrics server options it built. A static REST mapper stands in
// for the API server. server adds keys to the server block, and engineOpts
// adds options to the engine.
func buildManager(t *testing.T, server string, engineOpts ...engine.Option) (metricsserver.Options, error) {
	t.Helper()
	cfg, err := loadConfig(writeConfig(t, "server:\n  metrics_port: 9090\n"+server+`epp:
  pool_name: pool
  pool_namespace: ns
  endpoint_selector: app=vllm
  endpoint_target_ports: [8000]
  config_text: |
    apiVersion: llm-d.ai/v1
    kind: EndpointPickerConfig
    plugins:
      - type: random-picker
    schedulingProfiles:
      - name: default
        plugins:
          - pluginRef: random-picker
`))
	require.NoError(t, err)
	loaded, err := engine.LoadRawConfig(t.Context(), &cfg.engine)
	require.NoError(t, err)
	disc, err := engine.NewKubernetesDiscovery(&cfg.engine)
	require.NoError(t, err)
	eng, err := engine.New(t.Context(), cfg.engine,
		append([]engine.Option{engine.WithRawConfig(loaded), engine.WithEndpointDiscovery(disc)}, engineOpts...)...)
	require.NoError(t, err)

	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{corev1.SchemeGroupVersion})
	mapper.Add(corev1.SchemeGroupVersion.WithKind("Pod"), meta.RESTScopeNamespace)
	var opts metricsserver.Options
	_, err = newManager(&rest.Config{Host: "http://127.0.0.1"}, cfg, eng, disc, false, func(o *ctrl.Options) {
		skipNameValidation := true
		o.Controller.SkipNameValidation = &skipNameValidation
		o.MapperProvider = func(*rest.Config, *http.Client) (meta.RESTMapper, error) { return mapper, nil }
		// The manager adds the admin handlers to this map.
		if o.Metrics.ExtraHandlers == nil {
			o.Metrics.ExtraHandlers = map[string]http.Handler{}
		}
		opts = o.Metrics
	})
	return opts, err
}

// startMetricsServer serves opts on a loopback port and returns its address.
// The auth filter rejects a request without a token before any API call, so
// the rest config host is never dialed.
func startMetricsServer(t *testing.T, opts metricsserver.Options) string {
	t.Helper()
	opts.BindAddress = "127.0.0.1:0"
	srv, err := metricsserver.NewServer(opts, &rest.Config{Host: "https://127.0.0.1:1"}, &http.Client{})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	withAddr, ok := srv.(interface{ GetBindAddr() string })
	require.True(t, ok)
	require.Eventually(t, func() bool { return withAddr.GetBindAddr() != "" }, 10*time.Second, 10*time.Millisecond)
	return withAddr.GetBindAddr()
}

func TestNewManager_MetricsAuth(t *testing.T) {
	for _, tc := range []struct {
		name   string
		server string
		want   int
	}{
		{name: "auth_by_default", want: http.StatusUnauthorized},
		{name: "auth_off", server: "  metrics_endpoint_auth: false\n", want: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts, err := buildManager(t, tc.server, engine.WithCaptureRecorder(&capture.Recorder{}))
			require.NoError(t, err)
			addr := startMetricsServer(t, opts)
			for _, path := range []string{"/metrics", engine.PluginStateDebugPath, engine.SchedulingCaptureStatusPath} {
				resp, err := noKeepAlive.Get("http://" + addr + path)
				require.NoError(t, err)
				_ = resp.Body.Close()
				assert.Equal(t, tc.want, resp.StatusCode, path)
			}
		})
	}
}

// Without the files, controller-runtime would serve a self-signed certificate.
func TestNewManager_MetricsCertDirWithoutFiles(t *testing.T) {
	_, err := buildManager(t, "  metrics_cert_dir: "+t.TempDir()+"\n")
	require.ErrorIs(t, err, os.ErrNotExist)
	require.ErrorContains(t, err, "server.metrics_cert_dir")
}

type detector interface {
	fwkfc.SaturationDetector
	fwkfc.StageHoldTracker
	fwksched.Filter
	fwkplugin.ConsumerPlugin
}
type runAhead struct {
	detector
	h                                   fwkplugin.Handle
	t                                   *testing.T
	url                                 string
	ctx                                 context.Context
	calls                               chan workerLeg
	pending, decoding                   []workerLeg
	results                             chan error
	admitted, holds, acquired, prefills atomic.Int64
	local412                            atomic.Bool
	decode                              atomic.Pointer[fwkdl.Endpoint]
	transfers                           [][2]int64
	eos                                 chan struct{}
}

func (d *runAhead) ReserveDispatch(id string) bool {
	d.admitted.Add(1)
	return assert.True(d.t, d.detector.ReserveDispatch(id))
}
func (d *runAhead) AcquireHold(id, stage string) bool {
	d.holds.Add(1)
	d.acquired.Add(1)
	return assert.True(d.t, d.detector.AcquireHold(id, stage))
}
func (d *runAhead) ReleaseHold(id, stage string) bool {
	d.holds.Add(-1)
	return assert.True(d.t, d.detector.ReleaseHold(id, stage))
}
func (d *runAhead) Saturation(ctx context.Context, eps []fwkdl.Endpoint) float64 {
	if fwkfc.SaturationStageFromContext(ctx) == "decode" && len(eps) > 0 {
		d.decode.Store(new(eps[0]))
	}
	return d.detector.Saturation(ctx, eps)
}
func (d *runAhead) load(role string) int64 {
	n, _ := d.h.Plugin("inflight-load-producer").(fwkdl.LocalInFlightLoadReader).LocalInFlightLoad("default/" + role)
	return n
}
func (d *runAhead) WithLoadTransition(fn func()) {
	d.detector.WithLoadTransition(func() { fn(); d.transfers = append(d.transfers, [2]int64{d.load("decode"), d.holds.Load()}) })
}
func (d *runAhead) ResponseBody(_ context.Context, _ *fwksched.InferenceRequest, r *fwkrh.Response, ep *fwkdl.EndpointMetadata) {
	if r.EndOfStream && ep.ID.Name == "decode" {
		d.eos <- struct{}{}
	}
}
func (*runAhead) Produces() map[fwkplugin.DataKey]any {
	return map[fwkplugin.DataKey]any{fwkrh.ConditionalDecodeHandledAttributeKey: fwkrh.ConditionalDecodeForward}
}
func (d *runAhead) PreRequest(ctx context.Context, r *fwksched.InferenceRequest, _ *fwksched.SchedulingResult) error {
	if routing.IsConditionalDecode(r.Headers) {
		fwkrh.PutConditionalDecodeDecision(r, fwkrh.ConditionalDecodeForward)
	}
	if d.local412.Swap(false) {
		return errcommon.Error{Code: errcommon.PreconditionFailed, Msg: "local cache miss"}
	}
	return ctx.Err()
}

type workerLeg struct {
	http.ResponseWriter
	role     string
	stream   bool
	canceled <-chan struct{}
	done     chan struct{}
}

func (l workerLeg) reply(body string) { _, _ = io.WriteString(l, body); close(l.done) }
func (d *runAhead) next(role string) workerLeg {
	select {
	case leg := <-d.calls:
		require.Equal(d.t, role, leg.role)
		return leg
	case err := <-d.results:
		d.t.Fatalf("finished before %s: %v", role, err)
	case <-d.ctx.Done():
		d.t.Fatal(d.ctx.Err())
	}
	return workerLeg{}
}
func startRunAheadRouter(t *testing.T, limit int, mode string, force bool, reruns int) *runAhead {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	d := &runAhead{t: t, ctx: ctx, eos: make(chan struct{}, 16), calls: make(chan workerLeg, 16), results: make(chan error, 16)}
	missing, eps := strings.HasPrefix(mode, "no_decode"), make([]string, 0, 2)
	for _, role := range map[bool][]string{true: {"prefill"}, false: {"prefill", "decode"}}[missing] {
		mux := http.NewServeMux()
		mux.HandleFunc("POST /", func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			w.Header().Set(reqcommon.HeaderContentType, "application/json")
			if role == "prefill" {
				w.Header().Set(routing.PrefillEndpointHeader, r.Host)
			}
			if mode == "sglang" {
				w.Header().Set(reqcommon.HeaderContentType, grpcframe.MediaType)
				w.Header().Set("Trailer", grpcframe.HeaderStatus)
				_ = http.NewResponseController(w).Flush()
				w.Header().Set(grpcframe.HeaderStatus, grpcframe.StatusOK)
			}
			done := make(chan struct{})
			leg := workerLeg{w, role, strings.Contains(string(body), `"stream":true`), r.Context().Done(), done}
			if missing {
				d.prefills.Add(1)
				leg.reply(kvReply)
				return
			}
			d.calls <- leg
			select {
			case <-done:
			case <-t.Context().Done():
			}
		})
		srv := grpctest.NewH2CServer(t, mux)
		host, port, _ := strings.Cut(srv.Listener.Addr().String(), ":")
		eps = append(eps, fmt.Sprintf("  - {name: %[1]s, address: %q, port: %q, labels: {llm-d.ai/role: %[1]s}}", role, host, port))
	}
	key, ref, connector, extras := concurrency.ConcurrencyDetectorType, concurrency.ConcurrencyDetectorType, "kv-nixl", ""
	params := fmt.Sprintf("{maxConcurrency: 8, headroom: 0, failOpen: %t, endpointOverrides: [{matchLabels: {llm-d.ai/role: prefill}, maxConcurrency: %d}]}", mode == "fail_open", 8+max(limit, 0))
	setting := map[int]string{0: ", runAheadLimit: 0", 2: ", runAheadLimit: 2"}[limit]
	decodeFilters := "{pluginRef: decode-filter}"
	switch mode {
	case "no_decode_limit_0_composite":
		ref, extras = "max-saturation-detector", ", {type: max-saturation-detector, parameters: {detectors: [concurrency-detector]}}"
	case "prefix", "prefix_concurrency_first":
		if mode == "prefix" {
			decodeFilters += ", {pluginRef: concurrency-detector}"
		} else {
			decodeFilters = "{pluginRef: concurrency-detector}, " + decodeFilters
		}
		extras = `, {type: prefix-cache-aware-admitter, parameters: {saturationDetectorRef: concurrency-detector, shedThreshold: 1, minHitRatio: 1, minUncachedTokens: 32, sheddablePriorityBelow: 1}},
      {type: approx-prefix-cache-producer, parameters: {autoTune: false, lruCapacityPerServer: 1}}`
	case "sglang":
		connector, extras = "kv-sglang", ", {type: sglanggrpc-parser}"
	}
	cfg, err := loadConfig(writeConfig(t, fmt.Sprintf(`
server: {secure_serving: false, metrics_port: 0, shutdown_timeout: 5s}
pipeline: {kv_connector: %s, max_step_reruns: %d, steps: [%s{type: prefill}, {type: decode}]}
epp:
  pool_name: pool
  allow_experimental_plugins: true
  config_text: |
    apiVersion: llm-d.ai/v1
    kind: EndpointPickerConfig
    featureGates: [flowControl]
    flowControl: {maxRequests: "16", priorityBands: [{priority: 0, maxRequests: "16"}], saturationDetector: {pluginRef: %s}, noEndpointRequestTTL: 100ms%s}
    plugins: [{type: file-discovery, parameters: {path: %q, watchFile: false}},
      {type: header-profile-handler, parameters: {reportPrefillEndpoint: true}},
      {type: random-picker}, {type: prefill-filter}, {type: decode-filter},
      {type: %s, parameters: %s}%s]
    %s
    schedulingProfiles:
    - {name: prefill, plugins: [{pluginRef: prefill-filter}, {pluginRef: random-picker}]}
    - {name: decode, plugins: [%s, {pluginRef: random-picker}]}
    dataLayer: {discovery: {endpoints: {pluginRef: file-discovery}}}
`, connector, reruns, map[string]string{"probe": "{type: conditional-decode}, "}[mode], ref, setting, writeConfig(t, "endpoints:\n"+strings.Join(eps, "\n")), key, params, extras, map[string]string{"sglang": "requestHandler: {parsers: [{pluginRef: sglanggrpc-parser}]}"}[mode], decodeFilters)))
	require.NoError(t, err)
	cfg.coordinator.Pipeline.ForceStream, cfg.coordinator.Pipeline.ForceStreamDelivery = force, "buffered"
	engine.RegisterInTreePlugins()
	orig := fwkplugin.Registry[key]
	fwkplugin.Registry[key] = func(name string, params *json.Decoder, h fwkplugin.Handle) (fwkplugin.Plugin, error) {
		plugin, err := orig(name, params, h)
		if err != nil {
			return nil, err
		}
		d.detector, d.h = plugin.(detector), h
		return d, nil
	}
	t.Cleanup(func() { fwkplugin.Registry[key] = orig })
	url, stop := startRouterWithScopes(t, cfg, true)
	d.url = url
	t.Cleanup(func() {
		require.NoError(t, stop())
		require.Zero(t, d.holds.Load())
		require.Empty(t, d.calls)
		for _, v := range d.transfers {
			require.LessOrEqual(t, v[0]+v[1], int64(8+max(0, limit)))
		}
		if mode == "sglang" && limit == 0 {
			require.Equal(t, [][2]int64{{0, 1}, {1, 0}, {0, 1}, {1, 0}, {0, 0}}, slices.Compact(d.transfers))
		}
	})
	return d
}
func TestScopePipelineSelection(t *testing.T) {
	require.False(t, hasPreDecodeWorkerStage(nil) || hasPreDecodeWorkerStage([]config.StepConfig{{Type: "prefill"}}))
	for stage, want := range map[string]bool{"render": false, "epp-split": false, "encode": true, "prefill": true, "conditional-decode": true, "omni-stage": true} {
		require.Equal(t, want, hasPreDecodeWorkerStage([]config.StepConfig{{Type: stage}, {Type: "decode"}}), stage)
	}
	require.False(t, hasPreDecodeWorkerStage([]config.StepConfig{{Type: "decode"}}))
}

func TestEngine_ZeroValueOpenRequestScope(t *testing.T) {
	ctx, scope := new(engine.Engine).OpenRequestScope(t.Context())
	require.Nil(t, scope)
	require.Same(t, t.Context(), ctx)
}

const kvReply = `{"kv_transfer_params":{"remote_block_ids":[1]}}`
const completionReply = `{"id":"cmpl-1","object":"text_completion","model":"m","choices":[{"index":0,"text":"OK","finish_reason":"stop"}]}`

func (d *runAhead) submit(prompt string) {
	d.post("/v1/completions", fmt.Sprintf(`{"model":"m","prompt":%q,"max_tokens":1}`, prompt))
}

func (d *runAhead) post(path, body string) {
	req, err := http.NewRequestWithContext(d.ctx, http.MethodPost, d.url+path, strings.NewReader(body))
	require.NoError(d.t, err)
	req.Header.Set(reqcommon.HeaderContentType, reqcommon.ContentTypeJSON)
	go func() {
		resp, err := noKeepAlive.Do(req)
		if err == nil {
			defer resp.Body.Close()
			body, readErr := io.ReadAll(resp.Body)
			if readErr != nil || resp.StatusCode != 200 || !strings.Contains(string(body), "OK") {
				err = fmt.Errorf("returned %d: %s (%v)", resp.StatusCode, body, readErr)
			}
		}
		d.results <- err
	}()
}

type httpScenario struct {
	name, steps    string
	status, forced int
}

func TestRunAhead_HTTPRerun(t *testing.T) {
	for _, tc := range []httpScenario{
		{"prefill_abort_rerun", "abort prefill", 0, 0}, {"http_decode_transport_rerun", "prefill drop prefill", 0, 0},
		{"force_stream_decode_rerun", "prefill drop prefill", 0, 2},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(t, 0, 1) })
	}
}

func TestRunAhead_HTTPFallback(t *testing.T) {
	for _, tc := range []httpScenario{
		{"nil_limit", "prefill", 0, 0}, {"forward_204", "probe prefill", 204, 0}, {"forward_412", "probe prefill", 412, 0},
		{"local_412", "local prefill", 412, 0},
		{"force_stream_unreadable", "prefill invalid", 0, 1}, {"forced_probe_miss", "probe prefill", 204, 2},
	} {
		for suffix, limit := range map[string]int{"_nil": -1, "": 0} {
			t.Run(tc.name+suffix, func(t *testing.T) { tc.run(t, limit, 0) })
		}
	}
}

func TestRunAhead_Ordinary412(t *testing.T) {
	d := startRunAheadRouter(t, 0, "", false, 0)
	d.local412.Store(true)
	d.submit("hi")
	require.ErrorContains(t, <-d.results, "returned 412:")
	require.EqualValues(t, 1, d.admitted.Load())
}

func (tc httpScenario) run(t *testing.T, limit, reruns int) {
	t.Helper()
	d := startRunAheadRouter(t, limit, map[bool]string{true: "probe"}[tc.status > 0], tc.forced > 0, reruns)
	d.local412.Store(strings.HasPrefix(tc.steps, "local "))
	d.submit("hi")
	steps := strings.Fields(tc.steps)
	for _, step := range steps {
		switch step {
		case "prefill", "abort":
			l := d.next("prefill")
			require.EqualValues(t, limit+1, d.holds.Load())
			l.reply(map[string]string{"prefill": kvReply, "abort": `{"choices":[{"index":0,"text":"","finish_reason":"abort"}]}`}[step])
		case "drop":
			l := d.next("decode")
			require.Equal(t, tc.forced > 0, l.stream)
			conn, _, err := http.NewResponseController(l.ResponseWriter).Hijack()
			require.NoError(t, err)
			require.NoError(t, conn.Close())
			close(l.done)
		case "probe", "invalid":
			l := d.next("decode")
			require.Equal(t, tc.forced > 0, l.stream)
			l.Header().Set(reqcommon.HeaderContentType, "text/event-stream")
			l.WriteHeader(max(200, tc.status))
			l.reply(map[string]string{"invalid": "data: bad-json\n\n"}[step])
		}
	}
	last := d.next("decode")
	require.Equal(t, tc.forced == 2, last.stream)
	last.Header().Set(reqcommon.HeaderContentType, map[bool]string{true: "text/event-stream", false: reqcommon.ContentTypeJSON}[last.stream])
	last.reply(map[bool]string{true: "data: " + completionReply + "\n\ndata: [DONE]\n\n", false: completionReply}[last.stream])
	require.NoError(t, <-d.results)
	require.EqualValues(t, map[int]int{-1: len(steps) + 1, 0: 1}[limit], d.admitted.Load())
}

func TestRunAhead_NoDecodeAndNilLimit(t *testing.T) {
	for name, limit := range map[string]int{"limit_0_concurrency": 0, "limit_2_concurrency": 2, "limit_0_composite": 0, "nil_limit_unchanged": -1} {
		t.Run(name, func(t *testing.T) {
			d := startRunAheadRouter(t, limit, "no_decode_"+name, false, 0)
			d.submit("hi")
			require.ErrorContains(t, <-d.results, "returned 503:")
			require.EqualValues(t, map[int]int{-1: 1}[limit], d.prefills.Load())
			require.Zero(t, d.acquired.Load())
		})
	}
}
func TestRunAhead_SGLangRerun(t *testing.T) {
	stop := &sglangapiv1.FinishReason{Kind: &sglangapiv1.FinishReason_Stop{Stop: &sglangapiv1.FinishStop{}}}
	success := string(grpctest.Frame(t, &sglangapiv1.GenerateStreamItem{Item: &sglangapiv1.GenerateStreamItem_Frame{Frame: &sglangapiv1.GenerateResponse{Text: "succeeded", MetaInfo: &sglangapiv1.GenerateMetaInfo{PromptTokens: 3, FinishReason: stop}}}}))
	failure := string(grpctest.Frame(t, &sglangapiv1.GenerateStreamItem{Item: &sglangapiv1.GenerateStreamItem_Error{Error: &sglangapiv1.GenerateStreamError{Error: &sglangapiv1.ErrorBody{Code: 500, Message: "aborted", Retryable: proto.Bool(true)}}}}))
	runSGLangRerun := func(t *testing.T, limit int, drive func(*runAhead, workerLeg, workerLeg)) {
		t.Helper()
		d := startRunAheadRouter(t, limit, "sglang", false, 1)
		conn := grpctest.Dial(t, strings.TrimPrefix(d.url, "http://"))
		ids := &sglangapiv1.TokenIdsOrList{Value: &sglangapiv1.TokenIdsOrList_One{One: &sglangapiv1.TokenIds{Ids: []int64{1, 2, 3}}}}
		stream, err := sglangapiv1.NewSglangServiceClient(conn).Generate(d.ctx, &sglangapiv1.GenerateRequest{InputIds: ids, Stream: proto.Bool(true)})
		require.NoError(t, err)
		drive(d, d.next("prefill"), d.next("decode"))
		d.next("prefill").reply(success)
		d.next("decode").reply(success)
		item, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, "succeeded", item.GetFrame().GetText())
		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
		require.Eventually(t, func() bool { return d.load("prefill") == 0 && d.load("decode") == 0 && d.holds.Load() == 0 }, time.Second, time.Millisecond)
		require.EqualValues(t, map[int]int{-1: 4, 0: 1}[limit], d.admitted.Load())
	}
	for mode, limit := range map[string]int{"nil": -1, "zero": 0} {
		t.Run("peer_cancel_"+mode, func(t *testing.T) {
			runSGLangRerun(t, limit, func(d *runAhead, p, dec workerLeg) {
				p.reply(failure)
				waitCh(d.ctx, t, dec.canceled)
				close(dec.done)
			})
		})
		t.Run("empty_eof_"+mode, func(t *testing.T) {
			runSGLangRerun(t, limit, func(d *runAhead, p, dec workerLeg) {
				dec.reply("")
				waitCh(d.ctx, t, d.eos)
				p.reply(failure)
			})
		})
		t.Run("decode_error_"+mode, func(t *testing.T) {
			runSGLangRerun(t, limit, func(_ *runAhead, p, dec workerLeg) {
				p.reply(success)
				dec.reply(failure)
			})
		})
	}
}

func waitCh(ctx context.Context, t *testing.T, c <-chan struct{}) {
	select {
	case <-c:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func (d *runAhead) checkSaturation(held int, with, without float64) {
	d.t.Helper()
	ctx := fwkfc.WithSaturationStage(d.ctx, "decode")
	ep := []fwkdl.Endpoint{*d.decode.Load()}
	require.EqualValues(d.t, held, d.holds.Load())
	require.InDelta(d.t, with, d.detector.Saturation(ctx, ep), 1e-9)
	require.InDelta(d.t, without, d.detector.Saturation(fwkfc.WithoutStageHolds(ctx), ep), 1e-9)
}

func (d *runAhead) admit(prompt string) {
	d.submit(prompt)
	d.pending = append(d.pending, d.next("prefill"))
	require.EqualValues(d.t, len(d.pending)+len(d.decoding), d.admitted.Load())
}

func (d *runAhead) advance(n int) {
	for _, p := range d.pending[:n] {
		p.reply(kvReply)
		d.decoding = append(d.decoding, d.next("decode"))
	}
	d.pending = d.pending[n:]
}

func TestRunAhead_WithoutStageHoldsAndOvershoot(t *testing.T) {
	start := func(t *testing.T, limit int, mode string) *runAhead {
		d := startRunAheadRouter(t, limit, mode, false, 0)
		for range 8 {
			d.admit("hi")
		}
		return d
	}
	finish := func(d *runAhead, total int) {
		d.advance(len(d.pending))
		for _, l := range d.decoding {
			l.reply(completionReply)
			require.NoError(d.t, <-d.results)
		}
		require.EqualValues(d.t, total, d.admitted.Load())
		d.checkSaturation(0, 0, 0)
	}
	t.Run("limit_0", func(t *testing.T) {
		d := start(t, 0, "")
		d.checkSaturation(8, 1, 0)
		finish(d, 8)
	})
	for name, mode := range map[string]string{"limit_2_overshoot_and_prefix_admitter": "prefix", "limit_2_concurrency_first": "prefix_concurrency_first"} {
		t.Run(name, func(t *testing.T) {
			d := start(t, 2, mode)
			d.advance(6)
			d.checkSaturation(2, .8, .75)
			d.advance(2)
			d.admit(strings.Repeat("cold distinct prefix ", 256))
			d.admit("hi")
			d.checkSaturation(2, 1, 1)
			finish(d, 10)
		})
	}
}

func TestRunAhead_Passthrough(t *testing.T) {
	for _, tc := range []struct {
		name, mode  string
		limit, busy int
	}{
		{"limit_0", "", 0, 8}, {"limit_2", "", 2, 8}, {"fail_open", "fail_open", 2, 8}, {"two_holds", "", 2, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := startRunAheadRouter(t, tc.limit, tc.mode, false, 0)
			for range 8 {
				d.admit("hi")
			}
			d.advance(tc.busy)
			d.post("/v1/embeddings", `{"model":"m","input":"hi"}`)
			require.Never(t, func() bool { return d.admitted.Load() > 8 }, 400*time.Millisecond, time.Millisecond)
			d.advance(len(d.pending))
			d.decoding[0].reply(completionReply)
			require.NoError(t, <-d.results)
			d.next("decode").reply(completionReply)
			for _, l := range d.decoding[1:] {
				l.reply(completionReply)
			}
			for range 8 {
				require.NoError(t, <-d.results)
			}
			require.EqualValues(t, 9, d.admitted.Load())
		})
	}
}

type probeMissHandler struct {
	*headerprofile.HeaderProfileHandler
}

func (h probeMissHandler) ProcessResults(c context.Context, req *fwksched.InferenceRequest, results map[string]*fwksched.ProfileRunResult) (*fwksched.SchedulingResult, error) {
	if routing.IsConditionalDecode(req.Headers) {
		return nil, errcommon.Error{Code: errcommon.PreconditionFailed, Msg: "profile cache miss"}
	}
	return h.HeaderProfileHandler.ProcessResults(c, req, results)
}

func TestRunAhead_SchedulerMiss(t *testing.T) {
	engine.RegisterInTreePlugins()
	key := headerprofile.HeaderProfileHandlerType
	orig := fwkplugin.Registry[key]
	fwkplugin.Registry[key] = func(name string, params *json.Decoder, h fwkplugin.Handle) (fwkplugin.Plugin, error) {
		plugin, err := orig(name, params, h)
		if err != nil {
			return nil, err
		}
		return probeMissHandler{plugin.(*headerprofile.HeaderProfileHandler)}, nil
	}
	t.Cleanup(func() { fwkplugin.Registry[key] = orig })
	for _, tc := range []struct {
		name                     string
		limit, holds, admissions int
	}{
		{"unset", -1, 0, 3},
		{"limit_0", 0, 1, 1},
		{"limit_2", 2, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := startRunAheadRouter(t, tc.limit, "probe", false, 0)
			d.submit("hi")
			pre := d.next("prefill")
			require.EqualValues(t, tc.holds, d.holds.Load())
			pre.reply(kvReply)
			d.next("decode").reply(completionReply)
			require.NoError(t, <-d.results)
			require.EqualValues(t, tc.admissions, d.admitted.Load())
		})
	}
}
