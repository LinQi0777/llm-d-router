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

package specaccept

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/llm-d/llm-d-router/pkg/epp/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/datastore"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrmetrics "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/metrics"
	attrspecaccept "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/specaccept"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/discovery/file"
	extractormetrics "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/extractor/metrics"
	sourcehttp "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/http"
	sourcemetrics "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/metrics"
	filterattr "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/filter/endpointattribute"
	scorerattr "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/scorer/endpointattribute"
)

type specEnv struct {
	t       *testing.T
	nowNano atomic.Int64
	ext     *Extractor
	lc      *endpointLifecycleHandler
}

func newEnv(t *testing.T, name, rawJSON string) *specEnv {
	t.Helper()
	var dec *json.Decoder
	if rawJSON != "" {
		dec = json.NewDecoder(strings.NewReader(rawJSON))
	}
	cfg, err := decodeAndValidateConfig(dec)
	require.NoError(t, err)
	e := &specEnv{t: t}
	e.nowNano.Store(time.Unix(1000, 0).UnixNano())
	e.ext = newExtractor(name, cfg, e.now)
	e.lc = &endpointLifecycleHandler{ext: e.ext}
	return e
}
func (e *specEnv) now() time.Time                { return time.Unix(0, e.nowNano.Load()) }
func (e *specEnv) adv(d time.Duration) time.Time { return time.Unix(0, e.nowNano.Add(int64(d))) }
func (e *specEnv) state(id fwkdl.ID) *endpointState {
	e.ext.mu.RLock()
	defer e.ext.mu.RUnlock()
	return e.ext.states[id]
}
func (e *specEnv) retired(o ownerID) bool {
	e.ext.mu.RLock()
	defer e.ext.mu.RUnlock()
	return e.ext.isRetiredLocked(o)
}
func (e *specEnv) event(eventType fwkdl.EventType, ep fwkdl.Endpoint) {
	e.t.Helper()
	require.NoError(e.t, e.lc.Extract(e.t.Context(), fwkdl.EndpointEvent{Type: eventType, Endpoint: ep}))
}
func (e *specEnv) extractErr(ctx context.Context, ep fwkdl.Endpoint, p sourcemetrics.PrometheusMetricMap, ts time.Time) error {
	return e.ext.Extract(ctx, fwkdl.PollInput[sourcemetrics.PrometheusMetricMap]{Payload: p, Endpoint: ep, ScrapeTime: ts})
}
func (e *specEnv) poll(ep fwkdl.Endpoint, p sourcemetrics.PrometheusMetricMap, ts time.Time) {
	e.t.Helper()
	require.NoError(e.t, e.extractErr(e.t.Context(), ep, p, ts))
}
func (e *specEnv) step(ep fwkdl.Endpoint, dt time.Duration, acc, drf float64) {
	e.t.Helper()
	e.poll(ep, specPayload(acc, drf), e.adv(dt))
}
func (e *specEnv) runPaused(fn func() error) (resume, wait func()) {
	paused, unblock, errCh := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var once atomic.Bool
	e.ext.now = func() time.Time {
		if once.CompareAndSwap(false, true) {
			close(paused)
			<-unblock
		}
		return e.now()
	}
	go func() { errCh <- fn() }()
	<-paused
	return func() { close(unblock) }, func() { e.t.Helper(); require.NoError(e.t, <-errCh) }
}

func fam(n string, metricType dto.MetricType, s ...*dto.Metric) *dto.MetricFamily {
	return &dto.MetricFamily{Name: proto.String(n), Type: &metricType, Metric: s}
}
func cfam(n string, s ...*dto.Metric) *dto.MetricFamily { return fam(n, dto.MetricType_COUNTER, s...) }
func labeledCounter(val float64, labels ...string) *dto.Metric {
	m := &dto.Metric{Counter: &dto.Counter{Value: proto.Float64(val)}, Label: make([]*dto.LabelPair, 0, len(labels)/2)}
	for i := 0; i+1 < len(labels); i += 2 {
		m.Label = append(m.Label, &dto.LabelPair{Name: proto.String(labels[i]), Value: proto.String(labels[i+1])})
	}
	return m
}
func specPayload(acc, drf float64) sourcemetrics.PrometheusMetricMap {
	return sourcemetrics.PrometheusMetricMap{DefaultAcceptedTokensMetric: cfam(DefaultAcceptedTokensMetric, labeledCounter(acc)), DefaultDraftTokensMetric: cfam(DefaultDraftTokensMetric, labeledCounter(drf))}
}
func rankedPayload(a0, d0, a1, d1 float64) sourcemetrics.PrometheusMetricMap {
	return sourcemetrics.PrometheusMetricMap{DefaultAcceptedTokensMetric: cfam(DefaultAcceptedTokensMetric, labeledCounter(a0, "engine", "0"), labeledCounter(a1, "engine", "1")), DefaultDraftTokensMetric: cfam(DefaultDraftTokensMetric, labeledCounter(d0, "engine", "0"), labeledCounter(d1, "engine", "1"))}
}
func newEP(n string) *fwkdl.ModelServer {
	return fwkdl.NewEndpoint(&fwkdl.EndpointMetadata{ID: fwkdl.ID{Namespace: "default", Name: n}, Name: n, Address: "10.0.0.1", Port: "8000"}, nil)
}
func rankedEP(n string, r int, hdr bool) *fwkdl.ModelServer {
	return fwkdl.NewEndpoint(&fwkdl.EndpointMetadata{ID: fwkdl.ID{Namespace: "default", Name: n}, Address: "10.0.0.1", Port: "8000", RankIndex: r, RankByHeader: hdr}, nil)
}
func overlayEP(n string) nonComparableEndpoint {
	return nonComparableEndpoint{meta: &fwkdl.EndpointMetadata{ID: fwkdl.ID{Namespace: "default", Name: n}, Address: "10.0.0.9", Port: "8000"}, attrs: fwkdl.NewOverlayAttributes(nil)}
}
func assertRate(t *testing.T, ep fwkdl.Endpoint, dk fwkplugin.DataKey, wantOK bool, want float64) {
	t.Helper()
	got, ok := attrmetrics.ReadScalarMetricValue(ep.GetAttributes(), dk)
	require.Equal(t, wantOK, ok, "got=%v present=%t", got, ok)
	if wantOK {
		assert.InDelta(t, want, float64(got), 1e-9)
	}
}
func specCountersText(acc, drf int64) string {
	return fmt.Sprintf("# TYPE %s counter\n%s %d\n# TYPE %s counter\n%s %d\n", DefaultAcceptedTokensMetric, DefaultAcceptedTokensMetric, acc, DefaultDraftTokensMetric, DefaultDraftTokensMetric, drf)
}
func newSpecMetricsServer(t *testing.T, body func(*http.Request) string) *url.URL {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = fmt.Fprint(w, body(r))
	}))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)
	return u
}

// nonComparableEndpoint embeds a slice so Go interface == would panic.
type nonComparableEndpoint struct {
	pad   []byte
	meta  *fwkdl.EndpointMetadata
	attrs fwkdl.AttributeMap
}

func (e nonComparableEndpoint) String() string                       { return e.meta.Name + ":" + strconv.Itoa(len(e.pad)) }
func (e nonComparableEndpoint) GetMetadata() *fwkdl.EndpointMetadata { return e.meta }
func (nonComparableEndpoint) UpdateMetadata(*fwkdl.EndpointMetadata) {}
func (e nonComparableEndpoint) GetAttributes() fwkdl.AttributeMap    { return e.attrs }
func (nonComparableEndpoint) GetMetrics() *fwkdl.Metrics             { return nil }
func (nonComparableEndpoint) UpdateMetrics(*fwkdl.Metrics)           {}

type hookAttributeMap struct {
	fwkdl.AttributeMap
	onPut func(fwkplugin.DataKey, fwkdl.Cloneable)
}

func (m *hookAttributeMap) Put(k fwkplugin.DataKey, v fwkdl.Cloneable) {
	m.onPut(k, v)
	m.AttributeMap.Put(k, v)
}

type readOnlyAttributeMap struct{ fwkdl.AttributeMap }

func (readOnlyAttributeMap) Put(fwkplugin.DataKey, fwkdl.Cloneable) {}

type testEndpointNotifier struct {
	ds      datastore.Datastore
	ctx     context.Context
	applied chan string
}

func (n testEndpointNotifier) Upsert(m *fwkdl.EndpointMetadata) {
	n.ds.EndpointUpsert(n.ctx, m)
	n.applied <- m.MetricsHost
}

func (n testEndpointNotifier) Delete(id fwkdl.ID) { n.ds.EndpointDelete(id) }

func (n testEndpointNotifier) waitHost(t *testing.T, u *url.URL) fwkdl.Endpoint {
	t.Helper()
	select {
	case host := <-n.applied:
		require.Equal(t, u.Host, host)
	case <-time.After(15 * time.Second):
		t.Fatalf("timed out waiting for upsert of %s", u.Host)
	}
	eps := n.ds.PodList(datastore.AllPodsPredicate)
	require.Len(t, eps, 1)
	require.Equal(t, u.Host, eps[0].GetMetadata().MetricsHost)
	return eps[0]
}

func TestDecodeAndValidateConfig(t *testing.T) {
	t.Parallel()
	t.Run("defaults_and_custom_fields", func(t *testing.T) {
		t.Parallel()
		def, err := decodeAndValidateConfig(nil)
		require.NoError(t, err)
		assert.True(t, def.acceptedSpec.name == DefaultAcceptedTokensMetric && def.draftSpec.name == DefaultDraftTokensMetric && def.minDraftTokensPerUpdate == DefaultMinDraftTokensPerUpdate && def.minSinceBootDrafts == DefaultMinSinceBootDrafts && def.ewmaAlpha == DefaultEWMAAlpha && def.staleAfter == DefaultStaleAfter && def.rankLabelName == DefaultRankLabelName && !def.filterByRank)
		assert.Equal(t, fwkplugin.NewDataKey("SpecAcceptRateWindow", "spec-accept-rate-extractor"), attrspecaccept.SpecAcceptRateWindowDataKey)
		custom, err := decodeAndValidateConfig(json.NewDecoder(strings.NewReader(`{"acceptedTokensMetric":"custom_acc_total{kind=\"a\",drop!=\"x\"}","draftTokensMetric":"custom_draft_total","minDraftTokensPerUpdate":150,"staleAfter":"5s","minSinceBootDrafts":500,"ewmaAlpha":0.25,"rankLabelName":"dp","filterByRank":true}`)))
		require.NoError(t, err)
		assert.True(t, custom.acceptedSpec.name == "custom_acc_total" && custom.draftSpec.name == "custom_draft_total" && custom.minDraftTokensPerUpdate == 150 && custom.minSinceBootDrafts == 500 && custom.ewmaAlpha == 0.25 && custom.staleAfter == 5*time.Second && custom.rankLabelName == "dp" && custom.filterByRank)
		assert.Equal(t, map[string]string{"kind": "a"}, custom.acceptedSpec.labels)
		assert.Equal(t, map[string]string{"drop": "x"}, custom.acceptedSpec.notLabels)
	})
	for _, tc := range []struct{ name, raw string }{
		{"unknown_field", `{"bogus":1}`}, {"trailing_json", `{} {}`}, {"malformed_trailing", `{} bad`}, {"bare_int_stale", `{"staleAfter":10}`},
		{"bad_dur_stale", `{"staleAfter":"nope"}`}, {"zero_stale", `{"staleAfter":"0s"}`}, {"neg_stale", `{"staleAfter":"-5s"}`}, {"zero_min_draft", `{"minDraftTokensPerUpdate":0}`},
		{"neg_min_boot", `{"minSinceBootDrafts":-1}`}, {"alpha_zero", `{"ewmaAlpha":0}`}, {"alpha_gt_one", `{"ewmaAlpha":1.1}`}, {"whitespace_spec", `{"acceptedTokensMetric":"   "}`},
		{"bad_metric_name", `{"acceptedTokensMetric":"123bad"}`}, {"trailing_brace", `{"acceptedTokensMetric":"m_total{} extra"}`}, {"missing_op", `{"acceptedTokensMetric":"m_total{foo}"}`},
		{"bad_label_name", `{"acceptedTokensMetric":"m_total{1a=\"x\"}"}`}, {"regex_op", `{"acceptedTokensMetric":"m_total{foo=~\"bar\"}"}`}, {"neg_regex_op", `{"acceptedTokensMetric":"m_total{foo!~\"bar\"}"}`},
		{"double_eq", `{"acceptedTokensMetric":"m_total{foo==bar}"}`}, {"missing_val", `{"acceptedTokensMetric":"m_total{k=}"}`}, {"missing_comma", `{"acceptedTokensMetric":"m_total{k=\"a\" m=\"b\"}"}`},
		{"bad_backtick", `{"acceptedTokensMetric":"m_total{k=\u0060abc}"}`}, {"unterminated_quote", `{"acceptedTokensMetric":"m_total{k=\"abc}"}`}, {"bad_escape", `{"acceptedTokensMetric":"m_total{k=\"\\q\"}"}`},
		{"identical_metrics", `{"acceptedTokensMetric":"m_total","draftTokensMetric":"m_total"}`}, {"contradictory_nonempty", `{"acceptedTokensMetric":"m_total{k=\"a\",k!=\"a\"}"}`},
		{"contradictory_empty", `{"acceptedTokensMetric":"m_total{k=\"\",k!=\"\"}"}`}, {"multi_required", `{"acceptedTokensMetric":"m_total{k=\"a\",k=\"b\"}"}`},
		{"multi_excluded", `{"acceptedTokensMetric":"m_total{k!=\"a\",k!=\"b\"}"}`}, {"overlap_bare_filtered", `{"acceptedTokensMetric":"m_total","draftTokensMetric":"m_total{k=\"a\"}"}`},
		{"overlap_ineq_subset", `{"acceptedTokensMetric":"m_total{k=\"a\",k!=\"b\"}","draftTokensMetric":"m_total{k=\"a\"}"}`}, {"overlap_two_ne", `{"acceptedTokensMetric":"m_total{k!=\"a\"}","draftTokensMetric":"m_total{k!=\"b\"}"}`},
		{"invalid_rank_label", `{"rankLabelName":"bad-label"}`},
	} {
		t.Run("invalid_"+tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := decodeAndValidateConfig(json.NewDecoder(strings.NewReader(tc.raw)))
			require.Error(t, err)
		})
	}
	for _, tc := range []struct{ name, raw string }{
		{"disjoint_eq", `{"acceptedTokensMetric":"m_total{kind=\"acc\"}","draftTokensMetric":"m_total{kind=\"draft\"}"}`},
		{"disjoint_eq_ne", `{"acceptedTokensMetric":"m_total{kind=\"acc\"}","draftTokensMetric":"m_total{kind!=\"acc\"}"}`},
		{"disjoint_ne_eq", `{"acceptedTokensMetric":"m_total{kind!=\"acc\"}","draftTokensMetric":"m_total{kind=\"acc\"}"}`},
		{"disjoint_empty_nonempty", `{"acceptedTokensMetric":"m_total{a=\"\"}","draftTokensMetric":"m_total{a!=\"\"}"}`},
		{"quotes_and_boundary_alpha", `{"acceptedTokensMetric":"m_total{a=acc,b='x',c=\"q\\\"r\",d=\u0060raw\u0060}","draftTokensMetric":"m_total{a=draft}","ewmaAlpha":1.0,"rankLabelName":""}`},
	} {
		t.Run("valid_"+tc.name, func(t *testing.T) {
			t.Parallel()
			cfg, err := decodeAndValidateConfig(json.NewDecoder(strings.NewReader(tc.raw)))
			require.NoError(t, err)
			if tc.name == "quotes_and_boundary_alpha" {
				assert.Equal(t, map[string]string{"a": "acc", "b": "x", "c": `q"r`, "d": "raw"}, cfg.acceptedSpec.labels)
			}
		})
	}
}

func TestStateMachineTimelines(t *testing.T) {
	t.Parallel()
	type st struct {
		dt                         time.Duration
		acc, drf                   float64
		readOnly, wantOK, zeroPend bool
		want                       float64
	}
	const s, ms = time.Second, time.Millisecond
	cfg, err := decodeAndValidateConfig(nil)
	require.NoError(t, err)
	for _, tc := range []struct {
		name  string
		steps []st
	}{
		{"ewma_convergence", []st{{0, 0, 0, false, false, false, 0}, {s, 160, 200, false, true, false, 0.8}, {s, 240, 400, false, true, false, 0.6}, {s, 280, 600, false, true, false, 0.4}}},
		{"tiny_warmup_pooling", []st{{0, 0, 0, false, false, false, 0}, {200 * ms, 30, 50, false, false, false, 0}, {200 * ms, 60, 100, false, false, false, 0}, {200 * ms, 90, 150, false, false, false, 0}, {200 * ms, 119, 199, false, false, false, 0}, {200 * ms, 120, 200, false, true, false, 0.6}}},
		{"genuine_zero_acceptance", []st{{0, 0, 0, false, false, false, 0}, {s, 0, 200, false, true, false, 0}, {s, 200, 400, false, true, false, 0.5}}},
		{"clamping_above_one", []st{{0, 0, 0, false, false, false, 0}, {s, 250, 200, false, true, false, 1}}},
		{"stale_window_expiry_and_reopen", []st{{0, 500, 2000, false, true, false, 0.25}, {s, 540, 2200, false, true, false, 0.2}, {11 * s, 0, 0, true, false, false, 0}, {0, 540, 2200, false, false, false, 0}, {s, 720, 2400, false, true, false, 0.9}}},
		{"cold_published_expiry_no_relock", []st{{0, 300, 1200, false, true, false, 0.25}, {11 * s, 0, 0, true, false, false, 0}, {0, 340, 1250, false, false, false, 0}, {s, 460, 1400, false, true, false, 0.8}}},
		{"cold_unpublished_expiry_unset", []st{{0, 99, 990, false, false, false, 0}, {11 * s, 109, 1000, false, false, false, 0}, {s, 299, 1190, false, true, false, 1}}},
		{"cold_active_crossing_publishes", []st{{0, 99, 990, false, false, false, 0}, {s, 109, 1000, false, true, false, 0.109}}},
		{"reset_both_counters", []st{{0, 0, 0, false, false, false, 0}, {s, 40, 200, false, true, false, 0.2}, {s, 60, 300, false, true, false, 0.2}, {s, 2, 10, false, false, false, 0}, {s, 182, 210, false, true, false, 0.9}}},
		{"reset_accepted_only", []st{{0, 0, 0, false, false, false, 0}, {s, 40, 200, false, true, false, 0.2}, {s, 60, 300, false, true, false, 0.2}, {s, 5, 350, false, false, false, 0}, {s, 185, 550, false, true, false, 0.9}}},
		{"reset_draft_only", []st{{0, 0, 0, false, false, false, 0}, {s, 40, 200, false, true, false, 0.2}, {s, 60, 300, false, true, false, 0.2}, {s, 80, 250, false, false, false, 0}, {s, 260, 450, false, true, false, 0.9}}},
		{"reset_above_min_boot_publishes", []st{{0, 1500, 2000, false, true, false, 0.75}, {s, 800, 1000, false, true, false, 0.8}}},
		{"skew_fresh_no_progress_advance", []st{{0, 0, 0, false, false, false, 0}, {s, 40, 100, false, false, false, 0}, {6 * s, 60, 100, false, false, false, 0}, {5 * s, 100, 200, false, false, false, 0}}},
		{"skew_fresh_included_before_expiry", []st{{0, 0, 0, false, false, false, 0}, {s, 40, 100, false, false, false, 0}, {s, 60, 100, false, false, false, 0}, {s, 120, 200, false, true, false, 0.6}}},
		{"skew_stale_discarded_not_pooled", []st{{0, 0, 0, false, false, false, 0}, {11 * s, 50, 0, false, false, true, 0}, {s, 50, 200, false, true, false, 0}}},
		{"partial_pool_cleared_on_expiry", []st{{0, 0, 0, false, false, false, 0}, {s, 100, 150, false, false, false, 0}, {11 * s, 150, 210, false, false, false, 0}}},
		{"fresh_expiry_clears_recent_partial", []st{{0, 0, 0, false, false, false, 0}, {0, 40, 200, false, true, false, 0.2}, {9 * s, 190, 350, false, true, false, 0.2}, {s + time.Nanosecond, 244, 410, false, false, false, 0}, {s, 370, 550, false, true, false, 0.9}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var es endpointState
			now := time.Unix(1000, 0)
			for _, cur := range tc.steps {
				now = now.Add(cur.dt)
				if !cur.readOnly {
					_ = es.observe(now, cur.acc, cur.drf, cfg)
				}
				raw := es.read(func() time.Time { return now }, cfg.staleAfter)
				require.Equal(t, cur.wantOK, raw != nil)
				if cur.wantOK {
					assert.InDelta(t, cur.want, float64(raw.(attrmetrics.ScalarMetricValue)), 1e-9)
				}
				if cur.zeroPend {
					assert.True(t, es.pendingAccepted == 0 && es.pendingDraft == 0)
				}
			}
		})
	}
}

func TestStateTransitionsAndClockGuards(t *testing.T) {
	t.Parallel()
	cfg, err := decodeAndValidateConfig(nil)
	require.NoError(t, err)
	t.Run("transitions_and_out_of_order", func(t *testing.T) {
		t.Parallel()
		var es endpointState
		now := time.Unix(1000, 0)
		assert.Equal(t, transitionBaseline, es.observe(now, 0, 0, cfg))
		assert.Equal(t, transitionNoop, es.observe(now.Add(time.Second), 0, 0, cfg))
		assert.Equal(t, transitionPooled, es.observe(now.Add(2*time.Second), 40, 100, cfg))
		assert.Equal(t, transitionWindowUpdated, es.observe(now.Add(3*time.Second), 160, 200, cfg))
		assert.Equal(t, transitionReset, es.observe(now.Add(4*time.Second), 2, 10, cfg))
		assert.Equal(t, transitionOutOfOrder, es.observe(now.Add(3*time.Second), 200, 400, cfg))
		assert.Nil(t, es.read(func() time.Time { return now.Add(4 * time.Second) }, cfg.staleAfter))
	})
	t.Run("read_backwards_clock_and_clamp01", func(t *testing.T) {
		t.Parallel()
		var es endpointState
		now := time.Unix(1000, 0)
		_ = es.observe(now, 0, 0, cfg)
		_ = es.observe(now.Add(time.Second), 160, 200, cfg)
		raw := es.read(func() time.Time { return now.Add(time.Second) }, cfg.staleAfter)
		require.NotNil(t, raw)
		assert.InDelta(t, 0.8, float64(raw.(attrmetrics.ScalarMetricValue)), 1e-9)
		assert.Nil(t, es.read(func() time.Time { return now }, cfg.staleAfter))
		assert.Equal(t, 0.0, clamp01(math.NaN()))
		assert.Equal(t, 0.0, clamp01(-0.5))
	})
}

func TestFactoryProducesAndMetricFamilies(t *testing.T) {
	t.Parallel()
	t.Run("factory_nil_and_invalid_params", func(t *testing.T) {
		t.Parallel()
		_, err := Factory("test", nil, nil)
		require.NoError(t, err)
		_, err = Factory("test", json.NewDecoder(strings.NewReader(`{"bogus":1}`)), nil)
		require.Error(t, err)
	})
	for _, tc := range []struct {
		name, inst, raw, prod string
		fams                  []string
	}{
		{"default_contract", "", "", attrspecaccept.SpecAcceptRateExtractorType, []string{DefaultAcceptedTokensMetric, DefaultDraftTokensMetric}},
		{"custom_contract", "spec-custom", `{"acceptedTokensMetric":"custom_acc_total{kind=\"a\"}","draftTokensMetric":"custom_draft_total"}`, "spec-custom", []string{"custom_acc_total", "custom_draft_total"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t, tc.inst, tc.raw)
			assert.Equal(t, map[fwkplugin.DataKey]any{attrspecaccept.SpecAcceptRateWindowDataKey.WithNonEmptyProducerName(tc.prod): attrmetrics.ScalarMetricValue(0)}, e.ext.Produces())
			assert.Equal(t, tc.fams, e.ext.MetricFamilies())
		})
	}
}

func TestPayloadValidationAndScrapeTime(t *testing.T) {
	t.Parallel()
	t.Run("malformed_overflow_and_non_counter", func(t *testing.T) {
		t.Parallel()
		e, ep, nospec := newEnv(t, "", ""), newEP("pod-bad"), newEP("pod-nospec")
		e.step(ep, 0, 0, 0)
		e.step(ep, time.Second, 160, 200)
		for _, p := range []sourcemetrics.PrometheusMetricMap{
			specPayload(math.NaN(), 250), specPayload(math.Inf(1), 250), specPayload(math.Inf(-1), 250), specPayload(-1, 250),
			{DefaultAcceptedTokensMetric: cfam(DefaultAcceptedTokensMetric, labeledCounter(1e308, "engine", "0"), labeledCounter(1e308, "engine", "1")), DefaultDraftTokensMetric: cfam(DefaultDraftTokensMetric, labeledCounter(1000))},
			{DefaultAcceptedTokensMetric: cfam(DefaultAcceptedTokensMetric, labeledCounter(1000)), DefaultDraftTokensMetric: cfam(DefaultDraftTokensMetric, labeledCounter(1e308, "engine", "0"), labeledCounter(1e308, "engine", "1"))},
			{DefaultAcceptedTokensMetric: fam(DefaultAcceptedTokensMetric, dto.MetricType_HISTOGRAM, &dto.Metric{Histogram: &dto.Histogram{}}), DefaultDraftTokensMetric: cfam(DefaultDraftTokensMetric, labeledCounter(250))},
			{DefaultAcceptedTokensMetric: cfam(DefaultAcceptedTokensMetric, &dto.Metric{}), DefaultDraftTokensMetric: cfam(DefaultDraftTokensMetric, labeledCounter(250))},
		} {
			assert.Error(t, e.extractErr(t.Context(), ep, p, e.adv(100*time.Millisecond)))
			assertRate(t, ep, e.ext.dk, true, 0.8)
		}
		for _, tc := range []struct {
			metricType dto.MetricType
			m          [2][2]*dto.Metric
		}{
			{dto.MetricType_GAUGE, [2][2]*dto.Metric{{{Gauge: &dto.Gauge{Value: proto.Float64(0)}}, {Gauge: &dto.Gauge{Value: proto.Float64(0)}}}, {{Gauge: &dto.Gauge{Value: proto.Float64(160)}}, {Gauge: &dto.Gauge{Value: proto.Float64(200)}}}}},
			{dto.MetricType_UNTYPED, [2][2]*dto.Metric{{{Untyped: &dto.Untyped{Value: proto.Float64(0)}}, {Untyped: &dto.Untyped{Value: proto.Float64(0)}}}, {{Untyped: &dto.Untyped{Value: proto.Float64(160)}}, {Untyped: &dto.Untyped{Value: proto.Float64(200)}}}}},
		} {
			gep := newEP("pod-" + tc.metricType.String())
			for _, pair := range tc.m {
				e.poll(gep, sourcemetrics.PrometheusMetricMap{DefaultAcceptedTokensMetric: fam(DefaultAcceptedTokensMetric, tc.metricType, pair[0]), DefaultDraftTokensMetric: fam(DefaultDraftTokensMetric, tc.metricType, pair[1])}, e.adv(time.Second))
			}
			assertRate(t, gep, e.ext.dk, true, 0.8)
		}
		require.NoError(t, e.extractErr(t.Context(), nil, specPayload(100, 200), e.now()))
		e.poll(nospec, sourcemetrics.PrometheusMetricMap{}, e.now())
		e.poll(nospec, sourcemetrics.PrometheusMetricMap{DefaultAcceptedTokensMetric: cfam(DefaultAcceptedTokensMetric, labeledCounter(100))}, e.now())
		assert.NotContains(t, nospec.GetAttributes().Keys(), e.ext.dk)
	})
	t.Run("scrape_time_ordering_cap_and_clock_backwards", func(t *testing.T) {
		t.Parallel()
		e, ep := newEnv(t, "", ""), newEP("pod-time")
		e.poll(ep, specPayload(0, 0), time.Time{})
		e.poll(ep, specPayload(160, 200), e.adv(2*time.Second).Add(2*time.Second))
		assertRate(t, ep, e.ext.dk, true, 0.8)
		sharedTS := e.adv(time.Second).Add(-500 * time.Millisecond)
		e.poll(ep, specPayload(200, 400), sharedTS)
		assertRate(t, ep, e.ext.dk, true, 0.5)
		e.step(ep, time.Second, 2, 10)
		assertRate(t, ep, e.ext.dk, false, 0)
		e.poll(ep, specPayload(200, 400), sharedTS.Add(-time.Second))
		assertRate(t, ep, e.ext.dk, false, 0)
		e.step(ep, time.Second, 162, 210)
		assertRate(t, ep, e.ext.dk, true, 0.8)
		older := e.now().Add(-time.Second)
		e.ext.now = func() time.Time { return older }
		assertRate(t, ep, e.ext.dk, false, 0)
	})
}

func TestRankSelectionAndMultiSeries(t *testing.T) {
	t.Parallel()
	mixed0 := rankedPayload(20, 200, 200, 200)
	for _, tc := range []struct {
		name, raw, addr1 string
		r0, r1           int
		h0, h1, ok1, ok2 bool
		p0, p1, p2       sourcemetrics.PrometheusMetricMap
		w1, w2           float64
	}{
		{"rank_by_header_true_to_false_rebases", "", "10.0.0.1", 0, 0, true, false, false, false, mixed0, mixed0, nil, 0, 0},
		{"rank_by_header_false_to_true_rebases", "", "10.0.0.1", 1, 1, false, true, false, true, mixed0, rankedPayload(20, 200, 380, 600), rankedPayload(20, 200, 540, 800), 0, 0.8},
		{"address_change_rebases", "", "10.0.0.2", 0, 0, false, false, false, false, specPayload(0, 0), specPayload(160, 200), nil, 0, 0},
		{"filter_by_rank_preserves_on_toggle", `{"filterByRank":true}`, "10.0.0.1", 0, 0, true, false, true, false, mixed0, sourcemetrics.PrometheusMetricMap{DefaultAcceptedTokensMetric: cfam(DefaultAcceptedTokensMetric, labeledCounter(180, "engine", "0")), DefaultDraftTokensMetric: cfam(DefaultDraftTokensMetric, labeledCounter(400, "engine", "0"))}, nil, 0.8, 0},
		{"empty_rank_label_preserves_on_change", `{"rankLabelName":""}`, "10.0.0.1", 0, 1, false, true, true, false, specPayload(0, 0), specPayload(160, 200), nil, 0.8, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e, ep := newEnv(t, "", tc.raw), rankedEP("dp", tc.r0, tc.h0)
			e.poll(ep, tc.p0, e.now())
			ep.UpdateMetadata(&fwkdl.EndpointMetadata{ID: ep.GetMetadata().ID, Address: tc.addr1, Port: "8000", RankIndex: tc.r1, RankByHeader: tc.h1})
			e.poll(ep, tc.p1, e.adv(time.Second))
			assertRate(t, ep, e.ext.dk, tc.ok1, tc.w1)
			if tc.p2 != nil {
				e.poll(ep, tc.p2, e.adv(time.Second))
				assertRate(t, ep, e.ext.dk, tc.ok2, tc.w2)
			}
		})
	}
	for _, tc := range []struct {
		name, raw string
		ep        *fwkdl.ModelServer
		p0, p1    sourcemetrics.PrometheusMetricMap
		want      float64
	}{
		{"unfiltered_sums_all_series", "", newEP("pod-sum"), rankedPayload(0, 0, 0, 0), rankedPayload(150, 200, 50, 200), 0.5},
		{"label_selectors_exclude_non_matching", `{"acceptedTokensMetric":"tokens_total{kind=\"acc\",drop=\"\"}","draftTokensMetric":"tokens_total{kind!=\"acc\",drop!=\"\"}"}`, newEP("pod-sel"),
			sourcemetrics.PrometheusMetricMap{"tokens_total": cfam("tokens_total", labeledCounter(0, "kind", "acc"), labeledCounter(0, "kind", "acc", "drop", "x"), labeledCounter(0, "kind", "draft", "drop", "y"), labeledCounter(0, "kind", "draft"))},
			sourcemetrics.PrometheusMetricMap{"tokens_total": cfam("tokens_total", labeledCounter(120, "kind", "acc"), labeledCounter(999, "kind", "acc", "drop", "x"), labeledCounter(200, "kind", "draft", "drop", "y"), labeledCounter(999, "kind", "draft"))}, 0.6},
		{"rank_by_header_filters_and_keeps_unlabeled", "", rankedEP("dp-1", 1, true),
			sourcemetrics.PrometheusMetricMap{DefaultAcceptedTokensMetric: cfam(DefaultAcceptedTokensMetric, labeledCounter(0, "engine", "0"), labeledCounter(0, "engine", "1"), labeledCounter(0)), DefaultDraftTokensMetric: cfam(DefaultDraftTokensMetric, labeledCounter(0, "engine", "0"), labeledCounter(0, "engine", "1"))},
			sourcemetrics.PrometheusMetricMap{DefaultAcceptedTokensMetric: cfam(DefaultAcceptedTokensMetric, labeledCounter(20, "engine", "0"), labeledCounter(170, "engine", "1"), labeledCounter(10)), DefaultDraftTokensMetric: cfam(DefaultDraftTokensMetric, labeledCounter(200, "engine", "0"), labeledCounter(200, "engine", "1"))}, 0.9},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t, "", tc.raw)
			e.poll(tc.ep, tc.p0, e.now())
			e.poll(tc.ep, tc.p1, e.adv(time.Second))
			assertRate(t, tc.ep, e.ext.dk, true, tc.want)
		})
	}
}

func TestEndpointLifecycleAndRetiredCache(t *testing.T) {
	t.Parallel()
	t.Run("delete_fence_replacement_and_idle_ttl", func(t *testing.T) {
		t.Parallel()
		e, ep1, ep2 := newEnv(t, "", ""), newEP("pod-churn"), newEP("pod-churn")
		id := ep1.GetMetadata().ID
		assert.Equal(t, e.ext.typedName.Name+"/endpoint", e.lc.TypedName().Name)
		e.event(fwkdl.EventDelete, nil)
		e.event(fwkdl.EventDelete, nonComparableEndpoint{})
		e.step(ep1, 0, 0, 0)
		e.step(ep1, time.Second, 180, 200)
		assertRate(t, ep1, e.ext.dk, true, 0.9)
		e.event(fwkdl.EventDelete, ep1)
		assertRate(t, ep1, e.ext.dk, false, 0)
		assert.Nil(t, e.state(id))
		e.step(ep1, time.Second, 360, 400)
		e.event(fwkdl.EventAddOrUpdate, ep1)
		assert.Nil(t, e.state(id))
		e.event(fwkdl.EventAddOrUpdate, ep2)
		e.step(ep2, 0, 2, 10)
		assertRate(t, ep2, e.ext.dk, false, 0)
		e.event(fwkdl.EventDelete, ep1)
		assert.NotNil(t, e.state(id))
		e.step(newEP("pod-other"), 11*time.Minute, 0, 0)
		assert.Nil(t, e.state(id))
		e.ext.mu.RLock()
		assert.NotContains(t, e.ext.liveOwner, id)
		e.ext.mu.RUnlock()
		assert.Equal(t, time.Duration(math.MaxInt64), newEnv(t, "", `{"staleAfter":"300000h"}`).ext.idleTTL)
	})
	t.Run("retired_cache_renewal_and_lru_capacity", func(t *testing.T) {
		t.Parallel()
		e, eps := newEnv(t, "", ""), make([]*fwkdl.ModelServer, maxRetiredAttrs)
		for i := range eps {
			eps[i] = newEP("pod-" + strconv.Itoa(i))
			e.event(fwkdl.EventDelete, eps[i])
		}
		e.adv(9 * time.Minute)
		e.event(fwkdl.EventDelete, eps[0])
		e.step(newEP("sweeper"), 2*time.Minute, 0, 0)
		e.event(fwkdl.EventDelete, newEP("pod-new"))
		assert.True(t, e.retired(ownerID{ptr: eps[0].GetAttributes().(*fwkdl.Attributes)}))
		live := newEP("pod-0")
		e.event(fwkdl.EventAddOrUpdate, live)
		e.step(live, 0, 900, 1000)
		e.step(eps[0], 0, 100, 1000)
		assertRate(t, live, e.ext.dk, true, 0.9)
		lru, now := newEnv(t, "", "").ext, e.now()
		lru.mu.Lock()
		for i := uint64(1); i <= maxRetiredAttrs+1; i++ {
			lru.recordRetiredLocked(ownerID{customGen: i}, now)
		}
		assert.True(t, len(lru.retiredByOwner) == maxRetiredAttrs && lru.retiredOrder.Len() == maxRetiredAttrs && !lru.isRetiredLocked(ownerID{customGen: 1}) && lru.isRetiredLocked(ownerID{customGen: maxRetiredAttrs + 1}))
		lru.mu.Unlock()
	})
}

func TestCustomMapsTypedNilAndPanicSafety(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		deleteFirst bool
	}{{"overlay_retired_by_add_or_update", false}, {"overlay_retired_by_delete", true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e, oldEP, newEP := newEnv(t, "", ""), overlayEP(tc.name), overlayEP(tc.name)
			e.step(oldEP, 0, 0, 0)
			if tc.deleteFirst {
				e.event(fwkdl.EventDelete, oldEP)
			}
			e.event(fwkdl.EventAddOrUpdate, newEP)
			e.step(newEP, 0, 900, 1000)
			e.step(oldEP, time.Second, 900, 1200)
			e.event(fwkdl.EventDelete, oldEP)
			assertRate(t, newEP, e.ext.dk, true, 0.9)
			assertRate(t, oldEP, e.ext.dk, false, 0)
		})
	}
	t.Run("read_only_unseen_nil_and_put_panic_safety", func(t *testing.T) {
		t.Parallel()
		e, liveEP := newEnv(t, "", ""), newEP("live-owner")
		id, liveOwner := liveEP.GetMetadata().ID, ownerID{ptr: liveEP.GetAttributes().(*fwkdl.Attributes)}
		e.event(fwkdl.EventAddOrUpdate, liveEP)
		e.step(liveEP, 0, 0, 0)
		e.step(liveEP, time.Second, 180, 200)
		var typedNil *fwkdl.Attributes
		for _, attrs := range []fwkdl.AttributeMap{readOnlyAttributeMap{fwkdl.NewAttributes()}, nil, typedNil} {
			e.event(fwkdl.EventAddOrUpdate, nonComparableEndpoint{meta: liveEP.GetMetadata().Clone(), attrs: attrs})
		}
		unseen := nonComparableEndpoint{meta: liveEP.GetMetadata().Clone(), attrs: fwkdl.NewOverlayAttributes(nil)}
		e.event(fwkdl.EventDelete, unseen)
		assert.Empty(t, unseen.GetAttributes().Keys())
		assertRate(t, liveEP, e.ext.dk, true, 0.9)
		e.ext.mu.RLock()
		assert.True(t, e.ext.liveOwner[id] == liveOwner && e.ext.states[id] != nil && !e.ext.isRetiredLocked(liveOwner))
		e.ext.mu.RUnlock()
		e.step(liveEP, time.Second, 260, 400)
		assertRate(t, liveEP, e.ext.dk, true, 0.65)
		nilEP := nonComparableEndpoint{meta: newEP("typed-nil").GetMetadata(), attrs: typedNil}
		require.NotPanics(t, func() { e.step(nilEP, 0, 0, 0) })
		st := e.state(nilEP.meta.ID)
		require.NotNil(t, st)
		require.True(t, st.mu.TryLock())
		st.mu.Unlock()
		for _, tc := range []struct {
			name string
			key  fwkplugin.DataKey
		}{{"panic_owner_key", e.ext.ownerKey}, {"panic_dynamic_key", e.ext.dk}} {
			ep := nonComparableEndpoint{
				meta: newEP(tc.name).GetMetadata(),
				attrs: &hookAttributeMap{fwkdl.NewAttributes(), func(k fwkplugin.DataKey, _ fwkdl.Cloneable) {
					if k == tc.key {
						panic(tc.name)
					}
				}},
			}
			assert.PanicsWithValue(t, tc.name, func() { _ = e.extractErr(t.Context(), ep, specPayload(0, 0), e.now()) })
			require.True(t, e.ext.mu.TryLock())
			e.ext.mu.Unlock()
			if ps := e.state(ep.meta.ID); ps != nil {
				require.True(t, ps.mu.TryLock())
				ps.mu.Unlock()
			}
		}
	})
}

func TestCrossExtractorGenTokenIsolation(t *testing.T) {
	t.Parallel()
	t.Run("same_name_handoff_collision_and_delayed_callbacks", func(t *testing.T) {
		t.Parallel()
		regRT := func(ext *Extractor) *datalayer.Runtime {
			rt := datalayer.NewRuntime(time.Hour)
			require.NoError(t, ext.RegisterDependencies(rt))
			require.NoError(t, rt.Configure(nil, logr.Discard()))
			return rt
		}
		eA, eB := newEnv(t, "", ""), newEnv(t, "", "")
		eB.adv(time.Hour)
		assert.True(t, eA.ext.TypedName() == eB.ext.TypedName() && eA.ext.ownerKey != eB.ext.ownerKey)
		rtA, rtB, ep, other := regRT(eA.ext), regRT(eB.ext), overlayEP("handoff"), overlayEP("other")
		rtA.UpdateEndpoint(t.Context(), ep)
		eA.step(ep, 0, 0, 0)
		eA.step(ep, time.Second, 180, 200)
		assertRate(t, ep, eA.ext.dk, true, 0.9)
		rtA.ReleaseEndpoint(ep)
		rtB.UpdateEndpoint(t.Context(), other)
		rtB.ReleaseEndpoint(other)
		rtB.UpdateEndpoint(t.Context(), ep)
		eB.step(ep, 0, 0, 0)
		eB.step(ep, time.Second, 160, 200)
		rtA.ReleaseEndpoint(ep)
		rtA.UpdateEndpoint(t.Context(), ep)
		eA.step(ep, 0, 100, 1000)
		assertRate(t, ep, eB.ext.dk, true, 0.8)
		eB.step(ep, time.Second, 200, 400)
		assertRate(t, ep, eB.ext.dk, true, 0.5)
		eB.adv(11 * time.Second)
		assertRate(t, ep, eB.ext.dk, false, 0)
	})
	t.Run("distinct_names_coexist_on_same_overlay", func(t *testing.T) {
		t.Parallel()
		eA, eB, ep := newEnv(t, "spec-a", ""), newEnv(t, "spec-b", ""), overlayEP("coexist")
		eA.step(ep, 0, 0, 0)
		eB.step(ep, 0, 0, 0)
		eA.step(ep, time.Second, 160, 200)
		eB.step(ep, time.Second, 80, 200)
		assertRate(t, ep, eA.ext.dk, true, 0.8)
		assertRate(t, ep, eB.ext.dk, true, 0.4)
		eA.adv(11 * time.Second)
		assertRate(t, ep, eA.ext.dk, false, 0)
		assertRate(t, ep, eB.ext.dk, true, 0.4)
	})
}

func TestIsolatedGuardsAndAcquireObserveGaps(t *testing.T) {
	t.Parallel()
	t.Run("cancelled_before_extract_and_acquire", func(t *testing.T) {
		t.Parallel()
		e, ep := newEnv(t, "", ""), newEP("ctx-pre")
		preCtx, preCancel := context.WithCancel(t.Context())
		preCancel()
		require.NoError(t, e.extractErr(preCtx, ep, specPayload(math.NaN(), 200), e.now()))
		midCtx, midCancel := context.WithCancel(t.Context())
		e.ext.now = func() time.Time { midCancel(); return e.now() }
		require.NoError(t, e.extractErr(midCtx, ep, specPayload(900, 1000), e.now()))
		assertRate(t, ep, e.ext.dk, false, 0)
		assert.Nil(t, e.state(ep.GetMetadata().ID))
	})
	for _, mode := range []string{"rank_change", "delete", "cancelled_context"} {
		t.Run("acquire_observe_gap_"+mode, func(t *testing.T) {
			t.Parallel()
			e, ep := newEnv(t, "", ""), rankedEP("gap-"+mode, 0, true)
			id, key := e.ext.metaIdentity(ep.GetMetadata())
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			entry, attrs, bindable := e.ext.acquireState(ctx, ep, id, key, e.now(), e.now())
			require.NotNil(t, entry)
			switch mode {
			case "rank_change":
				ep.UpdateMetadata(&fwkdl.EndpointMetadata{ID: id, Address: "10.0.0.1", Port: "8000", RankIndex: 1, RankByHeader: true})
			case "delete":
				e.event(fwkdl.EventDelete, ep)
			case "cancelled_context":
				cancel()
			}
			_, _, _, _, ok := e.ext.observeAndBind(ctx, entry, ep, id, key, attrs, bindable, e.now(), e.now(), 900, 1000)
			assert.False(t, ok)
			assertRate(t, ep, e.ext.dk, false, 0)
			require.True(t, entry.mu.TryLock())
			entry.mu.Unlock()
		})
	}
	for _, tc := range []struct {
		name     string
		withLive bool
	}{{"live_owner_blocks_unretired_map", true}, {"direct_older_scrape_other_map", false}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e, ep1, ep2 := newEnv(t, "", ""), newEP("fence"), newEP("fence")
			if tc.withLive {
				e.event(fwkdl.EventAddOrUpdate, ep1)
			}
			e.poll(ep1, specPayload(900, 1000), e.now())
			ts2 := e.now().Add(-time.Second)
			if tc.withLive {
				ts2 = e.adv(time.Second)
			}
			e.poll(ep2, specPayload(100, 1000), ts2)
			assertRate(t, ep1, e.ext.dk, true, 0.9)
			assertRate(t, ep2, e.ext.dk, false, 0)
			owner1, st := ownerID{ptr: ep1.GetAttributes().(*fwkdl.Attributes)}, e.state(ep1.GetMetadata().ID)
			assert.True(t, st != nil && st.owner == owner1 && !e.retired(owner1))
		})
	}
}

func TestRaceMidScrapeAndLifecycleInterleavings(t *testing.T) {
	t.Parallel()
	t.Run("rank_change_between_poll_and_extract", func(t *testing.T) {
		t.Parallel()
		e, ep := newEnv(t, "", ""), rankedEP("dp", 0, true)
		in := fwkdl.PollInput[sourcemetrics.PrometheusMetricMap]{
			Endpoint: ep, ScrapeMetadata: ep.GetMetadata(), Payload: rankedPayload(100, 1000, 900, 1000),
		}
		next := ep.GetMetadata().Clone()
		next.RankIndex = 1
		ep.UpdateMetadata(next)
		require.NoError(t, e.ext.Extract(t.Context(), in))
		assertRate(t, ep, e.ext.dk, false, 0)
	})
	t.Run("rank_change_before_acquire", func(t *testing.T) {
		t.Parallel()
		e, ep := newEnv(t, "", ""), rankedEP("dp-race-a", 0, true)
		resume, wait := e.runPaused(func() error { return e.extractErr(t.Context(), ep, rankedPayload(100, 1000, 900, 1000), e.now()) })
		ep.UpdateMetadata(&fwkdl.EndpointMetadata{ID: ep.GetMetadata().ID, Address: "10.0.0.1", Port: "8000", RankIndex: 1, RankByHeader: true})
		resume()
		wait()
		assertRate(t, ep, e.ext.dk, false, 0)
		assert.Nil(t, e.state(ep.GetMetadata().ID))
	})
	t.Run("replace_while_observe_holds_entry_lock", func(t *testing.T) {
		t.Parallel()
		e, inPut, releasePut := newEnv(t, "", ""), make(chan struct{}), make(chan struct{})
		ep := nonComparableEndpoint{
			meta: newEP("del-race").GetMetadata(),
			attrs: &hookAttributeMap{fwkdl.NewAttributes(), func(k fwkplugin.DataKey, _ fwkdl.Cloneable) {
				if k == e.ext.dk {
					close(inPut)
					<-releasePut
				}
			}},
		}
		var wg sync.WaitGroup
		wg.Go(func() { _ = e.extractErr(t.Context(), ep, specPayload(180, 200), e.now()) })
		<-inPut
		inFlight := e.state(ep.meta.ID)
		require.NotNil(t, inFlight)
		wg.Go(func() {
			_ = e.lc.Extract(t.Context(), fwkdl.EndpointEvent{Type: fwkdl.EventAddOrUpdate, Endpoint: newEP("del-race")})
		})
		close(releasePut)
		wg.Wait()
		assertRate(t, ep, e.ext.dk, false, 0)
		assert.Nil(t, e.state(ep.meta.ID))
		require.True(t, inFlight.mu.TryLock())
		assert.True(t, inFlight.retired)
		inFlight.mu.Unlock()
	})
	for _, tc := range []struct {
		name                           string
		addBefore, cancelFirst, delPre bool
	}{
		{"first_scrape_shutdown_cancelled", true, true, false},
		{"first_scrape_shutdown_uncancelled", false, false, false}, {"first_scrape_shutdown_after_upsert", true, false, false},
		{"delayed_extract_after_delete_and_replace", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e, ep1, ep2 := newEnv(t, "", ""), newEP("pod-race"), newEP("pod-race")
			if tc.addBefore {
				e.event(fwkdl.EventAddOrUpdate, ep1)
			}
			ctx1, cancel1 := context.WithCancel(t.Context())
			defer cancel1()
			resume, wait := e.runPaused(func() error { return e.extractErr(ctx1, ep1, specPayload(100, 1000), e.now()) })
			if tc.cancelFirst {
				cancel1()
			}
			if tc.delPre {
				e.event(fwkdl.EventDelete, ep1)
			} else {
				e.event(fwkdl.EventAddOrUpdate, ep2)
			}
			e.step(ep2, 0, 900, 1000)
			resume()
			wait()
			e.event(fwkdl.EventDelete, ep1)
			assertRate(t, ep1, e.ext.dk, false, 0)
			assertRate(t, ep2, e.ext.dk, true, 0.9)
			assert.False(t, e.retired(ownerID{ptr: ep2.GetAttributes().(*fwkdl.Attributes)}))
			e.step(ep2, time.Second, 1080, 1200)
			assertRate(t, ep2, e.ext.dk, true, 0.9)
		})
	}
	t.Run("delayed_add_or_update_preserves_rank_window", func(t *testing.T) {
		t.Parallel()
		e, ep := newEnv(t, "", ""), rankedEP("dp-order", 0, true)
		resume, wait := e.runPaused(func() error {
			return e.lc.Extract(t.Context(), fwkdl.EndpointEvent{Type: fwkdl.EventAddOrUpdate, Endpoint: ep})
		})
		ep.UpdateMetadata(&fwkdl.EndpointMetadata{ID: ep.GetMetadata().ID, Address: "10.0.0.1", Port: "8000", RankIndex: 1, RankByHeader: true})
		e.event(fwkdl.EventAddOrUpdate, ep)
		e.poll(ep, rankedPayload(0, 0, 0, 0), e.now())
		e.poll(ep, rankedPayload(0, 0, 180, 200), e.adv(time.Second))
		resume()
		wait()
		assertRate(t, ep, e.ext.dk, true, 0.9)
	})
}

func TestConcurrentExtractReadAndLifecycleRace(t *testing.T) {
	t.Parallel()
	e, ep := newEnv(t, "", ""), newEP("pod-race")
	var firstErr atomic.Pointer[error]
	var invalidRate atomic.Bool
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 200 {
			if err := e.extractErr(t.Context(), ep, specPayload(float64(i*40), float64(i*50)), e.adv(100*time.Millisecond)); err != nil {
				firstErr.CompareAndSwap(nil, &err)
			}
		}
	})
	wg.Go(func() {
		for range 400 {
			if v, ok := attrmetrics.ReadScalarMetricValue(ep.GetAttributes(), e.ext.dk); ok && (math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) || v < 0 || v > 1) {
				invalidRate.Store(true)
			}
		}
	})
	wg.Go(func() {
		for i := range 50 {
			if err := e.lc.Extract(t.Context(), fwkdl.EndpointEvent{Type: [2]fwkdl.EventType{fwkdl.EventDelete, fwkdl.EventAddOrUpdate}[i%2], Endpoint: ep}); err != nil {
				firstErr.CompareAndSwap(nil, &err)
			}
		}
	})
	wg.Wait()
	assert.True(t, firstErr.Load() == nil && !invalidRate.Load())
	e.ext.mu.RLock()
	for _, st := range e.ext.states {
		require.True(t, st.mu.TryLock())
		assert.False(t, st.retired)
		st.mu.Unlock()
	}
	e.ext.mu.RUnlock()
}

func TestMetricsDataSourceAndDoubleBindingIntegration(t *testing.T) {
	newSrc := func(t *testing.T, name, port string, filter bool) fwkplugin.Plugin {
		p, err := sourcemetrics.MetricsDataSourceFactory(name, json.NewDecoder(strings.NewReader(fmt.Sprintf(`{"scheme":"http","path":"/metrics","port":%s,"filterByQueryParam":%t}`, port, filter))), nil)
		require.NoError(t, err)
		return p
	}
	httpMeta := func(name string, u *url.URL) *fwkdl.EndpointMetadata {
		return &fwkdl.EndpointMetadata{ID: fwkdl.ID{Namespace: "default", Name: name}, Name: name, Address: u.Hostname(), Port: u.Port(), MetricsHost: u.Host}
	}
	coreExt := func(t *testing.T) fwkplugin.Plugin {
		p, err := extractormetrics.CoreMetricsExtractorFactory("core-metrics-extractor", nil, nil)
		require.NoError(t, err)
		return p
	}
	const coreBody = "# TYPE vllm:num_requests_waiting gauge\nvllm:num_requests_waiting 1\n# TYPE vllm:num_requests_running gauge\nvllm:num_requests_running 2\n# TYPE vllm:kv_cache_usage_perc gauge\nvllm:kv_cache_usage_perc 0.3\n# TYPE vllm:cache_config_info gauge\nvllm:cache_config_info{block_size=\"16\",num_gpu_blocks=\"100\"} 1\n"

	t.Run("double_source_binding", func(t *testing.T) {
		cfg := func(a, b fwkplugin.Plugin) error {
			return datalayer.NewRuntime(50*time.Millisecond).Configure(&datalayer.Config{Sources: []datalayer.DataSourceConfig{
				{Plugin: newSrc(t, "metrics-a", "18001", false), Extractors: []fwkplugin.Plugin{a}},
				{Plugin: newSrc(t, "metrics-b", "18002", false), Extractors: []fwkplugin.Plugin{b}},
			}}, logr.Discard())
		}
		shared, extA, extB := newEnv(t, "spec-shared", "").ext, newEnv(t, "spec-a", "").ext, newEnv(t, "spec-b", "").ext
		require.ErrorIs(t, cfg(shared, shared), datalayer.ErrDuplicateExtractorBinding)
		require.NoError(t, cfg(extA, extB))
		assert.NotEqual(t, extA.dk, extB.dk)
	})
	t.Run("reject_multicluster_metrics_paths", func(t *testing.T) {
		src, err := sourcemetrics.MultiClusterMetricsDataSourceFactory("peers", nil, nil)
		require.NoError(t, err)
		cfg := &datalayer.Config{Sources: []datalayer.DataSourceConfig{
			{Plugin: src, Extractors: []fwkplugin.Plugin{newEnv(t, "", "").ext}},
		}}
		require.ErrorIs(t, datalayer.NewRuntime(time.Hour).Configure(cfg, logr.Discard()), sourcehttp.ErrFixedScrapePathRequired)
	})
	t.Run("http_dispatch_filter_query_and_replacement", func(t *testing.T) {
		var accepted, draft atomic.Int64
		var sawNameQuery atomic.Int32
		set := func(a, d int64) { accepted.Store(a); draft.Store(d) }
		u := newSpecMetricsServer(t, func(r *http.Request) string {
			if len(r.URL.Query()["name[]"]) > 0 {
				sawNameQuery.Add(1)
			}
			return coreBody + specCountersText(accepted.Load(), draft.Load())
		})
		src, e, rt := newSrc(t, "metrics-data-source", u.Port(), true), newEnv(t, "", ""), datalayer.NewRuntime(50*time.Millisecond)
		require.NoError(t, e.ext.RegisterDependencies(rt))
		require.NoError(t, rt.Configure(&datalayer.Config{Sources: []datalayer.DataSourceConfig{{Plugin: src, Extractors: []fwkplugin.Plugin{coreExt(t), e.ext}}}}, logr.Discard()))
		meta, disp := httpMeta("live-pod", u), src.(fwkdl.PollingDispatcher)
		dispatch := func(ep fwkdl.Endpoint) { e.adv(time.Second); require.NoError(t, disp.Dispatch(t.Context(), ep)) }
		ep := rt.NewEndpoint(t.Context(), meta)
		dispatch(ep)
		set(160, 200)
		dispatch(ep)
		assertRate(t, ep, e.ext.dk, true, 0.8)
		assert.Positive(t, sawNameQuery.Load())
		rt.ReleaseEndpoint(ep)
		assertRate(t, ep, e.ext.dk, false, 0)
		assert.Nil(t, e.state(meta.ID))
		set(200, 400)
		ep2 := rt.NewEndpoint(t.Context(), meta.Clone())
		t.Cleanup(func() { rt.ReleaseEndpoint(ep2) })
		dispatch(ep2)
		assertRate(t, ep2, e.ext.dk, false, 0)
	})
	t.Run("absent_spec_metrics_no_unfiltered_retry", func(t *testing.T) {
		var reqs atomic.Int32
		u := newSpecMetricsServer(t, func(*http.Request) string { reqs.Add(1); return coreBody })
		disp, e := newSrc(t, "metrics-data-source", u.Port(), true).(fwkdl.PollingDispatcher), newEnv(t, "", "")
		require.NoError(t, disp.AppendExtractor(coreExt(t)))
		require.NoError(t, disp.AppendExtractor(e.ext))
		ep := fwkdl.NewEndpoint(httpMeta("plain-pod", u), nil)
		require.NoError(t, disp.Dispatch(t.Context(), ep))
		assert.Equal(t, int32(1), reqs.Load())
		assert.NotContains(t, ep.GetAttributes().Keys(), e.ext.dk)
		assertRate(t, ep, e.ext.dk, false, 0)
	})
}

func TestFilterAndScorerEndToEndContract(t *testing.T) {
	t.Parallel()
	e := newEnv(t, attrspecaccept.SpecAcceptRateExtractorType, "")
	filterP, err := filterattr.EndpointAttributeFilterFactory("spec-gate", fwkplugin.StrictDecoder(json.RawMessage(`{"attributeKey":"SpecAcceptRateWindow","producer":"spec-accept-rate-extractor","onMissing":"Pass","fallbackOnEmpty":true,"algorithm":{"type":"threshold","threshold":{"operator":"GreaterThanOrEqual","value":0.4}}}`)), nil)
	require.NoError(t, err)
	mustScorer := func(name, norm string) fwkplugin.Plugin {
		p, sErr := scorerattr.EndpointAttributeScorerFactory(name, fwkplugin.StrictDecoder(json.RawMessage(`{"attributeKey":"SpecAcceptRateWindow","producer":"spec-accept-rate-extractor","algorithm":{"type":"linear_higher_is_better","normalization":`+norm+`}}`)), nil)
		require.NoError(t, sErr)
		return p
	}
	fixedP, adaptiveP := mustScorer("spec-scorer-fixed", `{"fixedRange":{"min":0.0,"max":1.0}}`), mustScorer("spec-scorer-adaptive", `{"adaptiveRange":{}}`)
	_, err = datalayer.ValidateAndOrderDataDependencies([]fwkplugin.Plugin{e.ext, filterP, fixedP, adaptiveP})
	require.NoError(t, err)
	eps := []*fwkdl.ModelServer{newEP("ep-missing"), newEP("ep-zero"), newEP("ep-mid"), newEP("ep-high"), newEP("ep-stale"), newEP("ep-reset")}
	for _, ep := range eps[1:] {
		e.step(ep, 0, 0, 0)
	}
	e.adv(time.Second)
	for _, ep := range eps[4:] {
		e.poll(ep, specPayload(40, 200), e.now())
	}
	e.adv(11 * time.Second)
	for _, p := range []struct {
		ep       *fwkdl.ModelServer
		acc, drf float64
	}{{eps[1], 0, 200}, {eps[2], 80, 200}, {eps[3], 160, 200}, {eps[5], 2, 10}} {
		e.poll(p.ep, specPayload(p.acc, p.drf), e.now())
	}
	all := make([]fwksched.Endpoint, len(eps))
	for i, ep := range eps {
		all[i] = fwksched.NewEndpointFromSnapshot(ep.GetMetadata(), ep.GetMetrics(), ep.GetAttributes())
	}
	assert.ElementsMatch(t, []fwksched.Endpoint{all[0], all[2], all[3], all[4], all[5]}, filterP.(fwksched.Filter).Filter(t.Context(), nil, all))
	for _, check := range []struct{ scores, want map[fwksched.Endpoint]float64 }{
		{fixedP.(fwksched.Scorer).Score(t.Context(), nil, all), map[fwksched.Endpoint]float64{all[0]: 0, all[1]: 0, all[2]: 0.4, all[3]: 0.8, all[4]: 0, all[5]: 0}},
		{adaptiveP.(fwksched.Scorer).Score(t.Context(), nil, []fwksched.Endpoint{all[0], all[2], all[3]}), map[fwksched.Endpoint]float64{all[0]: 0, all[2]: 0, all[3]: 1}},
	} {
		for ep, want := range check.want {
			got, ok := check.scores[ep]
			require.True(t, ok)
			assert.InDelta(t, want, got, 1e-9)
		}
	}
}

func TestMetricsHostReloadInvalidatesAndRebases(t *testing.T) {
	t.Parallel()
	newSource := func(t *testing.T) (testEndpointNotifier, fwkdl.PollingDispatcher, *Extractor) {
		t.Helper()
		// Keep the clock fixed so expiry cannot mask a missed invalidation.
		rt, ext := datalayer.NewRuntime(time.Hour), newEnv(t, "", "").ext
		src, err := sourcemetrics.MetricsDataSourceFactory("metrics", nil, nil)
		require.NoError(t, err)
		require.NoError(t, ext.RegisterDependencies(rt))
		require.NoError(t, rt.Configure(&datalayer.Config{Sources: []datalayer.DataSourceConfig{{Plugin: src, Extractors: []fwkplugin.Plugin{ext}}}}, logr.Discard()))
		ds := datastore.NewDatastore(t.Context(), rt)
		t.Cleanup(ds.Clear)
		return testEndpointNotifier{ds: ds, ctx: t.Context(), applied: make(chan string, 1)}, src.(fwkdl.PollingDispatcher), ext
	}
	newCounterServer := func(t *testing.T, init [2]int64) (*url.URL, func([2]int64)) {
		var acc, drf atomic.Int64
		set := func(v [2]int64) { acc.Store(v[0]); drf.Store(v[1]) }
		set(init)
		return newSpecMetricsServer(t, func(r *http.Request) string {
			assert.Equal(t, "/metrics", r.URL.Path)
			return specCountersText(acc.Load(), drf.Load())
		}), set
	}
	for _, tc := range []struct {
		name         string
		srvA         [][2]int64
		wantAOK      bool
		wantARate    float64
		srvB1, srvB2 [2]int64
		wantB2Rate   float64
	}{
		{"below_cold_threshold_no_fabricated_window", [][2]int64{{10, 100}}, false, 0, [2]int64{190, 300}, [2]int64{350, 500}, 0.8},
		{"published_window_invalidated_on_reload", [][2]int64{{0, 0}, {160, 200}}, true, 0.8, [2]int64{190, 300}, [2]int64{390, 500}, 1.0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			n, disp, ext := newSource(t)
			uA, setA := newCounterServer(t, tc.srvA[0])
			uB, setB := newCounterServer(t, tc.srvB1)
			peersPath := filepath.Join(t.TempDir(), "peers.yaml")
			publish := func(u *url.URL) {
				tmp := peersPath + ".tmp"
				data := fmt.Sprintf("endpoints:\n  - name: demo\n    address: 10.0.0.1\n    port: \"8000\"\n    labels: {metricsAddress: %q, metricsPort: %q}\n", u.Hostname(), u.Port())
				require.NoError(t, os.WriteFile(tmp, []byte(data), 0o600))
				require.NoError(t, os.Rename(tmp, peersPath))
			}
			publish(uA)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			disc, err := file.MultiClusterFactory("", json.NewDecoder(strings.NewReader(fmt.Sprintf(`{"path":%q,"watchFile":true}`, peersPath))), nil)
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() { done <- disc.(fwkdl.EndpointDiscovery).Start(ctx, n) }()
			epA := n.waitHost(t, uA)
			for _, w := range tc.srvA {
				setA(w)
				require.NoError(t, disp.Dispatch(ctx, epA))
			}
			assertRate(t, epA, ext.dk, tc.wantAOK, tc.wantARate)
			publish(uB)
			epB := n.waitHost(t, uB)
			assert.Same(t, epA, epB)
			assertRate(t, epB, ext.dk, false, 0)
			for i, w := range [][2]int64{tc.srvB1, tc.srvB2} {
				setB(w)
				require.NoError(t, disp.Dispatch(ctx, epB))
				assertRate(t, epB, ext.dk, i == 1, tc.wantB2Rate)
			}
			cancel()
			require.NoError(t, <-done)
		})
	}
	t.Run("fixed_path_ignores_metrics_paths_reload", func(t *testing.T) {
		t.Parallel()
		n, disp, ext := newSource(t)
		u, set := newCounterServer(t, [2]int64{10, 100})
		meta := newEP("demo").GetMetadata()
		meta.MetricsHost = u.Host
		meta.Labels = map[string]string{sourcemetrics.MetricsPathsLabel: "/a"}
		n.Upsert(meta)
		ep := n.waitHost(t, u)
		require.NoError(t, disp.Dispatch(t.Context(), ep))
		assertRate(t, ep, ext.dk, false, 0)
		next := meta.Clone()
		next.Labels[sourcemetrics.MetricsPathsLabel] = "/b"
		n.Upsert(next)
		require.Same(t, ep, n.waitHost(t, u))
		require.Equal(t, "/b", ep.GetMetadata().Labels[sourcemetrics.MetricsPathsLabel])
		set([2]int64{190, 300})
		require.NoError(t, disp.Dispatch(t.Context(), ep))
		assertRate(t, ep, ext.dk, true, 0.9)
	})
	t.Run("delayed_scrape_after_reload", func(t *testing.T) {
		t.Parallel()
		n, disp, ext := newSource(t)
		started := make(chan struct{})
		blocked, release := context.WithCancel(t.Context())
		defer release()
		uA := newSpecMetricsServer(t, func(*http.Request) string {
			close(started)
			<-blocked.Done()
			return specCountersText(10, 100)
		})
		uB, setB := newCounterServer(t, [2]int64{190, 300})
		meta := newEP("demo").GetMetadata()
		meta.MetricsHost = uA.Host
		n.Upsert(meta)
		ep := n.waitHost(t, uA)
		done := make(chan error, 1)
		go func() { done <- disp.Dispatch(t.Context(), ep) }()
		select {
		case <-started:
		case err := <-done:
			t.Fatalf("dispatch returned before host A received the request: %v", err)
		}
		next := meta.Clone()
		next.MetricsHost = uB.Host
		n.Upsert(next)
		require.Same(t, ep, n.waitHost(t, uB))
		release()
		require.NoError(t, <-done)
		require.NoError(t, disp.Dispatch(t.Context(), ep))
		assertRate(t, ep, ext.dk, false, 0)
		setB([2]int64{350, 500})
		require.NoError(t, disp.Dispatch(t.Context(), ep))
		assertRate(t, ep, ext.dk, true, 0.8)
	})
}
