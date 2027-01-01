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

package requestcontrol

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	errcommon "github.com/llm-d/llm-d-router/pkg/common/error"
	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	"github.com/llm-d/llm-d-router/pkg/common/routing"
	"github.com/llm-d/llm-d-router/pkg/epp/datalayer"
	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkfc "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attr "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
	srckvevents "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/kvevents"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/flowcontrol/saturationdetector/composite"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/flowcontrol/saturationdetector/concurrency"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/dataproducer/inflightload"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/filter/bylabel"
	"github.com/llm-d/llm-d-router/pkg/kvevents"
)

var (
	scopeDeclaredKey   = fwkplugin.NewDataKey("declared", "some-producer")
	scopeUndeclaredKey = fwkplugin.NewDataKey("undeclared", "other-producer")
)

// declaringPlugin implements every director extension point by handing its
// arguments to visit, under the declarations it is constructed with.
type declaringPlugin struct {
	name     string
	produces map[fwkplugin.DataKey]any
	consumes map[fwkplugin.DataKey]any
	visit    func(request *fwksched.InferenceRequest, endpoints []fwksched.Endpoint)
}

func (p *declaringPlugin) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "declaring-plugin", Name: p.name}
}

func (p *declaringPlugin) Produces() map[fwkplugin.DataKey]any { return p.produces }

func (p *declaringPlugin) Consumes() fwkplugin.DataDependencies {
	return fwkplugin.DataDependencies{Optional: p.consumes}
}

func (p *declaringPlugin) RequestHeader(_ context.Context, request *fwksched.InferenceRequest) error {
	p.visit(request, nil)
	return nil
}

func (p *declaringPlugin) Screen(_ context.Context, request *fwksched.InferenceRequest, endpoints []fwksched.Endpoint) []fwksched.Endpoint {
	p.visit(request, endpoints)
	return endpoints
}

func (p *declaringPlugin) Admit(_ context.Context, request *fwksched.InferenceRequest, endpoints []fwksched.Endpoint) error {
	p.visit(request, endpoints)
	return nil
}

func (p *declaringPlugin) ResponseHeader(_ context.Context, request *fwksched.InferenceRequest, _ *fwkrh.Response, _ *fwkdl.EndpointMetadata) {
	p.visit(request, nil)
}

func (p *declaringPlugin) ResponseBody(_ context.Context, request *fwksched.InferenceRequest, _ *fwkrh.Response, _ *fwkdl.EndpointMetadata) {
	p.visit(request, nil)
}

// scopeReads records what a declaringPlugin found on each call.
type scopeReads struct {
	mu                 sync.Mutex
	calls              int
	requestDeclared    []bool
	requestUndeclared  []bool
	endpointDeclared   []bool
	endpointUndeclared []bool
}

func (r *scopeReads) record(request *fwksched.InferenceRequest, endpoints []fwksched.Endpoint) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	_, ok := request.GetAttribute(scopeDeclaredKey)
	r.requestDeclared = append(r.requestDeclared, ok)
	_, ok = request.GetAttribute(scopeUndeclaredKey)
	r.requestUndeclared = append(r.requestUndeclared, ok)
	for _, endpoint := range endpoints {
		_, ok = endpoint.Get(scopeDeclaredKey)
		r.endpointDeclared = append(r.endpointDeclared, ok)
		_, ok = endpoint.Get(scopeUndeclaredKey)
		r.endpointUndeclared = append(r.endpointUndeclared, ok)
	}
}

func scopeTestEndpoint(name string) fwksched.Endpoint {
	attrs := fwkdl.NewAttributes()
	attrs.Put(scopeDeclaredKey, testCloneable("declared"))
	attrs.Put(scopeUndeclaredKey, testCloneable("secret"))
	return fwksched.NewEndpoint(&fwkdl.EndpointMetadata{
		ID:   types.NamespacedName{Namespace: "default", Name: name},
		Name: name,
	}, &fwkdl.Metrics{}, attrs)
}

// Every director extension point confines a plugin to its declarations: a key
// the plugin consumes resolves, a key it does not reads as absent, on the
// request and on every endpoint the point hands it.
func TestDirector_ScopesPluginsToTheirDeclarations(t *testing.T) {
	newResponseContext := func(request *fwksched.InferenceRequest) *RequestContext {
		reqCtx := newResponseBodyTestRequestContext("scope-request")
		reqCtx.SchedulingRequest = request
		return reqCtx
	}

	tests := []struct {
		name          string
		configure     func(*Config, *declaringPlugin) *Config
		run           func(context.Context, *Director, *fwksched.InferenceRequest, []fwksched.Endpoint)
		wantCalls     int
		withEndpoints bool
	}{
		{
			name: fwkrh.RequestHeaderExtensionPoint,
			configure: func(c *Config, p *declaringPlugin) *Config {
				return c.WithRequestHeaderPlugins(p)
			},
			run: func(ctx context.Context, d *Director, request *fwksched.InferenceRequest, _ []fwksched.Endpoint) {
				_, err := d.runRequestHeaderProcessors(ctx, request)
				require.NoError(t, err)
			},
			wantCalls: 1,
		},
		{
			name: fwkrh.ScreenerExtensionPoint,
			configure: func(c *Config, p *declaringPlugin) *Config {
				return c.WithScreeners(p)
			},
			run: func(ctx context.Context, d *Director, request *fwksched.InferenceRequest, endpoints []fwksched.Endpoint) {
				_, err := d.runScreeners(ctx, request, endpoints)
				require.NoError(t, err)
			},
			wantCalls:     1,
			withEndpoints: true,
		},
		{
			name: fwkrh.AdmissionExtensionPoint,
			configure: func(c *Config, p *declaringPlugin) *Config {
				return c.WithAdmissionPlugins(p)
			},
			run: func(ctx context.Context, d *Director, request *fwksched.InferenceRequest, endpoints []fwksched.Endpoint) {
				_, err := d.runAdmissionPlugins(ctx, request, endpoints)
				require.NoError(t, err)
			},
			wantCalls:     1,
			withEndpoints: true,
		},
		{
			name: fwkrh.ResponseReceivedExtensionPoint,
			configure: func(c *Config, p *declaringPlugin) *Config {
				return c.WithResponseReceivedPlugins(p)
			},
			run: func(ctx context.Context, d *Director, request *fwksched.InferenceRequest, _ []fwksched.Endpoint) {
				reqCtx := newResponseContext(request)
				reqCtx.Response.Headers = map[string]string{}
				d.HandleResponseHeader(ctx, reqCtx)
			},
			wantCalls: 1,
		},
		{
			name: fwkrh.ResponseStreamingExtensionPoint + " streamed",
			configure: func(c *Config, p *declaringPlugin) *Config {
				return c.WithResponseStreamingPlugins(p)
			},
			run: func(ctx context.Context, d *Director, request *fwksched.InferenceRequest, _ []fwksched.Endpoint) {
				reqCtx := newResponseContext(request)
				d.HandleResponseBody(ctx, reqCtx, false)
				d.HandleResponseBody(ctx, reqCtx, false)
				d.HandleResponseBody(ctx, reqCtx, true)
			},
			wantCalls: 3,
		},
		{
			name: fwkrh.ResponseStreamingExtensionPoint + " single body",
			configure: func(c *Config, p *declaringPlugin) *Config {
				return c.WithResponseStreamingPlugins(p)
			},
			run: func(ctx context.Context, d *Director, request *fwksched.InferenceRequest, _ []fwksched.Endpoint) {
				d.HandleResponseBody(ctx, newResponseContext(request), true)
			},
			wantCalls: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			reads := &scopeReads{}
			plugin := &declaringPlugin{
				name:     tt.name,
				consumes: map[fwkplugin.DataKey]any{scopeDeclaredKey: nil},
				visit:    reads.record,
			}
			datalayer.RegisterScopeSpecs([]fwkplugin.Plugin{plugin})
			director := &Director{requestControlPlugins: *tt.configure(NewConfig(), plugin)}

			request := &fwksched.InferenceRequest{RequestID: "scope-request"}
			request.PutAttribute(scopeDeclaredKey, "declared")
			request.PutAttribute(scopeUndeclaredKey, "secret")
			endpoints := []fwksched.Endpoint{scopeTestEndpoint("a"), scopeTestEndpoint("b")}

			tt.run(ctx, director, request, endpoints)

			reads.mu.Lock()
			defer reads.mu.Unlock()
			require.Equal(t, tt.wantCalls, reads.calls)
			for call := range tt.wantCalls {
				assert.True(t, reads.requestDeclared[call], "call %d: a consumed request attribute must resolve", call)
				assert.False(t, reads.requestUndeclared[call], "call %d: an undeclared request attribute must read as absent", call)
			}
			if !tt.withEndpoints {
				return
			}
			require.Len(t, reads.endpointDeclared, len(endpoints))
			for i := range endpoints {
				assert.True(t, reads.endpointDeclared[i], "endpoint %d: a consumed attribute must resolve", i)
				assert.False(t, reads.endpointUndeclared[i], "endpoint %d: an undeclared attribute must read as absent", i)
			}
		})
	}
}

// RequestHeader has an error return, so a write outside Produces() fails the
// request, as it does at PreRequest, and a declared write reaches the store
// the director reads.
func TestRunRequestHeaderProcessors_EnforcesProducesDeclaration(t *testing.T) {
	newWriter := func(name string, writes fwkplugin.DataKey) *declaringPlugin {
		return &declaringPlugin{
			name:     name,
			produces: map[fwkplugin.DataKey]any{scopeDeclaredKey: ""},
			visit: func(request *fwksched.InferenceRequest, _ []fwksched.Endpoint) {
				request.PutAttribute(writes, "value")
			},
		}
	}

	t.Run("declared write reaches the request", func(t *testing.T) {
		plugin := newWriter("declared-writer", scopeDeclaredKey)
		datalayer.RegisterScopeSpecs([]fwkplugin.Plugin{plugin})
		director := &Director{requestControlPlugins: *NewConfig().WithRequestHeaderPlugins(plugin)}
		request := &fwksched.InferenceRequest{}

		_, err := director.runRequestHeaderProcessors(context.Background(), request)
		require.NoError(t, err)

		value, ok := request.GetAttribute(scopeDeclaredKey)
		assert.True(t, ok)
		assert.Equal(t, "value", value)
	})

	t.Run("undeclared write fails the request and is dropped", func(t *testing.T) {
		plugin := newWriter("undeclared-writer", scopeUndeclaredKey)
		datalayer.RegisterScopeSpecs([]fwkplugin.Plugin{plugin})
		director := &Director{requestControlPlugins: *NewConfig().WithRequestHeaderPlugins(plugin)}
		request := &fwksched.InferenceRequest{}

		_, err := director.runRequestHeaderProcessors(context.Background(), request)

		require.Error(t, err)
		assert.Equal(t, errcommon.Internal, errcommon.CanonicalCode(err), "an untyped error would reach Envoy as a stream error")
		assert.Contains(t, err.Error(), "add it to Produces()")
		_, ok := request.GetAttribute(scopeUndeclaredKey)
		assert.False(t, ok)
	})
}

// A screener hands back the endpoints it was given. The director intersects
// screener results by endpoint identity, so the scope must be removed before
// the intersection or every candidate would be dropped.
func TestRunScreeners_ReturnsUnderlyingEndpoints(t *testing.T) {
	endpoints := []fwksched.Endpoint{scopeTestEndpoint("a"), scopeTestEndpoint("b")}
	plugin := &declaringPlugin{name: "pass-through", visit: func(*fwksched.InferenceRequest, []fwksched.Endpoint) {}}
	datalayer.RegisterScopeSpecs([]fwkplugin.Plugin{plugin})
	director := &Director{requestControlPlugins: *NewConfig().WithScreeners(plugin)}

	result, err := director.runScreeners(context.Background(), &fwksched.InferenceRequest{}, endpoints)
	require.NoError(t, err)

	require.Len(t, result, len(endpoints))
	for i := range endpoints {
		assert.Same(t, endpoints[i], result[i])
	}
}

type scopeRig struct {
	*Director
	*RequestScope
	fwkfc.StageHoldTracker
	t         *testing.T
	h         fwkplugin.Handle
	ep        *fwkdl.ModelServer
	scheduled context.Context
}

func (r *scopeRig) plugin(factory fwkplugin.FactoryFunc, name, params string) fwkplugin.Plugin {
	p, err := factory(name, fwkplugin.StrictDecoder([]byte(params)), r.h)
	require.NoError(r.t, err)
	r.h.AddPlugin(name, p)
	return p
}
func newScopeRig(t *testing.T) *scopeRig {
	r := &scopeRig{t: t, ep: fwkdl.NewEndpoint(&fwkdl.EndpointMetadata{ID: fwkdl.ID{Name: "pod"}}, nil), h: fwkplugin.NewEppHandle(t.Context(), nil, fwkplugin.WithMetricsRecorder(prometheus.NewRegistry()))}
	ds := &mockDatastore{pods: []fwkdl.Endpoint{r.ep}}
	r.Director = &Director{datastore: ds, endpointCandidates: NewDatastoreEndpointCandidates(ds), scheduler: r, admissionController: &mockAdmissionController{}, defaultPriority: -1}
	r.StageHoldTracker = r.plugin(concurrency.ConcurrencyDetectorFactory, "tight", `{"maxConcurrency":1,"inFlightLoadProducerName":"authoritative"}`).(fwkfc.StageHoldTracker)
	r.RequestScope = NewRequestScope(t.Context(), r)
	t.Cleanup(func() { r.Close(); assert.Zero(t, r.sat()) })
	return r
}
func (r *scopeRig) ReleaseHold(id, stage string) bool {
	return assert.True(r.t, r.StageHoldTracker.ReleaseHold(id, stage))
}
func (r *scopeRig) Schedule(ctx context.Context, req *fwksched.InferenceRequest, eps []fwksched.Endpoint) (*fwksched.SchedulingResult, error) {
	r.scheduled = ctx
	profile := req.Headers[reqcommon.EPPProfileHeaderKey]
	return &fwksched.SchedulingResult{PrimaryProfileName: profile, PrefillProfileName: "prefill", ProfileResults: map[string]*fwksched.ProfileRunResult{profile: {TargetEndpoints: eps}}}, nil
}
func (r *scopeRig) call(ctx context.Context, id, profile, role string) (*RequestContext, error) {
	r.ep.UpdateMetadata(&fwkdl.EndpointMetadata{ID: r.ep.GetMetadata().ID, Address: "127.0.0.1", Port: "8080", Labels: map[string]string{bylabel.RoleLabel: role}})
	c := &RequestContext{Request: &Request{ID: id, Headers: map[string]string{reqcommon.EPPProfileHeaderKey: profile}}, Response: &Response{Headers: map[string]string{}}, TargetModelName: "m"}
	return r.HandleRequest(ctx, c, &fwkrequest.InferenceRequestBody{Model: "m", TokenizedRequest: fwkrequest.NewTokenizedRequest([][]uint32{{1, 2, 3, 4}})})
}
func (r *scopeRig) start(id, profile, role string) *RequestContext {
	c, err := r.call(WithRequestScope(r.t.Context(), r.RequestScope), id, profile, role)
	require.NoError(r.t, err)
	return c
}
func (r *scopeRig) sat() float64 {
	return r.StageHoldTracker.(fwkfc.SaturationDetector).Saturation(fwkfc.WithSaturationStage(r.t.Context(), "decode"), []fwkdl.Endpoint{r.ep})
}
func (r *scopeRig) producer(name, params string) *inflightload.InFlightLoadProducer {
	p := r.plugin(inflightload.InFlightLoadProducerFactory, name, params).(*inflightload.InFlightLoadProducer)
	r.requestControlPlugins.AddPlugins(p)
	r.SetLocalLoadReader(p)
	id := r.ep.GetMetadata().ID.String()
	load := func() fwkdl.Cloneable { return &attr.InFlightLoad{Requests: p.GetRequests(id)} }
	r.ep.GetAttributes().Put(attr.InFlightLoadDataKey.WithNonEmptyProducerName(p.TypedName().Name), &fwkdl.DynamicAttribute{Get: load})
	return p
}
func TestRequestScope_StateMachine(t *testing.T) {
	require.Nil(t, NewRequestScope(t.Context(), nil))
	t.Run("prefill_then_decode_and_observer", func(t *testing.T) {
		for range 15 {
			r := newScopeRig(t)
			r.ReserveDispatch("p")
			ctx, stop := context.WithCancel(t.Context())
			done := make(chan struct{})
			t.Cleanup(func() { stop(); <-done })
			go func() {
				defer close(done)
				for ctx.Err() == nil {
					assert.Equal(t, 1.0, r.sat())
				}
			}()
			late := r.start("p", "prefill", "prefill")
			r.producer("authoritative", "")
			probe := r.start("probe", "decode", "decode")
			probe.SchedulingRequest.Headers[routing.PreferHeader] = routing.PreferIfAvailable
			r.HandleResponseBody(ctx, probe, true)
			r.BeginDecodeFallback()
			d := r.start("d", "decode", "decode")
			r.HandleResponseBody(context.WithoutCancel(ctx), late, true)
			require.Equal(t, scopeDecoding, r.state)
			r.HandleResponseBody(ctx, d, true)
			stop()
			<-done
			require.Equal(t, 1.0, r.sat())
			r.EndDecodeFallback(false)
			require.Equal(t, scopeDone, r.state)
			require.Zero(t, r.sat())
			c, err := r.call(WithRequestScope(t.Context(), r.RequestScope), "rejected", "decode", "decode")
			require.Error(t, err)
			require.Nil(t, requestScopeOf(c.SchedulingRequest))
		}
	})
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		name, status, grpc string
		cause              fwkrh.TerminationCause
		probe, retry       bool
		pipeline           context.Context
	}{
		{"hit", "200", "", "", true, false, nil}, {"forward_204", "204", "", "", true, true, nil}, {"forward_412", "412", "", "", true, true, nil}, {"forward_grpc", "", "9", "", true, true, nil},
		{"regular_412", "412", "", "", false, false, nil}, {"regular_400", "400", "", "", false, false, nil}, {"regular_grpc", "", "9", "", false, false, nil},
		{"bad_gateway", "502", "", "", false, true, nil}, {"unavailable", "503", "", "", false, true, nil}, {"timeout", "504", "", "", false, true, nil}, {"grpc", "", "14", "", false, true, nil},
		{"error", "", "", fwkrh.TerminationCauseError, false, true, nil}, {"peer_cancel", "", "", fwkrh.TerminationCauseClientDisconnect, false, true, t.Context()},
		{"evicted", "503", "", fwkrh.TerminationCauseEvicted, false, false, nil}, {"canceled", "", "", fwkrh.TerminationCauseClientDisconnect, false, false, canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newScopeRig(t)
			r.pipelineCtx = tc.pipeline
			c := r.start("d", "decode", "decode")
			require.False(t, fwkfc.IsAdmittedDecodeContinuation(r.scheduled))
			c.TerminationCause, c.ResponseGRPCStatus, c.Response.Headers[reqcommon.PseudoHeaderStatus] = tc.cause, tc.grpc, tc.status
			r.SetRerunsRemaining(1)
			if tc.probe {
				c.SchedulingRequest.Headers[routing.PreferHeader] = routing.PreferIfAvailable
				fwkrh.PutConditionalDecodeDecision(c.SchedulingRequest, fwkrh.ConditionalDecodeForward)
				r.SetRerunsRemaining(0)
			}
			r.HandleResponseBody(t.Context(), c, true)
			require.Equal(t, map[bool]scopeState{true: scopeAdmittedAhead, false: scopeDone}[tc.retry], r.state)
			require.Equal(t, tc.retry, r.holdHeld)
		})
	}
}
func TestRequestScope_MixedRoleRelease(t *testing.T) {
	for _, tc := range []struct {
		name, role, children string
		encode, secondary    bool
	}{
		{"first_chunk_zero_gap", bylabel.RolePrefillDecode, `"tight"`, false, false}, {"kv_event_before_first_chunk", bylabel.RolePrefillDecode, `"tight"`, true, false},
		{"secondary_kv_ignored", bylabel.RoleEncodePrefillDecode, `"tight"`, false, true}, {"named_producer", bylabel.RoleEncodePrefillDecode, `"tight"`, true, true},
		{"shared_composite_wide_first", bylabel.RoleDecode, `"wide","tight"`, false, true}, {"shared_composite_tight_first", bylabel.RoleDecode, `"tight","wide"`, true, true},
		{"concurrent_other_request_on_same_pod", bylabel.RolePrefillDecode, `"tight","wide"`, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newScopeRig(t)
			r.plugin(srckvevents.Factory, "events", `{"podDiscoveryConfig":{"podLabelSelector":""}}`)
			secondary := r.producer("secondary", `{"kvEventsSourceRef":"events"}`)
			p := r.producer("authoritative", `{"kvEventsSourceRef":"events"}`)
			r.plugin(concurrency.ConcurrencyDetectorFactory, "wide", `{"maxConcurrency":2,"inFlightLoadProducerName":"authoritative"}`)
			r.StageHoldTracker = r.plugin(composite.MaxSaturationDetectorFactory, "max", `{"detectors":[`+tc.children+`]}`).(fwkfc.StageHoldTracker)
			if tc.encode {
				r.HandleResponseBody(t.Context(), r.start("e", "encode", "encode"), true)
			}
			signal := newBlockingResponseStreamingPlugin()
			signal.release()
			r.requestControlPlugins.AddPlugins(signal)
			c := r.start("stream", "prefill", tc.role)
			require.False(t, r.holdHeld)
			require.Equal(t, 1.0, r.sat())
			if tc.secondary || tc.encode {
				events := map[bool]*inflightload.InFlightLoadProducer{true: secondary, false: p}[tc.secondary]
				store := &kvevents.BlockStoredEvent{SessionID: &c.Request.ID, BlockSize: 4, Tokens: []uint32{1, 2, 3, 4}, BlockHashes: []uint64{1}}
				require.NoError(t, events.ProcessEvents(t.Context(), kvevents.EventSource{Endpoint: c.TargetEndpoint}, kvevents.EventBatch{Events: []kvevents.GenericEvent{store}}))
				require.Equal(t, []bool{false, tc.secondary}, []bool{events.HasInFlightRequest("stream"), p.HasInFlightRequest("stream")})
				require.Equal(t, 1.0, r.sat())
			}
			other, err := r.call(t.Context(), "other", "decode", "decode")
			require.NoError(t, err)
			r.HandleResponseBody(t.Context(), c, false)
			<-signal.startedCh
			assert.True(t, r.holdHeld && p.HasInFlightRequest("other") && !p.HasInFlightRequest("stream"))
			r.HandleResponseBody(t.Context(), other, true)
			r.HandleResponseBody(t.Context(), c, true)
			require.Equal(t, 1.0, r.sat())
		})
	}
}

func TestRequestScope_LeaderLifecycle(t *testing.T) {
	startLeader := func(t *testing.T, withReader bool, want error) (*scopeRig, <-chan error, error) {
		t.Helper()
		r := newScopeRig(t)
		results := make(chan error, 8)
		for range 8 {
			go func() { _, _, err := r.enterLeg(t.Context(), false); results <- err }()
		}
		synctest.Wait()
		require.Len(t, results, 1)
		require.NoError(t, <-results)
		if withReader {
			r.producer("authoritative", "")
		}
		r.requestControlPlugins.AddPlugins(&mockPreRequestPlugin{name: "check", err: want})
		c := &RequestContext{TargetPod: &fwkdl.EndpointMetadata{Labels: map[string]string{bylabel.RoleLabel: "encode"}}, SchedulingRequest: &fwksched.InferenceRequest{RequestID: "e"}}
		c.SchedulingRequest.PutAttribute(requestScopeAttrKey, r.RequestScope)
		err := r.runPreRequestPlugins(t.Context(), c, &fwksched.SchedulingResult{})
		require.ErrorIs(t, err, want)
		return r, results, err
	}
	checkWaiters := func(r *scopeRig, results <-chan error, want error, saturation float64) {
		r.t.Helper()
		require.Equal(r.t, saturation, r.sat())
		for range 7 {
			require.ErrorIs(r.t, <-results, want)
		}
	}

	t.Run("parallel_encode_single_flight", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, results, _ := startLeader(t, false, nil)
			checkWaiters(r, results, nil, 1.0)
		})
	})
	for name, withReader := range map[string]bool{"with_reader": true, "without_reader": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r, results, err := startLeader(t, withReader, context.DeadlineExceeded)
				synctest.Wait()
				require.Empty(t, results)
				r.onLegAdmissionFailed(true, false, err)
				require.Zero(t, r.sat())
				r.SetRerunsRemaining(0)
				r.requestControlPlugins.WithPreRequestPlugins()
				r.start("p", "prefill", "prefill")
				checkWaiters(r, results, context.DeadlineExceeded, 1.0)
			})
		})
	}
	t.Run("close", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, results, _ := startLeader(t, false, context.Canceled)
			r.Close()
			checkWaiters(r, results, context.Canceled, 0.0)
		})
	})
}

func TestRequestScope_ProbeWaiters(t *testing.T) {
	type loadPlugin struct {
		*mockPreRequestPlugin
		fwkdl.LocalInFlightLoadReader
	}
	miss := errcommon.Error{Code: errcommon.PreconditionFailed}
	plugin := &mockPreRequestPlugin{name: "probe", err: miss}
	for _, tc := range []struct {
		name, prefer string
		plugin       fwkplugin.Plugin
		cached       error
	}{
		{"probe", routing.PreferIfAvailable, plugin, nil},
		{"missing_gate", routing.PreferIfAvailable, &mockPreRequestPlugin{name: "absent"}, nil},
		{"load_plugin", routing.PreferIfAvailable, &loadPlugin{mockPreRequestPlugin: plugin}, nil},
		{"ordinary", "", plugin, miss},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newScopeRig(t)
				if tc.name == "missing_gate" {
					r.producer("authoritative", "")
				}
				results := make(chan error, 7)
				waiters := &mockPreRequestPlugin{
					name: "waiters",
					modifyFn: func(req *fwksched.InferenceRequest) {
						req.Headers[routing.PreferHeader] = tc.prefer
						for range 7 {
							go func() { _, _, err := r.enterLeg(t.Context(), false); results <- err }()
						}
						synctest.Wait()
					},
				}
				r.requestControlPlugins.AddPlugins(waiters, tc.plugin)
				c, err := r.call(WithRequestScope(t.Context(), r.RequestScope), "probe", "decode", "decode")
				require.Equal(t, errcommon.PreconditionFailed, errcommon.CanonicalCode(err))
				synctest.Wait()
				if tc.name == "load_plugin" {
					assert.True(t, r.holdHeld)
					assert.Equal(t, 1.0, r.sat())
				}
				for range 7 {
					waitErr := <-results
					assert.Equal(t, errcommon.PreconditionFailed, errcommon.CanonicalCode(waitErr), "waiter got %v", waitErr)
				}
				r.HandleResponseBody(t.Context(), c, true)
				require.Equal(t, tc.cached == nil, r.holdHeld)
				leader, _, err := r.enterLeg(t.Context(), false)
				require.False(t, leader)
				require.Equal(t, tc.cached, err)
			})
		})
	}
}

func TestRequestScope_AdmissionEligibility(t *testing.T) {
	for _, tc := range []struct {
		name, profile    string
		scoped, eligible bool
	}{
		{"prefill", "prefill", true, true}, {"encode", "encode", true, true},
		{"decode_first", "decode", true, false}, {"unscoped", "prefill", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newScopeRig(t)
			r.producer("authoritative", "")
			ctx := map[bool]context.Context{false: t.Context(), true: WithRequestScope(t.Context(), r.RequestScope)}[tc.scoped]
			c, err := r.call(ctx, "first", tc.profile, tc.profile)
			require.NoError(t, err)
			require.Equal(t, tc.eligible, CanRunAhead(c.SchedulingRequest))
			require.Equal(t, !tc.eligible, fwkfc.RunAheadExcluded(r.scheduled))
			r.HandleResponseBody(t.Context(), c, true)
		})
	}
}

func TestRequestScope_FollowUpSkipsAdmitters(t *testing.T) {
	for _, profile := range []string{"decode", "prefill"} {
		t.Run(profile, func(t *testing.T) {
			r := newScopeRig(t)
			r.state, r.holdID, r.holdHeld = scopeAdmittedAhead, "p", r.AcquireHold("p", "decode")
			r.requestControlPlugins.AddPlugins(newMockAdmissionPlugin("cold", errcommon.Error{Code: errcommon.ResourceExhausted}))
			_, err := r.call(t.Context(), "cold", profile, profile)
			require.Equal(t, errcommon.ResourceExhausted, errcommon.CanonicalCode(err))
			r.start("follow", profile, profile)
			require.Len(t, r.admissionController.(*mockAdmissionController).admitPriorities, 1)
			require.Equal(t, profile == "decode", fwkfc.IsAdmittedDecodeContinuation(r.scheduled))
			require.False(t, fwkfc.StageHoldsExcluded(r.scheduled))
			require.Equal(t, profile == "prefill", r.holdHeld)
		})
	}
}
func TestRequestScope_RecoveredPanics(t *testing.T) {
	newRig := func(t *testing.T, point, profile string) (*scopeRig, *panicPlugin) {
		r := newScopeRig(t)
		if profile == "decode" {
			r.start("p", "prefill", "prefill")
		}
		load := r.producer("authoritative", "")
		boom := newPanicPlugin("boom", point)
		r.requestControlPlugins.AddPlugins(boom)
		if point == "load" {
			r.requestControlPlugins.WithPreRequestPlugins(struct {
				*panicPlugin
				fwkdl.LocalInFlightLoadReader
			}{newPanicPlugin("load", fwkrh.PreRequestExtensionPoint), load})
		}
		return r, boom
	}

	requestPlugins := []struct{ name, point, profile string }{
		{"screener_leader", fwkrh.ScreenerExtensionPoint, "prefill"}, {"screener_decode_continuation", fwkrh.ScreenerExtensionPoint, "decode"},
		{"admitter_leader", fwkrh.AdmissionExtensionPoint, "prefill"}, {"prerequest_load_plugin_leader", "load", "prefill"},
		{"prerequest_sibling_panic_leader", fwkrh.PreRequestExtensionPoint, "prefill"}, {"prerequest_sibling_panic_decode_continuation", fwkrh.PreRequestExtensionPoint, "decode"},
	}
	for _, tc := range requestPlugins {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := newRig(t, tc.point, tc.profile)
			c, err := r.call(WithRequestScope(t.Context(), r.RequestScope), "bad", tc.profile, bylabel.RolePrefillDecode)
			require.Equal(t, errcommon.Internal, errcommon.CanonicalCode(err))
			require.Equal(t, tc.profile == "decode" && tc.point == fwkrh.ScreenerExtensionPoint, r.state == scopeAdmittedAhead)
			r.HandleResponseBody(t.Context(), c, true)
			r.Close()
			require.Equal(t, scopeReleased, r.state)
		})
	}
	responseStreaming := map[string]string{"mixed_prefill_chunks_and_eos": "prefill", "decode_chunks_and_eos": "decode"}
	for name, profile := range responseStreaming {
		t.Run(name, func(t *testing.T) {
			r, boom := newRig(t, fwkrh.ResponseStreamingExtensionPoint, profile)
			c, err := r.call(WithRequestScope(t.Context(), r.RequestScope), "bad", profile, bylabel.RolePrefillDecode)
			require.NoError(t, err)
			require.Equal(t, 1.0, r.sat())
			r.HandleResponseBody(t.Context(), c, false)
			r.HandleResponseBody(t.Context(), c, false)
			r.HandleResponseBody(t.Context(), c, true)
			require.Equal(t, 3, boom.calls[fwkrh.ResponseStreamingExtensionPoint])
			require.Equal(t, profile == "prefill", r.holdHeld)
			r.Close()
			require.Equal(t, scopeReleased, r.state)
		})
	}
}
