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

package runahead

import (
	"container/heap"
	"context"
	"encoding/json"
	"errors"
	"math"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/log"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/yaml"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkfc "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	attrmetrics "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/metrics"
	extractormetrics "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/extractor/metrics"
	sourcemetrics "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/metrics"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/filter/bylabel"
	eppmetrics "github.com/llm-d/llm-d-router/pkg/epp/metrics"
)

func TestConfigDefaults(t *testing.T) {
	t.Parallel()
	wantDefault := Config{
		ControlInterval: time.Second, MaxLimit: ptr.To(int64(16)), PrefillMargin: 1.5, KVLeaseTTL: 30 * time.Second,
		SafetyFactor: 0.25, WarmupWindow: 10 * time.Second, MinSamples: 5, RateWindow: 30 * time.Second,
		PrefillEWMAAlpha: 0.10, StallGrace: 5 * time.Second, MaxTelemetryAge: 2 * time.Second,
		MaxStepUp: ptr.To(int64(2)), TargetHysteresis: ptr.To(0.15),
	}
	defaults, other := DefaultConfig(), DefaultConfig()
	assert.Equal(t, wantDefault, defaults)
	assert.NotSame(t, defaults.MaxStepUp, other.MaxStepUp)
	assert.NotSame(t, defaults.TargetHysteresis, other.TargetHysteresis)
	require.NoError(t, DefaultConfig().Validate())

	var nilCfg *Config
	nilCfg.ApplyDefaults()
	var empty Config
	empty.ApplyDefaults()
	assert.Equal(t, wantDefault, empty)

	wantCustom := Config{
		ControlInterval: 500 * time.Millisecond, MinLimit: 2, MaxLimit: ptr.To(int64(8)), StaticFallback: 4,
		PrefillMargin: 2.0, KVLeaseTTL: 45 * time.Second, SafetyFactor: 0.8, WarmupWindow: 15 * time.Second,
		MinSamples: 10, RateWindow: 45 * time.Second, PrefillEWMAAlpha: 0.25, StallGrace: 6 * time.Second, MaxTelemetryAge: 3 * time.Second,
		MaxStepUp: ptr.To(int64(3)), TargetHysteresis: ptr.To(0.25),
	}
	custom := wantCustom
	custom.MaxLimit = ptr.To(*wantCustom.MaxLimit)
	custom.ApplyDefaults()
	require.NotNil(t, custom.MaxLimit)
	assert.Equal(t, int64(8), *custom.MaxLimit)
	assert.Equal(t, wantCustom, custom)
}

func TestConfigApplyDefaultsPreservesInvalid(t *testing.T) {
	t.Parallel()
	invalid := Config{PrefillMargin: math.NaN(), SafetyFactor: -1, ControlInterval: -time.Second}
	invalid.MaxStepUp, invalid.TargetHysteresis = ptr.To(int64(-1)), ptr.To(math.NaN())
	invalid.ApplyDefaults()
	assert.Equal(t, int64(-1), *invalid.MaxStepUp)
	assert.True(t, math.IsNaN(*invalid.TargetHysteresis))
	assert.True(t, math.IsNaN(invalid.PrefillMargin) && invalid.SafetyFactor == -1 && invalid.ControlInterval == -time.Second)
	require.Error(t, invalid.Validate())
}

func TestConfigZeroMaxLimitRoundTrip(t *testing.T) {
	t.Parallel()
	zeroMax := DefaultConfig()
	zeroMax.MaxLimit, zeroMax.RateWindow = ptr.To(int64(0)), 45*time.Second
	zeroMax.MaxStepUp, zeroMax.TargetHysteresis = ptr.To(int64(0)), ptr.To(0.0)
	zeroMax.ApplyDefaults()
	require.True(t, zeroMax.MaxLimit != nil && *zeroMax.MaxLimit == 0)
	require.NoError(t, zeroMax.Validate())
	for _, c := range []struct {
		m func(any) ([]byte, error)
		u func([]byte, any) error
	}{{json.Marshal, json.Unmarshal}, {yaml.Marshal, func(b []byte, v any) error { return yaml.Unmarshal(b, v) }}} {
		raw, err := c.m(zeroMax)
		require.NoError(t, err)
		var decoded Config
		require.NoError(t, c.u(raw, &decoded))
		decoded.ApplyDefaults()
		require.Equal(t, ptr.To(int64(0)), decoded.MaxStepUp)
		require.Equal(t, ptr.To(0.0), decoded.TargetHysteresis)
		require.True(t, decoded.MaxLimit != nil && *decoded.MaxLimit == 0 && decoded.RateWindow == 45*time.Second && decoded.Validate() == nil)
	}
}

func TestConfigValidateBoundaryValid(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		mutate func(*Config)
	}{
		{"min_control_interval", func(c *Config) {
			c.ControlInterval, c.WarmupWindow, c.StallGrace = MinControlInterval, MinControlInterval, MinControlInterval
		}},
		{"equal_limits_at_max_int32", func(c *Config) {
			c.MinLimit, c.StaticFallback, c.MaxLimit = math.MaxInt32, math.MaxInt32, ptr.To(int64(math.MaxInt32))
		}},
		{"zero_limits", func(c *Config) { c.MinLimit, c.StaticFallback, c.MaxLimit = 0, 0, ptr.To(int64(0)) }},
		{"margin_and_factors_at_bounds", func(c *Config) {
			c.PrefillMargin, c.SafetyFactor, c.RateWindow, c.PrefillEWMAAlpha, c.MinSamples = 1, 1, c.ControlInterval, 1, 1
		}},
		{"damping_upper_bounds", func(c *Config) {
			c.MaxStepUp, c.TargetHysteresis = ptr.To(int64(math.MaxInt32)), ptr.To(0.499)
		}},
		{"rate_window_at_max", func(c *Config) { c.RateWindow = MaxRateWindow }},
		{"stall_grace_equals_lease_ttl", func(c *Config) { c.StallGrace = c.KVLeaseTTL }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := DefaultConfig()
			tt.mutate(&cfg)
			require.NoError(t, cfg.Validate())
		})
	}
}

func TestConfigValidateInvalid(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		mutate func(*Config)
	}{
		{"control_interval_negative", func(c *Config) { c.ControlInterval = -time.Second }},
		{"control_interval_too_short", func(c *Config) { c.ControlInterval = 249 * time.Millisecond }},
		{"min_limit_negative", func(c *Config) { c.MinLimit = -1 }},
		{"static_below_min", func(c *Config) { c.MinLimit, c.StaticFallback = 4, 3 }},
		{"max_limit_nil", func(c *Config) { c.MaxLimit = nil }},
		{"max_below_static", func(c *Config) { c.StaticFallback, c.MaxLimit = 5, ptr.To(int64(4)) }},
		{"max_above_int32", func(c *Config) { c.MaxLimit = ptr.To(int64(math.MaxInt32) + 1) }},
		{"max_step_up_nil", func(c *Config) { c.MaxStepUp = nil }},
		{"hysteresis_nil", func(c *Config) { c.TargetHysteresis = nil }},
		{"max_step_up_negative", func(c *Config) { c.MaxStepUp = ptr.To(int64(-1)) }},
		{"max_step_up_above_int32", func(c *Config) { c.MaxStepUp = ptr.To(int64(math.MaxInt32) + 1) }},
		{"hysteresis_negative", func(c *Config) { c.TargetHysteresis = ptr.To(-0.01) }},
		{"hysteresis_half", func(c *Config) { c.TargetHysteresis = ptr.To(0.5) }},
		{"hysteresis_above_half", func(c *Config) { c.TargetHysteresis = ptr.To(0.51) }},
		{"hysteresis_neg_inf", func(c *Config) { c.TargetHysteresis = ptr.To(math.Inf(-1)) }},
		{"hysteresis_nan", func(c *Config) { c.TargetHysteresis = ptr.To(math.NaN()) }},
		{"hysteresis_inf", func(c *Config) { c.TargetHysteresis = ptr.To(math.Inf(1)) }},
		{"prefill_margin_below_one", func(c *Config) { c.PrefillMargin = 0.99 }},
		{"prefill_margin_nan", func(c *Config) { c.PrefillMargin = math.NaN() }},
		{"prefill_margin_inf", func(c *Config) { c.PrefillMargin = math.Inf(1) }},
		{"prefill_margin_neg_inf", func(c *Config) { c.PrefillMargin = math.Inf(-1) }},
		{"kv_lease_ttl_zero", func(c *Config) { c.KVLeaseTTL = 0 }},
		{"kv_lease_ttl_negative", func(c *Config) { c.KVLeaseTTL = -time.Second }},
		{"safety_factor_zero", func(c *Config) { c.SafetyFactor = 0 }},
		{"safety_factor_above_one", func(c *Config) { c.SafetyFactor = 1.01 }},
		{"safety_factor_nan", func(c *Config) { c.SafetyFactor = math.NaN() }},
		{"safety_factor_inf", func(c *Config) { c.SafetyFactor = math.Inf(1) }},
		{"warmup_negative", func(c *Config) { c.WarmupWindow = -time.Second }},
		{"warmup_below_interval", func(c *Config) { c.WarmupWindow = 500 * time.Millisecond }},
		{"min_samples_zero", func(c *Config) { c.MinSamples = 0 }},
		{"rate_window_negative", func(c *Config) { c.RateWindow = -time.Second }},
		{"rate_window_zero", func(c *Config) { c.RateWindow = 0 }},
		{"rate_window_below_interval", func(c *Config) { c.RateWindow = 500 * time.Millisecond }},
		{"rate_window_above_max", func(c *Config) { c.RateWindow = MaxRateWindow + time.Second }},
		{"prefill_alpha_zero", func(c *Config) { c.PrefillEWMAAlpha = 0 }},
		{"prefill_alpha_above_one", func(c *Config) { c.PrefillEWMAAlpha = 1.1 }},
		{"prefill_alpha_nan", func(c *Config) { c.PrefillEWMAAlpha = math.NaN() }},
		{"prefill_alpha_inf", func(c *Config) { c.PrefillEWMAAlpha = math.Inf(1) }},
		{"stall_grace_negative", func(c *Config) { c.StallGrace = -time.Second }},
		{"stall_grace_below_interval", func(c *Config) { c.StallGrace = 500 * time.Millisecond }},
		{"stall_grace_above_lease_ttl", func(c *Config) { c.StallGrace = 31 * time.Second }},
		{"max_telemetry_age_zero", func(c *Config) { c.MaxTelemetryAge = 0 }},
		{"max_telemetry_age_negative", func(c *Config) { c.MaxTelemetryAge = -time.Second }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := DefaultConfig()
			tt.mutate(&cfg)
			require.Error(t, cfg.Validate())
		})
	}
}

type fakeClock time.Time

func newFakeClock() *fakeClock {
	c := fakeClock(time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC))
	return &c
}
func (f *fakeClock) Now() time.Time          { return time.Time(*f) }
func (f *fakeClock) Advance(d time.Duration) { *f = fakeClock(time.Time(*f).Add(d)) }

type sampleFunc func(context.Context, time.Time) (Observation, error)

func (f sampleFunc) Sample(ctx context.Context, now time.Time) (Observation, error) {
	return f(ctx, now)
}

type actuatorCall struct {
	stage string
	limit int64
}

type actuatorFunc func(string, int64)

func (f actuatorFunc) SetRunAheadLimit(stage string, limit int64) { f(stage, limit) }

var (
	healthySrc = sampleFunc(func(context.Context, time.Time) (Observation, error) {
		return Observation{DecodeEndpointCount: 2, ActiveDecode: 8, TelemetryFresh: true}, nil
	})
	noopAct = actuatorFunc(func(string, int64) {})
)

type testHarness struct {
	ctx       context.Context
	clock     *fakeClock
	obs       Observation
	err       error
	calls     []actuatorCall
	decisions []Decision
	ctrl      *Controller
}

func (h *testHarness) Sample(context.Context, time.Time) (Observation, error) { return h.obs, h.err }
func (h *testHarness) SetRunAheadLimit(s string, l int64) {
	h.calls = append(h.calls, actuatorCall{s, l})
}
func (h *testHarness) Observe(d Decision) { h.decisions = append(h.decisions, d) }

func newTestHarness(t *testing.T, mutate func(*Config)) *testHarness {
	t.Helper()
	cfg := DefaultConfig()
	cfg.StaticFallback = 4
	if mutate != nil {
		mutate(&cfg)
	}
	h := &testHarness{ctx: log.IntoContext(t.Context(), logr.Discard()), clock: newFakeClock(), obs: Observation{DecodeEndpointCount: 2, ActiveDecode: 8, TelemetryFresh: true}}
	ctrl, err := NewController(cfg, h, h, WithClock(h.clock.Now), WithObserver(h))
	require.NoError(t, err)
	h.ctrl = ctrl
	return h
}

func (h *testHarness) record(completions int, prefill time.Duration) {
	for range completions {
		h.ctrl.RecordDecodeCompletion()
	}
	if prefill > 0 {
		h.ctrl.RecordPrefillDuration(prefill)
	}
}
func (h *testHarness) tick(d time.Duration) Decision { h.clock.Advance(d); return h.ctrl.Step(h.ctx) }
func (h *testHarness) ticks(n int) {
	for range n {
		h.tick(time.Second)
	}
}
func (h *testHarness) warmUp(comps int, prefill time.Duration) Decision {
	var dec Decision
	for range 10 {
		h.record(comps, prefill)
		dec = h.tick(time.Second)
	}
	return dec
}

func TestNewControllerValidation(t *testing.T) {
	t.Parallel()
	badCfg := DefaultConfig()
	badCfg.MinSamples = 0
	badSafety := DefaultConfig()
	badSafety.SafetyFactor = 2.0
	for _, tc := range []struct {
		name string
		cfg  Config
		src  TelemetrySource
		act  Actuator
		opts []Option
	}{
		{"invalid_config", badCfg, healthySrc, noopAct, nil},
		{"invalid_safety_factor", badSafety, healthySrc, noopAct, nil},
		{"nil_source", DefaultConfig(), nil, noopAct, nil},
		{"nil_actuator", DefaultConfig(), healthySrc, nil, nil},
		{"empty_stage", DefaultConfig(), healthySrc, noopAct, []Option{WithStage("")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := NewController(tc.cfg, tc.src, tc.act, tc.opts...)
			require.Error(t, err)
		})
	}
}

func TestNewControllerCustomStageAndNilOptions(t *testing.T) {
	t.Parallel()
	var gotStage string
	cfg, clock := DefaultConfig(), newFakeClock()
	cfg.WarmupWindow, cfg.MinSamples = time.Second, 1
	ctrl, err := NewController(cfg, healthySrc, actuatorFunc(func(s string, _ int64) { gotStage = s }),
		nil, WithClock(nil), WithObserver(nil), WithClock(clock.Now), WithStage("custom"))
	require.NoError(t, err)
	ctrl.RecordDecodeCompletion()
	ctrl.RecordPrefillDuration(2 * time.Second)
	clock.Advance(time.Second)
	ctrl.Step(log.IntoContext(t.Context(), logr.Discard()))
	assert.Equal(t, "custom", gotStage)
}

func TestNewControllerInitialSeedAndColdHold(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, nil)
	assert.True(t, len(h.calls) == 0 && h.ctrl.State() == State{Limit: 4, LittlesLawCap: 16, LastReason: ReasonColdStart})
	d := h.tick(time.Second)
	assert.True(t, d == Decision{Limit: 4, PrevLimit: 4, LittlesLawCap: 16, Reason: ReasonHold} && len(h.calls) == 0 && len(h.decisions) == 1 && h.decisions[0] == d)
}

func TestColdStartGuards(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                      string
		ticks, comps, finalComps  int
		step, prefill, finPrefill time.Duration
		wantLimit                 int64
	}{
		{"holds_until_warmup_window", 9, 2, 2, time.Second, 2 * time.Second, 2 * time.Second, 6},
		{"holds_until_min_samples", 1, 4, 1, 10 * time.Second, 2 * time.Second, 0, 2},
		{"holds_until_prefill_observed", 10, 2, 2, time.Second, 0, 2 * time.Second, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newTestHarness(t, nil)
			for range tc.ticks {
				h.record(tc.comps, tc.prefill)
				d := h.tick(tc.step)
				assert.True(t, d.Limit == 4 && !d.Changed && d.Reason == ReasonHold)
			}
			assert.Empty(t, h.calls)
			h.record(tc.finalComps, tc.finPrefill)
			d := h.tick(time.Second)
			assert.True(t, d.Changed && d.Limit == tc.wantLimit && d.Reason == ReasonRateTarget)
			assert.Equal(t, []actuatorCall{{fwkfc.SaturationStageDecode, tc.wantLimit}}, h.calls)
		})
	}
}

func TestRateTargetLeaseCapAndBounds(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                               string
		mutate                             func(*Config)
		warmComps, postComps               int
		warmPrefill, postPrefill, postStep time.Duration
		wantLimit, wantCap                 int64
		wantReason                         Reason
		wantChanged                        bool
	}{
		{"rate_target_then_steady_hold", nil, 2, 2, 2 * time.Second, 2 * time.Second, time.Second, 6, 16, ReasonHold, false},
		{"kv_lease_cap_long_prefill", func(c *Config) { c.MaxLimit, c.MaxStepUp = ptr.To(int64(64)), ptr.To(int64(0)) }, 2, 0, 18 * time.Second, 0, 0, 51, 51, ReasonLittlesLawCap, true},
		{"max_limit_clamps_both", func(c *Config) { c.MaxLimit = ptr.To(int64(5)) }, 2, 0, 2 * time.Second, 0, 0, 5, 5, ReasonRateTarget, true},
		{"min_limit_clamps_low_rate", func(c *Config) { c.MinLimit, c.StaticFallback, c.RateWindow, c.PrefillEWMAAlpha = 2, 2, time.Second, 1 }, 2, 1, 2 * time.Second, 0, 20 * time.Second, 2, 2, ReasonRateTarget, true},
		{"explicit_zero_max_limit", func(c *Config) { c.MinLimit, c.StaticFallback, c.MaxLimit = 0, 0, ptr.To(int64(0)) }, 4, 0, 2 * time.Second, 0, 0, 0, 0, ReasonHold, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newTestHarness(t, tc.mutate)
			d := h.warmUp(tc.warmComps, tc.warmPrefill)
			if tc.postStep > 0 {
				h.calls = nil
				h.record(tc.postComps, tc.postPrefill)
				d = h.tick(tc.postStep)
			}
			assert.True(t, d.Limit == tc.wantLimit && d.LittlesLawCap == tc.wantCap && d.Reason == tc.wantReason && d.Changed == tc.wantChanged && (tc.wantChanged || len(h.calls) == 0))
		})
	}
}

func undamped(c *Config) {
	c.MaxStepUp, c.TargetHysteresis = ptr.To(int64(0)), ptr.To(0.0)
}

func TestFractionalRateBoundaries(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		completions int
		elapsed     time.Duration
		prefill     time.Duration
		limit, cap  int64
	}{
		{"target_below", 8, 10 * time.Second, 2500*time.Millisecond - 1, 3, 7},
		{"target_exact", 8, 10 * time.Second, 2500 * time.Millisecond, 3, 8},
		{"target_above", 8, 10 * time.Second, 2500*time.Millisecond + 1, 4, 8},
		{"fractional_weight", 8, 10*time.Second + 4, 2500*time.Millisecond + 1, 3, 7},
		{"full_window", 24, 30 * time.Second, 2500 * time.Millisecond, 3, 8},
		{"clamped_cap", 32, 10 * time.Second, 625 * time.Millisecond, 3, 16},
		{"cap_below", 6, 11 * time.Second, 20*time.Second - 1, 14, 14},
		{"cap_exact", 6, 11 * time.Second, 20 * time.Second, 15, 15},
		{"cap_above", 6, 11 * time.Second, 20*time.Second + 1, 15, 15},
		{"cap_below_inside_guard", 6, 40000*time.Second + 7500*time.Millisecond, 40000*time.Second - 1, 5, 5},
		{"first_permit", 5, 38 * time.Second, 100 * time.Millisecond, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHarness(t, func(c *Config) { undamped(c); c.StaticFallback = 0 })
			h.record(tc.completions, tc.prefill)
			d := h.tick(tc.elapsed)
			assert.Equal(t, tc.limit, d.Limit)
			assert.Equal(t, tc.cap, d.LittlesLawCap)
			assert.Equal(t, []actuatorCall{{fwkfc.SaturationStageDecode, tc.limit}}, h.calls)
		})
	}
	t.Run("fractional_nanosecond_cap", func(t *testing.T) {
		h := newTestHarness(t, func(c *Config) { undamped(c); c.StaticFallback = 0 })
		prefill := 40000 * time.Second
		h.record(12, prefill)
		h.ctrl.RecordPrefillDuration(prefill + 1)
		d := h.tick(2*prefill + 15*time.Second + 1)
		assert.Equal(t, int64(6), d.LittlesLawCap)
	})
	t.Run("smoothed_target", func(t *testing.T) {
		h := newTestHarness(t, undamped)
		h.warmUp(10, 100*time.Millisecond)
		h.record(10, 1100*time.Millisecond)
		assert.Equal(t, int64(3), h.tick(time.Second).Limit)
	})
	t.Run("smoothed_mixed_target", func(t *testing.T) {
		h := newTestHarness(t, undamped)
		h.record(20, 2500*time.Millisecond)
		h.tick(5 * time.Second)
		h.record(20, time.Second)
		h.ctrl.RecordPrefillDuration(time.Second)
		h.ctrl.RecordPrefillDuration(2 * time.Second)
		d := h.tick(6 * time.Second)
		assert.Equal(t, int64(13), d.Limit)
		assert.Equal(t, int64(16), d.LittlesLawCap)
		assert.Equal(t, []actuatorCall{{fwkfc.SaturationStageDecode, 13}}, h.calls)
	})
	t.Run("smoothed_mixed_cap", func(t *testing.T) {
		h := newTestHarness(t, undamped)
		h.record(7, 15*time.Second)
		h.tick(11 * time.Second)
		h.record(8, 24*time.Second)
		h.ctrl.RecordPrefillDuration(25 * time.Second)
		h.ctrl.RecordPrefillDuration(25 * time.Second)
		d := h.tick(11 * time.Second)
		assert.Equal(t, int64(16), d.Limit)
		assert.Equal(t, int64(16), d.LittlesLawCap)
		assert.Equal(t, []actuatorCall{{fwkfc.SaturationStageDecode, 14}, {fwkfc.SaturationStageDecode, 16}}, h.calls)
	})
	t.Run("sustained_full_windows", func(t *testing.T) {
		h := newTestHarness(t, func(c *Config) { undamped(c); c.StaticFallback = 0 })
		for tick := 1; tick <= 90; tick++ {
			if tick%5 != 1 {
				h.record(1, 2500*time.Millisecond)
			}
			d := h.tick(time.Second)
			if tick >= 30 {
				require.Equal(t, int64(3), d.Limit, "tick %d", tick)
				require.Equal(t, int64(8), d.LittlesLawCap, "tick %d", tick)
				require.NotEmpty(t, h.calls)
				require.Equal(t, int64(3), h.calls[len(h.calls)-1].limit, "tick %d", tick)
			}
		}
	})
}

func TestPrefillEWMASmoothing(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, nil)
	h.warmUp(2, 2*time.Second)
	h.record(2, 4*time.Second)
	assert.InDelta(t, 2.2, h.tick(time.Second).PrefillDurationSeconds, 1e-9)
}

func TestIdleBurstAndStallTransitions(t *testing.T) {
	t.Parallel()
	t.Run("idle_fallback_never_decays_and_retains_prefill", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t, nil)
		require.Equal(t, int64(6), h.warmUp(2, 2*time.Second).Limit)
		h.obs.ActiveDecode = 0
		first := h.tick(time.Second)
		assert.True(t, first.Changed && first.Limit == 4 && first.DecodeRate == 0 && first.Reason == ReasonIdleFallback)
		for range 34 {
			d := h.tick(time.Second)
			assert.True(t, !d.Changed && d.Limit == 4 && d.DecodeRate == 0 && d.Reason == ReasonHold)
			assert.InDelta(t, 2.0, d.PrefillDurationSeconds, 1e-9)
		}
	})
	t.Run("cold_idle_burst_holds_fallback", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t, nil)
		h.obs.ActiveDecode = 0
		h.record(5, 2*time.Second)
		h.ticks(9)
		h.obs.ActiveDecode = 2
		d := h.tick(time.Second)
		assert.True(t, d.Limit == 4 && d.DecodeRate == 0 && d.Reason == ReasonHold && len(h.calls) == 0)
	})
	t.Run("recovery_idle_burst_holds_fallback", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t, nil)
		h.warmUp(1, 2*time.Second)
		h.obs.ActiveDecode, h.obs.TelemetryFresh = 2, false
		h.ticks(7)
		h.obs.ActiveDecode, h.obs.TelemetryFresh = 0, true
		r1 := h.tick(time.Second)
		h.obs.ActiveDecode = 2
		r2 := h.tick(time.Second)
		assert.True(t, r1.Degraded && r1.DecodeRate == 0 && !r2.Degraded && r2.Limit == 4 && r2.Reason == ReasonHold)
	})
	t.Run("stall_grace_and_zero_rate_hold", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t, func(c *Config) { c.RateWindow, c.StaticFallback = time.Second, 16 })
		warm := h.warmUp(1, time.Second)
		require.True(t, warm.Limit == 2 && warm.LittlesLawCap == 8)
		for range 4 {
			gap := h.tick(time.Second)
			assert.True(t, gap.Limit == 2 && gap.LittlesLawCap == 2 && !gap.Changed && gap.Reason == ReasonHold)
		}
		stalled := h.tick(time.Second)
		assert.True(t, stalled.Changed && stalled.Limit == 0 && stalled.LittlesLawCap == 0 && stalled.Reason == ReasonStalled)
		assert.Equal(t, []actuatorCall{{fwkfc.SaturationStageDecode, 2}, {fwkfc.SaturationStageDecode, 0}}, h.calls)
	})
	t.Run("slow_rate_decay_no_spike_before_stall", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t, func(c *Config) { c.StallGrace, c.StaticFallback = 30*time.Second, 8 })
		h.obs.ActiveDecode = 2
		var d Decision
		for range 6 {
			h.record(1, time.Second)
			d = h.tick(50 * time.Second)
		}
		require.True(t, d.Limit == 0 && d.LittlesLawCap == 0)
		for range 30 {
			d = h.tick(time.Second)
			assert.True(t, d.Limit == 0 && !d.Changed)
		}
	})
}

func TestColdStartStall(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, nil)
	h.ticks(5)
	require.Equal(t, int64(4), h.ctrl.State().Limit)
	d := h.tick(time.Second)
	require.Equal(t, ReasonStalled, d.Reason)
	require.Zero(t, d.Limit)
}

func TestDecodeProgressAndLiveness(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, nil)
	h.warmUp(2, time.Second)
	for _, gap := range []int{7, 10, 7, 10} {
		for range gap - 1 {
			h.ctrl.RecordDecodeProgress()
			d := h.tick(time.Second)
			require.NotEqual(t, ReasonStalled, d.Reason)
			require.Positive(t, d.Limit)
		}
		h.record(8, time.Second)
		require.Positive(t, h.tick(time.Second).Limit)
	}
	h.ctrl.RecordDecodeProgress()
	h.tick(time.Second)
	h.ticks(4)
	require.Positive(t, h.ctrl.State().Limit)
	d := h.tick(time.Second)
	require.Equal(t, ReasonStalled, d.Reason)
	require.Zero(t, d.Limit)
}

func TestDecodeTokenCounterReset(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, nil)
	h.obs.HasDecodeTokens, h.obs.DecodeTokensTotal = true, 500
	h.warmUp(2, time.Second)
	for _, value := range []float64{501, 502, 0, 1, 2, 3, 4, 5} {
		h.obs.DecodeTokensTotal = value
		require.Positive(t, h.tick(time.Second).Limit)
	}
	h.ticks(4)
	require.Positive(t, h.ctrl.State().Limit)
	require.Equal(t, ReasonStalled, h.tick(time.Second).Reason)
}

func TestDecodeTokenSampleGap(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		has   bool
		total float64
	}{
		{"nan", true, math.NaN()},
		{"positive_inf", true, math.Inf(1)},
		{"negative_inf", true, math.Inf(-1)},
		{"negative", true, -1},
		{"missing", false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHarness(t, nil)
			h.obs.HasDecodeTokens, h.obs.DecodeTokensTotal = true, 10
			h.warmUp(2, time.Second)
			h.obs.HasDecodeTokens, h.obs.DecodeTokensTotal = tc.has, tc.total
			require.Positive(t, h.tick(4*time.Second).Limit)
			// The first valid sample after a gap cannot prove progress.
			h.obs.HasDecodeTokens, h.obs.DecodeTokensTotal = true, 20
			require.Equal(t, ReasonStalled, h.tick(time.Second).Reason)
			h.obs.DecodeTokensTotal++
			require.Positive(t, h.tick(time.Second).Limit)
		})
	}
}

func TestCompletionGapBoundsProgress(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		grace   time.Duration
		seconds int
	}{
		{"half_lease", 5 * time.Second, 15},
		{"longer_stall_grace", 18 * time.Second, 18},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHarness(t, func(c *Config) { c.StallGrace = tc.grace })
			h.obs.HasDecodeTokens = true
			h.warmUp(2, time.Second)
			for range tc.seconds - 1 {
				h.obs.DecodeTokensTotal++
				require.Positive(t, h.tick(time.Second).Limit)
			}
			h.obs.DecodeTokensTotal++
			d := h.tick(time.Second)
			require.Positive(t, d.DecodeRate)
			require.Zero(t, d.Limit)
			require.Equal(t, ReasonStalled, d.Reason)
		})
	}
}

func TestZeroRateHoldExpires(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, func(c *Config) { c.RateWindow = time.Second })
	require.Equal(t, int64(6), h.warmUp(2, 2*time.Second).Limit)
	h.obs.ActiveDecode = 0
	require.Equal(t, ReasonIdleFallback, h.tick(time.Second).Reason)
	h.obs.ActiveDecode = 1
	for range 15 {
		h.ctrl.RecordDecodeProgress()
		d := h.tick(time.Second)
		require.Zero(t, d.DecodeRate)
		require.Equal(t, int64(4), d.Limit)
	}
	h.ctrl.RecordDecodeProgress()
	require.Equal(t, ReasonStalled, h.tick(time.Second).Reason)
	h.record(8, time.Second)
	require.Equal(t, int64(2), h.tick(time.Second).Limit)
	// The rate window drains before the new completion deadline.
	for range 14 {
		h.ctrl.RecordDecodeProgress()
		d := h.tick(time.Second)
		require.Zero(t, d.DecodeRate)
		require.Equal(t, ReasonHold, d.Reason)
		require.Equal(t, int64(2), d.Limit)
	}
	h.ctrl.RecordDecodeProgress()
	d := h.tick(time.Second)
	require.Equal(t, ReasonStalled, d.Reason)
	require.Zero(t, d.Limit)
}

func TestStepUpAndLeaseCap(t *testing.T) {
	t.Parallel()
	// Five completions in ten seconds with a 20s prefill give target 15 and cap 13.
	for _, tc := range []struct {
		name       string
		prev, want int64
		reason     Reason
	}{
		{"step_below_cap", 0, 2, ReasonRateTarget},
		{"cap_below_step", 12, 13, ReasonLittlesLawCap},
		{"immediate_cut", 16, 13, ReasonLittlesLawCap},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHarness(t, func(c *Config) { c.StaticFallback = tc.prev })
			h.record(5, 20*time.Second)
			d := h.tick(10 * time.Second)
			require.Equal(t, int64(13), d.LittlesLawCap)
			require.Equal(t, tc.want, d.Limit)
			require.Equal(t, tc.reason, d.Reason)
		})
	}
}

func TestAsymmetricSlew(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, func(c *Config) {
		c.StaticFallback, c.RateWindow, c.PrefillEWMAAlpha = 0, time.Second, 1
	})
	require.Equal(t, int64(2), h.warmUp(8, time.Second).Limit)
	for _, want := range []int64{4, 6, 8, 10, 12} {
		h.record(8, time.Second)
		require.Equal(t, want, h.tick(time.Second).Limit)
	}
	h.record(1, 200*time.Millisecond)
	d := h.tick(time.Second)
	require.Equal(t, ReasonRateTarget, d.Reason)
	require.Equal(t, int64(1), d.Limit)
}

func TestFallbackBypassesSlew(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		active int64
		fresh  bool
		want   Reason
	}{
		{"idle", 0, true, ReasonIdleFallback},
		{"degraded", 1, false, ReasonDegradedStatic},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHarness(t, nil)
			require.Equal(t, int64(1), h.warmUp(1, 200*time.Millisecond).Limit)
			h.obs.ActiveDecode, h.obs.TelemetryFresh = tc.active, tc.fresh
			d := h.tick(time.Second)
			require.Equal(t, tc.want, d.Reason)
			require.Equal(t, int64(4), d.Limit)
		})
	}
}

func TestTargetHysteresis(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, func(c *Config) {
		c.StaticFallback, c.PrefillMargin, c.PrefillEWMAAlpha = 2, 1, 1
	})
	h.warmUp(1, 2*time.Second)
	for _, tc := range []struct {
		prefill time.Duration
		want    int64
	}{
		{2010 * time.Millisecond, 2}, {1990 * time.Millisecond, 2}, {2150 * time.Millisecond, 2},
		{2150*time.Millisecond + 1, 3}, {1990 * time.Millisecond, 3}, {2010 * time.Millisecond, 3},
		{1850*time.Millisecond + 1, 3}, {1850 * time.Millisecond, 2},
	} {
		h.record(1, tc.prefill)
		require.Equal(t, tc.want, h.tick(time.Second).Limit, "prefill %s", tc.prefill)
	}
	require.Len(t, h.calls, 2)
}

func TestTargetHysteresisExactInteger(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, func(c *Config) { c.StaticFallback = 2 })
	h.record(24, 2500*time.Millisecond)
	d := h.tick(30 * time.Second)
	require.Equal(t, int64(3), d.Limit)
	require.Equal(t, ReasonRateTarget, d.Reason)
}

func TestTargetHysteresisAtOne(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, nil)
	h.warmUp(1, 200*time.Millisecond)
	// A zero rate takes the stall or hold path before target selection in Step.
	for _, tc := range []struct {
		raw  float64
		want int64
	}{
		{0, 0}, {0.01, 1}, {1.15, 1}, {1.16, 2},
	} {
		assert.Equal(t, tc.want, h.ctrl.rateTarget(tc.raw, 1), "raw target %v", tc.raw)
	}
}

func TestLeaseCapOverridesHysteresis(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, func(c *Config) {
		c.StaticFallback, c.KVLeaseTTL, c.SafetyFactor = 3, 5*time.Second, 0.1
	})
	d := h.warmUp(1, 1300*time.Millisecond)
	require.Equal(t, ReasonLittlesLawCap, d.Reason)
	require.Equal(t, int64(1), d.Limit)
}

func TestDegradedOutageAndTwoTickRecovery(t *testing.T) {
	t.Parallel()
	t.Run("unhealthy_degrades_and_requires_two_consecutive_healthy_ticks", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name string
			obs  Observation
			err  error
		}{
			{"source_error", Observation{DecodeEndpointCount: 2, TelemetryFresh: true}, errors.New("boom")},
			{"zero_endpoints", Observation{DecodeEndpointCount: 0, TelemetryFresh: true}, nil},
			{"stale_telemetry", Observation{DecodeEndpointCount: 2, TelemetryFresh: false}, nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				h := newTestHarness(t, nil)
				require.Equal(t, int64(6), h.warmUp(2, 2*time.Second).Limit)
				h.obs, h.err = tc.obs, tc.err
				d := h.tick(time.Second)
				assert.True(t, d.Degraded && d.Limit == 4 && d.Reason == ReasonDegradedStatic)
				h.obs, h.err = Observation{DecodeEndpointCount: 2, ActiveDecode: 8, TelemetryFresh: true}, nil
				h.record(2, 2*time.Second)
				assert.True(t, h.tick(time.Second).Degraded)
				h.obs.TelemetryFresh = false
				assert.True(t, h.tick(time.Second).Degraded)
				h.obs.TelemetryFresh = true
				h.record(2, 2*time.Second)
				r1 := h.tick(time.Second)
				h.record(2, 2*time.Second)
				r2 := h.tick(time.Second)
				assert.True(t, r1.Degraded && !r2.Degraded && r2.Limit >= 1)
			})
		}
	})
	t.Run("outage_flushes_rate_and_stalls_on_recovery", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t, nil)
		h.warmUp(2, 2*time.Second)
		h.obs.ActiveDecode, h.obs.TelemetryFresh = 4, false
		h.ticks(35)
		assert.Zero(t, h.ctrl.State().DecodeRate)
		h.obs.TelemetryFresh = true
		r1, r2 := h.tick(time.Second), h.tick(time.Second)
		assert.True(t, r1.Degraded && !r2.Degraded && r2.Limit == 0 && r2.Reason == ReasonStalled)
	})
	t.Run("cold_degraded_counts_local_samples_without_replay", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t, func(c *Config) { c.RateWindow, c.PrefillEWMAAlpha = time.Second, 1 })
		h.obs.ActiveDecode, h.obs.TelemetryFresh = 4, false
		for range 10 {
			h.record(2, 2*time.Second)
			d := h.tick(time.Second)
			assert.True(t, d.Degraded && d.Limit == 4)
		}
		assert.InDelta(t, 2.0, h.ctrl.State().DecodeRate, 1e-9)
		assert.InDelta(t, 2.0, h.ctrl.State().PrefillDurationSeconds, 1e-9)
		h.obs.TelemetryFresh = true
		r1, r2 := h.tick(time.Second), h.tick(time.Second)
		assert.True(t, r1.Degraded && !r2.Degraded && r2.DecodeRate == 0)
	})
}

func TestElapsedInterval(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		step, pref   time.Duration
		comps, ticks int
		wantRate     float64
		wantLimit    int64
	}{
		{"delayed_100s_ticks", 100 * time.Second, 3 * time.Second, 10, 2, 0.1, 1},
		{"backward_clock_uses_interval", -5 * time.Second, 2 * time.Second, 2, 1, 2.0, 4},
		{"sub_tick_jitter_clamped_to_min_dt", 10 * time.Millisecond, 0, 1, 1, 4.0, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newTestHarness(t, func(c *Config) { c.RateWindow, c.PrefillEWMAAlpha = time.Second, 1 })
			for range tc.ticks {
				h.record(tc.comps, tc.pref)
				d := h.tick(tc.step)
				assert.InDelta(t, tc.wantRate, d.DecodeRate, 1e-9)
				assert.Equal(t, tc.wantLimit, d.Limit)
			}
		})
	}
}

func TestRunLifecycle(t *testing.T) {
	t.Parallel()
	for iter := range 25 {
		synctest.Test(t, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			src := sampleFunc(func(context.Context, time.Time) (Observation, error) {
				if calls.Add(1) == 1 {
					close(entered)
					<-release
				}
				return Observation{DecodeEndpointCount: 1, ActiveDecode: 1, TelemetryFresh: true}, nil
			})
			ctrl, err := NewController(DefaultConfig(), src, noopAct, WithClock(time.Now))
			require.NoError(t, err)
			if iter == 0 {
				preCtx, preCancel := context.WithCancel(t.Context())
				preCancel()
				ctrl.Run(preCtx)
				assert.Zero(t, calls.Load())
			}
			ctx, cancel := context.WithCancel(t.Context())
			var wg sync.WaitGroup
			wg.Go(func() { ctrl.Run(ctx) })
			time.Sleep(DefaultControlInterval)
			synctest.Wait()
			<-entered
			if iter == 0 {
				ctrl.Run(ctx)
			}
			time.Sleep(DefaultControlInterval)
			synctest.Wait()
			cancel()
			close(release)
			synctest.Wait()
			wg.Wait()
			assert.Equal(t, int32(1), calls.Load())
			if iter == 0 {
				ctx2, cancel2 := context.WithCancel(t.Context())
				wg.Go(func() { ctrl.Run(ctx2) })
				time.Sleep(DefaultControlInterval)
				synctest.Wait()
				cancel2()
				synctest.Wait()
				wg.Wait()
				assert.Equal(t, int32(2), calls.Load())
			}
		})
	}
}

func TestPrefillMeanIntegralBoundary(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		alphaOne       bool
		comps, samples int
		sample         time.Duration
		wantMean       float64
		wantLimit      int64
	}{
		{"ewma_exact_100ms", false, 20, 20, 100 * time.Millisecond, 0.1, 3},
		{"ewma_above_100ms", false, 20, 20, 100*time.Millisecond + time.Microsecond, 0.100001, 4},
		{"alpha_one_sharp_exact_100ms", true, 20, 20, 100 * time.Millisecond, 0.1, 3},
		{"alpha_one_sharp_above_100ms", true, 20, 20, 100*time.Millisecond + time.Microsecond, 0.100001, 4},
		{"one_sample_200ms", false, 10, 1, 200 * time.Millisecond, 0.2, 3},
		{"three_samples_200ms", false, 10, 3, 200 * time.Millisecond, 0.2, 3},
		{"ten_samples_200ms", false, 10, 10, 200 * time.Millisecond, 0.2, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newTestHarness(t, func(c *Config) {
				undamped(c)
				c.StaticFallback = 0
				if tc.alphaOne {
					c.RateWindow, c.PrefillEWMAAlpha = time.Second, 1
				}
			})
			ticks := 10
			if tc.alphaOne {
				h.warmUp(20, 2*time.Second)
				ticks = 1
			}
			for range ticks {
				h.record(tc.comps, 0)
				for range tc.samples {
					h.ctrl.RecordPrefillDuration(tc.sample)
				}
				h.tick(time.Second)
			}
			state := h.ctrl.State()
			assert.Equal(t, tc.wantMean, state.PrefillDurationSeconds)
			assert.Equal(t, tc.wantLimit, state.Limit)
			require.NotEmpty(t, h.calls)
			assert.Equal(t, tc.wantLimit, h.calls[len(h.calls)-1].limit)
		})
	}
}

func TestPrefillMeanFractionalNanosecond(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, nil)
	h.ctrl.RecordPrefillDuration(time.Nanosecond)
	h.ctrl.RecordPrefillDuration(2 * time.Nanosecond)
	assert.Equal(t, 1.5e-9, h.tick(time.Second).PrefillDurationSeconds)
}

func TestRateWindow(t *testing.T) {
	t.Parallel()
	for _, p := range [][2]time.Duration{{0, time.Second}, {time.Second, 0}, {MaxRateWindow + time.Second, time.Second}, {MaxRateWindow, time.Millisecond}} {
		_, err := newRateWindow(p[0], p[1])
		require.Error(t, err)
	}
	var zero rateWindow
	rw, err := newRateWindow(30*time.Second, 250*time.Millisecond)
	require.NoError(t, err)
	require.Len(t, rw.buf, 121)
	assert.True(t, zero.add(5, time.Second) == 0 && rw.add(5, 0) == 0)
	for range 30 {
		assert.InDelta(t, 2.0, rw.add(2, time.Second), 1e-12)
	}
	for i := range 5 {
		assert.InDelta(t, float64((29-i)*2+(i+1)*4)/30.0, rw.add(4, time.Second), 1e-12)
	}
	rw.reset()
	for range 200 {
		assert.InDelta(t, 4.0, rw.add(1, 250*time.Millisecond), 1e-12)
	}
	assert.True(t, rw.totalCompletions == 120 && rw.totalNanos == uint64(30*time.Second))
	rw.reset()
	assert.InDelta(t, 0.1, rw.add(10, 100*time.Second), 1e-12)
	assert.InDelta(t, 2.0, rw.add(2, time.Second), 1e-12)
	assert.Equal(t, 1, rw.count)
}

func TestRateWindowSaturationRecovery(t *testing.T) {
	t.Parallel()
	const maxU64 = ^uint64(0)
	rwSat, err := newRateWindow(3*time.Second, time.Second)
	require.NoError(t, err)
	rwSat.add(maxU64-1, time.Second)
	rwSat.add(10, time.Second)
	require.True(t, rwSat.saturated && rwSat.totalCompletions == maxU64)
	rwSat.add(5, time.Second)
	rwSat.add(2, time.Second)
	require.True(t, !rwSat.saturated && rwSat.totalCompletions == 17)

	rwSat.reset()
	for _, c := range []uint64{maxU64, maxU64, 1, 2, 3} {
		rwSat.add(c, 500*time.Millisecond)
	}
	require.True(t, rwSat.saturated)
	rwSat.add(4, 2*time.Second)
	require.True(t, !rwSat.saturated && rwSat.totalCompletions == 9)
}

func TestActuatorPanicLeavesStateUnchanged(t *testing.T) {
	t.Parallel()
	cfg, clock := DefaultConfig(), newFakeClock()
	cfg.StaticFallback = 4
	ctrl, err := NewController(cfg, healthySrc, actuatorFunc(func(string, int64) { panic("actuator failure") }), WithClock(clock.Now))
	require.NoError(t, err)
	ctrl.RecordPrefillDuration(2 * time.Second)
	for range 5 {
		ctrl.RecordDecodeCompletion()
	}
	clock.Advance(10 * time.Second)
	assert.PanicsWithValue(t, "actuator failure", func() { ctrl.Step(log.IntoContext(t.Context(), logr.Discard())) })
	assert.Equal(t, State{Limit: 4, LittlesLawCap: 16, LastReason: ReasonColdStart}, ctrl.State())
}

func TestConcurrentRecordersExactAndStress(t *testing.T) {
	t.Parallel()
	const writers, perWriter = 8, 500
	t.Run("exact_concurrent_completions_and_prefill_drain_conservation", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t, func(c *Config) { c.RateWindow, c.PrefillEWMAAlpha = time.Second, 1 })
		h.ctrl.RecordPrefillDuration(0)
		h.ctrl.RecordPrefillDuration(-time.Second)
		var wg sync.WaitGroup
		done := make(chan struct{})
		for range writers {
			wg.Go(func() {
				for range perWriter {
					h.ctrl.RecordDecodeCompletion()
					h.ctrl.RecordPrefillDuration(2 * time.Second)
				}
			})
		}
		go func() { wg.Wait(); close(done) }()
		var totalCount, totalSum uint64
		for finished := false; !finished; {
			select {
			case <-done:
				finished = true
			default:
			}
			hi, lo, n := h.ctrl.drainPrefillSamples()
			require.Zero(t, hi)
			require.Equal(t, uint64(2*time.Second)*n, lo)
			totalSum, totalCount = totalSum+lo, totalCount+n
		}
		require.True(t, totalCount == uint64(writers*perWriter) && totalSum == uint64(2*time.Second)*writers*perWriter)
		assert.InDelta(t, float64(writers*perWriter), h.tick(time.Second).DecodeRate, 1e-6)
		for _, s := range []time.Duration{0, -time.Second, time.Second, 3 * time.Second, 2 * time.Second, 48 * time.Hour} {
			h.ctrl.RecordPrefillDuration(s)
		}
		assert.Equal(t, 21601.5, h.tick(time.Second).PrefillDurationSeconds)
	})
	t.Run("concurrent_run_recorders_and_state", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.ControlInterval, cfg.WarmupWindow, cfg.StaticFallback = MinControlInterval, MinControlInterval, 4
			var ticks atomic.Int32
			src := sampleFunc(func(context.Context, time.Time) (Observation, error) {
				ticks.Add(1)
				return Observation{DecodeEndpointCount: 2, ActiveDecode: 8, TelemetryFresh: true}, nil
			})
			ctrl, err := NewController(cfg, src, noopAct, WithClock(time.Now))
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(log.IntoContext(t.Context(), logr.Discard()))

			var runWG, writerWG sync.WaitGroup
			runWG.Go(func() { ctrl.Run(ctx) })
			for range 4 {
				writerWG.Go(func() {
					for i := range 200 {
						ctrl.RecordDecodeCompletion()
						ctrl.RecordDecodeProgress()
						ctrl.RecordPrefillDuration(time.Second)
						_ = ctrl.State()
						if i%50 == 49 {
							time.Sleep(MinControlInterval)
						}
					}
				})
			}
			writerWG.Wait()
			// Let the tick due at the final writer wakeup finish before cancellation.
			synctest.Wait()
			cancel()
			runWG.Wait()
			assert.GreaterOrEqual(t, ticks.Load(), int32(3))
		})
	})
}

type simEventKind uint8

const (
	simDecodeSlots, simLeaseSec, simEndSec, simWarmSec, simSeeds = 16, 30.0, 3600.0, 300.0, 5

	simEventTick simEventKind = iota
	simEventPrefilled
	simEventDone
	simEventArrival
)

type simEvent struct {
	at, dur float64
	seq     uint64
	kind    simEventKind
}

type simEventHeap []simEvent

func (h simEventHeap) Len() int      { return len(h) }
func (h simEventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *simEventHeap) Push(x any)   { *h = append(*h, x.(simEvent)) }
func (h simEventHeap) Less(i, j int) bool {
	return h[i].at < h[j].at || (h[i].at == h[j].at && h[i].seq < h[j].seq)
}
func (h *simEventHeap) Pop() any {
	old := *h
	item := old[len(old)-1]
	*h = old[:len(old)-1]
	return item
}

type simScenario struct {
	name                         string
	prefillSec, altDecodeSec     float64
	bursty                       bool
	maxLimit                     int64
	assertMinBusy, assertMaxLost float64
}

func runSim(t *testing.T, sc simScenario, seed int64) (busyPct, lostPct float64) {
	t.Helper()
	base := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	now, curLimit, obs := base, int64(4), Observation{}
	cfg := DefaultConfig()
	cfg.StaticFallback, cfg.MaxLimit = curLimit, ptr.To(sc.maxLimit)
	ctrl, err := NewController(cfg,
		sampleFunc(func(context.Context, time.Time) (Observation, error) { return obs, nil }),
		actuatorFunc(func(_ string, limit int64) { curLimit = limit }),
		WithClock(func() time.Time { return now }),
	)
	require.NoError(t, err)
	ctx := log.IntoContext(t.Context(), logr.Discard())
	rng := rand.New(rand.NewSource(seed)) //nolint:gosec // deterministic simulation seed
	ev := &simEventHeap{{at: 1.0, kind: simEventTick}}
	heap.Init(ev)
	seq := uint64(1)
	push := func(at float64, kind simEventKind, dur float64) {
		seq++
		heap.Push(ev, simEvent{at: at, seq: seq, kind: kind, dur: dur})
	}
	var cur, last, busy, capacity float64
	var pre, running, queued int64
	var wait []float64
	var admittedN, lostN int
	nextArrival := func(at float64) {
		for {
			if pos := math.Mod(at, 90); pos < 30 {
				at += 30 - pos
			}
			if at += rng.ExpFloat64() / 3; math.Mod(at, 90) >= 30 {
				push(at, simEventArrival, 0)
				return
			}
		}
	}
	admit := func() {
		for running+int64(len(wait))+pre < simDecodeSlots+curLimit && (!sc.bursty || queued > 0) {
			if sc.bursty {
				queued--
			}
			pre++
			d := sc.prefillSec * (0.9 + 0.2*rng.Float64())
			push(cur+d, simEventPrefilled, d)
		}
	}
	if sc.bursty {
		nextArrival(0)
	}
	admit()
	for cur < simEndSec && ev.Len() > 0 {
		e := heap.Pop(ev).(simEvent)
		if e.at > simWarmSec {
			dt := e.at - max(last, simWarmSec)
			busy, capacity = busy+float64(running)*dt, capacity+simDecodeSlots*dt
		}
		last, cur = e.at, e.at
		switch e.kind {
		case simEventArrival:
			queued++
			nextArrival(cur)
		case simEventPrefilled:
			pre--
			ctrl.RecordPrefillDuration(time.Duration(e.dur * float64(time.Second)))
			wait = append(wait, cur)
		case simEventDone:
			running--
			ctrl.RecordDecodeCompletion()
		case simEventTick:
			now = base.Add(time.Duration(cur * float64(time.Second)))
			obs = Observation{DecodeEndpointCount: 1, ActiveDecode: running + int64(len(wait)), TelemetryFresh: true}
			ctrl.Step(ctx)
			push(cur+1.0, simEventTick, 0)
		}
		for len(wait) > 0 && running < simDecodeSlots {
			w := cur - wait[0]
			wait = wait[1:]
			if cur > simWarmSec {
				admittedN++
				if w > simLeaseSec {
					lostN++
				}
			}
			running++
			decodeMean := 8.0
			if sc.altDecodeSec > 0 && int(cur/600)%2 == 1 {
				decodeMean = sc.altDecodeSec
			}
			push(cur+rng.ExpFloat64()*decodeMean, simEventDone, 0)
		}
		admit()
	}
	return 100 * busy / max(capacity, 1e-9), 100 * float64(lostN) / float64(max(admittedN, 1))
}

func TestSimulation(t *testing.T) {
	t.Parallel()
	for _, sc := range []simScenario{
		{"prefill_2s_decode_8s", 2, 0, false, 256, 98.0, 0.0},
		{"prefill_18s_decode_8s", 18, 0, false, 256, 97.5, 0.0},
		{"prefill_25s_decode_8s", 25, 0, false, 256, 97.0, 0.1},
		{"prefill_40s_decode_8s", 40, 0, false, 256, 96.0, 1.0},
		{"regime_switch_8s_60s", 2, 60, false, 16, 98.0, 0.15},
		{"bursty_30s_idle_60s_burst", 2, 0, true, 16, 97.0, 0.0},
	} {
		t.Run(sc.name, func(t *testing.T) {
			t.Parallel()
			var busy, lost float64
			for seed := range simSeeds {
				b, l := runSim(t, sc, int64(seed))
				busy, lost = busy+b, lost+l
			}
			busy, lost = busy/simSeeds, lost/simSeeds
			t.Logf("%s: busy=%.1f%% lost=%.2f%%", sc.name, busy, lost)
			assert.GreaterOrEqual(t, busy, sc.assertMinBusy)
			assert.LessOrEqual(t, lost, sc.assertMaxLost)
		})
	}
}

func BenchmarkRecordDecodeCompletion(b *testing.B) {
	ctrl, err := NewController(DefaultConfig(), healthySrc, noopAct)
	require.NoError(b, err)
	for b.Loop() {
		ctrl.RecordDecodeCompletion()
	}
}

func BenchmarkRecordDecodeProgress(b *testing.B) {
	ctrl, err := NewController(DefaultConfig(), healthySrc, noopAct)
	require.NoError(b, err)
	for b.Loop() {
		ctrl.RecordDecodeProgress()
	}
}

func BenchmarkRecordPrefillDuration(b *testing.B) {
	ctrl, err := NewController(DefaultConfig(), healthySrc, noopAct)
	require.NoError(b, err)
	for b.Loop() {
		ctrl.RecordPrefillDuration(2 * time.Second)
	}
}

func BenchmarkControllerStep(b *testing.B) {
	cfg, clock := DefaultConfig(), newFakeClock()
	cfg.StaticFallback = 4
	ctrl, err := NewController(cfg, healthySrc, noopAct, WithClock(clock.Now))
	require.NoError(b, err)
	ctx := log.IntoContext(b.Context(), logr.Discard())
	step := func() {
		ctrl.RecordDecodeCompletion()
		ctrl.RecordDecodeCompletion()
		ctrl.RecordPrefillDuration(2 * time.Second)
		clock.Advance(time.Second)
		ctrl.Step(ctx)
	}
	for range 10 {
		step()
	}
	for b.Loop() {
		step()
	}
}

func sampledEP(role string, hasRole bool, scrapeTime time.Time, running float64) fwkdl.Endpoint {
	var labels map[string]string
	if hasRole {
		labels = map[string]string{bylabel.RoleLabel: role}
	}
	update := fwkdl.NewScalarSampleUpdate(nil, "test-origin", scrapeTime, 0)
	update.Observe(fwkdl.ScalarFieldRunningRequestsSize, running)
	return fwkdl.NewEndpoint(
		&fwkdl.EndpointMetadata{ID: types.NamespacedName{Namespace: "default", Name: "ep"}, Address: "10.0.0.1", Port: "8000", Labels: labels},
		&fwkdl.Metrics{RunningRequestsSize: int(running), UpdateTime: scrapeTime, ScalarSamples: update.Result()},
	)
}

func legacyEP(meta *fwkdl.EndpointMetadata, running int, ts time.Time) fwkdl.Endpoint {
	return fwkdl.NewEndpoint(meta, &fwkdl.Metrics{RunningRequestsSize: running, UpdateTime: ts})
}

func sampleEndpoints(t *testing.T, eps []fwkdl.Endpoint, legacy bool, now time.Time) Observation {
	t.Helper()
	src, err := NewDatalayerTelemetrySource(DatalayerSourceConfig{
		Endpoints: func(context.Context) []fwkdl.Endpoint { return eps }, MaxTelemetryAge: 2 * time.Second, AllowLegacyAggregateTimestamps: legacy,
	})
	require.NoError(t, err)
	obs, err := src.Sample(t.Context(), now)
	require.NoError(t, err)
	return obs
}

func TestNewDatalayerTelemetrySourceValidation(t *testing.T) {
	t.Parallel()
	eps := func(context.Context) []fwkdl.Endpoint { return nil }
	for _, tt := range []struct {
		name string
		cfg  DatalayerSourceConfig
	}{
		{"nil_endpoints", DatalayerSourceConfig{MaxTelemetryAge: time.Second}},
		{"zero_max_age", DatalayerSourceConfig{Endpoints: eps, MaxTelemetryAge: 0}},
		{"negative_max_age", DatalayerSourceConfig{Endpoints: eps, MaxTelemetryAge: -time.Second}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := NewDatalayerTelemetrySource(tt.cfg)
			require.Error(t, err)
		})
	}
}

func TestDatalayerTelemetrySourcePartition(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 27, 1, 0, 0, 0, time.UTC)
	nilMeta := sampledEP("", false, now.Add(-2*time.Second), 1)
	nilMeta.UpdateMetadata(nil)
	eps := []fwkdl.Endpoint{
		nil, nilMeta,
		sampledEP(bylabel.RolePrefill, true, now, 10), sampledEP(bylabel.RoleEncodePrefill, true, now, 10),
		sampledEP(bylabel.RoleDecode, true, now, 2), sampledEP("", false, now, 3),
		sampledEP(bylabel.RolePrefillDecode, true, now, 1), sampledEP(bylabel.RoleEncodePrefillDecode, true, now, 2),
		sampledEP(bylabel.RoleEncode, true, now, 99), sampledEP("other", true, now, 99),
	}
	assert.Equal(t, Observation{DecodeEndpointCount: 5, ActiveDecode: 9, TelemetryFresh: true}, sampleEndpoints(t, eps, false, now))
}

func TestDatalayerTelemetrySourceSample(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 27, 1, 0, 0, 0, time.UTC)
	meta := &fwkdl.EndpointMetadata{Address: "10.0.0.1", Port: "8000"}
	emptySamples := &fwkdl.ScalarSamples{}
	nilMeta, nilMetrics := legacyEP(nil, 1, now), fwkdl.NewEndpoint(meta, nil)
	nilMeta.UpdateMetadata(nil)
	nilMetrics.UpdateMetrics(nil)

	t.Run("zero_now_fresh_scalar", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			obs := sampleEndpoints(t, []fwkdl.Endpoint{sampledEP(bylabel.RoleDecode, true, time.Now(), 4)}, false, time.Time{})
			assert.True(t, obs.TelemetryFresh && obs.ActiveDecode == 4)
		})
	})
	for _, tt := range []struct {
		name       string
		eps        []fwkdl.Endpoint
		wantActive int64
	}{
		{"legacy_opt_in_fresh", []fwkdl.Endpoint{nil, legacyEP(meta, 2, now)}, 2},
		{"legacy_nil_metadata_defaults_decode", []fwkdl.Endpoint{nilMeta}, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			obs := sampleEndpoints(t, tt.eps, true, now)
			assert.True(t, obs.TelemetryFresh && obs.ActiveDecode == tt.wantActive)
		})
	}
	for _, tt := range []struct {
		name   string
		legacy bool
		now    time.Time
		eps    []fwkdl.Endpoint
	}{
		{"empty_decode_pool", false, now, nil},
		{"stale_decode_sample", false, now, []fwkdl.Endpoint{sampledEP(bylabel.RoleDecode, true, now.Add(-2*time.Second-time.Nanosecond), 1)}},
		{"missing_running_scalar_sample", false, now, []fwkdl.Endpoint{fwkdl.NewEndpoint(meta, &fwkdl.Metrics{ScalarSamples: emptySamples})}},
		{"nan_running_sample", false, now, []fwkdl.Endpoint{sampledEP(bylabel.RoleDecode, true, now, math.NaN())}},
		{"inf_running_sample", false, now, []fwkdl.Endpoint{sampledEP(bylabel.RoleDecode, true, now, math.Inf(1))}},
		{"negative_running_sample", false, now, []fwkdl.Endpoint{sampledEP(bylabel.RoleDecode, true, now, -1)}},
		{"single_running_overflow", false, now, []fwkdl.Endpoint{sampledEP("", false, now, math.Exp2(63))}},
		{"sum_running_overflow", false, now, []fwkdl.Endpoint{sampledEP("", false, now, math.Exp2(62)), sampledEP("", false, now, math.Exp2(62))}},
		{"mixed_fresh_and_stale", false, now, []fwkdl.Endpoint{sampledEP("", false, now, 3), sampledEP("", false, now.Add(-3*time.Second), 2)}},
		{"nil_metrics", false, now, []fwkdl.Endpoint{nilMetrics}},
		{"nil_scalar_samples_default_fails_closed", false, now, []fwkdl.Endpoint{legacyEP(meta, 2, now)}},
		{"legacy_zero_now_stale", true, time.Time{}, []fwkdl.Endpoint{legacyEP(meta, 2, time.Unix(1, 0))}},
		{"legacy_zero_update_time", true, now, []fwkdl.Endpoint{legacyEP(meta, 2, time.Time{})}},
		{"legacy_negative_running", true, now, []fwkdl.Endpoint{legacyEP(meta, -1, now)}},
		{"legacy_nil_metrics", true, now, []fwkdl.Endpoint{nilMetrics}},
		{"legacy_running_overflow", true, now, []fwkdl.Endpoint{legacyEP(meta, math.MaxInt/2+1, now), legacyEP(meta, math.MaxInt/2+1, now)}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.False(t, sampleEndpoints(t, tt.eps, tt.legacy, tt.now).TelemetryFresh)
		})
	}
}

func TestDatalayerDecodeTokenCounter(t *testing.T) {
	t.Parallel()
	now := time.Now()
	ep := func(value float64, age time.Duration) fwkdl.Endpoint {
		u := fwkdl.NewScalarSampleUpdate(nil, "test-origin", now.Add(-age), 1)
		u.ObserveCustom("generated", value)
		fresh := fwkdl.NewScalarSampleUpdate(u.Result(), "test-origin", now, 1)
		fresh.Observe(fwkdl.ScalarFieldRunningRequestsSize, 1)
		return fwkdl.NewEndpoint(&fwkdl.EndpointMetadata{}, &fwkdl.Metrics{ScalarSamples: fresh.Result()})
	}
	nonScalar := sampledEP("", false, now, 1)
	nonScalar.GetAttributes().Put(attrmetrics.ScalarMetricDataKey("generated"), attrmetrics.MultiClusterFlowControl{})
	first := ep(40, 0)
	nilMetrics := fwkdl.NewEndpoint(nil, nil)
	nilMetrics.UpdateMetrics(nil)
	noTokens := Observation{DecodeEndpointCount: 2, ActiveDecode: 2, TelemetryFresh: true}
	sum := noTokens
	sum.HasDecodeTokens, sum.DecodeTokensTotal = true, 65
	for _, tc := range []struct {
		key, name     string
		first, second fwkdl.Endpoint
		want          Observation
	}{
		{"", "unset", first, ep(25, 0), noTokens},
		{"generated", "sum", first, ep(25, 0), sum},
		{"generated", "stale", first, ep(25, 3*time.Second), noTokens},
		{"generated", "missing", first, sampledEP("", false, now, 1), noTokens},
		{"generated", "non_scalar", first, nonScalar, noTokens},
		{"generated", "negative", first, ep(-1, 0), noTokens},
		{"generated", "infinite", first, ep(math.Inf(1), 0), noTokens},
		{"generated", "nan", first, ep(math.NaN(), 0), noTokens},
		{"generated", "sum_overflow", ep(math.MaxFloat64, 0), ep(math.MaxFloat64, 0), noTokens},
		{"generated", "nil_metrics", first, nilMetrics, Observation{DecodeEndpointCount: 2, ActiveDecode: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, err := NewDatalayerTelemetrySource(DatalayerSourceConfig{
				Endpoints: func(context.Context) []fwkdl.Endpoint {
					return []fwkdl.Endpoint{tc.first, tc.second, sampledEP(bylabel.RolePrefill, true, now, 2)}
				},
				MaxTelemetryAge: 2 * time.Second, DecodeTokensAttributeKey: tc.key,
			})
			require.NoError(t, err)
			obs, err := src.Sample(t.Context(), now)
			require.NoError(t, err)
			require.Equal(t, tc.want, obs)
		})
	}
}

func TestDatalayerTelemetrySourceMappingReset(t *testing.T) {
	t.Parallel()
	plugin, err := extractormetrics.CoreMetricsExtractorFactory("core", nil, nil)
	require.NoError(t, err)
	ext := plugin.(*extractormetrics.Extractor)
	g := func(v float64) *dto.MetricFamily {
		return &dto.MetricFamily{Type: dto.MetricType_GAUGE.Enum(), Metric: []*dto.Metric{{Gauge: &dto.Gauge{Value: ptr.To(v)}}}}
	}
	payload := sourcemetrics.PrometheusMetricMap{"vllm:num_requests_waiting": g(1), "vllm:num_requests_running": g(2), "vllm:kv_cache_usage_perc": g(0.25)}
	ep := fwkdl.NewEndpoint(&fwkdl.EndpointMetadata{Address: "10.0.0.1", Port: "8000", Labels: map[string]string{extractormetrics.DefaultEngineTypeLabelKey: "vllm", bylabel.RoleLabel: bylabel.RoleDecode}}, nil)
	now := time.Now()
	require.NoError(t, ext.Extract(t.Context(), fwkdl.PollInput[sourcemetrics.PrometheusMetricMap]{Payload: payload, Endpoint: ep, ScrapeTime: now}))
	assert.Equal(t, Observation{DecodeEndpointCount: 1, ActiveDecode: 2, TelemetryFresh: true}, sampleEndpoints(t, []fwkdl.Endpoint{ep}, false, now))

	later := now.Add(time.Second)
	meta := *ep.GetMetadata()
	meta.Labels = map[string]string{extractormetrics.DefaultEngineTypeLabelKey: "sglang", bylabel.RoleLabel: bylabel.RoleDecode}
	ep.UpdateMetadata(&meta)
	_ = ext.Extract(t.Context(), fwkdl.PollInput[sourcemetrics.PrometheusMetricMap]{Payload: sourcemetrics.PrometheusMetricMap{}, Endpoint: ep, ScrapeTime: later})
	require.Nil(t, ep.GetMetrics().ScalarSamples)
	assert.False(t, sampleEndpoints(t, []fwkdl.Endpoint{ep}, false, later).TelemetryFresh)
}

func TestPrometheusObserver(t *testing.T) {
	eppmetrics.Register()
	eppmetrics.Reset()
	t.Cleanup(eppmetrics.Reset)
	obs := NewPrometheusObserver("pool-runahead", "decode")
	for _, d := range []Decision{
		{Limit: 6, PrevLimit: 4, LittlesLawCap: 16, DecodeRate: 2, Changed: true, Reason: ReasonRateTarget},
		{Limit: 6, PrevLimit: 6, LittlesLawCap: 16, DecodeRate: 2, Changed: false, Reason: ReasonHold},
		{Limit: 6, PrevLimit: 5, LittlesLawCap: 16, DecodeRate: 2, Changed: true, Reason: ReasonHold},
		{Limit: 6, PrevLimit: 5, LittlesLawCap: 16, DecodeRate: 2, Changed: true, Reason: ""},
	} {
		obs.Observe(d)
	}
	gather := func() map[string]float64 {
		families, err := ctrlmetrics.Registry.Gather()
		require.NoError(t, err)
		got := make(map[string]float64)
		for _, fam := range families {
			if !strings.HasPrefix(fam.GetName(), "llm_d_epp_flow_control_run_ahead_") {
				continue
			}
			for _, m := range fam.GetMetric() {
				if g := m.GetGauge(); g != nil {
					got[fam.GetName()] = g.GetValue()
				} else if c := m.GetCounter(); c != nil {
					got[fam.GetName()] += c.GetValue()
				}
			}
		}
		return got
	}
	assert.Equal(t, map[string]float64{
		"llm_d_epp_flow_control_run_ahead_limit": 6, "llm_d_epp_flow_control_run_ahead_littles_law_cap": 16,
		"llm_d_epp_flow_control_run_ahead_decode_rate_per_second": 2, "llm_d_epp_flow_control_run_ahead_degraded": 0,
		"llm_d_epp_flow_control_run_ahead_adjustments_total": 1,
	}, gather())
	obs.Observe(Decision{Limit: 4, PrevLimit: 4, LittlesLawCap: 16, DecodeRate: 0, Changed: false, Reason: ReasonDegradedStatic})
	assert.Equal(t, 1.0, gather()["llm_d_epp_flow_control_run_ahead_adjustments_total"])
	obs.Close()
	assert.Empty(t, gather())
}
