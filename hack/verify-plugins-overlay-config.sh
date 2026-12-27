#!/usr/bin/env bash

# Copyright 2026 The llm-d Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

SCRIPT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
HELM="${HELM:-${SCRIPT_ROOT}/bin/helm}"
YQ="${YQ:-${SCRIPT_ROOT}/bin/yq}"
DEP_CMD="${DEP_CMD:-build}"
TEMP_DIR=$(mktemp -d)
trap 'rm -rf "${TEMP_DIR}"' EXIT

assert_yaml() {
  if ! "${YQ}" -e "$2" "$1" > /dev/null; then
    echo "Assertion failed: $2 in $1" >&2
    exit 1
  fi
}

render() {
  "${HELM}" template overlay-test "${chart_path}" "${args[@]}" "$@" > "${output}"
}

selected_config() {
  local cm_name="${3:-${default_cm}}"
  local file_key="${2:-${filename}}"
  CM_NAME="${cm_name}" CONFIG_FILE="${file_key}" \
    "${YQ}" 'select(.kind == "ConfigMap" and .metadata.name == strenv(CM_NAME)) | .data[strenv(CONFIG_FILE)] | from_yaml' "${output}" > "$1"
}

raw_config_text() {
  local cm_name="${3:-${default_cm}}"
  local file_key="${2:-${filename}}"
  CM_NAME="${cm_name}" CONFIG_FILE="${file_key}" \
    "${YQ}" -r 'select(.kind == "ConfigMap" and .metadata.name == strenv(CM_NAME)) | .data[strenv(CONFIG_FILE)]' "${output}" > "$1"
}

other_files() {
  CM_NAME="${default_cm}" CONFIG_FILE="${filename}" \
    "${YQ}" -o=json 'select(.kind == "ConfigMap" and .metadata.name == strenv(CM_NAME)) | .data | del(.[strenv(CONFIG_FILE)]) | sort_keys(..)' "${output}" > "$1"
}

assert_rejected() {
  local message=$1
  shift
  if render "$@" 2> "${TEMP_DIR}/error.log"; then
    echo "Accepted invalid configuration (${chart}): $*" >&2
    exit 1
  fi
  grep -Fq -- "${message}" "${TEMP_DIR}/error.log" || {
    echo "Expected '${message}' in (${chart}):" >&2
    cat "${TEMP_DIR}/error.log" >&2
    exit 1
  }
}

# Build optimized-baseline-plugins.yaml fixture derived from the guide values file.
"${YQ}" -r '.router.epp.pluginsCustomConfig["optimized-baseline-plugins.yaml"]' \
  "${SCRIPT_ROOT}/test/perf/config/router-configs/optimized-baseline-guide.yaml" > "${TEMP_DIR}/optimized-baseline-plugins.yaml"
GUIDE_YAML="$(cat "${TEMP_DIR}/optimized-baseline-plugins.yaml")" \
  "${YQ}" -n '.router.epp.pluginsConfigFile = "optimized-baseline-plugins.yaml" | .router.epp.pluginsCustomConfig["optimized-baseline-plugins.yaml"] = strenv(GUIDE_YAML)' \
  > "${TEMP_DIR}/guide-values.yaml"

cat > "${TEMP_DIR}/guide-overlay.yaml" <<'EOF'
router:
  epp:
    pluginsConfigOverlay:
      plugins:
        - selector:
            type: prefix-cache-affinity-filter
          parameters:
            peakPrefillThroughput: 55928
EOF

cat > "${TEMP_DIR}/default-nested-overlay.yaml" <<'EOF'
router:
  epp:
    pluginsConfigOverlay:
      plugins:
        - selector:
            name: kv-cache-utilization-scorer
            type: endpoint-attribute-scorer
          parameters:
            algorithm:
              normalization:
                fixedRange:
                  max: 0.9
        - selector:
            type: metrics-data-source
          parameters:
            path: /custom-metrics
EOF

cat > "${TEMP_DIR}/null-switch-overlay.yaml" <<'EOF'
router:
  epp:
    pluginsConfigOverlay:
      plugins:
        - selector:
            name: kv-cache-utilization-scorer
          parameters:
            algorithm:
              normalization:
                fixedRange: null
                adaptiveRange: {}
        - selector:
            name: metrics-data-source
          parameters:
            scheme: null
            absentKey: null
EOF

cat > "${TEMP_DIR}/null-nested-empty-and-omit.yaml" <<'EOF'
router:
  epp:
    pluginsConfig:
      apiVersion: llm-d.ai/v1
      kind: EndpointPickerConfig
      plugins:
        - name: nested-plugin
          type: custom-plugin
          parameters:
            nested:
              a: 1
            tags:
              - old1
              - old2
        - name: cleared-plugin
          type: custom-plugin
          parameters:
            onlyKey: true
      schedulingProfiles:
        - name: default
          plugins:
            - pluginRef: nested-plugin
    pluginsConfigOverlay:
      plugins:
        - selector:
            name: nested-plugin
          parameters:
            nested:
              a: null
            tags:
              - new1
            zeroInt: 0
            zeroFloat: 0.0
            flagFalse: false
            emptyStr: ""
            emptyList: []
            emptyMap: {}
            largeA: 55928
            largeB: 1000000
            largeC: 2000000
        - selector:
            name: cleared-plugin
          parameters:
            onlyKey: null
EOF

cat > "${TEMP_DIR}/new-submap-with-null.yaml" <<'EOF'
router:
  epp:
    pluginsConfigOverlay:
      plugins:
        - selector:
            type: prefix-cache-scorer
          parameters:
            nested:
              keep: 1
              drop: null
EOF

cat > "${TEMP_DIR}/shared-and-overlay.yaml" <<'EOF'
router:
  epp:
    sharedPlugins:
      shared-tokens:
        type: token-producer
        parameters:
          backend: estimate
          estimate:
            maxMultimodalTokens: 1024
            calibratePromptTokens: false
    pluginsConfigOverlay:
      plugins:
        - selector:
            name: shared-tokens
          parameters:
            estimate:
              maxMultimodalTokens: 2048
EOF

cat > "${TEMP_DIR}/linked-screener-base.yaml" <<'EOF'
router:
  epp:
    pluginsConfigFile: custom.yaml
    pluginsConfig:
      apiVersion: llm-d.ai/v1
      kind: EndpointPickerConfig
      plugins:
        - type: disaggregatedset-rollout-screener
          parameters:
            revisionGating:
              mode: disabled
        - type: max-score-picker
      schedulingProfiles:
        - name: default
          plugins:
            - pluginRef: max-score-picker
EOF

cat > "${TEMP_DIR}/linked-screener-overlay.yaml" <<'EOF'
router:
  epp:
    pluginsConfigOverlay:
      plugins:
        - selector:
            type: disaggregatedset-rollout-screener
          parameters:
            revisionGating:
              disableCoordination: true
EOF

cat > "${TEMP_DIR}/perrole-metrics-overlay.yaml" <<'EOF'
router:
  epp:
    pluginsConfigOverlay:
      plugins:
        - selector:
            type: metrics-data-source
          parameters:
            path: /custom-metrics
EOF

cat > "${TEMP_DIR}/perrole-overlay.yaml" <<'EOF'
router:
  epp:
    pluginsConfigOverlay:
      plugins:
        - selector:
            name: queue-scorer
          parameters:
            attributeKey: WaitingQueueSize
            algorithm:
              normalization:
                adaptiveRange: null
                fixedRange:
                  min: 0
                  max: 10
  coordinator:
    roles:
      prefill:
        epp:
          pluginsConfigOverlay:
            plugins:
              - selector:
                  name: queue-scorer
                parameters:
                  algorithm:
                    normalization:
                      adaptiveRange: null
                      fixedRange:
                        min: 0
                        max: 42
      decode:
        epp:
          pluginsConfigOverlay: null
EOF

cat > "${TEMP_DIR}/perrole-clear-empty.yaml" <<'EOF'
router:
  epp:
    pluginsConfigOverlay:
      plugins:
        - selector:
            name: queue-scorer
          parameters:
            attributeKey: CustomMetric
  coordinator:
    roles:
      decode:
        epp:
          pluginsConfigOverlay: {}
EOF

cat > "${TEMP_DIR}/perrole-inherit-null.yaml" <<'EOF'
router:
  epp:
    pluginsConfigOverlay:
      plugins:
        - selector:
            name: queue-scorer
          parameters:
            algorithm:
              normalization:
                adaptiveRange: null
                fixedRange:
                  min: 0
                  max: 7
EOF

cat > "${TEMP_DIR}/malformed-dup-name.yaml" <<'EOF'
router:
  epp:
    pluginsConfigFile: dup.yaml
    pluginsConfig:
      apiVersion: llm-d.ai/v1
      kind: EndpointPickerConfig
      plugins:
        - name: dup
          type: queue-scorer
        - name: dup
          type: prefix-cache-scorer
      schedulingProfiles:
        - name: default
          plugins:
            - pluginRef: dup
EOF

cat > "${TEMP_DIR}/malformed-nonlist-plugins.yaml" <<'EOF'
router:
  epp:
    pluginsConfigFile: bad.yaml
    pluginsCustomConfig:
      bad.yaml: |
        apiVersion: llm-d.ai/v1
        kind: EndpointPickerConfig
        plugins: not-a-list
EOF

cat > "${TEMP_DIR}/malformed-nonmap-params.yaml" <<'EOF'
router:
  epp:
    pluginsConfigFile: bad.yaml
    pluginsCustomConfig:
      bad.yaml: |
        apiVersion: llm-d.ai/v1
        kind: EndpointPickerConfig
        plugins:
          - type: prefix-cache-scorer
            parameters: "not-a-map"
EOF

cat > "${TEMP_DIR}/malformed-invalid-yaml.yaml" <<'EOF'
router:
  epp:
    pluginsConfigFile: bad.yaml
    pluginsCustomConfig:
      bad.yaml: ": [invalid"
EOF

cat > "${TEMP_DIR}/malformed-dup-effective-name.yaml" <<'EOF'
router:
  epp:
    pluginsConfigFile: dup-eff.yaml
    pluginsConfig:
      apiVersion: llm-d.ai/v1
      kind: EndpointPickerConfig
      plugins:
        - type: max-score-picker
        - name: max-score-picker
          type: random-picker
      schedulingProfiles:
        - name: default
          plugins:
            - pluginRef: max-score-picker
EOF

cat > "${TEMP_DIR}/malformed-missing-type.yaml" <<'EOF'
router:
  epp:
    pluginsConfigFile: bad.yaml
    pluginsConfig:
      apiVersion: llm-d.ai/v1
      kind: EndpointPickerConfig
      plugins:
        - name: no-type
      schedulingProfiles:
        - name: default
          plugins:
            - pluginRef: no-type
EOF

cat > "${TEMP_DIR}/malformed-blank-type.yaml" <<'EOF'
router:
  epp:
    pluginsConfigFile: bad.yaml
    pluginsConfig:
      apiVersion: llm-d.ai/v1
      kind: EndpointPickerConfig
      plugins:
        - name: blank-type
          type: "   "
      schedulingProfiles:
        - name: default
          plugins:
            - pluginRef: blank-type
EOF

cat > "${TEMP_DIR}/malformed-numeric-type.yaml" <<'EOF'
router:
  epp:
    pluginsConfigFile: bad.yaml
    pluginsConfig:
      apiVersion: llm-d.ai/v1
      kind: EndpointPickerConfig
      plugins:
        - name: num-type
          type: 123
      schedulingProfiles:
        - name: default
          plugins:
            - pluginRef: num-type
EOF

cat > "${TEMP_DIR}/raw-single-doc-markers.yaml" <<'EOF'
router:
  epp:
    pluginsConfigFile: marked.yaml
    pluginsCustomConfig:
      marked.yaml: |
        # leading comment
        ---
        apiVersion: llm-d.ai/v1
        kind: EndpointPickerConfig
        plugins:
          - type: prefix-cache-scorer
        schedulingProfiles:
          - name: default
            plugins:
              - pluginRef: prefix-cache-scorer
        ...
EOF

cat > "${TEMP_DIR}/raw-single-doc-scalars.yaml" <<'EOF'
router:
  epp:
    pluginsConfigFile: scalars.yaml
    pluginsCustomConfig:
      scalars.yaml: |
        # --- comment delimiter
        # ... extra comment
        apiVersion: llm-d.ai/v1
        kind: EndpointPickerConfig
        plugins:
          - type: prefix-cache-scorer
          - name: doc-note
            type: custom-plugin
            parameters:
              startMarker: "---"
              endMarker: "..."
              note: |
                ---
                ... extra: true
        schedulingProfiles:
          - name: default
            plugins:
              - pluginRef: prefix-cache-scorer
EOF

cat > "${TEMP_DIR}/raw-multi-doc-leading.yaml" <<'EOF'
router:
  epp:
    pluginsConfigFile: multi.yaml
    pluginsCustomConfig:
      multi.yaml: |
        ---
        apiVersion: llm-d.ai/v1
        kind: EndpointPickerConfig
        plugins:
          - type: prefix-cache-scorer
        ---
        extra: true
EOF

cat > "${TEMP_DIR}/raw-multi-doc-plain.yaml" <<'EOF'
router:
  epp:
    pluginsConfigFile: multi.yaml
    pluginsCustomConfig:
      multi.yaml: |
        apiVersion: llm-d.ai/v1
        kind: EndpointPickerConfig
        plugins:
          - type: prefix-cache-scorer
        ---
        extra: true
EOF

cat > "${TEMP_DIR}/raw-multi-doc-after-end.yaml" <<'EOF'
router:
  epp:
    pluginsConfigFile: multi.yaml
    pluginsCustomConfig:
      multi.yaml: |
        apiVersion: llm-d.ai/v1
        kind: EndpointPickerConfig
        plugins:
          - type: prefix-cache-scorer
        ...
        extra: true
EOF

make_guide_threshold_values() {
  local out_file="$1"
  local threshold="$2"
  local patched_yaml
  patched_yaml=$(awk -v val="${threshold}" '
    { print }
    $0 == "- type: token-load-scorer" {
      print "  parameters:"
      print "    queueThresholdTokens: " val
    }
  ' "${TEMP_DIR}/optimized-baseline-plugins.yaml")
  GUIDE_YAML="${patched_yaml}" \
    "${YQ}" -n '.router.epp.pluginsConfigFile = "optimized-baseline-plugins.yaml" | .router.epp.pluginsCustomConfig["optimized-baseline-plugins.yaml"] = strenv(GUIDE_YAML)' \
    > "${out_file}"
}
make_guide_threshold_values "${TEMP_DIR}/guide-safe-int.yaml" "9007199254740991"
make_guide_threshold_values "${TEMP_DIR}/guide-unsafe-max-i64.yaml" "9223372036854775807"
make_guide_threshold_values "${TEMP_DIR}/guide-unsafe-pos-eq.yaml" "9007199254740992"
make_guide_threshold_values "${TEMP_DIR}/guide-unsafe-pos-gt.yaml" "9007199254740993"
make_guide_threshold_values "${TEMP_DIR}/guide-unsafe-neg-lt.yaml" "-9007199254740993"

for chart in llm-d-router-gateway llm-d-router-standalone llm-d-router-linked; do
  echo "Verifying pluginsConfigOverlay for ${chart}..."
  chart_path="${SCRIPT_ROOT}/config/charts/${chart}"
  args=(--set router.modelServers.matchLabels.app=llm-instance-gateway)
  default_cm="overlay-test-epp"
  deploy_name="overlay-test-epp"
  container_name="epp"
  if [[ ${chart} == llm-d-router-linked ]]; then
    default_cm="overlay-test-router"
    deploy_name="overlay-test-router"
    container_name="router"
  fi
  output="${TEMP_DIR}/render.yaml"
  "${HELM}" dependency "${DEP_CMD}" "${chart_path}"

  # 1. No-op forms stay byte-identical to baseline.
  render
  cp "${output}" "${TEMP_DIR}/baseline.yaml"
  for empty in null '{}' '{"plugins":[]}' '{"plugins":null}'; do
    render --set-json "router.epp.pluginsConfigOverlay=${empty}"
    diff -u "${TEMP_DIR}/baseline.yaml" "${output}"
  done

  # 2. Built-in default-plugins.yaml nested merge + name+type selector + other files untouched.
  filename="default-plugins.yaml"
  render
  selected_config "${TEMP_DIR}/before.yaml"
  other_files "${TEMP_DIR}/other-before.json"
  render -f "${TEMP_DIR}/default-nested-overlay.yaml"
  selected_config "${TEMP_DIR}/after.yaml"
  other_files "${TEMP_DIR}/other-after.json"
  diff -u "${TEMP_DIR}/other-before.json" "${TEMP_DIR}/other-after.json"
  assert_yaml "${TEMP_DIR}/after.yaml" '(.plugins[] | select(.name == "kv-cache-utilization-scorer") | .parameters.algorithm.normalization.fixedRange | sort_keys(..) | to_json) == ({"max": 0.9, "min": 0} | sort_keys(..) | to_json)'
  assert_yaml "${TEMP_DIR}/after.yaml" '(.plugins[] | select(.name == "kv-cache-utilization-scorer") | .parameters.attributeKey) == "KVCacheUsagePercent"'
  assert_yaml "${TEMP_DIR}/after.yaml" '(.plugins[] | select(.type == "metrics-data-source") | .parameters.path) == "/custom-metrics"'
  assert_yaml "${TEMP_DIR}/after.yaml" '(.plugins[] | select(.type == "metrics-data-source") | .parameters.scheme) == "http"'
  "${YQ}" -o=json '(.plugins[] | select(.name == "kv-cache-utilization-scorer")).parameters.algorithm.normalization.fixedRange.max = 1 | (.plugins[] | select(.type == "metrics-data-source")).parameters.path = "/metrics" | sort_keys(..)' "${TEMP_DIR}/after.yaml" > "${TEMP_DIR}/reverted.json"
  "${YQ}" -o=json 'sort_keys(..)' "${TEMP_DIR}/before.yaml" > "${TEMP_DIR}/expected.json"
  diff -u "${TEMP_DIR}/expected.json" "${TEMP_DIR}/reverted.json"

  # 3. Built-in payload-agnostic.yaml matched by selector.type.
  filename="payload-agnostic.yaml"
  render --set router.epp.pluginsConfigFile=payload-agnostic.yaml \
    --set router.epp.flags.allow-experimental-plugins=true \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"active-request-scorer"},"parameters":{"idleThreshold":4}}]}'
  selected_config "${TEMP_DIR}/pa.yaml"
  assert_yaml "${TEMP_DIR}/pa.yaml" '(.plugins[] | select(.type == "active-request-scorer") | .parameters.idleThreshold) == 4'
  if [[ ${chart} == llm-d-router-linked ]]; then
    assert_yaml "${output}" 'select(.kind == "ConfigMap" and .metadata.name == "overlay-test-router-config") | (.data["router.yaml"] | from_yaml) | .epp.allow_experimental_plugins == true'
  else
    DEPLOY="${deploy_name}" CONTAINER="${container_name}" assert_yaml "${output}" 'select(.kind == "Deployment" and .metadata.name == strenv(DEPLOY)) | .spec.template.spec.containers[] | select(.name == strenv(CONTAINER)) | (.args | any_c(. == "--allow-experimental-plugins=true"))'
  fi

  # 4. Raw guide config (optimized-baseline-plugins.yaml) preserves order, profiles, and other plugins.
  filename="optimized-baseline-plugins.yaml"
  render -f "${TEMP_DIR}/guide-values.yaml"
  selected_config "${TEMP_DIR}/guide-before.yaml"
  render -f "${TEMP_DIR}/guide-values.yaml" -f "${TEMP_DIR}/guide-overlay.yaml"
  selected_config "${TEMP_DIR}/guide-after.yaml"
  assert_yaml "${TEMP_DIR}/guide-after.yaml" '(.plugins | map(.type) | to_json) == (["approx-prefix-cache-producer","inflight-load-producer","prefix-cache-affinity-filter","token-load-scorer"] | to_json)'
  assert_yaml "${TEMP_DIR}/guide-after.yaml" '(.plugins[] | select(.type == "prefix-cache-affinity-filter") | .parameters.peakPrefillThroughput) == 55928'
  "${YQ}" -o=json 'del(.plugins[] | select(.type == "prefix-cache-affinity-filter") | .parameters) | sort_keys(..)' "${TEMP_DIR}/guide-after.yaml" > "${TEMP_DIR}/guide-reverted.json"
  "${YQ}" -o=json 'sort_keys(..)' "${TEMP_DIR}/guide-before.yaml" > "${TEMP_DIR}/guide-expected.json"
  diff -u "${TEMP_DIR}/guide-expected.json" "${TEMP_DIR}/guide-reverted.json"

  # Safe integer boundary (2^53 - 1) passes verbatim on raw guide config.
  render -f "${TEMP_DIR}/guide-safe-int.yaml" -f "${TEMP_DIR}/guide-overlay.yaml"
  raw_config_text "${TEMP_DIR}/guide-safe-int.raw.yaml"
  grep -Eq '^ +queueThresholdTokens: 9007199254740991$' "${TEMP_DIR}/guide-safe-int.raw.yaml"
  grep -Eq '^ +peakPrefillThroughput: 55928$' "${TEMP_DIR}/guide-safe-int.raw.yaml"

  # Single-document raw YAML with leading comment, ---, and trailing ... succeeds.
  filename="marked.yaml"
  render -f "${TEMP_DIR}/raw-single-doc-markers.yaml" \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{"matchLengthScaleTokens":4096}}]}'
  selected_config "${TEMP_DIR}/marked.yaml"
  assert_yaml "${TEMP_DIR}/marked.yaml" '(.plugins[] | select(.type == "prefix-cache-scorer") | .parameters.matchLengthScaleTokens) == 4096'

  # Leading UTF-8 BOM + comment + --- + ... succeeds (scan-only copy preserves original text).
  filename="bom.yaml"
  render --set router.epp.pluginsConfigFile=bom.yaml \
    --set-json 'router.epp.pluginsCustomConfig={"bom.yaml":"\ufeff# comment\n---\napiVersion: llm-d.ai/v1\nkind: EndpointPickerConfig\nplugins:\n  - type: prefix-cache-scorer\nschedulingProfiles:\n  - name: default\n    plugins:\n      - pluginRef: prefix-cache-scorer\n...\n"}' \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{"matchLengthScaleTokens":4096}}]}'
  selected_config "${TEMP_DIR}/bom.yaml"
  assert_yaml "${TEMP_DIR}/bom.yaml" '(.plugins[] | select(.type == "prefix-cache-scorer") | .parameters.matchLengthScaleTokens) == 4096'

  # Comments, quoted strings, and indented block scalars containing --- or ... stay valid.
  filename="scalars.yaml"
  render -f "${TEMP_DIR}/raw-single-doc-scalars.yaml" \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{"matchLengthScaleTokens":4096}}]}'
  selected_config "${TEMP_DIR}/scalars.yaml"
  assert_yaml "${TEMP_DIR}/scalars.yaml" '(.plugins[] | select(.type == "prefix-cache-scorer") | .parameters.matchLengthScaleTokens) == 4096'
  assert_yaml "${TEMP_DIR}/scalars.yaml" '(.plugins[] | select(.name == "doc-note") | .parameters.startMarker) == "---"'
  assert_yaml "${TEMP_DIR}/scalars.yaml" '(.plugins[] | select(.name == "doc-note") | .parameters.endMarker) == "..."'
  assert_yaml "${TEMP_DIR}/scalars.yaml" '(.plugins[] | select(.name == "doc-note") | .parameters.note) == "---\n... extra: true\n"'

  # Ordinary non-ASCII UTF-8 and escaped LF newlines pass and round-trip intact.
  filename="utf8.yaml"
  render --set router.epp.pluginsConfigFile=utf8.yaml \
    --set-json 'router.epp.pluginsCustomConfig={"utf8.yaml":"apiVersion: llm-d.ai/v1\nkind: EndpointPickerConfig\nplugins:\n  - type: prefix-cache-scorer\n  - name: note\n    type: custom-plugin\n    parameters:\n      cafe: \"cafe \u00e9\"\n      cjk: \"\u4e2d\u6587\"\n      multiline: \"line1\\nline2\"\nschedulingProfiles:\n  - name: default\n    plugins:\n      - pluginRef: prefix-cache-scorer\n"}' \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{"matchLengthScaleTokens":4096}}]}'
  selected_config "${TEMP_DIR}/utf8.yaml"
  assert_yaml "${TEMP_DIR}/utf8.yaml" '(.plugins[] | select(.type == "prefix-cache-scorer") | .parameters.matchLengthScaleTokens) == 4096'
  assert_yaml "${TEMP_DIR}/utf8.yaml" '(.plugins[] | select(.name == "note") | .parameters.cafe) == ("\"cafe \\u00e9\"" | from_json)'
  assert_yaml "${TEMP_DIR}/utf8.yaml" '(.plugins[] | select(.name == "note") | .parameters.cjk) == ("\"\\u4e2d\\u6587\"" | from_json)'
  assert_yaml "${TEMP_DIR}/utf8.yaml" '(.plugins[] | select(.name == "note") | .parameters.multiline) == "line1\nline2"'

  # 5. Explicit null deletion (via -f), nested {} preservation, top-level omission,
  #    whole-slice replacement, falsy preservation, and large integer formatting.
  filename="default-plugins.yaml"
  render -f "${TEMP_DIR}/null-switch-overlay.yaml"
  selected_config "${TEMP_DIR}/switched.yaml"
  assert_yaml "${TEMP_DIR}/switched.yaml" '(.plugins[] | select(.name == "kv-cache-utilization-scorer") | .parameters.algorithm.normalization | has("fixedRange") | not)'
  assert_yaml "${TEMP_DIR}/switched.yaml" '(.plugins[] | select(.name == "kv-cache-utilization-scorer") | .parameters.algorithm.normalization | has("adaptiveRange")) and (.plugins[] | select(.name == "kv-cache-utilization-scorer") | .parameters.algorithm.normalization.adaptiveRange | (tag == "!!map" and length == 0))'
  assert_yaml "${TEMP_DIR}/switched.yaml" '(.plugins[] | select(.type == "metrics-data-source") | .parameters | has("scheme") | not)'

  render -f "${TEMP_DIR}/null-nested-empty-and-omit.yaml"
  selected_config "${TEMP_DIR}/edge.yaml"
  raw_config_text "${TEMP_DIR}/edge.raw.yaml"
  assert_yaml "${TEMP_DIR}/edge.yaml" '(.plugins[] | select(.name == "nested-plugin") | .parameters.nested | (tag == "!!map" and length == 0))'
  assert_yaml "${TEMP_DIR}/edge.yaml" '(.plugins[] | select(.name == "nested-plugin") | .parameters.tags | to_json) == (["new1"] | to_json)'
  assert_yaml "${TEMP_DIR}/edge.yaml" '(.plugins[] | select(.name == "nested-plugin") | .parameters | (has("zeroInt") and .zeroInt == 0))'
  assert_yaml "${TEMP_DIR}/edge.yaml" '(.plugins[] | select(.name == "nested-plugin") | .parameters | (has("zeroFloat") and .zeroFloat == 0))'
  assert_yaml "${TEMP_DIR}/edge.yaml" '(.plugins[] | select(.name == "nested-plugin") | .parameters | (has("flagFalse") and .flagFalse == false))'
  assert_yaml "${TEMP_DIR}/edge.yaml" '(.plugins[] | select(.name == "nested-plugin") | .parameters | (has("emptyStr") and .emptyStr == ""))'
  assert_yaml "${TEMP_DIR}/edge.yaml" '(.plugins[] | select(.name == "nested-plugin") | .parameters | (has("emptyList") and (.emptyList | tag == "!!seq") and (.emptyList | length == 0)))'
  assert_yaml "${TEMP_DIR}/edge.yaml" '(.plugins[] | select(.name == "nested-plugin") | .parameters | (has("emptyMap") and (.emptyMap | tag == "!!map") and (.emptyMap | length == 0)))'
  assert_yaml "${TEMP_DIR}/edge.yaml" '(.plugins[] | select(.name == "cleared-plugin") | has("parameters") | not)'
  grep -Eq '^ +largeA: 55928$' "${TEMP_DIR}/edge.raw.yaml"
  grep -Eq '^ +largeB: 1000000$' "${TEMP_DIR}/edge.raw.yaml"
  grep -Eq '^ +largeC: 2000000$' "${TEMP_DIR}/edge.raw.yaml"
  assert_yaml "${TEMP_DIR}/edge.yaml" '(.plugins[] | select(.name == "nested-plugin") | .parameters | ((.largeA | tag == "!!int") and .largeA == 55928 and (.largeB | tag == "!!int") and .largeB == 1000000 and (.largeC | tag == "!!int") and .largeC == 2000000))'
  if grep -Eq 'e\+0[456]' "${TEMP_DIR}/edge.raw.yaml"; then
    echo "Scientific notation found in -f overlay render for ${chart}" >&2
    cat "${TEMP_DIR}/edge.raw.yaml" >&2
    exit 1
  fi

  # Also test large integers via plain indexed --set and empty overlay parameters as selector-validated no-op.
  render \
    --set 'router.epp.pluginsConfigOverlay.plugins[0].selector.type=prefix-cache-scorer' \
    --set 'router.epp.pluginsConfigOverlay.plugins[0].parameters.largeA=55928' \
    --set 'router.epp.pluginsConfigOverlay.plugins[0].parameters.largeB=1000000' \
    --set 'router.epp.pluginsConfigOverlay.plugins[0].parameters.largeC=2000000'
  raw_config_text "${TEMP_DIR}/set-int.raw.yaml"
  selected_config "${TEMP_DIR}/set-int.yaml"
  grep -Eq '^ +largeA: 55928$' "${TEMP_DIR}/set-int.raw.yaml"
  grep -Eq '^ +largeB: 1000000$' "${TEMP_DIR}/set-int.raw.yaml"
  grep -Eq '^ +largeC: 2000000$' "${TEMP_DIR}/set-int.raw.yaml"
  assert_yaml "${TEMP_DIR}/set-int.yaml" '(.plugins[] | select(.type == "prefix-cache-scorer") | .parameters | ((.largeA | tag == "!!int") and .largeA == 55928 and (.largeB | tag == "!!int") and .largeB == 1000000 and (.largeC | tag == "!!int") and .largeC == 2000000))'
  if grep -Eq 'e\+0[456]' "${TEMP_DIR}/set-int.raw.yaml"; then
    echo "Scientific notation found in --set overlay render for ${chart}" >&2
    cat "${TEMP_DIR}/set-int.raw.yaml" >&2
    exit 1
  fi

  render -f "${TEMP_DIR}/new-submap-with-null.yaml"
  selected_config "${TEMP_DIR}/subnull.yaml"
  assert_yaml "${TEMP_DIR}/subnull.yaml" '(.plugins[] | select(.type == "prefix-cache-scorer") | .parameters.nested | sort_keys(..) | to_json) == ({"keep": 1} | sort_keys(..) | to_json)'

  render --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  selected_config "${TEMP_DIR}/emptyparams.yaml"
  assert_yaml "${TEMP_DIR}/emptyparams.yaml" '(.plugins[] | select(.type == "prefix-cache-scorer") | has("parameters") | not)'

  # 6. Ordering: sharedPlugins -> pluginsConfigOverlay -> crossReplica -> linked.revisionGating.
  render -f "${TEMP_DIR}/shared-and-overlay.yaml"
  selected_config "${TEMP_DIR}/shared.yaml"
  assert_yaml "${TEMP_DIR}/shared.yaml" '(.plugins[] | select(.name == "shared-tokens") | .parameters.estimate | sort_keys(..) | to_json) == ({"calibratePromptTokens": false, "maxMultimodalTokens": 2048} | sort_keys(..) | to_json)'

  if [[ ${chart} != llm-d-router-linked ]]; then
    sync=(--set router.epp.crossReplica.enabled=true --set router.epp.crossReplica.redis.address=redis.example:6379 --set router.epp.haMode=all-active --set router.epp.replicas=2)
    render "${sync[@]}" -f "${TEMP_DIR}/default-nested-overlay.yaml"
    selected_config "${TEMP_DIR}/synced.yaml"
    assert_yaml "${TEMP_DIR}/synced.yaml" '(.plugins[] | select(.type == "metrics-data-source") | .parameters.path) == "/custom-metrics"'
    assert_yaml "${TEMP_DIR}/synced.yaml" '(.plugins[] | select(.type == "redis-syncer") | .parameters.address) == "redis.example:6379"'
    assert_rejected 'matched no plugin' "${sync[@]}" \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"redis-syncer"},"parameters":{"db":1}}]}'

    # Latency predictor disambiguation: two prefix-cache-affinity-filter instances.
    render --set router.latencyPredictor.enabled=true \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":"strict-affinity-filter"},"parameters":{"maxTTFTPenaltyMs":2500}}]}'
    selected_config "${TEMP_DIR}/lp.yaml"
    assert_yaml "${TEMP_DIR}/lp.yaml" '(.plugins[] | select(.name == "strict-affinity-filter") | .parameters.maxTTFTPenaltyMs) == 2500'
    assert_yaml "${TEMP_DIR}/lp.yaml" '(.plugins[] | select(.name == "loose-affinity-filter") | .parameters.maxTTFTPenaltyMs) == 5000'
    assert_rejected 'strict-affinity-filter, loose-affinity-filter' --set router.latencyPredictor.enabled=true \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-affinity-filter"},"parameters":{"maxTTFTPenaltyMs":2500}}]}'
    assert_rejected 'specify selector.name to disambiguate' --set router.latencyPredictor.enabled=true \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-affinity-filter"},"parameters":{"maxTTFTPenaltyMs":2500}}]}'

    # Flags config-file / config-text rejected when overlay is present.
    for flag in config-file config-text; do
      assert_rejected 'router.epp.pluginsConfigOverlay requires the chart-mounted config' \
        -f "${TEMP_DIR}/default-nested-overlay.yaml" --set-string "router.epp.flags.${flag}=other"
    done

    # perRole inheritance, override, and opt-out (null, {}, {plugins: []}, {plugins: null}).
    per_role=(--set router.coordinator.enabled=true --set router.coordinator.eppTopology=perRole --set router.callerAuth.secretName=caller-auth --set router.epp.flags.allow-experimental-plugins=true)
    if [[ ${chart} == llm-d-router-standalone ]]; then
      per_role+=(--set router.inferencePool.create=false --set router.proxy.mode=service --set router.proxy.failOpen=false)
    else
      per_role+=(--set router.coordinator.config.gateway.address=http://gw:80 --set router.inferencePool.failureMode=FailClose --set httpRoute.create=true)
    fi
    render "${per_role[@]}" -f "${TEMP_DIR}/perrole-overlay.yaml"
    selected_config "${TEMP_DIR}/pr-prefill.yaml" "default-plugins.yaml" "overlay-test-prefill-epp"
    selected_config "${TEMP_DIR}/pr-decode.yaml" "default-plugins.yaml" "overlay-test-decode-epp"
    assert_yaml "${TEMP_DIR}/pr-prefill.yaml" '(.plugins[] | select(.name == "queue-scorer") | .parameters.algorithm.normalization | ((has("adaptiveRange") | not) and (.fixedRange.max == 42)))'
    assert_yaml "${TEMP_DIR}/pr-decode.yaml" '(.plugins[] | select(.name == "queue-scorer") | .parameters.algorithm.normalization | (has("adaptiveRange") and (has("fixedRange") | not)))'

    render "${per_role[@]}" -f "${TEMP_DIR}/perrole-clear-empty.yaml"
    selected_config "${TEMP_DIR}/pr-clear-prefill.yaml" "default-plugins.yaml" "overlay-test-prefill-epp"
    selected_config "${TEMP_DIR}/pr-clear-decode.yaml" "default-plugins.yaml" "overlay-test-decode-epp"
    assert_yaml "${TEMP_DIR}/pr-clear-prefill.yaml" '(.plugins[] | select(.name == "queue-scorer") | .parameters.attributeKey) == "CustomMetric"'
    assert_yaml "${TEMP_DIR}/pr-clear-decode.yaml" '(.plugins[] | select(.name == "queue-scorer") | .parameters.attributeKey) == "WaitingQueueSize"'

    for role_clear in '{"plugins":[]}' '{"plugins":null}'; do
      render "${per_role[@]}" \
        --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":"queue-scorer"},"parameters":{"attributeKey":"CustomMetric"}}]}' \
        --set-json "router.coordinator.roles.decode.epp.pluginsConfigOverlay=${role_clear}"
      selected_config "${TEMP_DIR}/pr-clear-list-decode.yaml" "default-plugins.yaml" "overlay-test-decode-epp"
      assert_yaml "${TEMP_DIR}/pr-clear-list-decode.yaml" '(.plugins[] | select(.name == "queue-scorer") | .parameters.attributeKey) == "WaitingQueueSize"'
    done

    render "${per_role[@]}" -f "${TEMP_DIR}/perrole-inherit-null.yaml"
    selected_config "${TEMP_DIR}/pr-inherit-prefill.yaml" "default-plugins.yaml" "overlay-test-prefill-epp"
    selected_config "${TEMP_DIR}/pr-inherit-decode.yaml" "default-plugins.yaml" "overlay-test-decode-epp"
    assert_yaml "${TEMP_DIR}/pr-inherit-prefill.yaml" '(.plugins[] | select(.name == "queue-scorer") | .parameters.algorithm.normalization | ((has("adaptiveRange") | not) and (.fixedRange.max == 7)))'
    assert_yaml "${TEMP_DIR}/pr-inherit-decode.yaml" '(.plugins[] | select(.name == "queue-scorer") | .parameters.algorithm.normalization | ((has("adaptiveRange") | not) and (.fixedRange.max == 7)))'

    # perRole effective flag conflict validation: clearing root override in all roles passes; keeping in one role fails.
    for flag in config-file config-text; do
      render "${per_role[@]}" -f "${TEMP_DIR}/perrole-metrics-overlay.yaml" \
        --set-string "router.epp.flags.${flag}=other" \
        --set "router.coordinator.roles.prefill.epp.flags.${flag}=null" \
        --set "router.coordinator.roles.decode.epp.flags.${flag}=null"
      selected_config "${TEMP_DIR}/pr-flag-prefill.yaml" "default-plugins.yaml" "overlay-test-prefill-epp"
      selected_config "${TEMP_DIR}/pr-flag-decode.yaml" "default-plugins.yaml" "overlay-test-decode-epp"
      assert_yaml "${TEMP_DIR}/pr-flag-prefill.yaml" '(.plugins[] | select(.type == "metrics-data-source") | .parameters.path) == "/custom-metrics"'
      assert_yaml "${TEMP_DIR}/pr-flag-decode.yaml" '(.plugins[] | select(.type == "metrics-data-source") | .parameters.path) == "/custom-metrics"'
      assert_rejected 'router.epp.pluginsConfigOverlay requires the chart-mounted config' \
        "${per_role[@]}" -f "${TEMP_DIR}/perrole-metrics-overlay.yaml" \
        --set-string "router.epp.flags.${flag}=other" \
        --set "router.coordinator.roles.prefill.epp.flags.${flag}=null"
    done

    # perRole null-valued unknown overlay keys fail instead of silently clearing inherited patch.
    assert_rejected 'router.epp.pluginsConfigOverlay.plugns is not supported' \
      "${per_role[@]}" -f "${TEMP_DIR}/perrole-metrics-overlay.yaml" \
      --set router.coordinator.roles.decode.epp.pluginsConfigOverlay.plugns=null
    assert_rejected 'router.epp.pluginsConfigOverlay.plugns is not supported' \
      "${per_role[@]}" --set router.epp.pluginsConfigOverlay.plugns=null

    # perRole null pluginsConfigFile on one role fails instead of falling back to default-plugins.yaml.
    assert_rejected 'pluginsConfigOverlay requires the selected pluginsConfigFile in the chart ConfigMap' \
      "${per_role[@]}" -f "${TEMP_DIR}/perrole-metrics-overlay.yaml" \
      --set router.coordinator.roles.decode.epp.pluginsConfigFile=null

    # perRole pre-toYaml boundary guards for U+0085 in overlay, structured, raw+shared, and sharedPlugins.
    assert_rejected 'router.epp.pluginsConfigOverlay.plugins[0].parameters.path in "default-plugins.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
      "${per_role[@]}" \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"metrics-data-source"},"parameters":{"path":"/left\u0085right"}}]}'
    assert_rejected 'router.epp.pluginsConfigOverlay.plugins[0].parameters.path in "default-plugins.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
      "${per_role[@]}" \
      --set-json 'router.coordinator.roles.decode.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"metrics-data-source"},"parameters":{"path":"/left\u0085right"}}]}'
    assert_rejected 'plugins[0].parameters.path in "structured-plugins.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
      "${per_role[@]}" -f "${SCRIPT_ROOT}/hack/testdata/plugins-config-base.yaml" \
      --set-json 'router.epp.pluginsConfig.plugins[0].parameters={"path":"/left\u0085right"}' \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
    assert_rejected 'plugins[2].parameters.path in "raw.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
      "${per_role[@]}" --set router.epp.pluginsConfigFile=raw.yaml \
      --set-json 'router.epp.pluginsCustomConfig={"raw.yaml":"apiVersion: llm-d.ai/v1\nkind: EndpointPickerConfig\nplugins:\n  - type: prefix-cache-scorer\n  - type: no-hit-lru-scorer\n  - type: metrics-data-source\n    parameters:\n      path: \"/left\\Nright\"\nschedulingProfiles:\n  - name: default\n    plugins:\n      - pluginRef: prefix-cache-scorer\n"}' \
      --set router.epp.sharedPlugins.other.type=max-score-picker \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
    assert_rejected 'router.epp.sharedPlugins.custom.parameters.path in "default-plugins.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
      "${per_role[@]}" \
      --set router.epp.sharedPlugins.custom.type=metrics-data-source \
      --set-json 'router.epp.sharedPlugins.custom.parameters={"path":"/left\u0085right"}' \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'

    # perRole built-in checks for metricsDataSource, role plugins, and role profile before toYaml.
    assert_rejected 'router.epp.metricsDataSource.path in "default-plugins.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
      "${per_role[@]}" \
      --set-json 'router.coordinator.roles.decode.epp.metricsDataSource={"path":"/left\u0085right"}' \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":"metrics-data-source"},"parameters":{"port":9091}}]}'
    assert_rejected 'router.coordinator.roles.decode.plugins.testplugin.parameters.path in "default-plugins.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
      "${per_role[@]}" \
      --set-json 'router.coordinator.roles.decode.plugins.testplugin={"type":"metrics-data-source","parameters":{"path":"/left\u0085right"}}' \
      --set-json 'router.coordinator.roles.decode.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":"metrics-data-source"},"parameters":{"port":9091}}]}'
    assert_rejected 'router.coordinator.roles.decode.profile[0].pluginRef in "default-plugins.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
      "${per_role[@]}" \
      --set-json 'router.coordinator.roles.decode={"plugins":{"slot other":{"type":"max-score-picker"}},"profile":[{"pluginRef":"slot\u0085other"}]}' \
      --set-json 'router.coordinator.roles.decode.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":"metrics-data-source"},"parameters":{"port":9091}}]}'

    # perRole non-string pluginsConfigFile produces the overlay filename diagnostic instead of a template type error.
    for bad_role_file in true 1; do
      assert_rejected 'pluginsConfigOverlay requires the selected pluginsConfigFile in the chart ConfigMap' \
        "${per_role[@]}" -f "${TEMP_DIR}/perrole-metrics-overlay.yaml" \
        --set-json "router.coordinator.roles.decode.epp.pluginsConfigFile=${bad_role_file}"
    done

    # perRole root overlay with decode-only replacement skips unused role profile in root eppRoles.
    render "${per_role[@]}" \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":"metrics-data-source"},"parameters":{"port":9091}}]}' \
      --set-json 'router.coordinator.roles.decode.epp.pluginsConfig={"apiVersion":"llm-d.ai/v1","kind":"EndpointPickerConfig","requestHandler":{"trustedCallerAuth":{"secretFile":"/etc/llm-d/caller-auth/secret"}},"plugins":[{"type":"metrics-data-source"},{"type":"prefix-cache-scorer"}],"schedulingProfiles":[{"name":"default","plugins":[{"pluginRef":"prefix-cache-scorer"}]}]}' \
      --set-json 'router.coordinator.roles.decode.profile=[{"pluginRef":"slot\u0085other"}]'
    selected_config "${TEMP_DIR}/pr-decode-replace-prefill.yaml" "default-plugins.yaml" "overlay-test-prefill-epp"
    selected_config "${TEMP_DIR}/pr-decode-replace-decode.yaml" "default-plugins.yaml" "overlay-test-decode-epp"
    assert_yaml "${TEMP_DIR}/pr-decode-replace-prefill.yaml" '(.plugins[] | select(.type == "metrics-data-source") | .parameters.port) == 9091'
    assert_yaml "${TEMP_DIR}/pr-decode-replace-decode.yaml" '(.plugins[] | select(.type == "metrics-data-source") | .parameters.port) == 9091'
    assert_yaml "${TEMP_DIR}/pr-decode-replace-decode.yaml" '(.schedulingProfiles | map(.name) | to_json) == (["default"] | to_json)'

    # perRole replacement controls: unused built-in fields and U+0085 keys do not trigger checks or break toYaml when default-plugins.yaml is replaced.
    render "${per_role[@]}" \
      --set-json 'router.epp.metricsDataSource={"path":"/left\u0085right"}' \
      --set-json 'router.coordinator.roles.decode.plugins={"unused":{"type":"max-score-picker","parameters":{"path":"/left\u0085right","bad\u0085key":1}},"slot\u0085other":{"type":"max-score-picker"}}' \
      --set-json 'router.coordinator.roles.decode.profile=[{"pluginRef":"slot\u0085other"}]' \
      --set-json 'router.epp.pluginsConfig={"apiVersion":"llm-d.ai/v1","kind":"EndpointPickerConfig","requestHandler":{"trustedCallerAuth":{"secretFile":"/etc/llm-d/caller-auth/secret"}},"plugins":[{"type":"prefix-cache-scorer"}],"schedulingProfiles":[{"name":"default","plugins":[{"pluginRef":"prefix-cache-scorer"}]}]}' \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{"matchLengthScaleTokens":4096}}]}'
    selected_config "${TEMP_DIR}/pr-replace-struct-prefill.yaml" "default-plugins.yaml" "overlay-test-prefill-epp"
    selected_config "${TEMP_DIR}/pr-replace-struct-decode.yaml" "default-plugins.yaml" "overlay-test-decode-epp"
    assert_yaml "${TEMP_DIR}/pr-replace-struct-prefill.yaml" '(.plugins[] | select(.type == "prefix-cache-scorer") | .parameters.matchLengthScaleTokens) == 4096'
    assert_yaml "${TEMP_DIR}/pr-replace-struct-decode.yaml" '(.plugins[] | select(.type == "prefix-cache-scorer") | .parameters.matchLengthScaleTokens) == 4096'
    assert_yaml "${TEMP_DIR}/pr-replace-struct-prefill.yaml" '(.plugins | length) == 1'
    assert_yaml "${TEMP_DIR}/pr-replace-struct-decode.yaml" '(.plugins | length) == 1'

    render "${per_role[@]}" \
      --set-json 'router.epp.metricsDataSource={"path":"/left\u0085right"}' \
      --set-json 'router.coordinator.roles.decode.plugins={"unused":{"type":"max-score-picker","parameters":{"path":"/left\u0085right","bad\u0085key":1}},"slot\u0085other":{"type":"max-score-picker"}}' \
      --set-json 'router.coordinator.roles.decode.profile=[{"pluginRef":"slot\u0085other"}]' \
      --set-json 'router.epp.pluginsCustomConfig={"default-plugins.yaml":"apiVersion: llm-d.ai/v1\nkind: EndpointPickerConfig\nrequestHandler:\n  trustedCallerAuth:\n    secretFile: /etc/llm-d/caller-auth/secret\nplugins:\n  - type: prefix-cache-scorer\nschedulingProfiles:\n  - name: default\n    plugins:\n      - pluginRef: prefix-cache-scorer\n"}' \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{"matchLengthScaleTokens":4096}}]}'
    selected_config "${TEMP_DIR}/pr-replace-raw-prefill.yaml" "default-plugins.yaml" "overlay-test-prefill-epp"
    selected_config "${TEMP_DIR}/pr-replace-raw-decode.yaml" "default-plugins.yaml" "overlay-test-decode-epp"
    assert_yaml "${TEMP_DIR}/pr-replace-raw-prefill.yaml" '(.plugins[] | select(.type == "prefix-cache-scorer") | .parameters.matchLengthScaleTokens) == 4096'
    assert_yaml "${TEMP_DIR}/pr-replace-raw-decode.yaml" '(.plugins[] | select(.type == "prefix-cache-scorer") | .parameters.matchLengthScaleTokens) == 4096'
    assert_yaml "${TEMP_DIR}/pr-replace-raw-prefill.yaml" '(.plugins | length) == 1'
    assert_yaml "${TEMP_DIR}/pr-replace-raw-decode.yaml" '(.plugins | length) == 1'
  else
    # Linked chart: overlay runs before revisionGating.localCoordination.
    filename="custom.yaml"
    render --set router.epp.flags.allow-experimental-plugins=true \
      -f "${TEMP_DIR}/linked-screener-base.yaml" -f "${TEMP_DIR}/linked-screener-overlay.yaml"
    selected_config "${TEMP_DIR}/linked-screener.yaml"
    assert_yaml "${TEMP_DIR}/linked-screener.yaml" '(.plugins[] | select(.type == "disaggregatedset-rollout-screener") | .parameters.revisionGating | ((.disableCoordination == true) and (has("localCoordination") | not)))'
    assert_yaml "${output}" 'select(.kind == "ConfigMap" and .metadata.name == "overlay-test-router-config") | (.data["router.yaml"] | from_yaml) | .epp.allow_experimental_plugins == true'
    filename="default-plugins.yaml"
  fi

  # Single-EPP disaggregated / linked: validate role plugins and profile before eppRoles toYaml.
  if [[ ${chart} == llm-d-router-linked ]]; then
    single_disagg=(--set router.linked.mode=disaggregated --set router.epp.flags.allow-experimental-plugins=true)
  elif [[ ${chart} == llm-d-router-standalone ]]; then
    single_disagg=(--set router.coordinator.enabled=true --set router.callerAuth.secretName=caller-auth --set router.epp.flags.allow-experimental-plugins=true --set router.inferencePool.create=false --set router.proxy.mode=service --set router.proxy.failOpen=false)
  else
    single_disagg=(--set router.coordinator.enabled=true --set router.callerAuth.secretName=caller-auth --set router.epp.flags.allow-experimental-plugins=true --set router.coordinator.config.gateway.address=http://gw:80 --set router.inferencePool.failureMode=FailClose)
  fi
  disagg_overlay='router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":"metrics-data-source"},"parameters":{"port":9091}}]}'
  assert_rejected 'router.coordinator.roles.decode.plugins["slot\u0085other"] in "default-plugins.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
    "${single_disagg[@]}" \
    --set-json 'router.coordinator.roles.decode={"plugins":{"slot\u0085other":{"type":"max-score-picker"}},"profile":[{"pluginRef":"slot\u0085other"}]}' \
    --set-json "${disagg_overlay}"
  assert_rejected 'router.coordinator.roles.decode.plugins.testplugin.parameters.path in "default-plugins.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
    "${single_disagg[@]}" \
    --set-json 'router.coordinator.roles.decode.plugins.testplugin={"type":"metrics-data-source","parameters":{"path":"/left\u0085right"}}' \
    --set-json "${disagg_overlay}"
  assert_rejected 'router.coordinator.roles.decode.profile[0].pluginRef in "default-plugins.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
    "${single_disagg[@]}" \
    --set-json 'router.coordinator.roles.decode={"plugins":{"slot other":{"type":"max-score-picker"}},"profile":[{"pluginRef":"slot\u0085other"}]}' \
    --set-json "${disagg_overlay}"
  render "${single_disagg[@]}" \
    --set-json 'router.coordinator.roles.decode={"plugins":{"slot other":{"type":"max-score-picker"}},"profile":[{"pluginRef":"slot other"}]}' \
    --set-json "${disagg_overlay}"
  selected_config "${TEMP_DIR}/single-disagg.yaml"
  assert_yaml "${TEMP_DIR}/single-disagg.yaml" '(.schedulingProfiles | map(.name) | sort | to_json) == (["decode","prefill"] | to_json)'
  assert_yaml "${TEMP_DIR}/single-disagg.yaml" '(.plugins | map(.type) | contains(["header-profile-handler"]))'
  assert_yaml "${TEMP_DIR}/single-disagg.yaml" '(.schedulingProfiles[] | select(.name == "decode") | .plugins | map(.pluginRef) | contains(["slot other"]))'
  assert_yaml "${TEMP_DIR}/single-disagg.yaml" '(.plugins[] | select(.type == "metrics-data-source") | .parameters.port) == 9091'

  # 7. watchConfigFile: profile weight edit preserves checksum & startup revision; overlay edit changes both.
  filename="structured-plugins.yaml"
  watch_base=(-f "${SCRIPT_ROOT}/hack/testdata/plugins-config-base.yaml" --set router.epp.watchConfigFile=true)
  render "${watch_base[@]}" --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{"matchLengthScaleTokens":4096}}]}'
  ck_before=$(DEPLOY="${deploy_name}" "${YQ}" 'select(.kind == "Deployment" and .metadata.name == strenv(DEPLOY)) | .spec.template.metadata.annotations."checksum/config"' "${output}")
  rev_before=$(DEPLOY="${deploy_name}" CONTAINER="${container_name}" "${YQ}" 'select(.kind == "Deployment" and .metadata.name == strenv(DEPLOY)) | .spec.template.spec.containers[] | select(.name == strenv(CONTAINER)) | .env[] | select(.name == "EPP_STARTUP_CONFIG_REVISION") | .value' "${output}")
  [[ "${ck_before}" =~ ^[0-9a-f]{64}$ ]] || exit 1
  [[ "${rev_before}" =~ ^[0-9a-f]{64}$ ]] || exit 1
  selected_config "${TEMP_DIR}/watch-before.yaml"
  raw_config_text "${TEMP_DIR}/watch-before.raw.yaml"
  assert_yaml "${TEMP_DIR}/watch-before.yaml" '(.plugins[] | select(.type == "prefix-cache-scorer") | .parameters.matchLengthScaleTokens) == 4096'
  assert_yaml "${TEMP_DIR}/watch-before.yaml" '(.schedulingProfiles[0].plugins[0] | has("weight") | not)'
  test "$(head -n 1 "${TEMP_DIR}/watch-before.raw.yaml")" = "# llm-d-startup-config-revision: ${rev_before}"

  render "${watch_base[@]}" --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{"matchLengthScaleTokens":4096}}]}' \
    --set 'router.epp.pluginsConfig.schedulingProfiles[0].plugins[0].weight=5'
  ck_weight=$(DEPLOY="${deploy_name}" "${YQ}" 'select(.kind == "Deployment" and .metadata.name == strenv(DEPLOY)) | .spec.template.metadata.annotations."checksum/config"' "${output}")
  rev_weight=$(DEPLOY="${deploy_name}" CONTAINER="${container_name}" "${YQ}" 'select(.kind == "Deployment" and .metadata.name == strenv(DEPLOY)) | .spec.template.spec.containers[] | select(.name == strenv(CONTAINER)) | .env[] | select(.name == "EPP_STARTUP_CONFIG_REVISION") | .value' "${output}")
  test "${ck_before}" = "${ck_weight}"
  test "${rev_before}" = "${rev_weight}"
  selected_config "${TEMP_DIR}/watch-weight.yaml"
  raw_config_text "${TEMP_DIR}/watch-weight.raw.yaml"
  assert_yaml "${TEMP_DIR}/watch-weight.yaml" '(.plugins[] | select(.type == "prefix-cache-scorer") | .parameters.matchLengthScaleTokens) == 4096'
  assert_yaml "${TEMP_DIR}/watch-weight.yaml" '(.schedulingProfiles[0].plugins[0].weight) == 5'
  test "$(head -n 1 "${TEMP_DIR}/watch-weight.raw.yaml")" = "# llm-d-startup-config-revision: ${rev_weight}"

  render "${watch_base[@]}" --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{"matchLengthScaleTokens":8192}}]}'
  ck_after=$(DEPLOY="${deploy_name}" "${YQ}" 'select(.kind == "Deployment" and .metadata.name == strenv(DEPLOY)) | .spec.template.metadata.annotations."checksum/config"' "${output}")
  rev_after=$(DEPLOY="${deploy_name}" CONTAINER="${container_name}" "${YQ}" 'select(.kind == "Deployment" and .metadata.name == strenv(DEPLOY)) | .spec.template.spec.containers[] | select(.name == strenv(CONTAINER)) | .env[] | select(.name == "EPP_STARTUP_CONFIG_REVISION") | .value' "${output}")
  [[ "${ck_after}" =~ ^[0-9a-f]{64}$ ]] || exit 1
  [[ "${rev_after}" =~ ^[0-9a-f]{64}$ ]] || exit 1
  test "${ck_before}" != "${ck_after}"
  test "${rev_before}" != "${rev_after}"
  selected_config "${TEMP_DIR}/watch-after.yaml"
  raw_config_text "${TEMP_DIR}/watch-after.raw.yaml"
  assert_yaml "${TEMP_DIR}/watch-after.yaml" '(.plugins[] | select(.type == "prefix-cache-scorer") | .parameters.matchLengthScaleTokens) == 8192'
  assert_yaml "${TEMP_DIR}/watch-after.yaml" '(.schedulingProfiles[0].plugins[0] | has("weight") | not)'
  test "$(head -n 1 "${TEMP_DIR}/watch-after.raw.yaml")" = "# llm-d-startup-config-revision: ${rev_after}"
  filename="default-plugins.yaml"

  # 8. Negative validation cases (exact error substrings per #6073).
  for bad_root in '"invalid"' '[]' '0' 'false'; do
    assert_rejected 'router.epp.pluginsConfigOverlay must be a map' --set-json "router.epp.pluginsConfigOverlay=${bad_root}"
  done
  assert_rejected 'router.epp.pluginsConfigOverlay.extra is not supported' --set-json 'router.epp.pluginsConfigOverlay={"extra":1}'
  for bad_list in '"bad"' '{}' 'false'; do
    assert_rejected 'router.epp.pluginsConfigOverlay.plugins must be a list' --set-json "router.epp.pluginsConfigOverlay={\"plugins\":${bad_list}}"
  done
  assert_rejected 'plugins[0] must be a map with selector and parameters' --set-json 'router.epp.pluginsConfigOverlay={"plugins":["bad"]}'
  assert_rejected 'plugins[0] must be a map with selector and parameters' --set-json 'router.epp.pluginsConfigOverlay={"plugins":[null]}'
  assert_rejected 'plugins[0].extra is not supported' --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{},"extra":true}]}'
  assert_rejected 'plugins[0].selector must be a map' --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"parameters":{}}]}'
  assert_rejected 'plugins[0].selector.extra is not supported' --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer","extra":"x"},"parameters":{}}]}'
  assert_rejected 'plugins[0].selector.name must be a non-empty string' --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":123},"parameters":{}}]}'
  assert_rejected 'plugins[0].selector.name must be a non-empty string' --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":"   "},"parameters":{}}]}'
  assert_rejected 'plugins[0].selector.type must be a non-empty string' --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":true},"parameters":{}}]}'
  assert_rejected 'plugins[0].selector.type must be a non-empty string' --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":""},"parameters":{}}]}'
  assert_rejected 'plugins[0].selector must set at least one of name or type' --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{},"parameters":{}}]}'
  for bad_params in 'null' '"bad"' '[1]' 'false'; do
    assert_rejected 'plugins[0].parameters must be a map' --set-json "router.epp.pluginsConfigOverlay={\"plugins\":[{\"selector\":{\"type\":\"prefix-cache-scorer\"},\"parameters\":${bad_params}}]}"
  done
  assert_rejected 'plugins[0].parameters must be a map' --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"}}]}'
  assert_rejected 'matched no plugin in "default-plugins.yaml"' --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"nonexistent-plugin"},"parameters":{}}]}'
  assert_rejected 'matched no plugin in "default-plugins.yaml"' --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":"nonexistent-plugin"},"parameters":{}}]}'
  assert_rejected 'selector name="nonexistent-plugin" type="prefix-cache-scorer" matched no plugin in "default-plugins.yaml"' --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":"nonexistent-plugin","type":"prefix-cache-scorer"},"parameters":{}}]}'
  assert_rejected 'plugin "queue-scorer" in "default-plugins.yaml" has type "endpoint-attribute-scorer", not "queue-scorer"' \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":"queue-scorer","type":"queue-scorer"},"parameters":{}}]}'
  assert_rejected 'already targeted by plugins[0]' \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}},{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  assert_rejected 'already targeted by plugins[0]' \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"metrics-data-source"},"parameters":{}},{"selector":{"name":"metrics-data-source"},"parameters":{}}]}'
  assert_rejected 'selector name="dup" matched 2 plugins in "dup.yaml"; plugin names must be unique' -f "${TEMP_DIR}/malformed-dup-name.yaml" \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":"dup"},"parameters":{}}]}'
  assert_rejected 'duplicate plugin name "max-score-picker"' -f "${TEMP_DIR}/malformed-dup-effective-name.yaml" \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"random-picker"},"parameters":{}}]}'
  assert_rejected 'plugin names must be unique' -f "${TEMP_DIR}/malformed-dup-effective-name.yaml" \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"random-picker"},"parameters":{}}]}'
  for bad_type_file in malformed-missing-type.yaml malformed-blank-type.yaml malformed-numeric-type.yaml; do
    assert_rejected 'to be a non-empty string' -f "${TEMP_DIR}/${bad_type_file}" \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"max-score-picker"},"parameters":{}}]}'
  done

  # Safe integer precision guard on raw base config (unrelated scorer) and overlay parameters.
  for unsafe_file in guide-unsafe-max-i64.yaml guide-unsafe-pos-eq.yaml guide-unsafe-pos-gt.yaml guide-unsafe-neg-lt.yaml; do
    assert_rejected 'plugins[3].parameters.queueThresholdTokens in "optimized-baseline-plugins.yaml" exceeds the safe integer range' \
      -f "${TEMP_DIR}/${unsafe_file}" -f "${TEMP_DIR}/guide-overlay.yaml"
  done
  assert_rejected 'router.epp.pluginsConfigOverlay.plugins[0].parameters.big in "default-plugins.yaml" exceeds the safe integer range' \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{"big":9007199254740993}}]}'
  assert_rejected 'router.epp.pluginsConfigOverlay.plugins[0].parameters.neg in "default-plugins.yaml" exceeds the safe integer range' \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{"neg":-9007199254740992}}]}'
  assert_rejected 'router.epp.pluginsConfigOverlay.plugins[0].parameters.big in "default-plugins.yaml" exceeds the safe integer range' \
    --set 'router.epp.pluginsConfigOverlay.plugins[0].selector.type=prefix-cache-scorer' \
    --set 'router.epp.pluginsConfigOverlay.plugins[0].parameters.big=9007199254740993'

  # Multi-document raw YAML rejected prior to sharedPlugins and fromYaml.
  for multi_file in raw-multi-doc-leading.yaml raw-multi-doc-plain.yaml raw-multi-doc-after-end.yaml; do
    assert_rejected 'to be a single YAML document' -f "${TEMP_DIR}/${multi_file}" \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
    assert_rejected 'to be a single YAML document' -f "${TEMP_DIR}/${multi_file}" \
      --set router.epp.sharedPlugins.other.type=max-score-picker \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  done

  # Non-LF YAML line breaks, ... suffix content, and inline --- followed by second document.
  for raw_doc_json in \
    '{"raw.yaml":"apiVersion: llm-d.ai/v1\rkind: EndpointPickerConfig\rplugins:\r  - type: prefix-cache-scorer\r---\rextra: true\r"}' \
    '{"raw.yaml":"apiVersion: llm-d.ai/v1\u0085kind: EndpointPickerConfig\u0085plugins:\u0085  - type: prefix-cache-scorer\u0085---\u0085extra: true\u0085"}' \
    '{"raw.yaml":"apiVersion: llm-d.ai/v1\u2028kind: EndpointPickerConfig\u2028plugins:\u2028  - type: prefix-cache-scorer\u2028---\u2028extra: true\u2028"}' \
    '{"raw.yaml":"apiVersion: llm-d.ai/v1\u2029kind: EndpointPickerConfig\u2029plugins:\u2029  - type: prefix-cache-scorer\u2029---\u2029extra: true\u2029"}' \
    '{"raw.yaml":"apiVersion: llm-d.ai/v1\nkind: EndpointPickerConfig\nplugins:\n  - type: prefix-cache-scorer\n... extra: true\n"}' \
    '{"raw.yaml":"--- {apiVersion: llm-d.ai/v1, kind: EndpointPickerConfig, plugins: [{type: prefix-cache-scorer}]}\n---\nextra: true\n"}'; do
    assert_rejected 'to be a single YAML document' \
      --set router.epp.pluginsConfigFile=raw.yaml \
      --set-json "router.epp.pluginsCustomConfig=${raw_doc_json}" \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  done

  # Non-ASCII YAML line breaks (U+0085/U+2028/U+2029) in decoded strings and map keys.
  assert_rejected 'plugins[1].name in "raw.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
    --set router.epp.pluginsConfigFile=raw.yaml \
    --set-json 'router.epp.pluginsCustomConfig={"raw.yaml":"apiVersion: llm-d.ai/v1\nkind: EndpointPickerConfig\nplugins:\n  - type: prefix-cache-scorer\n  - type: no-hit-lru-scorer\n    name: \"other\\u0085scorer\"\n  - type: no-hit-lru-scorer\n    name: \"other scorer\"\nschedulingProfiles:\n  - name: default\n    plugins:\n      - pluginRef: prefix-cache-scorer\n      - pluginRef: \"other\\u0085scorer\"\n      - pluginRef: \"other scorer\"\n"}' \
    --set 'router.epp.pluginsConfigOverlay.plugins[0].selector.type=prefix-cache-scorer' \
    --set 'router.epp.pluginsConfigOverlay.plugins[0].parameters.matchLengthScaleTokens=4096'
  assert_rejected 'plugins[2].parameters.path in "raw.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
    --set router.epp.pluginsConfigFile=raw.yaml \
    --set-json 'router.epp.pluginsCustomConfig={"raw.yaml":"apiVersion: llm-d.ai/v1\nkind: EndpointPickerConfig\nplugins:\n  - type: prefix-cache-scorer\n  - type: no-hit-lru-scorer\n  - type: metrics-data-source\n    parameters:\n      path: \"/left\\Nright\"\nschedulingProfiles:\n  - name: default\n    plugins:\n      - pluginRef: prefix-cache-scorer\n"}' \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  for key_esc in '\u0085' '\u2028' '\u2029'; do
    assert_rejected "plugins[0].parameters[\"bad${key_esc}key\"] in \"raw.yaml\" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)" \
      --set router.epp.pluginsConfigFile=raw.yaml \
      --set-json "router.epp.pluginsCustomConfig={\"raw.yaml\":\"apiVersion: llm-d.ai/v1\\nkind: EndpointPickerConfig\\nplugins:\\n  - type: prefix-cache-scorer\\n    parameters:\\n      \\\"bad\\${key_esc}key\\\": 1\\nschedulingProfiles:\\n  - name: default\\n    plugins:\\n      - pluginRef: prefix-cache-scorer\\n\"}" \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
    assert_rejected "router.epp.pluginsConfigOverlay.plugins[0].parameters[\"bad${key_esc}key\"] in \"default-plugins.yaml\" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)" \
      --set-json "router.epp.pluginsConfigOverlay={\"plugins\":[{\"selector\":{\"type\":\"prefix-cache-scorer\"},\"parameters\":{\"bad${key_esc}key\":1}}]}"
  done
  for esc_lb in '\u2028' '\u2029'; do
    assert_rejected 'plugins[1].parameters.label in "raw.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
      --set router.epp.pluginsConfigFile=raw.yaml \
      --set-json "router.epp.pluginsCustomConfig={\"raw.yaml\":\"apiVersion: llm-d.ai/v1\\nkind: EndpointPickerConfig\\nplugins:\\n  - type: prefix-cache-scorer\\n  - type: no-hit-lru-scorer\\n    parameters:\\n      label: \\\"a\\${esc_lb}b\\\"\\nschedulingProfiles:\\n  - name: default\\n    plugins:\\n      - pluginRef: prefix-cache-scorer\\n\"}" \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
    assert_rejected 'router.epp.pluginsConfigOverlay.plugins[0].parameters.label in "default-plugins.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
      --set-json "router.epp.pluginsConfigOverlay={\"plugins\":[{\"selector\":{\"type\":\"prefix-cache-scorer\"},\"parameters\":{\"label\":\"a${esc_lb}b\"}}]}"
  done

  # Pre-toYaml boundaries: raw + sharedPlugins, sharedPlugins itself, and structured pluginsConfig (watch off and on).
  assert_rejected 'plugins[2].parameters.path in "raw.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
    --set router.epp.pluginsConfigFile=raw.yaml \
    --set-json 'router.epp.pluginsCustomConfig={"raw.yaml":"apiVersion: llm-d.ai/v1\nkind: EndpointPickerConfig\nplugins:\n  - type: prefix-cache-scorer\n  - type: no-hit-lru-scorer\n  - type: metrics-data-source\n    parameters:\n      path: \"/left\\Nright\"\nschedulingProfiles:\n  - name: default\n    plugins:\n      - pluginRef: prefix-cache-scorer\n"}' \
    --set router.epp.sharedPlugins.other.type=max-score-picker \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  assert_rejected 'router.epp.sharedPlugins.custom.parameters.path in "default-plugins.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
    --set router.epp.sharedPlugins.custom.type=metrics-data-source \
    --set-json 'router.epp.sharedPlugins.custom.parameters={"path":"/left\u0085right"}' \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  for watch_flag in false true; do
    assert_rejected 'plugins[0].parameters.path in "structured-plugins.yaml" contains a non-ASCII YAML line break (U+0085/U+2028/U+2029)' \
      -f "${SCRIPT_ROOT}/hack/testdata/plugins-config-base.yaml" \
      --set "router.epp.watchConfigFile=${watch_flag}" \
      --set-json 'router.epp.pluginsConfig.plugins[0].parameters={"path":"/left\u0085right"}' \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  done

  # Map vs scalar/slice conflicts (all 4 directions).
  assert_rejected 'cannot replace map with string' --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":"kv-cache-utilization-scorer"},"parameters":{"algorithm":"bad"}}]}'
  assert_rejected 'cannot replace map with slice' --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":"kv-cache-utilization-scorer"},"parameters":{"algorithm":[1,2]}}]}'
  assert_rejected 'cannot merge map into string' --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":"kv-cache-utilization-scorer"},"parameters":{"attributeKey":{"nested":1}}}]}'
  assert_rejected 'cannot merge map into slice' -f "${TEMP_DIR}/null-nested-empty-and-omit.yaml" \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"name":"nested-plugin"},"parameters":{"tags":{"nested":1}}}]}'

  # Malformed base config, wrong apiVersion/kind, missing/empty/null/non-string pluginsConfigFile.
  assert_rejected 'requires plugins in "bad.yaml" to be a list' -f "${TEMP_DIR}/malformed-nonlist-plugins.yaml" \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  assert_rejected 'has non-map parameters (string)' -f "${TEMP_DIR}/malformed-nonmap-params.yaml" \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  assert_rejected 'to be a valid llm-d.ai/v1 EndpointPickerConfig' -f "${TEMP_DIR}/malformed-invalid-yaml.yaml" \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  assert_rejected 'requires the selected pluginsConfigFile to be an llm-d.ai/v1 EndpointPickerConfig' \
    -f "${SCRIPT_ROOT}/hack/testdata/plugins-config-base.yaml" --set router.epp.pluginsConfigFile=custom.yaml --set router.epp.pluginsConfig.apiVersion=other/v1 \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  assert_rejected 'requires the selected pluginsConfigFile to be an llm-d.ai/v1 EndpointPickerConfig' \
    -f "${SCRIPT_ROOT}/hack/testdata/plugins-config-base.yaml" --set router.epp.pluginsConfigFile=custom.yaml --set router.epp.pluginsConfig.kind=Other \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  assert_rejected 'pluginsConfigOverlay requires the selected pluginsConfigFile in the chart ConfigMap' \
    --set router.epp.pluginsConfigFile=missing.yaml \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  assert_rejected 'pluginsConfigOverlay requires the selected pluginsConfigFile in the chart ConfigMap' \
    --set router.epp.pluginsConfigFile= \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  assert_rejected 'pluginsConfigOverlay requires the selected pluginsConfigFile in the chart ConfigMap' \
    --set 'router.epp.pluginsConfigFile=   ' \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  assert_rejected 'pluginsConfigOverlay requires the selected pluginsConfigFile in the chart ConfigMap' \
    --set router.epp.pluginsConfigFile=null \
    --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  for bad_file in false 0 1 true; do
    assert_rejected 'pluginsConfigOverlay requires the selected pluginsConfigFile in the chart ConfigMap' \
      --set-json "router.epp.pluginsConfigFile=${bad_file}" \
      --set-json 'router.epp.pluginsConfigOverlay={"plugins":[{"selector":{"type":"prefix-cache-scorer"},"parameters":{}}]}'
  done

  echo "Plugins overlay checks passed for ${chart}."
done
