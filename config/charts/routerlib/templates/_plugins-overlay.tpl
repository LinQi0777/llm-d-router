{{/*
Return "true" when router.epp.pluginsConfigOverlay defines at least one plugin
override. Validates the overlay envelope even when empty or null.
*/}}
{{- define "llm-d-router.pluginsOverlay.present" -}}
{{- $epp := (.Values.router | default dict).epp | default dict -}}
{{- $raw := index $epp "pluginsConfigOverlay" -}}
{{- if not (kindIs "invalid" $raw) -}}
  {{- if not (kindIs "map" $raw) -}}
    {{- fail "router.epp.pluginsConfigOverlay must be a map" -}}
  {{- end -}}
  {{- range $key, $_ := $raw -}}
    {{- if ne $key "plugins" -}}
      {{- fail (printf "router.epp.pluginsConfigOverlay.%s is not supported; supported key is plugins" $key) -}}
    {{- end -}}
  {{- end -}}
  {{- if hasKey $raw "plugins" -}}
    {{- $plugins := index $raw "plugins" -}}
    {{- if not (kindIs "invalid" $plugins) -}}
      {{- if not (kindIs "slice" $plugins) -}}
        {{- fail "router.epp.pluginsConfigOverlay.plugins must be a list" -}}
      {{- end -}}
      {{- if gt (len $plugins) 0 -}}
true
      {{- end -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{/*
Recursively merge patch into base in place. Maps merge key by key, slices and
scalars replace whole values, explicit null deletes keys (preserving nested {}),
and map-vs-non-map conflicts fail. Emits no output.
*/}}
{{- define "llm-d-router.pluginsOverlay.mergeParams" -}}
{{- $base := .base -}}
{{- $patch := .patch -}}
{{- $path := .path -}}
{{- range $key, $val := $patch -}}
  {{- $keyPath := printf "%s.%s" $path $key -}}
  {{- if kindIs "invalid" $val -}}
    {{- $_ := unset $base $key -}}
  {{- else if kindIs "map" $val -}}
    {{- if and (hasKey $base $key) (not (kindIs "invalid" (index $base $key))) -}}
      {{- $existing := index $base $key -}}
      {{- if not (kindIs "map" $existing) -}}
        {{- fail (printf "%s: cannot merge map into %s" $keyPath (kindOf $existing)) -}}
      {{- end -}}
      {{- $_ := include "llm-d-router.pluginsOverlay.mergeParams" (dict "base" $existing "patch" $val "path" $keyPath) -}}
    {{- else -}}
      {{- $child := dict -}}
      {{- $_ := set $base $key $child -}}
      {{- $_ := include "llm-d-router.pluginsOverlay.mergeParams" (dict "base" $child "patch" $val "path" $keyPath) -}}
    {{- end -}}
  {{- else -}}
    {{- if and (hasKey $base $key) (kindIs "map" (index $base $key)) -}}
      {{- fail (printf "%s: cannot replace map with %s" $keyPath (kindOf $val)) -}}
    {{- end -}}
    {{- if kindIs "slice" $val -}}
      {{- $_ := set $base $key (deepCopy $val) -}}
    {{- else -}}
      {{- $_ := set $base $key $val -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{/*
Fail if any numeric value in val falls outside the IEEE-754 safe integer range
(+/-9007199254740991), or if any string value or map key contains a non-ASCII
YAML line break (U+0085, U+2028, or U+2029) that Helm YAML serialization
cannot preserve losslessly. Emits no output.
*/}}
{{- define "llm-d-router.pluginsOverlay.checkValues" -}}
{{- $val := .val -}}
{{- $path := .path -}}
{{- $filename := .filename -}}
{{- if kindIs "map" $val -}}
  {{- range $k, $v := $val -}}
    {{- if or (contains "\u0085" $k) (contains "\u2028" $k) (contains "\u2029" $k) -}}
      {{- $keyPath := ternary (printf "%s[%q]" $path $k) (printf "%q" $k) (ne $path "") -}}
      {{- fail (printf "router.epp.pluginsConfigOverlay: %s in %q contains a non-ASCII YAML line break (U+0085/U+2028/U+2029) that Helm YAML serialization cannot preserve losslessly" $keyPath $filename) -}}
    {{- end -}}
    {{- $childPath := ternary (printf "%s.%s" $path $k) $k (ne $path "") -}}
    {{- include "llm-d-router.pluginsOverlay.checkValues" (dict "val" $v "path" $childPath "filename" $filename) -}}
  {{- end -}}
{{- else if kindIs "slice" $val -}}
  {{- range $i, $v := $val -}}
    {{- include "llm-d-router.pluginsOverlay.checkValues" (dict "val" $v "path" (printf "%s[%d]" $path $i) "filename" $filename) -}}
  {{- end -}}
{{- else if kindIs "string" $val -}}
  {{- if or (contains "\u0085" $val) (contains "\u2028" $val) (contains "\u2029" $val) -}}
    {{- fail (printf "router.epp.pluginsConfigOverlay: %s in %q contains a non-ASCII YAML line break (U+0085/U+2028/U+2029) that Helm YAML serialization cannot preserve losslessly" $path $filename) -}}
  {{- end -}}
{{- else if or (kindIs "float64" $val) (kindIs "float32" $val) -}}
  {{- $f := float64 $val -}}
  {{- if not (and (gt $f -9007199254740992.0) (lt $f 9007199254740992.0)) -}}
    {{- fail (printf "router.epp.pluginsConfigOverlay: %s in %q exceeds the safe integer range (+/-9007199254740991)" $path $filename) -}}
  {{- end -}}
{{- else if or (kindIs "int" $val) (kindIs "int64" $val) (kindIs "int32" $val) (kindIs "int16" $val) (kindIs "int8" $val) -}}
  {{- $n := int64 $val -}}
  {{- if or (gt $n 9007199254740991) (lt $n -9007199254740991) -}}
    {{- fail (printf "router.epp.pluginsConfigOverlay: %s in %q exceeds the safe integer range (+/-9007199254740991)" $path $filename) -}}
  {{- end -}}
{{- else if or (kindIs "uint" $val) (kindIs "uint64" $val) (kindIs "uint32" $val) (kindIs "uint16" $val) (kindIs "uint8" $val) -}}
  {{- if ge (float64 $val) 9007199254740992.0 -}}
    {{- fail (printf "router.epp.pluginsConfigOverlay: %s in %q exceeds the safe integer range (+/-9007199254740991)" $path $filename) -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{/*
Verify that raw is a single YAML document before fromYaml runs, using a
scan-only copy so the original text is passed unchanged to fromYaml.
Emits no output.
*/}}
{{- define "llm-d-router.pluginsOverlay.checkSingleDoc" -}}
{{- $raw := .raw -}}
{{- $filename := .filename -}}
{{- if not (kindIs "string" $raw) -}}
  {{- fail (printf "router.epp.pluginsConfigOverlay requires %q to be a valid llm-d.ai/v1 EndpointPickerConfig" $filename) -}}
{{- end -}}
{{- $scan := trimPrefix "\ufeff" $raw -}}
{{- $scan = replace "\r\n" "\n" $scan -}}
{{- $scan = replace "\r" "\n" $scan -}}
{{- $scan = replace "\u0085" "\n" $scan -}}
{{- $scan = replace "\u2028" "\n" $scan -}}
{{- $scan = replace "\u2029" "\n" $scan -}}
{{- $seenDocStart := false -}}
{{- $seenContent := false -}}
{{- $seenDocEnd := false -}}
{{- range $line := splitList "\n" $scan -}}
  {{- if regexMatch "^---([ \t].*)?$" $line -}}
    {{- if or $seenDocStart $seenContent $seenDocEnd -}}
      {{- fail (printf "router.epp.pluginsConfigOverlay requires %q to be a single YAML document; multiple documents are not supported" $filename) -}}
    {{- end -}}
    {{- $seenDocStart = true -}}
    {{- $rest := trim (trimPrefix "---" $line) -}}
    {{- if and (ne $rest "") (not (hasPrefix "#" $rest)) -}}
      {{- $seenContent = true -}}
    {{- end -}}
  {{- else if regexMatch "^\\.\\.\\.([ \t].*)?$" $line -}}
    {{- if not (regexMatch "^\\.\\.\\.([ \t]*(#.*)?)?$" $line) -}}
      {{- fail (printf "router.epp.pluginsConfigOverlay requires %q to be a single YAML document; multiple documents are not supported" $filename) -}}
    {{- end -}}
    {{- $seenDocEnd = true -}}
  {{- else if and (ne (trim $line) "") (not (hasPrefix "#" (trim $line))) -}}
    {{- if $seenDocEnd -}}
      {{- fail (printf "router.epp.pluginsConfigOverlay requires %q to be a single YAML document; multiple documents are not supported" $filename) -}}
    {{- end -}}
    {{- if not (and (not $seenContent) (not $seenDocStart) (hasPrefix "%" $line)) -}}
      {{- $seenContent = true -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{/*
Apply router.epp.pluginsConfigOverlay to the selected llm-d.ai/v1
EndpointPickerConfig, preserving plugin list order, scheduling profiles, and
unrelated parameters.
*/}}
{{- define "llm-d-router.pluginsOverlay.config" -}}
{{- $root := .root -}}
{{- $filename := .filename -}}
{{- $overlay := $root.Values.router.epp.pluginsConfigOverlay -}}
{{- $config := .config -}}
{{- if hasKey . "raw" -}}
  {{- if not .checkedSingleDoc -}}
    {{- include "llm-d-router.pluginsOverlay.checkSingleDoc" (dict "raw" .raw "filename" $filename) -}}
  {{- else if not (kindIs "string" .raw) -}}
    {{- fail (printf "router.epp.pluginsConfigOverlay requires %q to be a valid llm-d.ai/v1 EndpointPickerConfig" $filename) -}}
  {{- end -}}
  {{- $config = .raw | fromYaml -}}
{{- end -}}
{{- if or (not (kindIs "map" $config)) (hasKey $config "Error") -}}
  {{- fail (printf "router.epp.pluginsConfigOverlay requires %q to be a valid llm-d.ai/v1 EndpointPickerConfig" $filename) -}}
{{- end -}}
{{- if or (ne (toString (index $config "apiVersion")) "llm-d.ai/v1") (ne (toString (index $config "kind")) "EndpointPickerConfig") -}}
  {{- fail "router.epp.pluginsConfigOverlay requires the selected pluginsConfigFile to be an llm-d.ai/v1 EndpointPickerConfig" -}}
{{- end -}}
{{- include "llm-d-router.pluginsOverlay.checkValues" (dict "val" $config "path" "" "filename" $filename) -}}
{{- $basePlugins := list -}}
{{- if hasKey $config "plugins" -}}
  {{- $rawBasePlugins := index $config "plugins" -}}
  {{- if not (kindIs "invalid" $rawBasePlugins) -}}
    {{- if not (kindIs "slice" $rawBasePlugins) -}}
      {{- fail (printf "router.epp.pluginsConfigOverlay requires plugins in %q to be a list, got %s" $filename (kindOf $rawBasePlugins)) -}}
    {{- end -}}
    {{- $basePlugins = $rawBasePlugins -}}
  {{- end -}}
{{- end -}}
{{- $baseNames := dict -}}
{{- $dupBaseErr := "" -}}
{{- range $j, $bp := $basePlugins -}}
  {{- if not (kindIs "map" $bp) -}}
    {{- fail (printf "router.epp.pluginsConfigOverlay requires plugins[%d] in %q to be a map, got %s" $j $filename (kindOf $bp)) -}}
  {{- end -}}
  {{- $bpType := index $bp "type" -}}
  {{- if or (not (hasKey $bp "type")) (not (kindIs "string" $bpType)) (eq (trim $bpType) "") -}}
    {{- fail (printf "router.epp.pluginsConfigOverlay requires plugins[%d].type in %q to be a non-empty string" $j $filename) -}}
  {{- end -}}
  {{- $bpName := $bpType -}}
  {{- if and (hasKey $bp "name") (not (kindIs "invalid" (index $bp "name"))) -}}
    {{- $rawBPName := index $bp "name" -}}
    {{- if not (kindIs "string" $rawBPName) -}}
      {{- fail (printf "router.epp.pluginsConfigOverlay requires plugins[%d].name in %q to be a string, got %s" $j $filename (kindOf $rawBPName)) -}}
    {{- end -}}
    {{- if ne $rawBPName "" -}}
      {{- $bpName = $rawBPName -}}
    {{- end -}}
  {{- end -}}
  {{- if hasKey $baseNames $bpName -}}
    {{- if eq $dupBaseErr "" -}}
      {{- $dupBaseErr = printf "router.epp.pluginsConfigOverlay: duplicate plugin name %q in %q (plugins[%d] and plugins[%d]); plugin names must be unique" $bpName $filename (index $baseNames $bpName) $j -}}
    {{- end -}}
  {{- else -}}
    {{- $_ := set $baseNames $bpName $j -}}
  {{- end -}}
{{- end -}}
{{- $seenTargets := dict -}}
{{- range $idx, $entry := $overlay.plugins -}}
  {{- $entryPath := printf "router.epp.pluginsConfigOverlay.plugins[%d]" $idx -}}
  {{- if not (kindIs "map" $entry) -}}
    {{- fail (printf "%s must be a map with selector and parameters" $entryPath) -}}
  {{- end -}}
  {{- range $key, $_ := $entry -}}
    {{- if not (has $key (list "selector" "parameters")) -}}
      {{- fail (printf "%s.%s is not supported; set selector and parameters" $entryPath $key) -}}
    {{- end -}}
  {{- end -}}
  {{- if or (not (hasKey $entry "selector")) (not (kindIs "map" (index $entry "selector"))) -}}
    {{- fail (printf "%s.selector must be a map with name and/or type" $entryPath) -}}
  {{- end -}}
  {{- $selector := index $entry "selector" -}}
  {{- range $key, $_ := $selector -}}
    {{- if not (has $key (list "name" "type")) -}}
      {{- fail (printf "%s.selector.%s is not supported; set name and/or type" $entryPath $key) -}}
    {{- end -}}
  {{- end -}}
  {{- $selName := "" -}}
  {{- if and (hasKey $selector "name") (not (kindIs "invalid" (index $selector "name"))) -}}
    {{- $rawName := index $selector "name" -}}
    {{- if or (not (kindIs "string" $rawName)) (eq (trim $rawName) "") -}}
      {{- fail (printf "%s.selector.name must be a non-empty string" $entryPath) -}}
    {{- end -}}
    {{- $selName = $rawName -}}
  {{- end -}}
  {{- $selType := "" -}}
  {{- if and (hasKey $selector "type") (not (kindIs "invalid" (index $selector "type"))) -}}
    {{- $rawType := index $selector "type" -}}
    {{- if or (not (kindIs "string" $rawType)) (eq (trim $rawType) "") -}}
      {{- fail (printf "%s.selector.type must be a non-empty string" $entryPath) -}}
    {{- end -}}
    {{- $selType = $rawType -}}
  {{- end -}}
  {{- if and (eq $selName "") (eq $selType "") -}}
    {{- fail (printf "%s.selector must set at least one of name or type" $entryPath) -}}
  {{- end -}}
  {{- if or (not (hasKey $entry "parameters")) (not (kindIs "map" (index $entry "parameters"))) -}}
    {{- fail (printf "%s.parameters must be a map" $entryPath) -}}
  {{- end -}}
  {{- $params := index $entry "parameters" -}}
  {{- include "llm-d-router.pluginsOverlay.checkValues" (dict "val" $params "path" (printf "%s.parameters" $entryPath) "filename" $filename) -}}
  {{- $matches := list -}}
  {{- $matchedNames := list -}}
  {{- range $j, $bp := $basePlugins -}}
    {{- $bpType := "" -}}
    {{- if and (hasKey $bp "type") (kindIs "string" (index $bp "type")) -}}
      {{- $bpType = index $bp "type" -}}
    {{- end -}}
    {{- $bpName := $bpType -}}
    {{- if and (hasKey $bp "name") (kindIs "string" (index $bp "name")) (ne (index $bp "name") "") -}}
      {{- $bpName = index $bp "name" -}}
    {{- end -}}
    {{- if ne $selName "" -}}
      {{- if eq $bpName $selName -}}
        {{- $matches = append $matches $j -}}
        {{- $matchedNames = append $matchedNames $bpName -}}
      {{- end -}}
    {{- else if eq $bpType $selType -}}
      {{- $matches = append $matches $j -}}
      {{- $matchedNames = append $matchedNames $bpName -}}
    {{- end -}}
  {{- end -}}
  {{- if ne $selName "" -}}
    {{- if eq (len $matches) 0 -}}
      {{- if ne $selType "" -}}
        {{- fail (printf "%s: selector name=%q type=%q matched no plugin in %q" $entryPath $selName $selType $filename) -}}
      {{- end -}}
      {{- fail (printf "%s: selector name=%q matched no plugin in %q" $entryPath $selName $filename) -}}
    {{- end -}}
    {{- if gt (len $matches) 1 -}}
      {{- fail (printf "%s: selector name=%q matched %d plugins in %q; plugin names must be unique" $entryPath $selName (len $matches) $filename) -}}
    {{- end -}}
  {{- else -}}
    {{- if eq (len $matches) 0 -}}
      {{- fail (printf "%s: selector type=%q matched no plugin in %q" $entryPath $selType $filename) -}}
    {{- end -}}
    {{- if gt (len $matches) 1 -}}
      {{- fail (printf "%s: selector type=%q matched %d plugins in %q (%s); specify selector.name to disambiguate" $entryPath $selType (len $matches) $filename (join ", " $matchedNames)) -}}
    {{- end -}}
  {{- end -}}
  {{- $targetIdx := first $matches -}}
  {{- $targetName := first $matchedNames -}}
  {{- $targetPlugin := index $basePlugins $targetIdx -}}
  {{- $actualType := "" -}}
  {{- if and (hasKey $targetPlugin "type") (kindIs "string" (index $targetPlugin "type")) -}}
    {{- $actualType = index $targetPlugin "type" -}}
  {{- end -}}
  {{- if and (ne $selName "") (ne $selType "") (ne $actualType $selType) -}}
    {{- fail (printf "%s: plugin %q in %q has type %q, not %q" $entryPath $selName $filename $actualType $selType) -}}
  {{- end -}}
  {{- $targetKey := printf "%d" $targetIdx -}}
  {{- if hasKey $seenTargets $targetKey -}}
    {{- fail (printf "%s: plugin %q is already targeted by plugins[%d]; combine parameter overrides into one entry" $entryPath $targetName (index $seenTargets $targetKey)) -}}
  {{- end -}}
  {{- $_ := set $seenTargets $targetKey $idx -}}
  {{- if and (hasKey $targetPlugin "parameters") (not (kindIs "invalid" (index $targetPlugin "parameters"))) (not (kindIs "map" (index $targetPlugin "parameters"))) -}}
    {{- fail (printf "%s: plugin %q in %q has non-map parameters (%s); cannot apply overlay" $entryPath $targetName $filename (kindOf (index $targetPlugin "parameters"))) -}}
  {{- end -}}
  {{- if gt (len $params) 0 -}}
    {{- $merged := dict -}}
    {{- if and (hasKey $targetPlugin "parameters") (kindIs "map" (index $targetPlugin "parameters")) -}}
      {{- $merged = deepCopy (index $targetPlugin "parameters") -}}
    {{- end -}}
    {{- $_ := include "llm-d-router.pluginsOverlay.mergeParams" (dict "base" $merged "patch" $params "path" (printf "%s.parameters" $entryPath)) -}}
    {{- if gt (len $merged) 0 -}}
      {{- $_ := set $targetPlugin "parameters" $merged -}}
    {{- else -}}
      {{- $_ := unset $targetPlugin "parameters" -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- if ne $dupBaseErr "" -}}
  {{- fail $dupBaseErr -}}
{{- end -}}
{{- toYaml $config -}}
{{- end -}}
