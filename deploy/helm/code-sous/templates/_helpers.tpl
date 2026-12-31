{{- /*
code-sous.metricsPort is the port of the listener that config's
server.metrics.addr gives /metrics, or nothing when the port of each role
serves it.
*/ -}}
{{- define "code-sous.metricsPort" -}}
{{- $addr := dig "server" "metrics" "addr" "" (fromYaml .Values.config) | default "" | toString | trim -}}
{{- if $addr -}}
{{- $port := regexFind "[0-9]+$" $addr -}}
{{- if not $port -}}
{{- fail (printf "config: server.metrics.addr is host:port or :port, with the port in digits, not %q" $addr) -}}
{{- end -}}
{{- $port -}}
{{- end -}}
{{- end -}}
