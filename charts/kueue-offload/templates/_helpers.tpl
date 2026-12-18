{{/*
The namespaces are fixed: config/rbac and the admission policy name them, and the membership
controllers read their ConfigMaps from kueue-offload-membership.
*/}}

{{- define "kueue-offload.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end }}

{{- define "kueue-offload.labels" -}}
app.kubernetes.io/name: kueue-offload
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "kueue-offload.siteLabels" -}}
{{ include "kueue-offload.labels" .root }}
interlink.eu/site: {{ .name | quote }}
{{- end }}

{{/*
Annotations of the objects that outlive their release, or their removal from values: Helm keeps
them on uninstall, Argo CD reads keep as Delete=false and needs Prune=false not to prune them.
*/}}
{{- define "kueue-offload.keep" -}}
helm.sh/resource-policy: keep
argocd.argoproj.io/sync-options: Prune=false
{{- end }}

{{/*
Go text for the membership controller, which executes the executor template once per tenant:
include "kueue-offload.go" ".Namespace" writes {{ .Namespace }}. Only for the per-tenant fields;
the site's own values are written as literals.
*/}}
{{- define "kueue-offload.go" -}}
{{ print "{{ " . " }}" }}
{{- end }}

{{/*
The site's values over siteDefaults, as YAML: fromYaml it. Fails on a site name the executor's
Service name (kueue-offload-executor-<site>, a DNS label) cannot hold.
*/}}
{{- define "kueue-offload.site" -}}
{{- if not (regexMatch "^[a-z0-9]([-a-z0-9]{0,38}[a-z0-9])?$" .name) }}
{{- fail (printf "site %q: at most 40 lowercase letters, digits and '-', starting and ending with a letter or digit" .name) }}
{{- end }}
{{- /* toYaml drops the final newline, which belongs to the last string of the site. */}}
{{- printf "%s\n" (toYaml (mustMergeOverwrite (deepCopy .root.Values.siteDefaults) (deepCopy (.site | default dict)))) }}
{{- end }}

{{/*
The objects of a file of config/ (files/ links there) with the chart's labels and more
annotations. The files are read, never executed: the CRDs' descriptions hold Go braces.
*/}}
{{- define "kueue-offload.fileObjects" -}}
{{- $text := .root.Files.Get .path }}
{{- if not $text }}
{{- fail (printf "%s is missing: the chart reads it from config/ through files/" .path) }}
{{- end }}
{{- $labels := include "kueue-offload.labels" .root | fromYaml }}
{{- range regexSplit "(?m)^---[ \t]*$" $text -1 }}
{{- $obj := fromYaml . }}
{{- if hasKey $obj "Error" }}
{{- fail (printf "%s: %s" $.path $obj.Error) }}
{{- end }}
{{- if $obj }}
{{- $meta := $obj.metadata }}
{{- $_ := set $meta "labels" (merge ($meta.labels | default dict) $labels) }}
{{- with $.annotations }}
{{- $_ := set $meta "annotations" (merge ($meta.annotations | default dict) .) }}
{{- end }}
---
{{ toYaml $obj }}
{{- end }}
{{- end }}
{{- end }}
