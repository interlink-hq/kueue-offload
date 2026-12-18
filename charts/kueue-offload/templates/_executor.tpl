{{/*
The executor template of a site, the skeleton of config/samples/membership/executor-template.yaml:
ServiceAccount, RoleBinding, config ConfigMap, Deployment of executor, interLink API server and
plugin, Service and NetworkPolicy, then every part. Takes root, name (the site), site (its merged
values) and parts (the part keys).
*/}}
{{- define "kueue-offload.executorTemplate" -}}
{{- $name := .name }}
{{- $t := .site.tenant }}
{{- $il := $t.interlink }}
{{- $p := $t.plugin }}
{{- $svc := printf "kueue-offload-executor-%s" $name }}
{{- $port := int .site.executorPort }}
{{- $ilConfig := mustMergeOverwrite (dict "InterlinkAddress" "http://127.0.0.1" "InterlinkPort" "3000" "SidecarURL" "http://127.0.0.1" "SidecarPort" "4000") (deepCopy ($il.config | default dict)) }}
{{- $penv := list }}
{{- $pmounts := list }}
{{- if $p.config }}
{{- $penv = append $penv (dict "name" $p.configEnv "value" (printf "/etc/interlink/%s" $p.configFile)) }}
{{- $pmounts = append $pmounts (dict "name" "config" "mountPath" (printf "/etc/interlink/%s" $p.configFile) "subPath" $p.configFile "readOnly" true) }}
{{- end }}
{{- $penv = concat $penv ($p.envs | default list) }}
{{- $pmounts = concat $pmounts ($p.extraVolumeMounts | default list) }}
{{- if $t.jobsVolume.source }}
{{- $pmounts = append $pmounts (dict "name" "jobs" "mountPath" (required (printf "sites.%s.tenant.jobsVolume.mountPath is required" $name) $t.jobsVolume.mountPath)) }}
{{- end }}
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {{ $svc }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: {{ $svc }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: kueue-offload-executor
subjects:
- kind: ServiceAccount
  name: {{ $svc }}
  namespace: {{ include "kueue-offload.go" ".Namespace" }}
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ $svc }}
data:
  executor.yaml: |
    {{- include "kueue-offload.executorConfig" . | nindent 4 }}
  InterLinkConfig.yaml: |
    {{- toYaml $ilConfig | nindent 4 }}
  {{- with $p.config }}
  {{ $p.configFile }}: |
    {{- trim . | nindent 4 }}
  {{- end }}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ $svc }}
spec:
  replicas: 1
  selector:
    matchLabels: {app: {{ $svc }}}
  template:
    metadata:
      labels: {app: {{ $svc }}}
      annotations:
        # A changed membership rolls the executor, which reads its config once.
        hpc.interlink.eu/accounts: {{ include "kueue-offload.go" "join \",\" .Accounts | quote" }}
    spec:
      serviceAccountName: {{ $svc }}
      {{- with $t.extraInitContainers }}
      initContainers:
      {{- toYaml . | nindent 6 }}
      {{- end }}
      containers:
      - name: executor
        image: {{ include "kueue-offload.image" .root }}
        command: [/executor, --config, /etc/kueue-offload/executor.yaml]
        ports:
        - {containerPort: {{ $port }}}
        readinessProbe:
          httpGet: {path: /healthz, port: {{ $port }}}
        volumeMounts:
        - {name: config, mountPath: /etc/kueue-offload/executor.yaml, subPath: executor.yaml, readOnly: true}
      - name: interlink
        image: {{ $il.image }}
        env:
        - {name: INTERLINKCONFIGPATH, value: /etc/interlink/InterLinkConfig.yaml}
        {{- with $il.envs }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
        volumeMounts:
        - {name: config, mountPath: /etc/interlink/InterLinkConfig.yaml, subPath: InterLinkConfig.yaml, readOnly: true}
        {{- with $il.extraVolumeMounts }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
        {{- with $il.resources }}
        resources:
          {{- toYaml . | nindent 10 }}
        {{- end }}
      - name: plugin
        image: {{ $p.image }}
        {{- with $p.command }}
        command:
        {{- toYaml . | nindent 8 }}
        {{- end }}
        {{- with $p.args }}
        args:
        {{- toYaml . | nindent 8 }}
        {{- end }}
        {{- with $penv }}
        env:
        {{- toYaml . | nindent 8 }}
        {{- end }}
        {{- with $pmounts }}
        volumeMounts:
        {{- toYaml . | nindent 8 }}
        {{- end }}
        {{- if $p.privileged }}
        securityContext:
          privileged: true
        {{- end }}
        {{- with $p.resources }}
        resources:
          {{- toYaml . | nindent 10 }}
        {{- end }}
      {{- with $t.extraContainers }}
      {{- toYaml . | nindent 6 }}
      {{- end }}
      volumes:
      - name: config
        configMap: {name: {{ $svc }}}
      {{- with $t.extraVolumes }}
      {{- toYaml . | nindent 6 }}
      {{- end }}
      {{- with $t.jobsVolume.source }}
      - name: jobs
        {{- toYaml . | nindent 8 }}
      {{- end }}
---
apiVersion: v1
kind: Service
metadata:
  name: {{ $svc }}
spec:
  selector: {app: {{ $svc }}}
  ports:
  - {port: {{ $port }}, targetPort: {{ $port }}}
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: {{ $svc }}
spec:
  podSelector: {matchLabels: {app: {{ $svc }}}}
  policyTypes: [Ingress]
  # Only the offload controller calls the executor, for the logs its virtual
  # node serves (kubectl logs of a pod of the namespace).
  ingress:
  - from:
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: kueue-offload}}
      podSelector: {matchLabels: {app: kueue-offload}}
    ports: [{port: {{ $port }}}]
{{- range .parts }}
---
{{ include "kueue-offload.go" (printf "template %q ." .) }}
{{- end }}
{{- end }}

{{/*
executor.yaml: tenant.executor with Listen from executorPort, and the site's AllowedAccounts as
Go text, since they are a list per tenant.
*/}}
{{- define "kueue-offload.executorConfig" -}}
{{- $exec := deepCopy (.site.tenant.executor | default dict) }}
{{- $sites := $exec.Sites | default dict }}
{{- $own := index $sites .name | default dict }}
{{- if or (omit $sites .name) (hasKey $own "AllowedAccounts") }}
{{- fail (printf "sites.%s.tenant.executor.Sites: only %s, without AllowedAccounts (the chart writes them from the tenant's accounts)" .name .name) }}
{{- end }}
{{- $exec = mustMergeOverwrite (dict "InterLink" (dict "URL" "http://127.0.0.1:3000")) (omit $exec "Sites") (dict "Listen" (printf ":%d" (int .site.executorPort))) }}
{{- toYaml $exec }}
Sites:
  {{ .name | quote }}:
    AllowedAccounts: {{ include "kueue-offload.go" "toJson .Accounts" }}
    {{- with $own }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
{{- end }}
