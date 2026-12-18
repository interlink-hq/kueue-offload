# kueue-offload chart

One chart, installed once for the cluster and once per site. Every release reads the same
common values; each site release adds the values of its own site.

| Release | Namespace | Values | Renders |
|---|---|---|---|
| cluster | `kueue-offload` | `cluster.enabled: true` | the five CRDs (kept on uninstall), the offload controller and its RBAC, the admission policy, the namespace `kueue-offload-membership`, ClusterRoles `kueue-offload-membership` and `kueue-offload-executor` |
| one per site | `kueue-offload-membership` | `sites.<site>` | the site's membership controller with its own ServiceAccount and bindings, the node ClusterRole for `<site>-vk`, OffloadWorker, OffloadConfig (kept on uninstall), AdmissionCheck, ResourceFlavors, IdentityMap, ProjectQuotas, the associations ConfigMap, the executor template ConfigMap `<site>-executor-template`, `extraObjects` |

The chart never renders a Secret, nor anything the controllers create: the virtual node, Leases,
CSRs, Cohorts, ClusterQueues, LocalQueues and the objects in tenant namespaces.

The CRDs and RBAC come from `config/` through the links in `files/`: `make manifests` regenerates
them there, and the chart and the kustomize setup both read them.

## Values

A deployment keeps one common file and one file per site:

```
common.yaml               # image, siteDefaults
sites/hpc-a/values.yaml   # sites: {hpc-a: {...}}
sites/hpc-b/values.yaml   # sites: {hpc-b: {...}}
```

`siteDefaults` is deep-merged under every `sites.<site>`. `values.yaml` documents each key, and
`ci/` holds a Slurm site reached over ssh (`site-slurm.yaml`) and an HTCondor site
(`site-htcondor.yaml`).

## The executor template

The membership controller renders the executor objects of each tenant namespace from
`<site>-executor-template`, a Go text/template. The chart writes it from `sites.<site>.tenant`:
a ServiceAccount and RoleBinding, the executor's configuration (`executor`, `interlink.config`,
`plugin.config`), a Deployment of the executor, the interLink API server and the plugin, a Service
and a NetworkPolicy, then every part. The site's own values are written as literals; the tenant's
(`.Namespace`, `.HPCUser`, `.Accounts`, `.Queues`, `.QueuesOf`) stay Go text.

The chart never evaluates values, so Go text in them reaches the controller as it is:

```yaml
tenant:
  plugin:
    envs: [{name: REMOTE_USER, value: "{{ .HPCUser }}"}]
  jobsVolume:
    source: {persistentVolumeClaim: {claimName: hpc-a-jobs}}
    mountPath: "/scratch/{{ .HPCUser }}/interlink"
```

Structured values are written with `toYaml`, which may quote or fold a string; a fold inside a
quoted Go string breaks the template. Scripts and other long text go in `tenant.files`, read with
`{{ file "<key>" }}`. `make chart-test CHART_VALUES="common.yaml sites/a/values.yaml"` renders a
site's executor template for a sample tenant, as its membership controller will, before you deploy. `tenant.parts` become
`<name>.tpl.yaml` keys rendered after the skeleton's objects, and `tenant.template` replaces the
skeleton. The keys `plugin-image` and `interlink-image` hold the two images for templates that
read them with `file`.

## Install

The cluster release first, since it creates the CRDs and the namespace of the site releases:

```sh
helm install kueue-offload charts/kueue-offload -n kueue-offload --create-namespace \
  -f common.yaml --set cluster.enabled=true
helm install kueue-offload-hpc-a charts/kueue-offload -n kueue-offload-membership \
  -f common.yaml -f sites/hpc-a/values.yaml
```

Uninstalling a site release keeps its OffloadConfig, which owns the site's virtual node and the
pods bound there, and the ClusterRole and binding `kueue-offload-node-<site>` with which the
controller keeps that node. Delete them once the site has no workload left. The site's
ClusterQueues and tenant executors stay too: the membership controller of a removed site no longer
runs.

The associations ConfigMap belongs to the chart. With `associations.rows` empty the chart leaves
its key `associations` to a job that syncs it from the site and patches it by name, so neither
`helm upgrade` nor Argo CD touches the rows the job wrote.

## Argo CD

One Application for the cluster release and an ApplicationSet with one Application per site
directory. ServerSideApply is required: the OffloadRequest CRD is larger than the annotation
client-side apply writes.

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: kueue-offload
  namespace: argocd
spec:
  project: default
  sources:
  - repoURL: ghcr.io/interlink-hq/kueue-offload/charts
    chart: kueue-offload
    targetRevision: <version>
    helm:
      valueFiles: [$values/kueue-offload/common.yaml]
      valuesObject: {cluster: {enabled: true}}
  - {repoURL: https://git.example/deploy.git, targetRevision: main, ref: values}
  destination: {server: https://kubernetes.default.svc, namespace: kueue-offload}
  syncPolicy:
    automated: {prune: true, selfHeal: true}
    syncOptions: [ServerSideApply=true, CreateNamespace=true]
---
apiVersion: argoproj.io/v1alpha1
kind: ApplicationSet
metadata:
  name: kueue-offload-sites
  namespace: argocd
spec:
  goTemplate: true
  goTemplateOptions: [missingkey=error]
  # Deleting a site directory must not delete its OffloadConfig, node and pods.
  syncPolicy: {preserveResourcesOnDeletion: true}
  generators:
  - git:
      repoURL: https://git.example/deploy.git
      revision: main
      directories: [{path: kueue-offload/sites/*}]
  template:
    metadata: {name: 'kueue-offload-{{.path.basename}}'}
    spec:
      project: default
      sources:
      - repoURL: ghcr.io/interlink-hq/kueue-offload/charts
        chart: kueue-offload
        targetRevision: <version>
        helm:
          valueFiles: [$values/kueue-offload/common.yaml, '$values/{{.path.path}}/values.yaml']
      - {repoURL: https://git.example/deploy.git, targetRevision: main, ref: values}
      destination: {server: https://kubernetes.default.svc, namespace: kueue-offload-membership}
      syncPolicy:
        automated: {prune: true, selfHeal: true}
        # Until the cluster release has created the CRDs.
        retry: {limit: 10, backoff: {duration: 30s, factor: 2, maxDuration: 10m}}
        syncOptions: [ServerSideApply=true, SkipDryRunOnMissingResource=true]
```

The ApplicationSet evaluates `{{ }}` in its own template, so values with Go text stay in the
value files, never in `valuesObject`. The objects the chart keeps (the CRDs, the namespace
`kueue-offload-membership`, each OffloadConfig and its node role) carry `helm.sh/resource-policy:
keep`, which Argo CD reads as `Delete=false`, and `argocd.argoproj.io/sync-options: Prune=false`:
deleting an Application or removing a site from its values leaves them, and Argo CD reports the
prune as skipped.
