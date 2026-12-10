// Package executorapi holds the names the executor shares with the offload
// controller and the interLink API server. The offload controller and the
// executor talk through OffloadRequests; the executor's own HTTP API is GET
// /getLogs, which the offload controller's virtual node reads, and GET
// /healthz.
package executorapi

import "strings"

// GetLogsPath is the executor's log route. It answers the logs of one
// container of one member of a Workload's live job, or of every member.
const GetLogsPath = "/getLogs"

// Query parameters of GetLogsPath. workloadUID is required; container defaults
// to each member's first container; without rank, every member's lines, each
// prefixed "[rank N] " when there are more than one. follow, timestamps and
// previous are "true" or not; tail, sinceSeconds and limitBytes are counts;
// sinceTime is RFC 3339. previous is refused: an offloaded container has no
// previous instance.
const (
	LogsWorkloadUID  = "workloadUID"
	LogsContainer    = "container"
	LogsRank         = "rank"
	LogsFollow       = "follow"
	LogsTail         = "tail"
	LogsSinceSeconds = "sinceSeconds"
	LogsSinceTime    = "sinceTime"
	LogsLimitBytes   = "limitBytes"
	LogsTimestamps   = "timestamps"
	LogsPrevious     = "previous"
)

// LogsNotRunHeader is "true" on GetLogsPath's answer 400 to a container that
// the job does not run for the rank asked: one its PodSet's template lacks
// once the owner's annotations are merged and the init containers that
// DisableOffloadInitContainersAnnotation names are dropped. The virtual node
// answers it with an empty log when the pod has the container.
const LogsNotRunHeader = "X-Kueue-Offload-Not-Run"

// SessionHeader carries the Workload UID on every call to the interLink API
// server, for tracing.
const SessionHeader = "InterLink-Http-Session"

// IndependentPodsAnnotation, set to "true" on the owner, runs a Workload of several
// pods as one job per pod instead of one allocation. The offload controller
// forwards it in the OffloadRequest's ownerAnnotations like the owner's other
// annotations.
const IndependentPodsAnnotation = "offload.interlink.eu/independent-pods"

// ServiceAccountTokenAnnotation, set to "true" on the owner, keeps the token of the
// API server's own kube-api-access-* volume, which a plain pod carries, for a job
// that calls the cluster's API (a pipeline step's launcher). Without it, and unless
// the executor's AutomountServiceAccountToken is set, that token never leaves the
// cluster.
const ServiceAccountTokenAnnotation = "offload.interlink.eu/service-account-token"

// DisableOffloadInitContainersAnnotation names, comma separated, init containers
// of the template that the job does not run, as the virtual kubelet reads it. The
// virtual kubelet runs them on the cluster, in the pod's shadow; here they run
// nowhere, since the pod never leaves its gate.
const DisableOffloadInitContainersAnnotation = "interlink.eu/disable-offload-init-containers"

// DisabledInitContainers is the set of init containers that annotations name in
// DisableOffloadInitContainersAnnotation.
func DisabledInitContainers(annotations map[string]string) map[string]bool {
	names := map[string]bool{}
	for _, name := range strings.Split(annotations[DisableOffloadInitContainersAnnotation], ",") {
		if name = strings.TrimSpace(name); name != "" {
			names[name] = true
		}
	}
	return names
}
