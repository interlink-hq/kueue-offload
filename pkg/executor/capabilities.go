package executor

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/containerd/containerd/log"

	"github.com/matbun/kueue-offload/pkg/executorapi"
)

// CapabilityPodGroupCreate is listed in a plugin's ping answer when it takes the
// pods of one pod group in a single /createPodGroup call, in rank order, and
// submits them as one job (backends.md 3.2).
const CapabilityPodGroupCreate = "pod-group-create"

// CapabilityEstimate is listed in a plugin's ping answer when it answers
// /estimate: when the site would start a job of a given shape if it were
// submitted now.
const CapabilityEstimate = "estimate"

// capabilitiesInterval is how often the executor reads the plugin's capabilities
// again.
var capabilitiesInterval = 5 * time.Minute

// podGroup reports whether the request's members run as one Kueue pod group:
// more than one, or one whose head names a site launcher, which the plugin
// starts only for a pod group; and not marked independent.
func podGroup(req jobRequest) bool {
	n := workloadMembers(req)
	return (n > 1 || (n == 1 && headLauncher(req) != "")) && !independentPods(req)
}

// independentPods reports whether every PodSet's template carries
// offload.interlink.eu/independent-pods: "true", which the owner's annotation
// gives them: one job per member.
func independentPods(req jobRequest) bool {
	for _, ps := range req.PodSets {
		if strings.TrimSpace(ps.Template.Annotations[executorapi.IndependentPodsAnnotation]) != "true" {
			return false
		}
	}
	return len(req.PodSets) > 0
}

// ping asks the API server for the plugin's ping and keeps what it answered: the
// health that /healthz reports and the plugin's capabilities.
func (d *Executor) ping(ctx context.Context) error {
	caps, err := d.InterLink.Ping(ctx)
	if err != nil {
		return err
	}
	d.healthMu.Lock()
	defer d.healthMu.Unlock()
	d.healthyUntil = time.Now().Add(healthTTL)
	if !d.capsKnown || !slices.Equal(caps, d.caps) {
		log.L.Infof("executor: the plugin lists capabilities %v", caps)
	}
	d.caps, d.capsKnown = caps, true
	return nil
}

// WatchCapabilities reads the plugin's capabilities now and every
// capabilitiesInterval until ctx ends (backends.md 3.1). A failed read keeps
// the last answer.
func (d *Executor) WatchCapabilities(ctx context.Context) {
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		if err := d.ping(pingCtx); err != nil && ctx.Err() == nil {
			log.L.Warning("executor: cannot read the plugin's capabilities: ", err)
		}
		cancel()
		select {
		case <-ctx.Done():
			return
		case <-time.After(capabilitiesInterval):
		}
	}
}

// pluginCapabilities returns the capabilities of the last ping answer, and asks
// for one when there was none yet.
func (d *Executor) pluginCapabilities(ctx context.Context) ([]string, *refusal) {
	d.healthMu.Lock()
	caps, known := d.caps, d.capsKnown
	d.healthMu.Unlock()
	if known {
		return caps, nil
	}
	if err := d.ping(ctx); err != nil {
		return nil, unreachableError("asking the plugin for its capabilities: %v", err)
	}
	d.healthMu.Lock()
	defer d.healthMu.Unlock()
	return d.caps, nil
}

// checkShape refuses a pod group the plugin cannot run as one allocation
// (backends.md 3.5): its ranks would start as separate jobs, possibly hours
// apart, each holding its allocation while it waits for the others. A single pod
// that names no site launcher and independent pods run on any plugin.
func (d *Executor) checkShape(ctx context.Context, req jobRequest) *refusal {
	if !podGroup(req) {
		return nil
	}
	caps, aerr := d.pluginCapabilities(ctx)
	if aerr != nil {
		return aerr
	}
	if slices.Contains(caps, CapabilityPodGroupCreate) {
		return nil
	}
	if workloadMembers(req) == 1 {
		return permanentError("the workload names site launcher %q, which runs only a pod group, but the site's plugin does not list capability %q",
			headLauncher(req), CapabilityPodGroupCreate)
	}
	return permanentError("the workload's %d pods run as one allocation, but the site's plugin does not list capability %q; "+
		"annotate the owner with %s: \"true\" to run one job per pod", workloadMembers(req), CapabilityPodGroupCreate, executorapi.IndependentPodsAnnotation)
}

// estimates reports whether the plugin answers /estimate: not when its
// capabilities cannot be read, an API server that cannot be reached, which the
// create that follows reports.
func (d *Executor) estimates(ctx context.Context) bool {
	caps, aerr := d.pluginCapabilities(ctx)
	return aerr == nil && slices.Contains(caps, CapabilityEstimate)
}
