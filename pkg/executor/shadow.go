package executor

import (
	"context"

	"k8s.io/client-go/kubernetes"

	"github.com/interlink-hq/kueue-offload/pkg/shadow"
)

// ShadowSpec is what the shadow of a workload is rendered from.
type ShadowSpec = shadow.Spec

// ShadowRef names the objects of a shadow.
type ShadowRef = shadow.Ref

// ShadowManager creates and removes the shadow of a workload: the pod that
// carries its tunnels.
type ShadowManager interface {
	// Ensure creates or updates the shadow for spec. Idempotent; called on every
	// poll once the job runs.
	Ensure(ctx context.Context, spec ShadowSpec) (ShadowRef, error)
	// Delete removes every object labelled for this workload. Idempotent.
	Delete(ctx context.Context, workloadUID string) error
}

var _ ShadowManager = shadow.Manager(nil)

// noopShadowManager is the manager when shadows are off.
type noopShadowManager struct{}

func (noopShadowManager) Ensure(context.Context, ShadowSpec) (ShadowRef, error) {
	return ShadowRef{}, nil
}

func (noopShadowManager) Delete(context.Context, string) error { return nil }

// shadowConfig is the Shadow block as the shadow package reads it.
func (c Config) shadowConfig() shadow.Config {
	s := c.Shadow
	return shadow.Config{
		Image:               s.Image,
		LoginHost:           s.LoginHost,
		User:                s.User,
		Port:                s.Port,
		KeySecret:           s.KeySecret,
		KeySecretKey:        s.KeySecretKey,
		Kerberos:            s.Kerberos,
		KnownHostsConfigMap: s.KnownHostsConfigMap,
		NodeHostKeys:        s.NodeHostKeys,
		ForwardTarget:       s.ForwardTarget,
		ForwardMode:         s.ForwardMode,
		ExecConnectCommand:  s.ExecConnectCommand,
		NodeWaitTimeout:     s.NodeWaitTimeout,
		Reverse:             s.Reverse,
	}
}

// NewShadowManager returns the manager of the shadows in the executor's namespace,
// or the reason the Shadow block cannot render one.
func NewShadowManager(kube kubernetes.Interface, c Config) (ShadowManager, error) {
	cfg := c.shadowConfig()
	if err := shadow.NormalizeConfig(&cfg); err != nil {
		return nil, err
	}
	return shadow.NewManager(kube, c.Executor.Namespace, cfg), nil
}
