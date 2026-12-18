package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

// AccountLabel on a ClusterQueue names the site account its Workloads are
// charged to. The membership controller sets it on the ClusterQueues it makes.
const AccountLabel = "hpc.interlink.eu/account"

// OffloadConfigSpec holds the parameters of the AdmissionChecks with
// controllerName interlink.eu/offload that name it. One offload controller
// serves every such check and reads each check's OffloadConfig separately.
// +kubebuilder:validation:XValidation:rule="has(self.executorService) || self.workers[0].matches('^[a-z0-9]([-a-z0-9]{0,38}[a-z0-9])?$')",message="without executorService the worker's name must be at most 40 lowercase letters, digits and '-': the default executorService kueue-offload-executor-<worker> is a Service name"
type OffloadConfigSpec struct {
	// workers names the OffloadWorkers the check may submit to. The check is
	// Active while one of them is. A check submits to one site until a
	// dispatcher chooses among several, so the list holds one name.
	// +listType=set
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=1
	// +kubebuilder:validation:items:MaxLength=253
	Workers []string `json:"workers"`

	// executorService is the name of the executor Service in every tenant
	// namespace, which the offload controller's virtual node reads job logs
	// from. The membership controller passes it to the executor template, which
	// names the executor's ServiceAccount after it too. Default:
	// kueue-offload-executor-<worker>, with the worker of workers, the only
	// ServiceAccount the admission policy lets write the status of that site's
	// OffloadRequests; the worker's name must then fit a Service name.
	// +optional
	ExecutorService string `json:"executorService,omitempty"`

	// executorPort is the port of the executor Service, on which the offload
	// controller's virtual node reads job logs.
	// +kubebuilder:default=8000
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +optional
	ExecutorPort int32 `json:"executorPort,omitempty"`

	// pollInterval is how often the offload controller looks at a Workload whose
	// OffloadRequest did not change.
	// +kubebuilder:default="15s"
	// +optional
	PollInterval *metav1.Duration `json:"pollInterval,omitempty"`

	// executorLostTimeout is how long an OffloadRequest may go without an
	// executor heartbeat before the check is set to Retry, as MultiKueue's
	// workerLostTimeout.
	// +kubebuilder:default="10m"
	// +optional
	ExecutorLostTimeout *metav1.Duration `json:"executorLostTimeout,omitempty"`

	// maxQueueTime is how long a submitted job may wait in the site's queue
	// before the check is set to Retry, which cancels it and lets Kueue requeue
	// the Workload, possibly on another flavor. Kueue puts no timeout on a
	// Pending check. Unset: no limit.
	// +optional
	MaxQueueTime *metav1.Duration `json:"maxQueueTime,omitempty"`

	// nodeLabels are more labels of the site's virtual node, for the cluster's
	// own conventions, such as the label its DaemonSets keep off virtual nodes by.
	// They never replace a label the controller sets on the node.
	// +optional
	NodeLabels map[string]string `json:"nodeLabels,omitempty"`

	// retryStrategy bounds the new attempts after a job is lost: cancelled on
	// the site, behind an executor without a heartbeat for executorLostTimeout,
	// or queued for longer than maxQueueTime. Each loss sets the check to Retry
	// with requeueAfterSeconds from Kueue's backoff, backoffBaseSeconds doubled
	// per retry up to backoffMaxSeconds, and Kueue requeues the Workload after
	// that delay. The retries are counted by the OffloadRequest's attempt; once
	// backoffLimitCount retries were spent the check is Rejected, and 0 rejects
	// at the first loss. A job that ran and failed is not retried, and a submit
	// the executor refuses for now (a submit limit, an unreachable site) keeps
	// the check Pending with the quota. The type and its defaults are
	// ProvisioningRequestConfig's.
	// +kubebuilder:default={backoffLimitCount:3,backoffBaseSeconds:60,backoffMaxSeconds:1800}
	// +optional
	RetryStrategy *kueue.ProvisioningRequestRetryStrategy `json:"retryStrategy,omitempty"`

	// flavors maps a ResourceFlavor name to the batch queue its quota stands for,
	// as annotations the backend's plugin reads (for Slurm, the sbatch flags in
	// slurm-job.vk.io/flags). A project with several queues on one machine (say a
	// debug, a production and an interactive QOS) has one flavor each, and the
	// flavor Kueue assigns decides where the job is submitted: on the project's
	// ClusterQueue of every flavor, the first with room; on the ClusterQueue of
	// one of membership.queues, only that queue's flavors. A PodSet none of whose
	// admitted flavors is listed is rejected: its job would carry no account.
	// +optional
	Flavors map[string]FlavorTarget `json:"flavors,omitempty"`

	// membership configures the membership sync controller for this site.
	// +optional
	Membership *Membership `json:"membership,omitempty"`
}

// FlavorTarget is the batch queue a ResourceFlavor stands for.
type FlavorTarget struct {
	// annotations are added to every member pod of a PodSet admitted on this
	// flavor. Each value is a Go text/template executed with .Account (the
	// ClusterQueue's account label), .MaxExecSeconds (the job's wall time: the
	// Workload's maximumExecutionTimeSeconds, else the annotation
	// interlink.eu/time-limit, 0 when neither is set) and .MaxExecMinutes (the
	// same in minutes, rounded up, and one more when it is Kueue's and the
	// flavor's maxExecutionTimeSeconds leaves room, so that Kueue's own
	// deactivation ends the job first). The executor appends each value to the
	// template's own value for that key, after a space, and never parses it, for
	// example
	// slurm-job.vk.io/flags: "--account={{.Account}} --qos=prod{{with .MaxExecMinutes}} --time={{.}}{{end}}".
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`

	// maxExecutionTimeSeconds is the longest wall time a job may ask for on this
	// flavor, the limit of the batch queue it stands for. A Workload asking for
	// more, through its maximumExecutionTimeSeconds or interlink.eu/time-limit,
	// is rejected: Kueue cannot choose a flavor by time, and the queue would hold
	// or refuse the job. Unset: no limit.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxExecutionTimeSeconds *int32 `json:"maxExecutionTimeSeconds,omitempty"`
}

// Membership holds the settings of the membership sync controller.
type Membership struct {
	// slurmCluster is the value of the cluster column of the associations that
	// belong to this site. Rows of other clusters are ignored.
	// +kubebuilder:validation:MinLength=1
	SlurmCluster string `json:"slurmCluster"`

	// associations holds the output of
	// sacctmgr --parsable2 --noheader show assoc format=cluster,account,user.
	// Rows with an empty user are account rows and are skipped. Every ConfigMap
	// of the controller's namespace labelled hpc.interlink.eu/associations=<site>
	// adds the rows of its key associations, in the same format; a row in
	// several of them counts once.
	Associations ConfigMapKeyRef `json:"associations"`

	// executorTemplate holds a Go text/template that renders the executor objects
	// of one tenant namespace as multi-document YAML. It may produce only
	// namespaced objects. Unset means no executor objects are rendered.
	// The key is the template. The other keys of that ConfigMap whose names end
	// in .tpl.yaml are templates of their own name, for
	// {{ template "<key>" . }}, and file "<key>" returns a key's content as it
	// is, for example {{ file "known_hosts" | toJson }}.
	// +optional
	ExecutorTemplate *ConfigMapKeyRef `json:"executorTemplate,omitempty"`

	// executorImage is passed to the executor template as .Image.
	// +optional
	ExecutorImage string `json:"executorImage,omitempty"`

	// offboardTemplate holds a Go text/template, executed with the data of
	// executorTemplate, that renders as multi-document YAML the Jobs to run in a
	// namespace that left the site, once it has no OffloadRequest of the site
	// left: for example one that removes the tenant's directories on the site.
	// When they succeed, the controller deletes the objects it made for the
	// namespace and the site; the Secrets the tenant made stay, so that adding
	// the namespace back restores it. Unset: the objects are deleted without
	// running anything. As in executorTemplate, the key is the template, the
	// other *.tpl.yaml keys of that ConfigMap are templates of their own name,
	// and file "<key>" returns a key's content.
	// +optional
	OffboardTemplate *ConfigMapKeyRef `json:"offboardTemplate,omitempty"`

	// namespaceLabels are added to every member namespace of the site, for
	// example the label that Kueue's managedJobsNamespaceSelector selects, so
	// that Kueue manages the jobs of every tenant. A namespace that stops being
	// a member loses only those the controller added, not one it already had.
	// +optional
	NamespaceLabels map[string]string `json:"namespaceLabels,omitempty"`

	// cohort is the site's Kueue Cohort, the parent of the Cohort of each of its
	// projects, <site>-<account>-project. Unset means the site name.
	// +optional
	Cohort string `json:"cohort,omitempty"`

	// admissionCheck is the AdmissionCheck every ClusterQueue of the site
	// carries. Unset means the site name.
	// +optional
	AdmissionCheck string `json:"admissionCheck,omitempty"`

	// defaultProjectQuota is the quota of a project that has no ProjectQuota:
	// the resourceGroups of its project Cohort.
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=16
	// +optional
	DefaultProjectQuota []kueue.ResourceGroup `json:"defaultProjectQuota,omitempty"`

	// queues are the batch queues a member picks by name. Each project gets,
	// next to its ClusterQueue <site>-<account> of every flavor of its quota,
	// one ClusterQueue <site>-<account>-<name> per queue with only the queue's
	// flavors, and each member namespace a LocalQueue of each. All of them
	// borrow the project's quota from its Cohort, so the queues of a project
	// share one quota. Each flavor must be listed in flavors. A queue none of
	// whose flavors has quota on the site (defaultProjectQuota or a
	// ProjectQuota of the site) is skipped with a Warning event.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	// +optional
	Queues []MembershipQueue `json:"queues,omitempty"`

	// admissionFairSharing sets admissionScope.admissionMode
	// UsageBasedAdmissionFairSharing on every ClusterQueue of the site, so that
	// Kueue admits first, within one ClusterQueue, the Workloads of the
	// LocalQueue with the least recent usage: the members of a project take
	// turns on its queues. It takes effect only with admissionFairSharing in
	// Kueue's configuration.
	// +optional
	AdmissionFairSharing bool `json:"admissionFairSharing,omitempty"`

	// syncInterval is how often the memberships are synchronised when
	// nothing changed.
	// +kubebuilder:default="15m"
	// +optional
	SyncInterval *metav1.Duration `json:"syncInterval,omitempty"`
}

// MembershipQueue is one batch queue of a site, named after the flavors it
// admits on.
type MembershipQueue struct {
	// name ends the names of the queue's ClusterQueues and LocalQueues,
	// <site>-<account>-<name>. "all" and "project" are reserved.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:XValidation:rule="self != 'all' && self != 'project'",message="all and project are reserved"
	Name string `json:"name"`

	// flavors are the ResourceFlavors the queue admits on.
	// +listType=set
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	Flavors []kueue.ResourceFlavorReference `json:"flavors"`
}

// ConfigMapKeyRef selects one key of a ConfigMap. The membership controller
// reads ConfigMaps only in its own namespace.
type ConfigMapKeyRef struct {
	// +kubebuilder:validation:MinLength=1
	Namespace string `json:"namespace"`
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	Key string `json:"key"`
}

// OffloadConfigStatus counts the memberships of the site, as its membership
// controller found them at the end of its last pass.
type OffloadConfigStatus struct {
	// members is the number of namespaces that hold a membership of the site.
	// +optional
	Members *int32 `json:"members,omitempty"`

	// leaving is the number of namespaces that left the site and are not
	// offboarded yet: a job of theirs at the site has not ended, or their
	// offboard Jobs or the controller's objects in them are still there. With
	// members and leaving at 0 the site has no tenant left, and the controller
	// has deleted its ClusterQueues and Cohorts.
	// +optional
	Leaving *int32 `json:"leaving,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Workers",type=string,JSONPath=`.spec.workers`
// +kubebuilder:printcolumn:name="Poll",type=string,JSONPath=`.spec.pollInterval`
// +kubebuilder:printcolumn:name="Members",type=integer,JSONPath=`.status.members`
// +kubebuilder:printcolumn:name="Leaving",type=integer,JSONPath=`.status.leaving`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// OffloadConfig holds the parameters of an offload AdmissionCheck and, for the
// membership controller of its site, the membership settings.
type OffloadConfig struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   OffloadConfigSpec   `json:"spec,omitempty"`
	Status OffloadConfigStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// OffloadConfigList is a list of OffloadConfig.
type OffloadConfigList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []OffloadConfig `json:"items"`
}

// ExecutorServicePrefix followed by the worker's name is the default
// executorService.
const ExecutorServicePrefix = "kueue-offload-executor-"

// ExecutorServiceName is spec.executorService, or its default.
func (c *OffloadConfig) ExecutorServiceName() string {
	if c.Spec.ExecutorService != "" || len(c.Spec.Workers) == 0 {
		return c.Spec.ExecutorService
	}
	return ExecutorServicePrefix + c.Spec.Workers[0]
}

func init() {
	SchemeBuilder.Register(&OffloadConfig{}, &OffloadConfigList{})
}
