package kube

import "encoding/json"

// The objects carry only the fields Matriarch reads or writes, with the API's own JSON names.

type Labels map[string]string

type TypeMeta struct {
	APIVersion string `json:"apiVersion,omitempty"`
	Kind       string `json:"kind,omitempty"`
}

type Meta struct {
	Name              string            `json:"name,omitempty"`
	GenerateName      string            `json:"generateName,omitempty"`
	Namespace         string            `json:"namespace,omitempty"`
	UID               string            `json:"uid,omitempty"`
	ResourceVersion   string            `json:"resourceVersion,omitempty"`
	Labels            Labels            `json:"labels,omitempty"`
	Annotations       map[string]string `json:"annotations,omitempty"`
	CreationTimestamp string            `json:"creationTimestamp,omitempty"`
	DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
	OwnerReferences   []OwnerReference  `json:"ownerReferences,omitempty"`
}

// OwnerReference lets Kubernetes delete an object once its owner is deleted.
type OwnerReference struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Name       string `json:"name"`
	UID        string `json:"uid"`
	Controller *bool  `json:"controller,omitempty"`
	// BlockOwnerDeletion is kept as read, so a list of owners written back loses nothing.
	BlockOwnerDeletion *bool `json:"blockOwnerDeletion,omitempty"`
}

type Pod struct {
	TypeMeta
	Meta   Meta      `json:"metadata"`
	Spec   PodSpec   `json:"spec"`
	Status PodStatus `json:"status,omitzero"`
}

type PodSpec struct {
	Hostname                      string                     `json:"hostname,omitempty"`
	Subdomain                     string                     `json:"subdomain,omitempty"`
	NodeName                      string                     `json:"nodeName,omitempty"`
	ServiceAccountName            string                     `json:"serviceAccountName,omitempty"`
	AutomountServiceAccountToken  *bool                      `json:"automountServiceAccountToken,omitempty"`
	EnableServiceLinks            *bool                      `json:"enableServiceLinks,omitempty"`
	ShareProcessNamespace         *bool                      `json:"shareProcessNamespace,omitempty"`
	RestartPolicy                 string                     `json:"restartPolicy,omitempty"`
	TerminationGracePeriodSeconds *int64                     `json:"terminationGracePeriodSeconds,omitempty"`
	SecurityContext               *PodSecurityContext        `json:"securityContext,omitempty"`
	InitContainers                []Container                `json:"initContainers,omitempty"`
	Containers                    []Container                `json:"containers"`
	Volumes                       []Volume                   `json:"volumes,omitempty"`
	TopologySpreadConstraints     []TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`
}

type PodSecurityContext struct {
	RunAsUser      *int64          `json:"runAsUser,omitempty"`
	RunAsGroup     *int64          `json:"runAsGroup,omitempty"`
	FSGroup        *int64          `json:"fsGroup,omitempty"`
	RunAsNonRoot   *bool           `json:"runAsNonRoot,omitempty"`
	SeccompProfile *SeccompProfile `json:"seccompProfile,omitempty"`
}

type SeccompProfile struct {
	Type string `json:"type"`
}

type SecurityContext struct {
	AllowPrivilegeEscalation *bool         `json:"allowPrivilegeEscalation,omitempty"`
	Capabilities             *Capabilities `json:"capabilities,omitempty"`
}

type Capabilities struct {
	Drop []string `json:"drop,omitempty"`
}

type Container struct {
	Name            string           `json:"name"`
	Image           string           `json:"image"`
	Command         []string         `json:"command,omitempty"`
	Args            []string         `json:"args,omitempty"`
	Env             []EnvVar         `json:"env,omitempty"`
	Ports           []Port           `json:"ports,omitempty"`
	VolumeMounts    []VolumeMount    `json:"volumeMounts,omitempty"`
	ReadinessProbe  *Probe           `json:"readinessProbe,omitempty"`
	Resources       *Resources       `json:"resources,omitempty"`
	SecurityContext *SecurityContext `json:"securityContext,omitempty"`
}

type EnvVar struct {
	Name      string        `json:"name"`
	Value     string        `json:"value,omitempty"`
	ValueFrom *EnvVarSource `json:"valueFrom,omitempty"`
}

type EnvVarSource struct {
	FieldRef *FieldRef `json:"fieldRef,omitempty"`
}

type FieldRef struct {
	FieldPath string `json:"fieldPath"`
}

type Port struct {
	Name          string `json:"name,omitempty"`
	ContainerPort int32  `json:"containerPort,omitempty"`
	Port          int32  `json:"port,omitempty"`
	TargetPort    int32  `json:"targetPort,omitempty"`
}

type VolumeMount struct {
	Name      string `json:"name"`
	MountPath string `json:"mountPath"`
	ReadOnly  bool   `json:"readOnly,omitempty"`
}

type Probe struct {
	HTTPGet          *HTTPGetAction `json:"httpGet,omitempty"`
	PeriodSeconds    int32          `json:"periodSeconds,omitempty"`
	TimeoutSeconds   int32          `json:"timeoutSeconds,omitempty"`
	FailureThreshold int32          `json:"failureThreshold,omitempty"`
}

type HTTPGetAction struct {
	Path string `json:"path"`
	Port int32  `json:"port"`
}

type Volume struct {
	Name                  string           `json:"name"`
	PersistentVolumeClaim *ClaimVolume     `json:"persistentVolumeClaim,omitempty"`
	Secret                *SecretVolume    `json:"secret,omitempty"`
	ConfigMap             *ConfigMapVolume `json:"configMap,omitempty"`
	EmptyDir              *struct{}        `json:"emptyDir,omitempty"`
}

type ClaimVolume struct {
	ClaimName string `json:"claimName"`
}

type SecretVolume struct {
	SecretName  string `json:"secretName"`
	DefaultMode *int32 `json:"defaultMode,omitempty"`
}

type ConfigMapVolume struct {
	Name string `json:"name"`
}

type TopologySpreadConstraint struct {
	MaxSkew           int32         `json:"maxSkew"`
	TopologyKey       string        `json:"topologyKey"`
	WhenUnsatisfiable string        `json:"whenUnsatisfiable"`
	LabelSelector     LabelSelector `json:"labelSelector"`
}

type LabelSelector struct {
	MatchLabels      Labels                     `json:"matchLabels"`
	MatchExpressions []LabelSelectorRequirement `json:"matchExpressions,omitempty"`
}

type LabelSelectorRequirement struct {
	Key      string   `json:"key"`
	Operator string   `json:"operator"`
	Values   []string `json:"values,omitempty"`
}

type PodStatus struct {
	Phase string `json:"phase,omitempty"`
	// Reason and Message say why a pod ended that Kubernetes ended, as when it evicts one.
	Reason     string         `json:"reason,omitempty"`
	Message    string         `json:"message,omitempty"`
	PodIP      string         `json:"podIP,omitempty"`
	Conditions []PodCondition `json:"conditions,omitempty"`
	// ContainerStatuses are those of the containers, not of the init containers.
	ContainerStatuses []ContainerStatus `json:"containerStatuses,omitempty"`
}

type ContainerStatus struct {
	Name         string         `json:"name"`
	RestartCount int            `json:"restartCount,omitempty"`
	State        ContainerState `json:"state,omitzero"`
	LastState    ContainerState `json:"lastState,omitzero"`
}

// ContainerState is the one of running, waiting and terminated that holds, or none.
type ContainerState struct {
	Running    *struct{}            `json:"running,omitempty"`
	Waiting    *ContainerWaiting    `json:"waiting,omitempty"`
	Terminated *ContainerTerminated `json:"terminated,omitempty"`
}

type ContainerWaiting struct {
	Reason  string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
}

// ContainerTerminated carries the container's exit code and its termination message.
type ContainerTerminated struct {
	ExitCode int32  `json:"exitCode"`
	Reason   string `json:"reason,omitempty"`
	Message  string `json:"message,omitempty"`
}

type PodCondition struct {
	Type    string `json:"type"`
	Status  string `json:"status"`
	Reason  string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
}

// Claim is a PersistentVolumeClaim: one data disk.
type Claim struct {
	TypeMeta
	Meta   Meta        `json:"metadata"`
	Spec   ClaimSpec   `json:"spec"`
	Status ClaimStatus `json:"status,omitzero"`
}

type ClaimSpec struct {
	AccessModes      []string  `json:"accessModes"`
	StorageClassName *string   `json:"storageClassName,omitempty"`
	Resources        Resources `json:"resources"`
}

type Resources struct {
	Requests map[string]string `json:"requests"`
	Limits   map[string]string `json:"limits,omitempty"`
}

type ClaimStatus struct {
	Phase string `json:"phase,omitempty"`
}

type Service struct {
	TypeMeta
	Meta Meta        `json:"metadata"`
	Spec ServiceSpec `json:"spec"`
}

type ServiceSpec struct {
	Type                     string `json:"type,omitempty"`
	ExternalName             string `json:"externalName,omitempty"`
	ClusterIP                string `json:"clusterIP,omitempty"`
	Selector                 Labels `json:"selector,omitempty"`
	Ports                    []Port `json:"ports,omitempty"`
	PublishNotReadyAddresses bool   `json:"publishNotReadyAddresses,omitempty"`
	TrafficDistribution      string `json:"trafficDistribution,omitempty"`
}

// PodDisruptionBudget limits what Kubernetes itself may evict at once; MinAvailable and MaxUnavailable are each a number or a percentage, and only one is set.
type PodDisruptionBudget struct {
	TypeMeta
	Meta Meta       `json:"metadata"`
	Spec BudgetSpec `json:"spec"`
}

type BudgetSpec struct {
	MinAvailable   json.RawMessage `json:"minAvailable,omitempty"`
	MaxUnavailable json.RawMessage `json:"maxUnavailable,omitempty"`
	Selector       LabelSelector   `json:"selector"`
}

type Secret struct {
	TypeMeta
	Meta Meta              `json:"metadata"`
	Type string            `json:"type,omitempty"`
	Data map[string][]byte `json:"data,omitempty"`
}

type ConfigMap struct {
	TypeMeta
	Meta Meta              `json:"metadata"`
	Data map[string]string `json:"data"`
}

type Event struct {
	TypeMeta
	Meta           Meta      `json:"metadata"`
	InvolvedObject ObjectRef `json:"involvedObject"`
	Type           string    `json:"type"`
	Reason         string    `json:"reason"`
	Message        string    `json:"message"`
	FirstTimestamp string    `json:"firstTimestamp,omitempty"`
	LastTimestamp  string    `json:"lastTimestamp,omitempty"`
	Count          int32     `json:"count,omitempty"`
	Source         struct {
		Component string `json:"component,omitempty"`
	} `json:"source"`
}

type ObjectRef struct {
	APIVersion string `json:"apiVersion,omitempty"`
	Kind       string `json:"kind"`
	Name       string `json:"name"`
	Namespace  string `json:"namespace,omitempty"`
	UID        string `json:"uid,omitempty"`
}

// Certificate is cert-manager's: it keeps SecretName holding a key and a certificate from IssuerRef, with the issuer's ca.crt.
type Certificate struct {
	TypeMeta
	Meta   Meta              `json:"metadata"`
	Spec   CertificateSpec   `json:"spec"`
	Status CertificateStatus `json:"status,omitzero"`
}

type CertificateSpec struct {
	SecretName     string                 `json:"secretName"`
	SecretTemplate *SecretTemplate        `json:"secretTemplate,omitempty"`
	IssuerRef      IssuerRef              `json:"issuerRef"`
	CommonName     string                 `json:"commonName,omitempty"`
	Subject        *CertificateSubject    `json:"subject,omitempty"`
	DNSNames       []string               `json:"dnsNames,omitempty"`
	Usages         []string               `json:"usages,omitempty"`
	Duration       string                 `json:"duration,omitempty"`
	RenewBefore    string                 `json:"renewBefore,omitempty"`
	PrivateKey     *CertificatePrivateKey `json:"privateKey,omitempty"`
}

type CertificateSubject struct {
	Organizations       []string `json:"organizations,omitempty"`
	OrganizationalUnits []string `json:"organizationalUnits,omitempty"`
}

// SecretTemplate is the labels and annotations cert-manager puts on the Secret it keeps.
type SecretTemplate struct {
	Labels      Labels            `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

type IssuerRef struct {
	Name  string `json:"name"`
	Kind  string `json:"kind,omitempty"`
	Group string `json:"group,omitempty"`
}

type CertificatePrivateKey struct {
	Algorithm      string `json:"algorithm,omitempty"`
	Size           int    `json:"size,omitempty"`
	RotationPolicy string `json:"rotationPolicy,omitempty"`
}

type CertificateStatus struct {
	Conditions []CertificateCondition `json:"conditions,omitempty"`
}

type CertificateCondition struct {
	Type    string `json:"type"`
	Status  string `json:"status"`
	Reason  string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
}
