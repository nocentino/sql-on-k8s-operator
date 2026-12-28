/*
Copyright 2026 Anthony Nocentino

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as published by
the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.
*/

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// AvailabilityMode specifies synchronous or asynchronous replication for an AG replica.
// +kubebuilder:validation:Enum=SynchronousCommit;AsynchronousCommit
type AvailabilityMode string

const (
	SynchronousCommit  AvailabilityMode = "SynchronousCommit"
	AsynchronousCommit AvailabilityMode = "AsynchronousCommit"
)

// FailoverMode specifies how failover is performed.
// +kubebuilder:validation:Enum=Automatic;Manual
type FailoverMode string

const (
	FailoverModeAutomatic FailoverMode = "Automatic"
	FailoverModeManual    FailoverMode = "Manual"
)

// AGClusterType specifies the SQL Server cluster type for the Availability Group.
// +kubebuilder:validation:Enum=NONE;EXTERNAL
type AGClusterType string

const (
	// AGClusterTypeNone is the original read-scale mode. All failover must be manual.
	AGClusterTypeNone AGClusterType = "NONE"
	// AGClusterTypeExternal designates the operator as the external cluster manager.
	// It enables clean planned failover and automatic unplanned failover (ALTER AG FAILOVER)
	// to synchronous replicas when the primary pod becomes unhealthy.
	AGClusterTypeExternal AGClusterType = "EXTERNAL"
)

// UnavailableSecondaryPolicy decides what happens to writes while a synchronous secondary is unavailable.
// +kubebuilder:validation:Enum=BlockWrites;AllowWrites
type UnavailableSecondaryPolicy string

const (
	BlockWrites UnavailableSecondaryPolicy = "BlockWrites"
	AllowWrites UnavailableSecondaryPolicy = "AllowWrites"
)

// AutomaticFailoverSpec configures the operator's automatic unplanned-failover behaviour.
// Only meaningful when ClusterType is EXTERNAL.
type AutomaticFailoverSpec struct {
	// Enabled controls whether the operator will automatically promote a synchronous
	// secondary when the primary pod is continuously NotReady for FailoverThresholdSeconds.
	// +kubebuilder:default=true
	Enabled bool `json:"enabled"`

	// FailoverThresholdSeconds is how long (in seconds) the primary pod must be
	// continuously NotReady before the operator triggers an automatic failover.
	// Minimum 10 seconds. Defaults to 30 seconds.
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=10
	FailoverThresholdSeconds int32 `json:"failoverThresholdSeconds,omitempty"`

	// HealthThreshold controls how sensitive the automatic failover is to SQL Server
	// internal health degradation detected by sp_server_diagnostics, independently of
	// whether the pod itself is Kubernetes-Ready. Matches Microsoft's mssql-server-ha
	// health level constants:
	//
	//   system           — trigger only on OS/scheduler-level errors (default; equivalent
	//                      to Microsoft's ServerCriticalError threshold)
	//   resource         — also trigger on buffer-pool/memory-pressure errors
	//   query_processing — also trigger on worker-deadlock/long-running-query errors
	//                      (most sensitive; equivalent to ServerAnyQualifiedError)
	//
	// When the primary pod is K8s-Ready but sp_server_diagnostics reports a failure at
	// or beyond this threshold, the operator treats the pod as degraded and starts the
	// failover timer just as if the pod had become NotReady.
	// +kubebuilder:default=system
	// +kubebuilder:validation:Enum=system;resource;query_processing
	// +optional
	HealthThreshold string `json:"healthThreshold,omitempty"`
}

// AGReplicaSpec defines the desired state of one AG replica.
type AGReplicaSpec struct {
	// Name is the hostname / pod name suffix for this replica (e.g. primary, secondary-1).
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// AvailabilityMode controls synchronous or asynchronous commit.
	// +kubebuilder:default=SynchronousCommit
	AvailabilityMode AvailabilityMode `json:"availabilityMode,omitempty"`

	// FailoverMode controls automatic or manual failover.
	// +kubebuilder:default=Automatic
	FailoverMode FailoverMode `json:"failoverMode,omitempty"`

	// ReadableSecondary enables secondary replicas to serve read queries.
	// +optional
	ReadableSecondary bool `json:"readableSecondary,omitempty"`
}

// ListenerSpec defines the AG listener configuration.
type ListenerSpec struct {
	// Name is the DNS name for the listener (used as the Kubernetes Service name).
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// Port is the TCP port the listener serves on. Defaults to 1433.
	// +kubebuilder:default=1433
	Port int32 `json:"port,omitempty"`

	// ServiceType controls how the listener is exposed.
	// ClusterIP exposes the listener inside the cluster only.
	// NodePort exposes the listener on each node's IP at a static port.
	// LoadBalancer provisions an external load balancer (cloud providers).
	// +kubebuilder:validation:Enum=ClusterIP;NodePort;LoadBalancer
	// +kubebuilder:default=ClusterIP
	ServiceType corev1.ServiceType `json:"serviceType,omitempty"`
}

// SQLServerAvailabilityGroupSpec defines the desired state of an Always On AG.
//
// Cross-field validation rules:
//   - automaticFailover requires clusterType EXTERNAL (the operator can only issue
//     ALTER AVAILABILITY GROUP FAILOVER when acting as the external cluster manager).
//   - failoverMode Automatic on any replica requires clusterType EXTERNAL (SQL Server
//     only honours Automatic failover mode when an external cluster manager is present).
//
// +kubebuilder:validation:XValidation:rule="!has(self.automaticFailover) || !self.automaticFailover.enabled || self.clusterType == 'EXTERNAL'",message="automaticFailover requires clusterType: EXTERNAL"
// +kubebuilder:validation:XValidation:rule="!self.replicas.exists(r, r.failoverMode == 'Automatic') || self.clusterType == 'EXTERNAL'",message="failoverMode Automatic on any replica requires clusterType: EXTERNAL"
// +kubebuilder:validation:XValidation:rule="!has(self.unavailableSecondaryPolicy) || self.unavailableSecondaryPolicy != 'AllowWrites' || self.clusterType == 'EXTERNAL'",message="unavailableSecondaryPolicy AllowWrites requires clusterType: EXTERNAL"
type SQLServerAvailabilityGroupSpec struct {
	// AGName is the name of the SQL Server Availability Group (T-SQL).
	// Must start with a letter or underscore and contain only letters, digits, and underscores.
	// This restriction prevents SQL injection via bracket-escaped identifiers in generated T-SQL.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:Pattern="^[A-Za-z_][A-Za-z0-9_]*$"
	AGName string `json:"agName"`

	// Image is the SQL Server container image for all replicas.
	// +kubebuilder:validation:Required
	// +kubebuilder:default="mcr.microsoft.com/mssql/server:2022-latest"
	Image string `json:"image"`

	// Edition is the SQL Server edition.
	// +kubebuilder:validation:Enum=Developer;Express;Standard;Enterprise;EnterpriseCore
	// +kubebuilder:default=Developer
	Edition string `json:"edition,omitempty"`

	// SAPasswordSecretRef references the Secret containing the SA_PASSWORD key.
	// +kubebuilder:validation:Required
	SAPasswordSecretRef corev1.SecretKeySelector `json:"saPasswordSecretRef"`

	// Replicas defines the set of AG replicas (primary + secondaries).
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=9
	Replicas []AGReplicaSpec `json:"replicas"`

	// Storage defines PVC settings shared by all replica pods.
	// +kubebuilder:validation:Required
	Storage SQLServerStorageSpec `json:"storage"`

	// MSSQLConf contains mssql.conf settings applied to all replicas.
	// hadr.hadrenabled is automatically set to 1.
	// +optional
	MSSQLConf map[string]string `json:"mssqlConf,omitempty"`

	// EndpointPort is the TCP port for the AG mirroring endpoint. Defaults to 5022.
	// +kubebuilder:default=5022
	// +optional
	EndpointPort int32 `json:"endpointPort,omitempty"`

	// ClusterType sets the SQL Server cluster type for the Availability Group.
	// NONE means read-scale only with fully manual failover.
	// EXTERNAL means the operator acts as the external cluster manager, enabling
	// clean planned failover and automatic unplanned failover to synchronous replicas.
	// +kubebuilder:validation:Enum=NONE;EXTERNAL
	// +kubebuilder:default=NONE
	// +optional
	ClusterType AGClusterType `json:"clusterType,omitempty"`

	// AutomaticFailover configures the operator's automatic unplanned-failover behaviour.
	// Only effective when ClusterType is EXTERNAL.
	// +optional
	AutomaticFailover *AutomaticFailoverSpec `json:"automaticFailover,omitempty"`

	// RequiredSynchronizedSecondariesToCommit sets the AG's
	// REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT option, the mechanism Pacemaker
	// uses on Linux to guarantee a zero-data-loss failover target always exists.
	//
	// When set to N, the primary will not acknowledge a commit until N synchronous
	// secondaries have hardened the log. This guarantees that when the primary
	// fails, at least N secondaries are SYNCHRONIZED and ALTER AG FAILOVER will
	// succeed instead of being rejected with error 41142.
	//
	// Trade-off: if fewer than N synchronous secondaries are available (e.g. they
	// are down or still seeding), the primary blocks writes until they recover.
	// For a 2-replica AG this means the surviving primary is read-only while its
	// partner is offline. With 3 synchronous replicas, N=1 is the recommended
	// setting. Must be <= (number of SynchronousCommit replicas - 1).
	//
	// Unset (default) leaves SQL Server's default of 0: writes never block, but
	// an unplanned failover can be blocked by 41142 if no secondary was fully
	// synchronized at the moment the primary failed. The operator enforces the
	// configured value on every reconcile once the AG is initialized.
	// +kubebuilder:validation:Minimum=0
	// +optional
	RequiredSynchronizedSecondariesToCommit *int32 `json:"requiredSynchronizedSecondariesToCommit,omitempty"`

	// UnavailableSecondaryPolicy decides what happens to writes while a synchronous secondary
	// is unavailable. BlockWrites (default) leaves the replica synchronous, so the primary can
	// stop confirming writes until it returns, most often in a 2-replica AG.
	//
	// AllowWrites makes the replica asynchronous after 30 seconds, unless fewer than
	// RequiredSynchronizedSecondariesToCommit others are connected, and synchronous again once it
	// has caught up. Until then it is never promoted: if the primary is lost for good in that
	// time, the writes confirmed since then are lost with it. Requires ClusterType EXTERNAL.
	// +optional
	UnavailableSecondaryPolicy UnavailableSecondaryPolicy `json:"unavailableSecondaryPolicy,omitempty"`

	// Listener configures the read-write AG listener Service.
	// The service selector is automatically updated to point only at the current primary replica.
	// +optional
	Listener *ListenerSpec `json:"listener,omitempty"`

	// ReadOnlyListener configures a separate read-only Service for readable secondary replicas.
	// The selector targets only pods that are currently in the SECONDARY role and have
	// readableSecondary: true in their replica spec.
	// ClientIP session affinity keeps each client connection pinned to the same replica
	// for the lifetime of the connection.
	// +optional
	ReadOnlyListener *ListenerSpec `json:"readOnlyListener,omitempty"`

	// Resources defines CPU and memory requests/limits for each replica.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// AcceptEULA must be "Y" to accept the SQL Server EULA.
	// +kubebuilder:validation:Enum=Y;y
	// +kubebuilder:default=Y
	AcceptEULA string `json:"acceptEula,omitempty"`

	// NodeSelector constrains all replica pods to nodes matching these labels.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations for all replica pods.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// Timezone sets the TZ environment variable on every replica (e.g. Europe/Berlin).
	// SQL Server uses it for GETDATE() and other local-time functions; the default is UTC.
	// Changing it restarts the replicas one at a time.
	// +optional
	Timezone string `json:"timezone,omitempty"`

	// AdditionalEnvVars are extra environment variables for every replica.
	// Variables managed by the operator (such as MSSQL_SA_PASSWORD and AG_NAME) are rejected.
	// Changing them restarts the replicas one at a time.
	// +optional
	AdditionalEnvVars []corev1.EnvVar `json:"additionalEnvVars,omitempty"`
}

// AGManagedEnvVars are set by the operator and cannot be overridden through AdditionalEnvVars.
var AGManagedEnvVars = []string{
	"ACCEPT_EULA", "MSSQL_PID", "MSSQL_AGENT_ENABLED", "AG_NAME", "SA_PASSWORD", "MSSQL_SA_PASSWORD", "MSSQL_TCP_PORT",
}

// AGReplicaStatus captures the observed state of a single replica.
type AGReplicaStatus struct {
	// Name is the replica pod name.
	Name string `json:"name"`

	// Role is the current AG role (PRIMARY, SECONDARY, RESOLVING).
	Role string `json:"role,omitempty"`

	// SynchronizationState reflects the current data synchronization state.
	SynchronizationState string `json:"synchronizationState,omitempty"`

	// Connected indicates whether this replica is connected to the primary.
	Connected bool `json:"connected,omitempty"`

	// LastSeenPrimary is the timestamp when this replica last saw a healthy primary.
	// +optional
	LastSeenPrimary *metav1.Time `json:"lastSeenPrimary,omitempty"`
}

// SQLServerAvailabilityGroupStatus defines the observed state of the AG.
type SQLServerAvailabilityGroupStatus struct {
	// Phase summarizes the overall lifecycle phase.
	// +optional
	Phase string `json:"phase,omitempty"`

	// PrimaryReplica is the name of the current primary replica pod.
	// +optional
	PrimaryReplica string `json:"primaryReplica,omitempty"`

	// InitializationComplete indicates whether the AG T-SQL bootstrap has completed.
	// +optional
	InitializationComplete bool `json:"initializationComplete,omitempty"`

	// ReplicaStatuses holds per-replica observed state.
	// +optional
	ReplicaStatuses []AGReplicaStatus `json:"replicaStatuses,omitempty"`

	// PrimaryNotReadySince records when the current primary pod first became NotReady.
	// The operator uses this timestamp together with AutomaticFailover.FailoverThresholdSeconds
	// to decide when to trigger an automatic unplanned failover.
	// Cleared when the primary recovers or after a successful failover.
	// +optional
	PrimaryNotReadySince *metav1.Time `json:"primaryNotReadySince,omitempty"`

	// BootstrapAttempts counts how many times the operator has dropped and
	// retried the AG bootstrap because secondaries failed to converge. After
	// maxBootstrapAttempts the operator stops retrying and surfaces a
	// BootstrapFailed condition so the loop cannot indefinitely drop and
	// recreate the AG. Reset to 0 when bootstrap succeeds.
	// +optional
	BootstrapAttempts int32 `json:"bootstrapAttempts,omitempty"`

	// PrimaryDiagsFailures counts consecutive sp_server_diagnostics probes
	// against the primary that failed (timeout, exec error). After
	// maxPrimaryDiagsFailures consecutive failures the operator treats the
	// primary as unhealthy even though the Kubernetes pod is still Ready --
	// catching "frozen primary" gray failures (SIGSTOP, kernel hang, scheduler
	// deadlock) where the TCP listener stays open but SQL Server cannot respond.
	// Reset to 0 on a successful probe.
	// +optional
	PrimaryDiagsFailures int32 `json:"primaryDiagsFailures,omitempty"`

	// RequiredSynchronizedSecondariesToCommit is the value of
	// REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT last observed on the primary.
	// Populated only when spec.requiredSynchronizedSecondariesToCommit is set.
	// +optional
	RequiredSynchronizedSecondariesToCommit *int32 `json:"requiredSynchronizedSecondariesToCommit,omitempty"`

	// DegradedReplicas are synchronous replicas that are asynchronous for now because they were
	// unavailable. They are not promoted until they have caught up.
	// +optional
	DegradedReplicas []string `json:"degradedReplicas,omitempty"`

	// Conditions represent the current state of the AG.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// AG phase constants
const (
	AGPhaseInitializing = "Initializing"
	AGPhaseRunning      = "Running"
	AGPhaseFailed       = "Failed"
	AGPhaseFailingOver  = "FailingOver"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=sqlag
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Primary",type=string,JSONPath=".status.primaryReplica"
// +kubebuilder:printcolumn:name="Init",type=boolean,JSONPath=".status.initializationComplete"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"

// SQLServerAvailabilityGroup is the Schema for the sqlserveravailabilitygroups API.
// It manages an Always On Availability Group across multiple SQL Server replicas.
type SQLServerAvailabilityGroup struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec SQLServerAvailabilityGroupSpec `json:"spec"`

	// +optional
	Status SQLServerAvailabilityGroupStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// SQLServerAvailabilityGroupList contains a list of SQLServerAvailabilityGroup
type SQLServerAvailabilityGroupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []SQLServerAvailabilityGroup `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SQLServerAvailabilityGroup{}, &SQLServerAvailabilityGroupList{})
}
