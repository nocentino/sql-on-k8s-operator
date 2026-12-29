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

package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
	"github.com/anocentino/sql-on-k8s-operator/internal/sqlutil"
)

// SQLServerAvailabilityGroupReconciler reconciles a SQLServerAvailabilityGroup object.
type SQLServerAvailabilityGroupReconciler struct {
	client.Client
	Scheme     *runtime.Scheme
	KubeClient kubernetes.Interface
	RestConfig *rest.Config

	// reseatFirstFailureTime records when the first consecutive 41104 failure was
	// observed for each pod. Key: "namespace/agname/podname".
	// When Msg 41104 is seen the operator simply retries SET(ROLE=SECONDARY)
	// on each reconcile until SQL Server's internal AG resource manager clears
	// the previous error autonomously. Cleared on success.
	reseatFirstFailureTime sync.Map
}

// effectiveClusterType returns the string value of the cluster type, defaulting to NONE
// when the spec field is empty (backward compatibility with CRs that predate the field).
func effectiveClusterType(ct sqlv1alpha1.AGClusterType) string {
	if ct == "" {
		return string(sqlv1alpha1.AGClusterTypeNone)
	}
	return string(ct)
}

// Label keys used to tag AG pod roles so Service selectors can dynamically route traffic.
const (
	// labelAGRole is set on every AG pod to reflect its current SQL Server AG role.
	// Values: "primary", "readable-secondary", "secondary".
	labelAGRole = "sql.mssql.microsoft.com/ag-role"
	// agRolePrimary is the SQL Server AG role string returned by DMV queries for the primary replica.
	agRolePrimary = "PRIMARY"
	// agRoleSecondary is the SQL Server AG role string returned by DMV queries for secondary replicas.
	agRoleSecondary = "SECONDARY"
	// agRoleResolving is the SQL Server AG role string for replicas in transition (e.g. after JOIN or restart).
	agRoleResolving = "RESOLVING"
	// agClusterTypeNone is the T-SQL cluster type string for standalone (read-scale) mode.
	// Defined as a named constant to satisfy goconst and give callsites a self-documenting name.
	agClusterTypeNone = "NONE"

	agHealthy = "HEALTHY"

	// maxBilateralRestarts caps how many bilateral HADR endpoint restarts the
	// operator issues against a single stuck secondary before giving up and
	// surfacing a ReplicaRecoveryFailed condition for operator intervention.
	// Each bilateral restart disrupts every secondary (the primary endpoint is
	// cycled), so unbounded retries amplify an isolated failure into fleet-wide
	// churn.
	maxBilateralRestarts = 5

	// bilateralRestartBaseBackoff is the base delay between bilateral restart
	// attempts. The effective delay is base * 2^attempts, capped at
	// bilateralRestartMaxBackoff.
	bilateralRestartBaseBackoff = 30 * time.Second
	bilateralRestartMaxBackoff  = 10 * time.Minute
)

// bilateralRestartState tracks how many bilateral HADR endpoint restarts have
// been issued against a stuck secondary and when the most recent attempt ran.
// Stored in SQLServerAvailabilityGroupReconciler.reseatFirstFailureTime under
// a "/bilateralAttempts" suffix so it shares lifetime management (and the
// mass-recovery cleanup loop) with the existing reseat tracking.
type bilateralRestartState struct {
	count       int
	lastAttempt time.Time
}

// +kubebuilder:rbac:groups=sql.mssql.microsoft.com,resources=sqlserveravailabilitygroups,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=sql.mssql.microsoft.com,resources=sqlserveravailabilitygroups/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=sql.mssql.microsoft.com,resources=sqlserveravailabilitygroups/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=core,resources=services,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=core,resources=configmaps,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=core,resources=secrets,verbs=get;list;watch;create
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;patch;delete
// +kubebuilder:rbac:groups=core,resources=pods/exec,verbs=create
// +kubebuilder:rbac:groups=core,resources=persistentvolumeclaims,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=core,resources=persistentvolumes,verbs=get;list;watch;patch

// Reconcile drives the desired state of a SQLServerAvailabilityGroup.
func (r *SQLServerAvailabilityGroupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	ag := &sqlv1alpha1.SQLServerAvailabilityGroup{}
	if err := r.Get(ctx, req.NamespacedName, ag); err != nil {
		if errors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	log.Info("Reconciling SQLServerAvailabilityGroup", "name", ag.Name)

	// --- Finalizer bookkeeping ---
	// The finalizer blocks Kubernetes from fully deleting the CR until we have a
	// chance to clean up in-memory controller state keyed off this AG (41104 and
	// re-seat timers in r.reseatFirstFailureTime). Kubernetes owner references
	// garbage-collect the StatefulSet, Services, and ConfigMap, but the sync.Map
	// entries are controller-local and otherwise leak for the life of the pod.
	if ag.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(ag, agFinalizer) {
			controllerutil.AddFinalizer(ag, agFinalizer)
			if err := r.Update(ctx, ag); err != nil {
				return ctrl.Result{}, fmt.Errorf("could not add finalizer: %w", err)
			}
			// Re-fetch so subsequent patch bases reflect the new ResourceVersion.
			if err := r.Get(ctx, req.NamespacedName, ag); err != nil {
				return ctrl.Result{}, err
			}
		}
	} else {
		if controllerutil.ContainsFinalizer(ag, agFinalizer) {
			r.clearAllRecoveryState(ag)
			controllerutil.RemoveFinalizer(ag, agFinalizer)
			if err := r.Update(ctx, ag); err != nil {
				return ctrl.Result{}, fmt.Errorf("could not remove finalizer: %w", err)
			}
		}
		return ctrl.Result{}, nil
	}

	// 1. Reconcile shared mssql.conf ConfigMap (hadr.hadrenabled = 1)
	if err := r.reconcileAGConfigMap(ctx, ag); err != nil {
		return ctrl.Result{}, fmt.Errorf("could not reconcile AG ConfigMap: %w", err)
	}

	// 2. Reconcile the StatefulSet (all replicas in one set)
	if err := r.reconcileAGStatefulSet(ctx, ag); err != nil {
		return ctrl.Result{}, fmt.Errorf("could not reconcile AG StatefulSet: %w", err)
	}

	// 3-4. Reconcile the headless service (pod DNS) and the listener services
	if err := r.reconcileAGServices(ctx, ag); err != nil {
		return ctrl.Result{}, err
	}

	// 5. Bootstrap the AG (idempotent): certificates, endpoints, CREATE AG, JOIN
	if !ag.Status.InitializationComplete {
		if err := r.restartOutdatedBeforeBootstrap(ctx, ag); err != nil {
			return ctrl.Result{}, fmt.Errorf("could not apply the new pod template: %w", err)
		}
		result, err := r.bootstrapAG(ctx, ag)
		if err != nil {
			log.Error(err, "AG bootstrap failed; will retry")
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
		if result.RequeueAfter > 0 {
			return result, nil
		}
		// Re-fetch after bootstrap so updateAGStatus starts with the latest
		// ResourceVersion (the bootstrap status patch bumped it).
		if err := r.Get(ctx, req.NamespacedName, ag); err != nil {
			return ctrl.Result{}, err
		}
	}

	// 6. Update AG status (replica roles, sync states)
	observations, err := r.updateAGStatus(ctx, ag)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("could not update AG status: %w", err)
	}

	// 6a. Fence stale primaries, then apply pod template changes one replica at a time.
	rolloutActed, rolloutPending, err := r.reconcileTopology(ctx, ag, observations)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("could not reconcile AG rollout: %w", err)
	}
	if rolloutActed {
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	// 6b. Enforce REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT when configured.
	if err := r.reconcileRequiredSyncSecondaries(ctx, ag, observations); err != nil {
		log.Info("Could not reconcile requiredSynchronizedSecondariesToCommit; will retry next cycle", "err", err)
	}

	// 7. Automatic failover detection (CLUSTER_TYPE = EXTERNAL only).
	// reconcileFailover checks whether the primary pod is NotReady and, if it has
	// been NotReady for longer than the configured threshold, promotes the best
	// synchronous secondary. It returns a non-zero RequeueAfter while it is waiting.
	if result, err := r.reconcileFailover(ctx, ag, observations); err != nil {
		return ctrl.Result{}, err
	} else if result.RequeueAfter > 0 {
		return result, nil
	}

	// 8. RESOLVING replica detection (CLUSTER_TYPE = EXTERNAL only).
	// After an unplanned failover the killed primary pod restarts and reconnects to
	// the AG but lands in RESOLVING state. Without an explicit SET (ROLE = SECONDARY)
	// it stays there indefinitely. reconcileResolvingReplicas detects such replicas
	// on the primary and transitions each one to SECONDARY. When Msg 41104 prevents
	// the transition, the reconcile loop simply retries until SQL Server's internal
	// AG resource manager clears the previous error autonomously.
	var hadResolving bool
	if effectiveClusterType(ag.Spec.ClusterType) != agClusterTypeNone {
		var rserr error
		hadResolving, rserr = r.reconcileResolvingReplicas(ctx, ag, observations)
		if rserr != nil {
			log.Error(rserr, "Could not reconcile RESOLVING replicas; will retry on next poll")
		}
	}

	// 8b. NOT SYNCHRONIZING replica detection (CLUSTER_TYPE = EXTERNAL only).
	// After a planned or unplanned failover, secondaries that were connected to the
	// old primary sometimes lose database synchronization with the new primary. Their
	// replica role is SECONDARY but their databases are stuck in NOT SYNCHRONIZING state.
	// Re-issuing SET (ROLE = SECONDARY) forces them to re-establish the database
	// mirroring session with the new primary. If that doesn't clear it, the operator
	// escalates: secondary-only endpoint restart at 15s, bilateral restart at 30s.
	var hadNotSynchronizing bool
	if effectiveClusterType(ag.Spec.ClusterType) != agClusterTypeNone {
		var nserr error
		hadNotSynchronizing, nserr = r.reconcileNotSynchronizingReplicas(ctx, ag)
		if nserr != nil {
			log.Error(nserr, "Could not reconcile NOT SYNCHRONIZING replicas; will retry on next poll")
		}
	}

	// 9. Reconcile PV reclaim policy for all replica PVCs.
	if err := r.reconcilePVCReclaimPolicy(ctx, ag); err != nil {
		return ctrl.Result{}, fmt.Errorf("could not reconcile PV reclaim policy: %w", err)
	}

	// 9b. Reconcile PVC size for all replica PVCs (online volume expansion).
	if err := r.reconcilePVCSize(ctx, ag); err != nil {
		return ctrl.Result{}, fmt.Errorf("could not reconcile PVC size: %w", err)
	}

	// 10. Monitor endpoint certificate expiry. Does not rotate certs; surfaces a
	// CertificateExpiring status condition when the earliest cert across reachable
	// replicas has < 90 days remaining so operators can rotate manually.
	if ag.Status.InitializationComplete {
		if err := r.reconcileCertificateExpiry(ctx, ag); err != nil {
			log.Info("Could not check certificate expiry; will retry next cycle", "err", err)
		}
	}

	// Requeue sooner when RESOLVING or NOT SYNCHRONIZING replicas are active so the
	// verify-retry loop converges faster than the normal 60s poll interval.
	// 5s gives the endpoint restart escalation logic (15s→secondary, 30s→bilateral)
	// visibility into recovery progress and catches successful autonomous transitions
	// (RESOLVING→SECONDARY) quickly without hammering SQL.
	if hadResolving || hadNotSynchronizing || rolloutPending {
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}
	return ctrl.Result{RequeueAfter: healthyPoll(ag)}, nil
}

// healthyPoll is short with automatic failover: a crash is noticed through pod readiness watches
// (see SetupWithManager), but a frozen primary stays Ready for another 30 to 45 s.
func healthyPoll(ag *sqlv1alpha1.SQLServerAvailabilityGroup) time.Duration {
	if af := ag.Spec.AutomaticFailover; af != nil && af.Enabled {
		return 15 * time.Second
	}
	return 60 * time.Second
}

func (r *SQLServerAvailabilityGroupReconciler) reconcileTopology(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, observations []replicaObservation,
) (acted, pending bool, err error) {
	if !ag.Status.InitializationComplete {
		return false, false, nil
	}
	saPassword, err := r.getSAPassword(ctx, ag)
	if err != nil {
		return false, false, err
	}
	exec := &sqlutil.Executor{Client: r.KubeClient, RestConfig: r.RestConfig}
	fenceStalePrimaries(ctx, ag, exec, saPassword, observations)
	acted, pending, err = r.reconcileRollout(ctx, ag, exec, saPassword, observations)
	if err != nil || acted {
		return acted, pending, err
	}
	// Also while a rollout is pending: it may be waiting for a replica that has yet to join.
	waiting, err := r.reconcileReplicas(ctx, ag, exec, saPassword, observations)
	if err != nil {
		logf.FromContext(ctx).Error(err, "Could not apply spec.replicas; will retry")
	}
	return false, pending || waiting, nil
}

// reconcileAGConfigMap ensures an mssql.conf ConfigMap with hadr.hadrenabled=1 exists.
func (r *SQLServerAvailabilityGroupReconciler) reconcileAGConfigMap(ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup) error {
	cmName := ag.Name + "-mssql-conf"
	desired := agMSSQLConf(ag)
	cm := &corev1.ConfigMap{}
	err := r.Get(ctx, types.NamespacedName{Name: cmName, Namespace: ag.Namespace}, cm)
	if errors.IsNotFound(err) {
		newCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: cmName, Namespace: ag.Namespace},
			Data:       map[string]string{"mssql.conf": desired},
		}
		if err2 := controllerutil.SetControllerReference(ag, newCM, r.Scheme); err2 != nil {
			return err2
		}
		return r.Create(ctx, newCM)
	}
	if err != nil {
		return err
	}
	cm.Data = map[string]string{"mssql.conf": desired}
	return r.Update(ctx, cm)
}

// reconcileAGStatefulSet ensures the StatefulSet for all AG replicas exists and is correct.
func (r *SQLServerAvailabilityGroupReconciler) reconcileAGStatefulSet(ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup) error {
	sts := &appsv1.StatefulSet{}
	err := r.Get(ctx, types.NamespacedName{Name: ag.Name, Namespace: ag.Namespace}, sts)
	desired := r.buildAGStatefulSet(ag)
	if errors.IsNotFound(err) {
		if err2 := controllerutil.SetControllerReference(ag, desired, r.Scheme); err2 != nil {
			return err2
		}
		return r.Create(ctx, desired)
	}
	if err != nil {
		return err
	}
	// Reconcile mutable fields from the desired StatefulSet into the live object.
	// VolumeClaimTemplates and Selector are immutable after creation so they are
	// intentionally left unchanged.
	replicas := int32(len(ag.Spec.Replicas))
	sts.Spec.Replicas = &replicas
	sts.Spec.Template.Spec.Containers[0].Image = desired.Spec.Template.Spec.Containers[0].Image
	sts.Spec.Template.Spec.Containers[0].Resources = desired.Spec.Template.Spec.Containers[0].Resources
	sts.Spec.Template.Spec.Containers[0].Env = desired.Spec.Template.Spec.Containers[0].Env
	sts.Spec.Template.Spec.Containers[0].Ports = desired.Spec.Template.Spec.Containers[0].Ports
	sts.Spec.Template.Spec.Containers[0].Lifecycle = desired.Spec.Template.Spec.Containers[0].Lifecycle
	// Probes are synced so operator upgrades that change the probe script or its
	// tuning (TimeoutSeconds, PeriodSeconds, FailureThreshold) roll out to
	// existing StatefulSets. Without this, a probe logic fix is only applied to
	// freshly-created AGs, leaving existing clusters on the old (possibly
	// broken) probe behavior.
	sts.Spec.Template.Spec.Containers[0].LivenessProbe = desired.Spec.Template.Spec.Containers[0].LivenessProbe
	sts.Spec.Template.Spec.Containers[0].ReadinessProbe = desired.Spec.Template.Spec.Containers[0].ReadinessProbe
	sts.Spec.Template.Spec.NodeSelector = desired.Spec.Template.Spec.NodeSelector
	sts.Spec.Template.Spec.Tolerations = desired.Spec.Template.Spec.Tolerations
	sts.Spec.Template.Spec.TerminationGracePeriodSeconds = desired.Spec.Template.Spec.TerminationGracePeriodSeconds
	sts.Spec.UpdateStrategy = desired.Spec.UpdateStrategy
	syncConfigHash(&sts.Spec.Template, desired.Spec.Template)
	return r.Update(ctx, sts)
}

func (r *SQLServerAvailabilityGroupReconciler) reconcileAGServices(ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup) error {
	if err := r.reconcileAGHeadlessService(ctx, ag); err != nil {
		return fmt.Errorf("could not reconcile AG headless service: %w", err)
	}
	if ag.Spec.Listener != nil {
		if err := r.reconcileListenerService(ctx, ag); err != nil {
			return fmt.Errorf("could not reconcile AG listener service: %w", err)
		}
	}
	if ag.Spec.ReadOnlyListener != nil {
		if err := r.reconcileReadOnlyListenerService(ctx, ag); err != nil {
			return fmt.Errorf("could not reconcile AG read-only listener service: %w", err)
		}
	}
	return nil
}

// reconcileAGHeadlessService creates the headless Service for AG pod DNS.
func (r *SQLServerAvailabilityGroupReconciler) reconcileAGHeadlessService(ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup) error {
	labels := map[string]string{"app": ag.Name, "role": "mssql-ag"}
	svcName := ag.Name + "-headless"
	svc := &corev1.Service{}
	err := r.Get(ctx, types.NamespacedName{Name: svcName, Namespace: ag.Namespace}, svc)
	desiredPorts := []corev1.ServicePort{
		{Name: "mssql", Port: 1433, TargetPort: intstr.FromInt32(1433)},
		{Name: "hadr", Port: ag.Spec.EndpointPort, TargetPort: intstr.FromInt32(ag.Spec.EndpointPort)},
	}
	if errors.IsNotFound(err) {
		newSvc := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: svcName, Namespace: ag.Namespace, Labels: labels},
			Spec: corev1.ServiceSpec{
				ClusterIP: "None",
				// Replicas must resolve each other to synchronize, which happens before a pod is Ready.
				PublishNotReadyAddresses: true,

				Selector: labels,
				Ports:    desiredPorts,
			},
		}
		if err2 := controllerutil.SetControllerReference(ag, newSvc, r.Scheme); err2 != nil {
			return err2
		}
		return r.Create(ctx, newSvc)
	}
	if err != nil {
		return err
	}
	// Patch the existing headless service so the selector and ports stay in sync
	// (e.g. when spec.endpointPort changes).
	patch := client.MergeFrom(svc.DeepCopy())
	svc.Spec.Selector = labels
	svc.Spec.Ports = desiredPorts
	svc.Spec.PublishNotReadyAddresses = true
	return r.Patch(ctx, svc, patch)
}

// reconcileListenerService creates or updates the read-write AG listener Service.
// The selector targets only pods labelled sql.mssql.microsoft.com/ag-role=primary so
// that all client traffic is always directed at the current primary replica, regardless
// of which pod holds that role after a failover.
func (r *SQLServerAvailabilityGroupReconciler) reconcileListenerService(ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup) error {
	l := ag.Spec.Listener
	ownerLabels := map[string]string{"app": ag.Name, "role": "mssql-ag"}
	// Selector targets ONLY the pod currently holding the PRIMARY role.
	selector := map[string]string{
		"app":       ag.Name,
		labelAGRole: "primary",
	}
	listenerPort := l.Port
	if listenerPort == 0 {
		listenerPort = 1433
	}
	svcType := l.ServiceType
	if svcType == "" {
		svcType = corev1.ServiceTypeClusterIP
	}
	desired := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: l.Name, Namespace: ag.Namespace, Labels: ownerLabels},
		Spec: corev1.ServiceSpec{
			Type:     svcType,
			Selector: selector,
			// PublishNotReadyAddresses keeps the endpoint dialable even when the
			// sole backing pod briefly toggles NotReady during a failover. Without
			// this, clients see connection resets until the new primary receives its
			// ag-role=primary label AND passes its readiness probe. The selector is
			// already narrowed to ag-role=primary, so expanding to not-ready pods
			// cannot accidentally route traffic to a secondary.
			PublishNotReadyAddresses: true,
			Ports: []corev1.ServicePort{
				{Name: "mssql", Port: listenerPort, TargetPort: intstr.FromInt32(1433)},
			},
		},
	}
	if err2 := controllerutil.SetControllerReference(ag, desired, r.Scheme); err2 != nil {
		return err2
	}
	existing := &corev1.Service{}
	err := r.Get(ctx, types.NamespacedName{Name: l.Name, Namespace: ag.Namespace}, existing)
	if errors.IsNotFound(err) {
		return r.Create(ctx, desired)
	}
	if err != nil {
		return err
	}
	// Patch the existing service so the selector, port, and type stay in sync.
	patch := client.MergeFrom(existing.DeepCopy())
	existing.Spec.Selector = selector
	existing.Spec.Type = svcType
	existing.Spec.Ports = desired.Spec.Ports
	return r.Patch(ctx, existing, patch)
}

// reconcileReadOnlyListenerService creates or updates the read-only AG listener Service.
// It selects only pods labelled sql.mssql.microsoft.com/ag-role=readable-secondary and
// enables ClientIP session affinity so each client connection is pinned to the same
// replica for the lifetime of the connection (important for read-scale workloads).
func (r *SQLServerAvailabilityGroupReconciler) reconcileReadOnlyListenerService(ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup) error {
	l := ag.Spec.ReadOnlyListener
	ownerLabels := map[string]string{"app": ag.Name, "role": "mssql-ag"}
	selector := map[string]string{
		"app":       ag.Name,
		labelAGRole: "readable-secondary",
	}
	listenerPort := l.Port
	if listenerPort == 0 {
		listenerPort = 1433
	}
	svcType := l.ServiceType
	if svcType == "" {
		svcType = corev1.ServiceTypeClusterIP
	}
	// 5-minute timeout keeps long-running read queries on the same replica.
	affinityTimeoutSec := int32(300)
	desired := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: l.Name, Namespace: ag.Namespace, Labels: ownerLabels},
		Spec: corev1.ServiceSpec{
			Type:            svcType,
			Selector:        selector,
			SessionAffinity: corev1.ServiceAffinityClientIP,
			SessionAffinityConfig: &corev1.SessionAffinityConfig{
				ClientIP: &corev1.ClientIPConfig{TimeoutSeconds: &affinityTimeoutSec},
			},
			// See comment on the read-write listener — the same rationale applies to
			// read-only clients.
			PublishNotReadyAddresses: true,
			Ports: []corev1.ServicePort{
				{Name: "mssql", Port: listenerPort, TargetPort: intstr.FromInt32(1433)},
			},
		},
	}
	if err2 := controllerutil.SetControllerReference(ag, desired, r.Scheme); err2 != nil {
		return err2
	}
	existing := &corev1.Service{}
	err := r.Get(ctx, types.NamespacedName{Name: l.Name, Namespace: ag.Namespace}, existing)
	if errors.IsNotFound(err) {
		return r.Create(ctx, desired)
	}
	if err != nil {
		return err
	}
	patch := client.MergeFrom(existing.DeepCopy())
	existing.Spec.Selector = selector
	existing.Spec.Type = svcType
	existing.Spec.SessionAffinity = corev1.ServiceAffinityClientIP
	existing.Spec.SessionAffinityConfig = desired.Spec.SessionAffinityConfig
	existing.Spec.Ports = desired.Spec.Ports
	return r.Patch(ctx, existing, patch)
}

// reconcilePodLabels patches the sql.mssql.microsoft.com/ag-role label on every AG replica pod
// so that the listener and read-only Services route to the correct pods.
// Label values:
//   - "primary"            — the pod currently holding the PRIMARY role
//   - "readable-secondary" — a non-primary pod whose spec marks it as readableSecondary: true
//   - "secondary"          — all other non-primary pods
//
// Primary detection uses ag.Status.PrimaryReplica, which updateAGStatus resolves from live SQL state.
func (r *SQLServerAvailabilityGroupReconciler) reconcilePodLabels(ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup) error {
	log := logf.FromContext(ctx)

	primaryPod := ag.Status.PrimaryReplica

	// Build a lookup from pod name → readableSecondary flag from the spec.
	readableByPod := make(map[string]bool, len(ag.Spec.Replicas))
	for i := range ag.Spec.Replicas {
		podName := podNameForReplica(ag, i)
		readableByPod[podName] = ag.Spec.Replicas[i].ReadableSecondary
	}

	patchPodLabel := func(podName, desiredLabel string) error {
		pod := &corev1.Pod{}
		if err := r.Get(ctx, types.NamespacedName{Name: podName, Namespace: ag.Namespace}, pod); err != nil {
			return nil // pod not yet scheduled — skip silently
		}
		if pod.Labels[labelAGRole] == desiredLabel {
			return nil
		}
		patch := client.MergeFrom(pod.DeepCopy())
		if pod.Labels == nil {
			pod.Labels = make(map[string]string)
		}
		pod.Labels[labelAGRole] = desiredLabel
		if err := r.Patch(ctx, pod, patch); err != nil {
			log.Error(err, "Could not patch pod AG role label", "pod", podName, "label", desiredLabel)
			return err
		}
		log.Info("Updated pod AG role label", "pod", podName, "role", desiredLabel)
		return nil
	}

	// Pass 1: promote the new primary FIRST. This ordering matters during failover:
	// the listener Service selects only pods with ag-role=primary. If we demoted the
	// old primary first, the Service endpoints would flap to empty until the new
	// primary is labelled. Labelling the new primary first guarantees at least one
	// backend is always present (may briefly be two during role transitions, which
	// is harmless because only the replica truly in PRIMARY role will accept writes).
	if primaryPod != "" {
		if err := patchPodLabel(primaryPod, "primary"); err != nil {
			return err
		}
	}

	// Pass 2: demote all non-primaries.
	for i := range ag.Spec.Replicas {
		podName := podNameForReplica(ag, i)
		if podName == primaryPod {
			continue
		}
		var desiredLabel string
		if readableByPod[podName] {
			desiredLabel = "readable-secondary"
		} else {
			desiredLabel = "secondary"
		}
		if err := patchPodLabel(podName, desiredLabel); err != nil {
			return err
		}
	}
	return nil
}

// joinSecondaries runs ALTER AVAILABILITY GROUP JOIN on every pod except the primary
// and, for CLUSTER_TYPE = EXTERNAL, immediately transitions each replica from RESOLVING
// to SECONDARY via ALTER AVAILABILITY GROUP SET (ROLE = SECONDARY).
//
// This is extracted from bootstrapAG to keep that function's cyclomatic complexity within
// the linter threshold while keeping the logic easy to read.
func (r *SQLServerAvailabilityGroupReconciler) joinSecondaries(
	ctx context.Context,
	ag *sqlv1alpha1.SQLServerAvailabilityGroup,
	exec *sqlutil.Executor,
	saPassword, clusterType, primaryPod string,
) ctrl.Result {
	log := logf.FromContext(ctx)
	for i := range ag.Spec.Replicas {
		secondaryPod := podNameForReplica(ag, i)
		if secondaryPod == primaryPod {
			continue
		}
		if _, err := exec.ExecSQL(ctx, ag.Namespace, secondaryPod, containerName, saPassword,
			sqlutil.JoinAGSQL(ag.Spec.AGName, clusterType)); err != nil {
			log.Error(err, "Could not join AG on secondary", "pod", secondaryPod)
			return ctrl.Result{RequeueAfter: 15 * time.Second}
		}
		log.Info("JOIN command succeeded on secondary (awaiting role transition)", "pod", secondaryPod, "ag", ag.Spec.AGName)
		if clusterType != agClusterTypeNone {
			// Transition from RESOLVING → SECONDARY so SQL Server reports the replica
			// as SECONDARY+CONNECTED and the operator's health monitoring can proceed.
			// The AG resource on the secondary may not be online immediately after JOIN
			// (Msg 41104), so requeue and try again.
			if _, err := exec.ExecSQL(ctx, ag.Namespace, secondaryPod, containerName, saPassword,
				sqlutil.SetRoleToSecondarySQL(ag.Spec.AGName)); err != nil {
				log.Info("SET(ROLE=SECONDARY) not ready yet, will retry", "pod", secondaryPod, "err", err)
				return ctrl.Result{RequeueAfter: 5 * time.Second}
			}
			log.Info("Set SECONDARY role on secondary", "pod", secondaryPod)
		}
	}
	return ctrl.Result{}
}

// joinDatabasesOnSecondaries queries the primary for databases in the AG and
// explicitly joins each one on every secondary using the idempotent
// JoinDatabaseToAGSQL command (which includes an IF NOT EXISTS guard).
//
// This ensures that databases added to the AG externally (e.g. via
// ALTER AVAILABILITY GROUP ADD DATABASE) are properly joined on secondaries
// without producing the noisy Error 41145 on re-runs.
func (r *SQLServerAvailabilityGroupReconciler) joinDatabasesOnSecondaries(
	ctx context.Context,
	ag *sqlv1alpha1.SQLServerAvailabilityGroup,
	exec *sqlutil.Executor,
	primaryPod, saPassword string,
) {
	log := logf.FromContext(ctx)

	// Discover databases in the AG from the primary.
	result, err := exec.ExecSQL(ctx, ag.Namespace, primaryPod, containerName, saPassword,
		sqlutil.AGDatabasesSQL(ag.Spec.AGName))
	if err != nil {
		log.Info("Could not query AG databases from primary; skipping database join", "err", err)
		return
	}

	agPrefix := ag.Name + "-"
	var databases []string
	for line := range strings.SplitSeq(result.Stdout, "\n") {
		dbName := strings.TrimSpace(line)
		// Filter out empty lines, column headers, and separator lines.
		if dbName == "" || strings.HasPrefix(dbName, agPrefix) || strings.HasPrefix(dbName, "-") || dbName == "name" {
			continue
		}
		databases = append(databases, dbName)
	}
	if len(databases) == 0 {
		return
	}

	// For each secondary, join each database using the idempotent command.
	for i := range ag.Spec.Replicas {
		secondaryPod := podNameForReplica(ag, i)
		if secondaryPod == primaryPod {
			continue
		}
		for _, dbName := range databases {
			if _, joinErr := exec.ExecSQL(ctx, ag.Namespace, secondaryPod, containerName, saPassword,
				sqlutil.JoinDatabaseToAGSQL(dbName, ag.Spec.AGName)); joinErr != nil {
				log.Info("Could not join database on secondary (may not be restored yet)",
					"database", dbName, "pod", secondaryPod, "err", joinErr)
			} else {
				log.Info("Ensured database joined on secondary", "database", dbName, "pod", secondaryPod)
			}
		}
	}
}

// bootstrapAG orchestrates the T-SQL AG setup across all replica pods.
// Steps:
//  1. Wait until all pods are ready
//  2. On each replica: create master key, certificate, HADR endpoint, backup cert
//  3. Transfer each cert to every other pod via SPDY streaming (ReadFileFromPod/WriteFileToPod)
//  4. Cross-restore peer certs, create logins, grant endpoint connect
//  5. On the primary (pod-0 for a new AG): CREATE AVAILABILITY GROUP
//  6. On secondaries: JOIN AVAILABILITY GROUP
func (r *SQLServerAvailabilityGroupReconciler) bootstrapAG(ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	saPassword, err := r.getSAPassword(ctx, ag)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("could not get SA password: %w", err)
	}

	exec := &sqlutil.Executor{Client: r.KubeClient, RestConfig: r.RestConfig}
	endpointPort := agEndpointPort(ag)
	replicas := ag.Spec.Replicas

	// Step 1: Wait for all pods to be ready
	for i := range replicas {
		podName := podNameForReplica(ag, i)
		if !exec.IsReady(ctx, ag.Namespace, podName, containerName, saPassword) {
			log.Info("Pod not yet ready, requeuing", "pod", podName)
			return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
		}
	}

	// Steps 2-4: Endpoints, certificates and the trust between replicas.
	if err := r.ensureEndpointTrust(ctx, ag, exec, saPassword); err != nil {
		return ctrl.Result{}, err
	}

	// Step 5: Verify all replica HADR endpoints are TCP-reachable before creating the AG.
	// SQL Server (CLUSTER_TYPE = NONE) attempts DNS resolution and TCP connection to each
	// secondary's HADR endpoint URL the instant CREATE AVAILABILITY GROUP runs. If DNS
	// has not yet propagated (common on Docker Desktop ARM64 where pod DNS entries can
	// take 15–30 s to appear in CoreDNS after the pod becomes Ready), the primary records
	// error 11001 "No such host is known" and does NOT retry — leaving the replicas
	// permanently DISCONNECTED. By verifying TCP connectivity from the controller pod
	// (which uses the same CoreDNS) before issuing CREATE AG, we guarantee that DNS is
	// already available when SQL Server makes its first connection attempt.
	replicaInputs := make([]sqlutil.AGReplicaInput, len(replicas))
	for i := range replicas {
		replicaInputs[i] = agReplicaInput(ag, i)
	}
	hadrPort := fmt.Sprintf("%d", endpointPort)
	for _, replica := range replicaInputs {
		podName := replica.PodName
		addr := net.JoinHostPort(replica.EndpointFQDN, hadrPort)
		conn, dialErr := net.DialTimeout("tcp", addr, 3*time.Second)
		if dialErr != nil {
			log.Info("HADR endpoint not yet reachable, requeuing", "pod", podName, "addr", addr, "err", dialErr)
			return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}
		_ = conn.Close()
		log.Info("HADR endpoint reachable", "pod", podName, "addr", addr)
	}

	plan := planBootstrap(ag, observeReplicas(ctx, ag, exec, saPassword))
	primaryPod, err := r.applyBootstrapPlan(ctx, ag, exec, saPassword, plan, replicaInputs, endpointPort)
	if err != nil {
		return ctrl.Result{}, err
	}
	if primaryPod == "" {
		return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
	}

	// Step 6: JOIN on each secondary and, for EXTERNAL clusters, transition from RESOLVING.
	clusterType := effectiveClusterType(ag.Spec.ClusterType)
	if result := r.joinSecondaries(ctx, ag, exec, saPassword, clusterType, primaryPod); result.RequeueAfter > 0 {
		return result, nil
	}

	// Step 6b: Idempotent database join on each secondary.
	// Query the primary for databases already in the AG, then explicitly join
	// each one on every secondary using a guarded command. This eliminates
	// the noisy Error 41145 ("The database has already joined the AG") that
	// SQL Server logs when automatic seeding re-encounters an existing database.
	r.joinDatabasesOnSecondaries(ctx, ag, exec, primaryPod, saPassword)

	// Step 7: Wait for all secondaries to reach SECONDARY+CONNECTED before declaring
	// bootstrap complete.
	switch r.pollSecondaries(ctx, ag, exec, primaryPod, saPassword) {
	case secondariesPending:
		return ctrl.Result{RequeueAfter: bootstrapPollInterval}, nil
	case secondariesTimedOut:
		return r.handleBootstrapTimeout(ctx, ag, exec, primaryPod, saPassword), nil
	}

	if err := r.completeBootstrap(ctx, ag, primaryPod); err != nil {
		return ctrl.Result{}, err
	}
	log.Info("AG bootstrap complete", "ag", ag.Spec.AGName)
	return ctrl.Result{}, nil
}

// maxBootstrapAttempts caps how many times bootstrapAG is allowed to drop and
// recreate the AG when secondaries fail to converge. Each DROP cleans every
// replica's AG metadata so bounded retries matter: without a cap a broken
// cluster loops forever, and with too small a cap transient DNS or pod-start
// races fail permanently. Three attempts spanning ~105s of exponential
// backoff (15s, 30s, 60s) is the empirical sweet spot.
const maxBootstrapAttempts int32 = 3

// maxPrimaryDiagsFailures is the number of consecutive sp_server_diagnostics
// probe failures (timeouts, exec errors) that must accumulate before the
// operator declares the primary unhealthy on the diagnostic channel alone.
// Catches "frozen primary" gray failures (SIGSTOP, kernel hang, non-yielding
// scheduler) where the pod stays K8s-Ready -- the kernel still answers the
// readiness probe TCP handshake -- but SQL Server cannot service queries.
// Three failures across the reconcile cadence is enough to filter transient
// blips while keeping detection within ~30-40s.
const maxPrimaryDiagsFailures int32 = 3

// primaryDiagsTimeout caps each individual sp_server_diagnostics probe.
// The default DefaultExecTimeout (30s) is appropriate for bootstrap DDL but
// far too long for a liveness check: a frozen primary holds the exec open for
// the full 30s, dragging out unhealthy detection to several minutes.
//
// Floor is set by sp_server_diagnostics itself: the stored procedure blocks
// for its @repeat_interval (default 5s) before emitting the first row, so a
// tight 5s budget collides with the proc's natural completion time and
// produces flaky false-positive timeouts on a perfectly healthy primary.
// Ten seconds gives 5s headroom over the natural cadence while still
// surfacing a frozen instance well inside the reconcile cycle.
const primaryDiagsTimeout = 10 * time.Second

// dropAGOnAllReplicas drops the named AG on every replica so each instance
// starts with a clean slate before the next CREATE AVAILABILITY GROUP attempt.
// Secondaries are dropped first to remove their stale replica-ID state; if they
// are left joined to an AG that no longer exists on the primary, the new primary
// (with fresh replica GUIDs) cannot establish the HADR transport because the ID
// mismatch causes the secondary to reject the connection, manifesting as a
// 10-second timeout on the primary.  Errors are logged but not returned — the
// caller always requeues after this function regardless of outcome.
func (r *SQLServerAvailabilityGroupReconciler) dropAGOnAllReplicas(
	ctx context.Context,
	sqlExec *sqlutil.Executor,
	ag *sqlv1alpha1.SQLServerAvailabilityGroup,
	primaryPod, saPassword string,
	replicaCount int,
) {
	log := logf.FromContext(ctx)
	log.Info("Dropping AG on all replicas for clean recreation", "ag", ag.Spec.AGName)
	dropSQL := fmt.Sprintf("DROP AVAILABILITY GROUP [%s]", ag.Spec.AGName)
	for i := range replicaCount {
		secondaryPod := podNameForReplica(ag, i)
		if secondaryPod == primaryPod {
			continue
		}
		if _, err := sqlExec.ExecSQL(ctx, ag.Namespace, secondaryPod, containerName, saPassword, dropSQL); err != nil {
			log.Error(err, "Could not drop AG on secondary, continuing", "pod", secondaryPod)
		}
	}
	if _, err := sqlExec.ExecSQL(ctx, ag.Namespace, primaryPod, containerName, saPassword, dropSQL); err != nil {
		log.Error(err, "Could not drop AG on primary, will requeue anyway")
	}
}

// certNameForPod returns the SQL certificate name for a given pod name.
func certNameForPod(podName string) string {
	return fmt.Sprintf("%s_cert", strings.ReplaceAll(podName, "-", "_"))
}

// getSAPassword reads the SA password from the referenced Secret.
// SecretKeySelector is always namespace-scoped to the CR's namespace.
func (r *SQLServerAvailabilityGroupReconciler) getSAPassword(ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup) (string, error) {
	secret := &corev1.Secret{}
	ref := ag.Spec.SAPasswordSecretRef
	if err := r.Get(ctx, types.NamespacedName{Name: ref.Name, Namespace: ag.Namespace}, secret); err != nil {
		return "", err
	}
	pw, ok := secret.Data[ref.Key]
	if !ok {
		return "", fmt.Errorf("key %q not found in secret %s/%s", ref.Key, ag.Namespace, ref.Name)
	}
	return string(pw), nil
}

// masterKeySecretName returns the deterministic Secret name that holds the
// per-AG database master key password. Isolated from the SA password Secret
// so rotating one does not affect the other.
func masterKeySecretName(ag *sqlv1alpha1.SQLServerAvailabilityGroup) string {
	return ag.Name + "-master-key"
}

// getOrCreateMasterKeyPassword returns the password used to encrypt the SQL
// Server database master key on every replica, persisting it in a dedicated
// Kubernetes Secret owned by the AG CR.
//
// First call generates a cryptographically random 32-byte password, stores it
// in <ag>-master-key (key "password"), and returns it. Subsequent calls read
// the existing Secret. This replaces the previous derivation of
// "<saPassword>_mk", which was trivially predictable once the SA password was
// known and leaked the master key derivation across otherwise-isolated AGs
// sharing a password.
func (r *SQLServerAvailabilityGroupReconciler) getOrCreateMasterKeyPassword(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup,
) (string, error) {
	secret := &corev1.Secret{}
	name := masterKeySecretName(ag)
	getErr := r.Get(ctx, types.NamespacedName{Name: name, Namespace: ag.Namespace}, secret)
	if getErr == nil {
		pw, ok := secret.Data["password"]
		if !ok || len(pw) == 0 {
			return "", fmt.Errorf("master key secret %s/%s is missing the \"password\" key", ag.Namespace, name)
		}
		return string(pw), nil
	}
	if !errors.IsNotFound(getErr) {
		return "", getErr
	}

	// Generate 30 random bytes → 60-char hex. Prefix with "@Aa0" to
	// guarantee SQL Server password complexity (symbol, uppercase, lowercase,
	// digit from four distinct character classes). Hex chars are safe in
	// T-SQL N'...' string literals with no escaping needed.
	buf := make([]byte, 30)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("could not generate master key password: %w", err)
	}
	pw := "@Aa0" + hex.EncodeToString(buf)

	newSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ag.Namespace,
			Labels: map[string]string{
				"app":                          ag.Name,
				"app.kubernetes.io/managed-by": "sql-on-k8s-operator",
				"app.kubernetes.io/component":  "ag-master-key",
			},
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{"password": []byte(pw)},
	}
	if err := controllerutil.SetControllerReference(ag, newSecret, r.Scheme); err != nil {
		return "", err
	}
	if err := r.Create(ctx, newSecret); err != nil {
		if !errors.IsAlreadyExists(err) {
			return "", err
		}
		// Another reconcile beat us to it — re-read the authoritative value.
		if err2 := r.Get(ctx, types.NamespacedName{Name: name, Namespace: ag.Namespace}, secret); err2 != nil {
			return "", err2
		}
		pwBytes, ok := secret.Data["password"]
		if !ok || len(pwBytes) == 0 {
			return "", fmt.Errorf("master key secret %s/%s is missing the \"password\" key", ag.Namespace, name)
		}
		return string(pwBytes), nil
	}
	return pw, nil
}

// updateAGStatus refreshes replica roles and sync state from all pods.
// LastSeenPrimary is only updated for the replica that is currently PRIMARY
// to avoid creating a constant status diff that would trigger a reconcile storm.
func (r *SQLServerAvailabilityGroupReconciler) updateAGStatus(ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup) ([]replicaObservation, error) {
	saPassword, err := r.getSAPassword(ctx, ag)
	if err != nil {
		return nil, err
	}
	exec := &sqlutil.Executor{Client: r.KubeClient, RestConfig: r.RestConfig}

	// Build a map of existing statuses so we can preserve LastSeenPrimary for
	// replicas that haven't changed role.
	existing := make(map[string]sqlv1alpha1.AGReplicaStatus, len(ag.Status.ReplicaStatuses))
	for _, s := range ag.Status.ReplicaStatuses {
		existing[s.Name] = s
	}

	patch := client.MergeFrom(ag.DeepCopy())

	// Collect roles for all replicas in one pass so we can update pod labels atomically.
	replicaRoles := make(map[string]string, len(ag.Spec.Replicas))
	var statuses []sqlv1alpha1.AGReplicaStatus
	observations := observeReplicas(ctx, ag, exec, saPassword)
	primary, ambiguous := resolvePrimary(observations)
	foundPrimary := primary != ""
	if foundPrimary {
		setPrimary(ag, primary)
	}
	for _, o := range observations {
		podName, role := o.Pod, o.Role
		replicaRoles[podName] = role

		// Only stamp LastSeenPrimary when this pod is the active primary.
		// Preserving the previous value avoids an always-dirty patch.
		var lastSeenPrimary *metav1.Time
		if podName == primary {
			now := metav1.Now()
			lastSeenPrimary = &now
		} else if prev, ok := existing[podName]; ok {
			lastSeenPrimary = prev.LastSeenPrimary
		}

		statuses = append(statuses, sqlv1alpha1.AGReplicaStatus{
			Name:                 podName,
			Role:                 role,
			SynchronizationState: o.Health,
			Connected:            role != "",
			LastSeenPrimary:      lastSeenPrimary,
		})
	}
	ag.Status.ReplicaStatuses = statuses

	// If no live pod reported PRIMARY but the recorded primary is itself reporting
	// SECONDARY, the status.primaryReplica is stale — this happens after an
	// externally-initiated planned failover (e.g., ALTER AG FAILOVER run by the
	// preStop hook or by a test script) when the controller has not yet observed
	// the new primary.
	// Recover by identifying the unreachable pod as the inferred primary so that
	// reconcileFailover can correctly detect the pod failure and start the timer.
	if !foundPrimary && !ambiguous && replicaRoles[ag.Status.PrimaryReplica] == agRoleSecondary {
		log := logf.FromContext(ctx)
		unreachableCount := 0
		for i := range ag.Spec.Replicas {
			if replicaRoles[podNameForReplica(ag, i)] == "" {
				unreachableCount++
			}
		}
		for i := range ag.Spec.Replicas {
			podName := podNameForReplica(ag, i)
			if podName == ag.Status.PrimaryReplica {
				continue
			}
			if replicaRoles[podName] == "" { // GetAGRole failed → pod unreachable
				log.Info("Correcting stale primary: recorded primary is SECONDARY, guessed primary from first unreachable pod",
					"ag", ag.Spec.AGName, "stale", ag.Status.PrimaryReplica, "guessed", podName, "unreachableCount", unreachableCount)
				setPrimary(ag, podName)
				break
			}
		}
	}

	// Update pod labels so the listener and read-only Services route correctly.
	// This is best-effort: a labelling failure should not prevent status from being saved.
	if labelErr := r.reconcilePodLabels(ctx, ag); labelErr != nil {
		logf.FromContext(ctx).Error(labelErr, "Could not reconcile pod AG role labels")
	}

	// Set standard status conditions so users can use kubectl wait --for=condition=...
	if ag.Status.InitializationComplete {
		apimeta.SetStatusCondition(&ag.Status.Conditions, metav1.Condition{
			Type:               "Initialized",
			Status:             metav1.ConditionTrue,
			Reason:             "BootstrapComplete",
			Message:            "AG bootstrap completed successfully",
			ObservedGeneration: ag.Generation,
			LastTransitionTime: metav1.Now(),
		})
	}
	if foundPrimary {
		// Count healthy replicas to determine overall availability.
		healthyCount := 0
		for _, s := range statuses {
			if s.Connected && s.SynchronizationState == agHealthy {
				healthyCount++
			}
		}
		msg := fmt.Sprintf("Primary is %s; %d/%d replicas healthy", ag.Status.PrimaryReplica, healthyCount, len(statuses))
		apimeta.SetStatusCondition(&ag.Status.Conditions, metav1.Condition{
			Type:               sqlv1alpha1.ConditionAvailable,
			Status:             metav1.ConditionTrue,
			Reason:             "PrimaryHealthy",
			Message:            msg,
			ObservedGeneration: ag.Generation,
			LastTransitionTime: metav1.Now(),
		})
	} else {
		reason, message := "NoPrimary", "No replica is currently serving as PRIMARY"
		if ambiguous {
			reason = "MultiplePrimaries"
			message = "Several replicas report PRIMARY with the same AG sequence number; manual intervention required"
		}
		apimeta.SetStatusCondition(&ag.Status.Conditions, metav1.Condition{
			Type:               sqlv1alpha1.ConditionAvailable,
			Status:             metav1.ConditionFalse,
			Reason:             reason,
			Message:            message,
			ObservedGeneration: ag.Generation,
			LastTransitionTime: metav1.Now(),
		})
	}

	return observations, r.Status().Patch(ctx, ag, patch)
}

// buildAGStatefulSet constructs the StatefulSet for all AG replicas.
// All replicas share the same image, config, and storage spec. PodAntiAffinity
// ensures replicas are spread across nodes in multi-node clusters.
func (r *SQLServerAvailabilityGroupReconciler) buildAGStatefulSet(ag *sqlv1alpha1.SQLServerAvailabilityGroup) *appsv1.StatefulSet {
	labels := map[string]string{
		"app":                          ag.Name,
		"role":                         "mssql-ag",
		"app.kubernetes.io/name":       "sqlserveravailabilitygroup",
		"app.kubernetes.io/instance":   ag.Name,
		"app.kubernetes.io/managed-by": "sql-on-k8s-operator",
	}
	replicas := int32(len(ag.Spec.Replicas))
	// Covers the preStop failover plus SQL Server's own shutdown.
	gracePeriod := int64(120)
	port := int32(1433)
	endpointPort := ag.Spec.EndpointPort
	if endpointPort == 0 {
		endpointPort = 5022
	}
	edition := ag.Spec.Edition
	if edition == "" {
		edition = "Developer"
	}
	acceptEULA := ag.Spec.AcceptEULA
	if acceptEULA == "" {
		acceptEULA = "Y"
	}

	accessModes := ag.Spec.Storage.AccessModes
	if len(accessModes) == 0 {
		accessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	}
	dataSize := ag.Spec.Storage.DataVolumeSize
	if dataSize.IsZero() {
		dataSize = resource.MustParse("10Gi")
	}

	// Both SA_PASSWORD (legacy) and MSSQL_SA_PASSWORD (current) are set from the
	// same secret so the image works regardless of SQL Server version. Microsoft
	// deprecated SA_PASSWORD starting with SQL Server 2019 CU; MSSQL_SA_PASSWORD
	// is the preferred name going forward.
	envVars := []corev1.EnvVar{
		{Name: "ACCEPT_EULA", Value: acceptEULA},
		{Name: "MSSQL_PID", Value: edition},
		{Name: "MSSQL_AGENT_ENABLED", Value: "true"},
		{Name: "AG_NAME", Value: ag.Spec.AGName},
		{
			Name: "SA_PASSWORD",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &ag.Spec.SAPasswordSecretRef,
			},
		},
		{
			Name: "MSSQL_SA_PASSWORD",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &ag.Spec.SAPasswordSecretRef,
			},
		},
	}

	if ag.Spec.Timezone != "" {
		envVars = append(envVars, corev1.EnvVar{Name: "TZ", Value: ag.Spec.Timezone})
	}
	for _, e := range ag.Spec.AdditionalEnvVars {
		// The webhook rejects these too, but it can be disabled.
		if !slices.Contains(sqlv1alpha1.AGManagedEnvVars, e.Name) {
			envVars = append(envVars, e)
		}
	}

	// PodAntiAffinity: prefer spreading replicas across different nodes
	antiAffinity := &corev1.Affinity{
		PodAntiAffinity: &corev1.PodAntiAffinity{
			PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{
				{
					Weight: 100,
					PodAffinityTerm: corev1.PodAffinityTerm{
						LabelSelector: &metav1.LabelSelector{
							MatchLabels: map[string]string{"app": ag.Name, "role": "mssql-ag"},
						},
						TopologyKey: "kubernetes.io/hostname",
					},
				},
			},
		},
	}

	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ag.Name,
			Namespace: ag.Namespace,
			Labels:    labels,
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas:            &replicas,
			ServiceName:         ag.Name + "-headless",
			PodManagementPolicy: appsv1.ParallelPodManagement,
			// The operator restarts pods itself (see reconcileRollout); Kubernetes cannot see AG synchronization.
			UpdateStrategy: appsv1.StatefulSetUpdateStrategy{
				Type: appsv1.OnDeleteStatefulSetStrategyType,
			},
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: map[string]string{configHashAnnotation: configHash(agMSSQLConf(ag))}},
				Spec: corev1.PodSpec{
					// fsGroup 10001 is the mssql group; required so the SQL Server
					// process can read/write data files on the mounted PVC volume.
					// See: https://learn.microsoft.com/en-us/sql/linux/sql-server-linux-kubernetes-best-practices-statefulsets
					SecurityContext: &corev1.PodSecurityContext{
						FSGroup: func() *int64 { g := int64(10001); return &g }(),
					},
					TerminationGracePeriodSeconds: &gracePeriod,

					Affinity:     antiAffinity,
					NodeSelector: ag.Spec.NodeSelector,
					Tolerations:  ag.Spec.Tolerations,
					Containers: []corev1.Container{
						{
							Name:      "mssql",
							Image:     ag.Spec.Image,
							Env:       envVars,
							Resources: ag.Spec.Resources,
							Ports: []corev1.ContainerPort{
								{Name: "mssql", ContainerPort: port, Protocol: corev1.ProtocolTCP},
								{Name: "hadr", ContainerPort: endpointPort, Protocol: corev1.ProtocolTCP},
							},
							VolumeMounts: []corev1.VolumeMount{
								{Name: "mssql-data", MountPath: "/var/opt/mssql"},
								{Name: "mssql-conf", MountPath: "/var/opt/mssql/mssql.conf", SubPath: "mssql.conf"},
							},
							LivenessProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									Exec: &corev1.ExecAction{
										Command: []string{"/bin/bash", "-c", probeScript},
									},
								},
								InitialDelaySeconds: 90,
								PeriodSeconds:       30,
								FailureThreshold:    5,
								TimeoutSeconds:      15,
							},
							ReadinessProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									Exec: &corev1.ExecAction{
										Command: []string{"/bin/bash", "-c", readinessProbeScript},
									},
								},
								InitialDelaySeconds: 45,
								PeriodSeconds:       15,
								FailureThreshold:    3,
								TimeoutSeconds:      10,
							},
							Lifecycle: &corev1.Lifecycle{
								PreStop: &corev1.LifecycleHandler{
									Exec: &corev1.ExecAction{
										Command: []string{"/bin/bash", "-c", preStopScript},
									},
								},
							},
						},
					},
					Volumes: []corev1.Volume{
						{
							Name: "mssql-conf",
							VolumeSource: corev1.VolumeSource{
								ConfigMap: &corev1.ConfigMapVolumeSource{
									LocalObjectReference: corev1.LocalObjectReference{
										Name: ag.Name + "-mssql-conf",
									},
								},
							},
						},
					},
				},
			},
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "mssql-data", Labels: labels},
					Spec: corev1.PersistentVolumeClaimSpec{
						AccessModes:      accessModes,
						StorageClassName: ag.Spec.Storage.StorageClassName,
						Resources: corev1.VolumeResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceStorage: dataSize,
							},
						},
					},
				},
			},
		},
	}
}

// podIsStopping also covers a missing pod; recovery against either only disrupts the primary.
func (r *SQLServerAvailabilityGroupReconciler) podIsStopping(ctx context.Context, namespace, name string) bool {
	pod := &corev1.Pod{}
	if err := r.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, pod); err != nil {
		return errors.IsNotFound(err)
	}
	return !pod.DeletionTimestamp.IsZero()
}

// setPrimary records the primary and forgets the failed health checks of the previous one.
func setPrimary(ag *sqlv1alpha1.SQLServerAvailabilityGroup, podName string) {
	if ag.Status.PrimaryReplica != podName {
		ag.Status.PrimaryDiagsFailures = 0
	}
	ag.Status.PrimaryReplica = podName
}

// primaryDownPoll is how often a failed primary is checked for having restarted.
const primaryDownPoll = 2 * time.Second

var errPrimaryUnreachable = fmt.Errorf("the primary did not answer")

// primaryStoppedAnswering decides whether a primary that is K8s-Ready but does not answer counts as failed:
// at once if the secondaries lost it too, otherwise after several attempts.
func (r *SQLServerAvailabilityGroupReconciler) primaryStoppedAnswering(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, observations []replicaObservation,
) bool {
	failures, unhealthy := evaluatePrimaryDiagsResult(ag.Status.PrimaryDiagsFailures, sqlutil.ServerDiagnostics{}, errPrimaryUnreachable, "")
	r.recordPrimaryDiagsFailures(ctx, ag, failures)
	lost := primaryLost(observations, ag.Status.PrimaryReplica)
	logf.FromContext(ctx).Info("Primary is K8s-Ready but does not answer",
		"pod", ag.Status.PrimaryReplica, "consecutiveFailures", failures, "secondariesDisconnected", lost)
	return unhealthy || lost
}

func (r *SQLServerAvailabilityGroupReconciler) recordPrimaryDiagsFailures(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, count int32,
) {
	if count == ag.Status.PrimaryDiagsFailures {
		return
	}
	patch := client.MergeFrom(ag.DeepCopy())
	ag.Status.PrimaryDiagsFailures = count
	if err := r.Status().Patch(ctx, ag, patch); err != nil {
		logf.FromContext(ctx).Info("Could not persist PrimaryDiagsFailures counter", "err", err)
	}
}

// startupGrace covers the readiness probe's initial delay and a few attempts.
const startupGrace = 90 * time.Second

// startingUp reports whether SQL Server started recently and the pod has not been Ready since.
func startingUp(pod *corev1.Pod, now time.Time) bool {
	var started time.Time
	for _, c := range pod.Status.ContainerStatuses {
		if c.Name == containerName && c.State.Running != nil {
			started = c.State.Running.StartedAt.Time
		}
	}
	if started.IsZero() || !pod.DeletionTimestamp.IsZero() || now.Sub(started) >= startupGrace {
		return false
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status != corev1.ConditionTrue && !c.LastTransitionTime.After(started)
		}
	}
	return false
}

func (r *SQLServerAvailabilityGroupReconciler) servesAsPrimary(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, podName string,
) bool {
	saPassword, err := r.getSAPassword(ctx, ag)
	if err != nil {
		return false
	}
	exec := &sqlutil.Executor{Client: r.KubeClient, RestConfig: r.RestConfig}
	role, err := exec.GetAGRole(ctx, ag.Namespace, podName, containerName, saPassword, ag.Spec.AGName)
	return err == nil && role == agRolePrimary
}

// isPodReady returns true if the pod has a Ready condition with status True.
func isPodReady(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// selectFailoverTarget picks the best synchronous secondary for an unplanned failover.
//
// Selection is done in two passes:
//  1. Prefer replicas whose synchronization_health_desc = HEALTHY (all databases SYNCHRONIZED).
//     This guarantees zero data loss for synchronous-commit replicas.
//  2. If no HEALTHY replica is found (e.g. primary just died and secondaries are still
//     transitioning, or SQL Server is temporarily unresponsive), fall back to the first
//     configured SynchronousCommit/Automatic replica. SQL Server will accept FAILOVER on
//     a synchronized replica even when the primary is offline (it checks the persisted
//     synchronization state). If the replica was not synchronized, SQL Server returns
//     error 41142 and the operator retries on the next reconcile.
//
// A replica is considered for either pass only when:
//   - AvailabilityMode = SynchronousCommit — async replicas are never auto-failed over to.
//   - FailoverMode = Automatic — only replicas explicitly configured for automatic failover.
//
// NOTE: We intentionally do NOT pre-filter candidates by SQL reachability. After an unplanned
// primary failure, secondaries may be temporarily unresponsive to SELECT 1 (e.g. RESOLVING
// state transitions, redo thread activity, or transient kubelet exec latency). Skipping them
// entirely would leave the AG in a headless state indefinitely. Instead, we capture them as
// best-effort candidates and let the subsequent FAILOVER command retry until the target
// is ready to accept commands (or SQL Server rejects with 41142 if not synchronized).
//
// NOTE: synchronization_state_desc (SYNCHRONIZED/SYNCHRONIZING) lives in
// sys.dm_hadr_DATABASE_replica_states, not sys.dm_hadr_availability_replica_states.
// We use GetAGSyncState which reads synchronization_health_desc (HEALTHY/PARTIALLY_HEALTHY/
// NOT_HEALTHY) from the replica-level DMV — the correct aggregate for this decision.
func (r *SQLServerAvailabilityGroupReconciler) selectFailoverTarget(ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup) (string, error) {
	log := logf.FromContext(ctx)
	saPassword, err := r.getSAPassword(ctx, ag)
	if err != nil {
		return "", err
	}
	exec := &sqlutil.Executor{Client: r.KubeClient, RestConfig: r.RestConfig}

	// Split the best-effort fallback into two tiers: a reachable-but-not-HEALTHY
	// replica is always preferred over an unreachable replica because FAILOVER
	// against an unreachable pod will itself fail and force another reconcile.
	var bestEffortReachable string   // reachable but not HEALTHY
	var bestEffortUnreachable string // sync health query failed (SQL unreachable)
	for i, rep := range ag.Spec.Replicas {
		podName := podNameForReplica(ag, i)
		if podName == ag.Status.PrimaryReplica {
			continue
		}
		if effectiveReplica(ag, i).AvailabilityMode != sqlv1alpha1.SynchronousCommit {
			continue // never auto-failover to asynchronous replicas
		}
		if rep.FailoverMode != sqlv1alpha1.FailoverModeAutomatic {
			continue // only promote replicas explicitly configured for automatic failover
		}

		// Check replica-level synchronization health.
		// If the check fails (SQL Server temporarily unreachable), keep the candidate as
		// best-effort rather than skipping it entirely. The FAILOVER command will be
		// retried and will succeed once the target's SQL Server is ready to accept commands.
		health, hErr := exec.GetAGSyncState(ctx, ag.Namespace, podName, containerName, saPassword, ag.Spec.AGName)
		if hErr != nil {
			log.Info("Could not check sync health for candidate; keeping as unreachable best-effort fallback",
				"pod", podName, "err", hErr)
			if bestEffortUnreachable == "" {
				bestEffortUnreachable = podName
			}
			continue
		}

		log.Info("Candidate synchronous replica sync health", "pod", podName, "health", health)
		if health == agHealthy {
			// All databases SYNCHRONIZED — ideal target, no data loss.
			return podName, nil
		}

		// Reachable but not HEALTHY (e.g. primary just died, replica is transitioning).
		// Preferred over an unreachable replica because the subsequent FAILOVER
		// command at least has a live SQL Server to return 41142 or succeed.
		if bestEffortReachable == "" {
			bestEffortReachable = podName
		}
		log.Info("Candidate not HEALTHY; keeping as reachable best-effort fallback", "pod", podName, "health", health)
	}

	if bestEffortReachable != "" {
		log.Info("No HEALTHY replica found; using reachable best-effort replica for failover",
			"pod", bestEffortReachable)
		return bestEffortReachable, nil
	}
	if bestEffortUnreachable != "" {
		log.Info("No HEALTHY or reachable replica found; using unreachable best-effort replica for failover",
			"pod", bestEffortUnreachable)
		return bestEffortUnreachable, nil
	}

	return "", fmt.Errorf("no SynchronousCommit replica with failoverMode=Automatic available for automatic failover")
}

// reconcileResolvingReplicas detects secondaries stuck in RESOLVING role (CLUSTER_TYPE = EXTERNAL)
// and transitions each one to SECONDARY by issuing ALTER AVAILABILITY GROUP SET (ROLE = SECONDARY).
//
// This handles the pod-restart case: after an unplanned failover, the killed primary pod
// restarts and reconnects to the AG but remains in RESOLVING state indefinitely — SQL Server
// requires the external cluster manager to explicitly grant it the SECONDARY role.
//
// When SET(ROLE=SECONDARY) fails with Msg 41104 ("previous error"), the operator
// issues ALTER AG OFFLINE + bilateral endpoint restart (on both the stuck replica
// and the current primary) to clear stale transport state and force reconnection.
func (r *SQLServerAvailabilityGroupReconciler) reconcileResolvingReplicas(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, observations []replicaObservation,
) (hadAny bool, err error) {
	log := logf.FromContext(ctx)
	if !ag.Status.InitializationComplete || ag.Status.PrimaryReplica == "" {
		return false, nil
	}
	// Its preStop hook may be promoting a secondary right now.
	if r.podIsStopping(ctx, ag.Namespace, ag.Status.PrimaryReplica) {
		return true, nil
	}
	saPassword, err := r.getSAPassword(ctx, ag)
	if err != nil {
		return false, err
	}
	exec := &sqlutil.Executor{Client: r.KubeClient, RestConfig: r.RestConfig}

	// Verify the recorded primary is actually serving as PRIMARY before querying
	// RESOLVING replicas against it — mirrors the guard in
	// reconcileNotSynchronizingReplicas. If the recorded primary is stale (e.g.
	// mid-failover), running this query against the wrong pod can return a
	// misleading set and cause the operator to issue SET(ROLE=SECONDARY) against
	// the genuine new primary, triggering Msg 41104 and ALTER AG OFFLINE.
	actualRole, roleErr := exec.GetAGRole(ctx, ag.Namespace, ag.Status.PrimaryReplica, containerName, saPassword, ag.Spec.AGName)
	if roleErr != nil {
		log.Info("Could not verify primary role; skipping RESOLVING recovery", "pod", ag.Status.PrimaryReplica, "err", roleErr)
		return false, nil
	}
	if actualRole != agRolePrimary {
		log.Info("Recorded primary is not in PRIMARY role; skipping RESOLVING recovery",
			"pod", ag.Status.PrimaryReplica, "role", actualRole)
		return false, nil
	}

	result, err := exec.ExecSQL(ctx, ag.Namespace, ag.Status.PrimaryReplica, containerName, saPassword,
		sqlutil.ResolvingReplicasSQL(ag.Spec.AGName))
	if err != nil {
		log.Error(err, "Could not query RESOLVING replicas from primary; skipping recovery this cycle",
			"pod", ag.Status.PrimaryReplica)
		return false, nil
	}

	for _, podName := range resolvingPods(ag, result.Stdout, observations) {
		if podName == ag.Status.PrimaryReplica {
			log.Info("Skipping re-seat: pod is the current primary", "pod", podName)
			continue
		}

		hadAny = true
		if r.podIsStopping(ctx, ag.Namespace, podName) {
			continue
		}

		log.Info("Detected RESOLVING secondary; transitioning to SECONDARY", "pod", podName)

		if setRes, setErr := exec.ExecSQL(ctx, ag.Namespace, podName, containerName, saPassword,
			sqlutil.SetRoleToSecondarySQL(ag.Spec.AGName)); setErr != nil {
			if sqlutil.HasSQLError(setRes, setErr, sqlutil.ErrCodePreviousError) {
				r.handle41104(ctx, ag, exec, saPassword, podName)
			} else {
				log.Error(setErr, "Could not set SECONDARY role on RESOLVING replica", "pod", podName)
			}
		} else {
			r.clear41104Tracking(ag, podName)
			log.Info("Set SECONDARY role on RESOLVING replica", "pod", podName)
		}
	}
	return hadAny, nil
}

// resolvingPods merges what the primary reports with what each replica says about itself: the primary
// keeps showing a replica that was taken offline as a connected SECONDARY.
func resolvingPods(
	ag *sqlv1alpha1.SQLServerAvailabilityGroup, primaryView string, observations []replicaObservation,
) []string {
	var pods []string
	for line := range strings.SplitSeq(primaryView, "\n") {
		if name := strings.TrimSpace(line); strings.HasPrefix(name, ag.Name+"-") {
			pods = append(pods, name)
		}
	}
	for _, o := range observations {
		if o.Role == agRoleResolving && !slices.Contains(pods, o.Pod) {
			pods = append(pods, o.Pod)
		}
	}
	return pods
}

// reconcileNotSynchronizingReplicas detects SECONDARY replicas whose databases are stuck
// in NOT SYNCHRONIZING state (CLUSTER_TYPE = EXTERNAL) and re-seats them by issuing
// ALTER AVAILABILITY GROUP SET (ROLE = SECONDARY).
//
// When SET(ROLE=SECONDARY) fails with Msg 41104, the operator delegates to handle41104
// which issues ALTER AG OFFLINE + bilateral endpoint restart.
//
// When re-seats succeed but the replica remains NOT SYNCHRONIZING, the operator escalates:
// - At 15s: restart the secondary's HADR endpoint (clears collateral damage).
// - At 30s: escalate to bilateral restart (secondary + primary endpoints).
// A replica that is CONNECTED is given much longer, see reseatCooldown.
// This handles both direct connectivity failures and bystander damage from primary
// endpoint restarts triggered by recovery of other replicas.
func (r *SQLServerAvailabilityGroupReconciler) reconcileNotSynchronizingReplicas(ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup) (hadAny bool, err error) {
	log := logf.FromContext(ctx)
	if !ag.Status.InitializationComplete || ag.Status.PrimaryReplica == "" {
		return false, nil
	}
	if r.podIsStopping(ctx, ag.Namespace, ag.Status.PrimaryReplica) {
		return true, nil
	}
	saPassword, err := r.getSAPassword(ctx, ag)
	if err != nil {
		return false, err
	}
	exec := &sqlutil.Executor{Client: r.KubeClient, RestConfig: r.RestConfig}

	actualRole, roleErr := exec.GetAGRole(ctx, ag.Namespace, ag.Status.PrimaryReplica, containerName, saPassword, ag.Spec.AGName)
	if roleErr != nil {
		log.Info("Could not verify primary role; skipping NOT SYNCHRONIZING check", "pod", ag.Status.PrimaryReplica, "err", roleErr)
		return false, nil
	}
	if actualRole != agRolePrimary {
		log.Info("Recorded primary is not in PRIMARY role; skipping NOT SYNCHRONIZING re-seat",
			"pod", ag.Status.PrimaryReplica, "role", actualRole)
		return false, nil
	}

	notSyncPods, connected := r.queryNotSynchronizingPods(ctx, ag, exec, saPassword)
	if r.clearRecoveredReplicas(ag, notSyncPods) {
		r.clearReplicaRecoveryFailed(ctx, ag)
	}
	if len(notSyncPods) == 0 {
		return false, nil
	}

	for _, podName := range notSyncPods {
		// Guard: never re-seat the primary. After a planned failover the
		// outgoing primary's DMVs can briefly report the new primary as a
		// NOT SYNCHRONIZING SECONDARY before the role change propagates.
		// If the query ran against a stale PrimaryReplica value the new
		// primary ends up in notSyncPods. Re-seating it triggers Msg 41104
		// → ALTER AG OFFLINE, which wrecks the primary.
		if podName == ag.Status.PrimaryReplica {
			log.Info("Skipping re-seat: pod is the current primary", "pod", podName)
			continue
		}

		hadAny = true
		if r.podIsStopping(ctx, ag.Namespace, podName) {
			continue
		}

		if resumed, resumeErr := exec.ResumeAfterRestart(ctx, ag.Namespace, podName, containerName, saPassword); resumeErr != nil {
			log.Info("Could not resume databases after a restart", "pod", podName, "err", resumeErr)
		} else if resumed > 0 {
			log.Info("Resumed databases that a restart had left suspended", "pod", podName, "databases", resumed)
			continue
		}

		if r.seedInterrupted(ctx, ag, exec, saPassword, podName) {
			continue
		}

		// Only skip a re-seat when SQL Server reports an active automatic
		// seeding operation for this secondary in sys.dm_hadr_automatic_seeding.
		// SET (ROLE = SECONDARY) during an active seed cancels the VDI restore
		// (reason 215). Transient non-ONLINE states on the secondary (RESTORING
		// on SQL startup, brief RECOVERY_PENDING after a pod recreate) are NOT
		// true seeding and must NOT block the re-seat.
		if active := r.activeAutomaticSeeding(ctx, ag, exec, saPassword, podName); len(active) > 0 {
			secondaryStates := r.secondaryDatabaseStates(ctx, ag, exec, saPassword, podName)
			log.Info("VDI automatic seeding in progress on primary; skipping re-seat",
				"pod", podName, "seedingStates", active, "secondaryDatabaseStates", secondaryStates)
			continue
		}

		if connected[podName] && r.isReverting(ctx, ag, exec, saPassword, podName) {
			continue
		}

		if connected[podName] && !r.reseatDue(ag, podName, time.Now()) {
			continue
		}

		dbStates := r.secondaryDatabaseStates(ctx, ag, exec, saPassword, podName)
		log.Info("Detected NOT SYNCHRONIZING secondary; re-seating with SET(ROLE=SECONDARY)",
			"pod", podName, "databases", dbStates)

		if setRes, setErr := exec.ExecSQL(ctx, ag.Namespace, podName, containerName, saPassword,
			sqlutil.SetRoleToSecondarySQL(ag.Spec.AGName)); setErr != nil {
			if sqlutil.HasSQLError(setRes, setErr, sqlutil.ErrCodePreviousError) {
				r.handle41104(ctx, ag, exec, saPassword, podName)
			} else {
				log.Error(setErr, "Could not re-seat NOT SYNCHRONIZING replica", "pod", podName)
			}
		} else {
			r.clear41104Tracking(ag, podName)
			r.reseatFirstFailureTime.Store(lastReseatKey(ag, podName), time.Now())
			log.Info("Re-seated NOT SYNCHRONIZING replica", "pod", podName)

			// Track how long this pod has been persistently NOT SYNCHRONIZING
			// despite successful re-seats. If transport is stale (e.g. collateral
			// damage from a bilateral endpoint restart on the primary for another
			// replica), restart this secondary's endpoint to force reconnection.
			// If secondary-only restart doesn't help, escalate to bilateral restart.
			stuckKey := ag.Namespace + "/" + ag.Name + "/" + podName + "/notSyncStuck"
			now := time.Now()
			firstRaw, _ := r.reseatFirstFailureTime.LoadOrStore(stuckKey, now)
			firstTime := firstRaw.(time.Time)
			stuckDur := now.Sub(firstTime)
			restartAfter, bilateralAfter := 15*time.Second, 30*time.Second
			if connected[podName] {
				restartAfter, bilateralAfter = 2*reseatCooldown, 3*reseatCooldown
			} else if hasHealthyPeer(ag, podName) {
				bilateralAfter = reseatCooldown
			}
			if stuckDur >= bilateralAfter {
				// Secondary-only restart already tried; bilateral restart is
				// guarded by a bounded retry counter with exponential backoff so
				// a single persistently-stuck secondary cannot hold the fleet in
				// a restart loop forever. The counter is keyed per-pod in the
				// same sync.Map the reseat tracking uses so the mass-recovery
				// cleanup loop above also removes it when the pod recovers.
				if !r.shouldAttemptBilateralRestart(ctx, ag, podName) {
					continue
				}
				log.Info("Secondary persistently NOT SYNCHRONIZING; escalating to bilateral endpoint restart",
					"pod", podName, "stuckFor", stuckDur.Round(time.Second))
				if _, epErr := exec.ExecSQL(ctx, ag.Namespace, podName, containerName, saPassword,
					sqlutil.RestartHADREndpointSQL()); epErr != nil {
					log.Error(epErr, "Could not restart HADR endpoint on stuck secondary", "pod", podName)
				}
				if ag.Status.PrimaryReplica != "" && ag.Status.PrimaryReplica != podName {
					log.Info("Restarting HADR endpoint on primary to clear bilateral transport state",
						"primary", ag.Status.PrimaryReplica)
					if _, epErr := exec.ExecSQL(ctx, ag.Namespace, ag.Status.PrimaryReplica, containerName, saPassword,
						sqlutil.RestartHADREndpointSQL()); epErr != nil {
						log.Error(epErr, "Could not restart HADR endpoint on primary", "pod", ag.Status.PrimaryReplica)
					}
				}
				r.recordBilateralRestart(ag, podName)
				// Reset timer — next cycle starts again with the secondary-only restart
				r.reseatFirstFailureTime.Store(stuckKey, now)
			} else if stuckDur >= restartAfter {
				log.Info("Secondary persistently NOT SYNCHRONIZING despite successful re-seats; restarting HADR endpoint",
					"pod", podName, "stuckFor", stuckDur.Round(time.Second))
				if _, epErr := exec.ExecSQL(ctx, ag.Namespace, podName, containerName, saPassword,
					sqlutil.RestartHADREndpointSQL()); epErr != nil {
					log.Error(epErr, "Could not restart HADR endpoint on stuck secondary", "pod", podName)
				}
				// Don't reset timer — allow escalation to bilateral
			}
		}
	}
	return hadAny, nil
}

const (
	// seedInterruptedAfter leaves time for a finished seed to be joined to the AG.
	seedInterruptedAfter = time.Minute
	maxSeedRestarts      = 3
)

func seedInterruptedKey(ag *sqlv1alpha1.SQLServerAvailabilityGroup, podName string) string {
	return ag.Namespace + "/" + ag.Name + "/" + podName + "/seedInterrupted"
}

func seedRestartsKey(ag *sqlv1alpha1.SQLServerAvailabilityGroup, podName string) string {
	return ag.Namespace + "/" + ag.Name + "/" + podName + "/seedRestarts"
}

// copyCameFromSeed reports whether a seed started shortly before the copy appeared. Any other copy, such as
// a backup the user restored to join it by hand, must not be dropped.
func copyCameFromSeed(copyAge time.Duration, seedAges []time.Duration) bool {
	return slices.ContainsFunc(seedAges, func(seedAge time.Duration) bool {
		lead := seedAge - copyAge
		return lead >= -5*time.Second && lead <= time.Minute
	})
}

// seedInterrupted handles a partial copy that no seed is writing to and reports whether there is one.
// The primary may still show that seed as running, but SQL Server never continues it.
func (r *SQLServerAvailabilityGroupReconciler) seedInterrupted(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, exec *sqlutil.Executor, saPassword, podName string,
) bool {
	log := logf.FromContext(ctx)
	database, copyAge, err := exec.GetInterruptedSeed(ctx, ag.Namespace, podName, containerName, saPassword)
	if err != nil {
		return false
	}
	key := seedInterruptedKey(ag, podName)
	if database == "" {
		r.reseatFirstFailureTime.Delete(key)
		return false
	}
	raw, _ := r.reseatFirstFailureTime.LoadOrStore(key, time.Now())
	if first, ok := raw.(time.Time); !ok || time.Since(first) < seedInterruptedAfter {
		return true
	}

	raw, _ = r.reseatFirstFailureTime.Load(seedRestartsKey(ag, podName))
	restarts, _ := raw.(int)
	seedAges, err := exec.GetSeedAges(ctx, ag.Namespace, ag.Status.PrimaryReplica, containerName, saPassword, podName, database)
	if err != nil {
		log.Info("Could not read the seeding history of the primary; will retry", "pod", podName, "err", err)
		return true
	}
	if restarts < maxSeedRestarts && copyCameFromSeed(copyAge, seedAges) {
		r.reseatFirstFailureTime.Store(seedRestartsKey(ag, podName), restarts+1)
		r.reseatFirstFailureTime.Delete(key)
		if err := restartSeed(ctx, ag, exec, saPassword, podName, database); err != nil {
			log.Error(err, "Could not restart an interrupted seed", "pod", podName, "database", database)
		} else {
			log.Info("Dropped an incomplete copy and restarted seeding", "pod", podName, "database", database, "attempt", restarts+1)
		}
		return true
	}

	reason := "the operator cannot tell where the incomplete copy came from"
	if restarts >= maxSeedRestarts {
		reason = fmt.Sprintf("seeding failed again after %d restarts", restarts)
	}
	log.Info("Seeding was interrupted; manual intervention required", "pod", podName, "database", database, "reason", reason)
	r.patchReplicaRecoveryFailed(ctx, ag, "SeedingInterrupted", fmt.Sprintf(
		"Seeding of database %s to %s was interrupted and %s; drop the incomplete copy on that replica and restart seeding, see README",
		database, podName, reason))
	return true
}

func restartSeed(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, exec *sqlutil.Executor, saPassword, podName, database string,
) error {
	if _, err := exec.ExecSQL(ctx, ag.Namespace, podName, containerName, saPassword, sqlutil.DropInterruptedSeedSQL(database)); err != nil {
		return fmt.Errorf("could not drop the incomplete copy: %w", err)
	}
	for _, mode := range []string{"MANUAL", "AUTOMATIC"} {
		query := sqlutil.SetSeedingModeSQL(ag.Spec.AGName, podName, mode)
		if _, err := exec.ExecSQL(ctx, ag.Namespace, ag.Status.PrimaryReplica, containerName, saPassword, query); err != nil {
			return fmt.Errorf("could not set seeding mode %s: %w", mode, err)
		}
	}
	return nil
}

// isReverting reports whether the pod is undoing log the new primary never received. Dropping its
// connection restarts the undo from the beginning, so the time it takes does not count as being stuck.
func (r *SQLServerAvailabilityGroupReconciler) isReverting(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, exec *sqlutil.Executor, saPassword, podName string,
) bool {
	remainingKB, reverting, err := exec.GetRevertProgress(ctx, ag.Namespace, podName, containerName, saPassword)
	if err != nil || !reverting {
		return false
	}
	r.reseatFirstFailureTime.Delete(ag.Namespace + "/" + ag.Name + "/" + podName + "/notSyncStuck")
	logf.FromContext(ctx).Info("Secondary is reverting to the new primary's state; leaving it alone",
		"pod", podName, "remainingKB", remainingKB)
	return true
}

// handle41104 manages Msg 41104 failures ("The Availability Group resource manager
// is waiting for a previous error to be resolved").
//
// Recovery strategy depends on the pod's local AG role:
//
//  1. LOCAL ROLE = PRIMARY:
//     Leave it alone. It may have been promoted a moment ago; fenceStalePrimaries
//     compares sequence numbers and takes it offline if it really is stale.
//
//  2. LOCAL ROLE = RESOLVING (unplanned failover — pod killed and restarted):
//     The AG resource manager has stale primary metadata and a latched connection
//     error. After 15 s, issue ALTER AG OFFLINE + bilateral endpoint restart
//     (restart endpoints on both the stuck replica AND the current primary).
//     The mirroring transport caches connection state on both sides — restarting
//     only one side is insufficient. OFFLINE clears stale primary_replica metadata;
//     bilateral endpoint restart forces fresh connections in both directions.
//     If the first attempt fails, retry every 90 s.
//
// No DROP/JOIN, no REMOVE/ADD — those risk triggering a full re-seed if a log
// backup truncates the chain between operations.
func (r *SQLServerAvailabilityGroupReconciler) handle41104(
	ctx context.Context,
	ag *sqlv1alpha1.SQLServerAvailabilityGroup,
	exec *sqlutil.Executor,
	saPassword, podName string,
) {
	log := logf.FromContext(ctx)
	cooldownKey := ag.Namespace + "/" + ag.Name + "/" + podName

	now := time.Now()
	firstRaw, _ := r.reseatFirstFailureTime.LoadOrStore(cooldownKey, now)
	firstTime := firstRaw.(time.Time)
	stuckDuration := now.Sub(firstTime)

	localRole, roleErr := exec.GetAGRole(ctx, ag.Namespace, podName, containerName, saPassword, ag.Spec.AGName)
	if roleErr == nil && localRole == agRolePrimary {
		log.Info("Msg 41104; pod reports PRIMARY, checking the topology again", "pod", podName)
		return
	}

	// RESOLVING case (unplanned failover): the AG resource has stale primary
	// metadata and a latched connection error. After 30 s, issue OFFLINE +
	// endpoint restart. The transport needs ~30 s to reconnect; the next
	// reconcile cycle will retry SET(ROLE=SECONDARY).
	// If the first attempt didn't work, retry every 90 s.
	offlineKey := cooldownKey + "/offlineRestart"
	lastRaw, offlineDone := r.reseatFirstFailureTime.Load(offlineKey)
	canRetry := false
	if offlineDone {
		lastTime := lastRaw.(time.Time)
		canRetry = now.Sub(lastTime) >= 90*time.Second
	}

	if (!offlineDone || canRetry) && stuckDuration >= 15*time.Second {
		r.reseatFirstFailureTime.Store(offlineKey, now)
		log.Info("Msg 41104; pod in RESOLVING — issuing ALTER AG OFFLINE + bilateral endpoint restart",
			"pod", podName, "stuckFor", stuckDuration.Round(time.Second), "retry", canRetry)
		if _, offErr := exec.ExecSQL(ctx, ag.Namespace, podName, containerName, saPassword,
			sqlutil.SetAGOfflineSQL(ag.Spec.AGName)); offErr != nil {
			log.Error(offErr, "Could not take AG OFFLINE on RESOLVING replica", "pod", podName)
		}
		// Restart endpoint on the SECONDARY (stuck replica) to clear stale connections.
		if _, epErr := exec.ExecSQL(ctx, ag.Namespace, podName, containerName, saPassword,
			sqlutil.RestartHADREndpointSQL()); epErr != nil {
			log.Error(epErr, "Could not restart HADR endpoint on RESOLVING replica", "pod", podName)
		}
		// Restart endpoint on the PRIMARY too — the transport timeout is bilateral;
		// the primary also caches stale connection state for the returning replica
		// and won't attempt a fresh connection until its own endpoint is cycled.
		// That pauses writes, so it waits while another secondary keeps the AG working.
		if ag.Status.PrimaryReplica != "" && ag.Status.PrimaryReplica != podName &&
			(!hasHealthyPeer(ag, podName) || stuckDuration >= reseatCooldown) {
			log.Info("Restarting HADR endpoint on primary to clear bilateral transport state",
				"primary", ag.Status.PrimaryReplica)
			if _, epErr := exec.ExecSQL(ctx, ag.Namespace, ag.Status.PrimaryReplica, containerName, saPassword,
				sqlutil.RestartHADREndpointSQL()); epErr != nil {
				log.Error(epErr, "Could not restart HADR endpoint on primary", "pod", ag.Status.PrimaryReplica)
			}
		}
		return
	}

	log.Info("Msg 41104; waiting for AG resource manager to clear previous error",
		"pod", podName, "stuckFor", stuckDuration.Round(time.Second))
}

// clear41104Tracking clears the 41104 failure tracking for a pod (called on success).
func (r *SQLServerAvailabilityGroupReconciler) clear41104Tracking(
	ag *sqlv1alpha1.SQLServerAvailabilityGroup, podName string,
) {
	cooldownKey := ag.Namespace + "/" + ag.Name + "/" + podName
	r.reseatFirstFailureTime.Delete(cooldownKey)
	r.reseatFirstFailureTime.Delete(cooldownKey + "/offlineRestart")
}

// clearRecoveredReplicas drops recovery state for HEALTHY replicas and reports whether all are HEALTHY.
// Absence from notSyncPods alone is not recovery: a disconnected replica also drops out of that list.
func (r *SQLServerAvailabilityGroupReconciler) clearRecoveredReplicas(
	ag *sqlv1alpha1.SQLServerAvailabilityGroup, notSyncPods []string,
) (allHealthy bool) {
	allHealthy = len(ag.Status.ReplicaStatuses) > 0
	for _, s := range ag.Status.ReplicaStatuses {
		if s.SynchronizationState != agHealthy || slices.Contains(notSyncPods, s.Name) {
			allHealthy = false
			continue
		}
		r.clear41104Tracking(ag, s.Name)
		r.reseatFirstFailureTime.Delete(ag.Namespace + "/" + ag.Name + "/" + s.Name + "/notSyncStuck")
		r.reseatFirstFailureTime.Delete(bilateralAttemptsKey(ag, s.Name))
		r.reseatFirstFailureTime.Delete(lastReseatKey(ag, s.Name))
		r.reseatFirstFailureTime.Delete(seedInterruptedKey(ag, s.Name))
		r.reseatFirstFailureTime.Delete(seedRestartsKey(ag, s.Name))
	}
	return allHealthy
}

func (r *SQLServerAvailabilityGroupReconciler) clearReplicaRecoveryFailed(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup,
) {
	if !apimeta.IsStatusConditionTrue(ag.Status.Conditions, "ReplicaRecoveryFailed") {
		return
	}
	patch := client.MergeFrom(ag.DeepCopy())
	apimeta.SetStatusCondition(&ag.Status.Conditions, metav1.Condition{
		Type:               "ReplicaRecoveryFailed",
		Status:             metav1.ConditionFalse,
		Reason:             "ReplicasHealthy",
		ObservedGeneration: ag.Generation,
	})
	if err := r.Status().Patch(ctx, ag, patch); err != nil {
		logf.FromContext(ctx).Info("Could not clear ReplicaRecoveryFailed condition", "err", err)
	}
}

// reseatCooldown exceeds the 60-75s SQL Server needs to resynchronize; each re-seat starts that over.
const reseatCooldown = 90 * time.Second

// hasHealthyPeer reports whether another secondary is healthy. Restarting the primary's endpoint would
// disconnect that one too and pause writes.
func hasHealthyPeer(ag *sqlv1alpha1.SQLServerAvailabilityGroup, podName string) bool {
	return slices.ContainsFunc(ag.Status.ReplicaStatuses, func(s sqlv1alpha1.AGReplicaStatus) bool {
		return s.Name != podName && s.Role == agRoleSecondary && s.SynchronizationState == agHealthy
	})
}

const (
	// reattachTimeout limits how long a failover waits for the first secondary to follow the new primary.
	reattachTimeout = 40 * time.Second
	// reconnectAfter exceeds the few seconds a healthy connection needs, but not SQL Server's 10 s connection timeout.
	reconnectAfter = 8 * time.Second
	// reattachPoll keeps a frozen former primary from slowing down the others.
	reattachPoll = 2 * time.Second
)

// followsPrimary reports whether a secondary is synchronized with the current primary.
func followsPrimary(o replicaObservation) bool {
	return o.Reachable && o.Role == agRoleSecondary && o.Connected && (o.Health == agHealthy || o.Databases == 0)
}

// reattachSecondaries makes the secondaries follow a newly promoted primary, which can hold commits until one
// is synchronized. SQL Server ignores the command until the replica has connected to the new primary, so it is
// repeated, with growing gaps because each one starts the synchronization over.
func (r *SQLServerAvailabilityGroupReconciler) reattachSecondaries(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, exec *sqlutil.Executor, saPassword string,
) {
	log := logf.FromContext(ctx)
	ctx, cancel := context.WithTimeout(ctx, reattachTimeout)
	defer cancel()
	start := time.Now()
	firstTry := map[string]time.Time{}
	next := map[string]time.Time{}
	gap := map[string]time.Duration{}
	asked := map[string]bool{}
	for ctx.Err() == nil {
		pollCtx, stop := context.WithTimeout(ctx, reattachPoll)
		observations := observeReplicas(pollCtx, ag, exec, saPassword)
		stop()
		var disconnected []string
		for i, o := range observations {
			if o.Pod == ag.Status.PrimaryReplica || !o.Reachable {
				continue
			}
			// Until it was asked once, a secondary may still report its state with the old primary.
			if asked[o.Pod] && followsPrimary(o) && effectiveReplica(ag, i).AvailabilityMode == sqlv1alpha1.SynchronousCommit {
				log.Info("A secondary follows the new primary", "pod", o.Pod, "after", time.Since(start).Round(100*time.Millisecond).String())
				return
			}
			if tried, ok := firstTry[o.Pod]; ok && !o.Connected && time.Since(tried) >= reconnectAfter {
				disconnected = append(disconnected, o.Pod)
			}
		}
		if len(disconnected) > 0 {
			log.Info("No secondary follows the new primary; restarting the endpoints", "primary", ag.Status.PrimaryReplica, "disconnected", disconnected)
			restartEndpoints(ctx, ag, exec, saPassword, append(disconnected, ag.Status.PrimaryReplica))
			clear(firstTry)
			clear(next)
			clear(gap)
		}
		for _, o := range observations {
			if o.Pod == ag.Status.PrimaryReplica || !o.Reachable || time.Now().Before(next[o.Pod]) || (asked[o.Pod] && followsPrimary(o)) ||
				r.isReverting(ctx, ag, exec, saPassword, o.Pod) || len(r.activeAutomaticSeeding(ctx, ag, exec, saPassword, o.Pod)) > 0 {
				continue
			}
			_, err := exec.ExecSQL(ctx, ag.Namespace, o.Pod, containerName, saPassword, sqlutil.SetRoleToSecondarySQL(ag.Spec.AGName))
			log.Info("Asked a replica to follow the new primary", "pod", o.Pod, "role", o.Role, "connected", o.Connected, "accepted", err == nil)
			if _, ok := firstTry[o.Pod]; !ok {
				firstTry[o.Pod] = time.Now()
			}
			gap[o.Pod] = max(2*gap[o.Pod], 2*time.Second)
			next[o.Pod] = time.Now().Add(gap[o.Pod])
			if err == nil {
				asked[o.Pod] = true
				r.reseatFirstFailureTime.Store(lastReseatKey(ag, o.Pod), time.Now())
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(500 * time.Millisecond):
		}
	}
	log.Info("No secondary follows the new primary yet; will retry", "primary", ag.Status.PrimaryReplica)
}

func restartEndpoints(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, exec *sqlutil.Executor, saPassword string, pods []string,
) {
	var wg sync.WaitGroup
	for _, pod := range pods {
		wg.Go(func() {
			if _, err := exec.ExecSQL(ctx, ag.Namespace, pod, containerName, saPassword, sqlutil.RestartHADREndpointSQL()); err != nil {
				logf.FromContext(ctx).Error(err, "Could not restart HADR endpoint", "pod", pod)
			}
		})
	}
	wg.Wait()
}

func lastReseatKey(ag *sqlv1alpha1.SQLServerAvailabilityGroup, podName string) string {
	return ag.Namespace + "/" + ag.Name + "/" + podName + "/lastReseat"
}

func (r *SQLServerAvailabilityGroupReconciler) reseatDue(
	ag *sqlv1alpha1.SQLServerAvailabilityGroup, podName string, now time.Time,
) bool {
	raw, _ := r.reseatFirstFailureTime.Load(lastReseatKey(ag, podName))
	last, reseated := raw.(time.Time)
	return !reseated || now.Sub(last) >= reseatCooldown
}

// bilateralAttemptsKey is the sync.Map key used for tracking bilateral HADR
// endpoint restart attempts against a stuck secondary.
func bilateralAttemptsKey(ag *sqlv1alpha1.SQLServerAvailabilityGroup, podName string) string {
	return ag.Namespace + "/" + ag.Name + "/" + podName + "/bilateralAttempts"
}

// shouldAttemptBilateralRestart returns true when the operator is permitted to
// perform another bilateral HADR endpoint restart against podName. It enforces
// two guards:
//
//  1. Attempt cap: after maxBilateralRestarts consecutive attempts without the
//     replica recovering, further attempts are skipped and a Degraded condition
//     (ReplicaRecoveryFailed) is surfaced so the incident is visible to the
//     operator instead of silently looping.
//  2. Exponential backoff: each attempt must wait base*2^attempts (capped at
//     bilateralRestartMaxBackoff) after the previous attempt. This caps the
//     blast radius of repeated bilateral restarts, which cycle the primary
//     endpoint and briefly disrupt every secondary.
func (r *SQLServerAvailabilityGroupReconciler) shouldAttemptBilateralRestart(
	ctx context.Context,
	ag *sqlv1alpha1.SQLServerAvailabilityGroup,
	podName string,
) bool {
	log := logf.FromContext(ctx)
	key := bilateralAttemptsKey(ag, podName)
	raw, loaded := r.reseatFirstFailureTime.Load(key)
	if !loaded {
		return true
	}
	state, ok := raw.(bilateralRestartState)
	if !ok {
		// Corrupted value (should never happen) — reset and allow.
		r.reseatFirstFailureTime.Delete(key)
		return true
	}
	if state.count >= maxBilateralRestarts {
		// Surface the exhaustion once per operator lifetime via the AG status
		// so operators can see it in `kubectl describe`. Re-patching on every
		// reconcile is cheap because the condition type/status are stable.
		r.patchReplicaRecoveryFailed(ctx, ag, "BilateralRestartLimitReached", fmt.Sprintf(
			"Replica %s remained NOT SYNCHRONIZING after %d bilateral endpoint restarts; manual intervention required",
			podName, state.count))
		log.Info("Bilateral restart limit reached; manual intervention required",
			"pod", podName, "attempts", state.count)
		return false
	}
	// Exponential backoff: base * 2^count, capped.
	// Cap shift at 30 to avoid overflow; 2^30 * 30s far exceeds the 10m cap.
	shift := min(state.count, 30)
	backoff := bilateralRestartBaseBackoff << shift
	if backoff > bilateralRestartMaxBackoff || backoff <= 0 {
		backoff = bilateralRestartMaxBackoff
	}
	if time.Since(state.lastAttempt) < backoff {
		log.Info("Bilateral restart deferred by backoff",
			"pod", podName, "attempts", state.count, "backoff", backoff.Round(time.Second),
			"elapsed", time.Since(state.lastAttempt).Round(time.Second))
		return false
	}
	return true
}

// recordBilateralRestart increments the bilateral restart counter for podName
// and stamps the current time as the most recent attempt. Called immediately
// after a bilateral restart is issued so the next check observes the new state.
func (r *SQLServerAvailabilityGroupReconciler) recordBilateralRestart(
	ag *sqlv1alpha1.SQLServerAvailabilityGroup, podName string,
) {
	key := bilateralAttemptsKey(ag, podName)
	raw, _ := r.reseatFirstFailureTime.Load(key)
	state, _ := raw.(bilateralRestartState)
	state.count++
	state.lastAttempt = time.Now()
	r.reseatFirstFailureTime.Store(key, state)
}

// patchReplicaRecoveryFailed sets a Degraded condition on the AG so operators
// can see that automatic recovery has been abandoned for a
// given replica. Errors are swallowed; the status patch is a best-effort
// signal and must not block the reconcile loop.
func (r *SQLServerAvailabilityGroupReconciler) patchReplicaRecoveryFailed(
	ctx context.Context,
	ag *sqlv1alpha1.SQLServerAvailabilityGroup,
	reason, message string,
) {
	log := logf.FromContext(ctx)
	patch := client.MergeFrom(ag.DeepCopy())
	apimeta.SetStatusCondition(&ag.Status.Conditions, metav1.Condition{
		Type:               "ReplicaRecoveryFailed",
		Status:             metav1.ConditionTrue,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: ag.Generation,
		LastTransitionTime: metav1.Now(),
	})
	if err := r.Status().Patch(ctx, ag, patch); err != nil {
		log.Info("Could not patch ReplicaRecoveryFailed condition", "err", err)
	}
}

// activeAutomaticSeeding queries sys.dm_hadr_automatic_seeding on the primary
// to determine whether an automatic seeding operation is currently in-flight
// toward secondaryPod. Returns the list of "<dbname>|<internal_state_desc>"
// entries for active seeds (INITIALIZING, WAITING_FOR_DATA, or RUNNING), or
// nil when no active seeding is observed or the primary is unreachable.
//
// Issuing SET (ROLE = SECONDARY) during an active seed cancels the VDI
// restore (SQL Server internal reason code 215). Other non-ONLINE transient
// states on the secondary (RESTORING on SQL restart, brief RECOVERY_PENDING
// after a pod recreate) are NOT real seeding and do not require blocking the
// re-seat.
func (r *SQLServerAvailabilityGroupReconciler) activeAutomaticSeeding(
	ctx context.Context,
	ag *sqlv1alpha1.SQLServerAvailabilityGroup,
	exec *sqlutil.Executor,
	saPassword string,
	secondaryPod string,
) []string {
	if ag.Status.PrimaryReplica == "" {
		return nil
	}
	res, err := exec.ExecSQL(ctx, ag.Namespace, ag.Status.PrimaryReplica, containerName, saPassword,
		sqlutil.ActiveAutomaticSeedingSQL(ag.Spec.AGName, secondaryPod))
	if err != nil {
		return nil
	}
	var active []string
	for line := range strings.SplitSeq(res.Stdout, "\n") {
		s := strings.TrimSpace(line)
		// sqlcmd prints a header and separator even when there are no rows.
		if seed, ok := strings.CutPrefix(s, "SEED|"); ok {
			active = append(active, seed)
		}
	}
	return active
}

// secondaryDatabaseStates returns a diagnostic snapshot of the user databases
// on secondaryPod as "<dbname>|<state_desc>|<sync_state>" entries. Used only
// for logging; returns nil on error so log sites fall back to a bare message.
func (r *SQLServerAvailabilityGroupReconciler) secondaryDatabaseStates(
	ctx context.Context,
	ag *sqlv1alpha1.SQLServerAvailabilityGroup,
	exec *sqlutil.Executor,
	saPassword string,
	secondaryPod string,
) []string {
	res, err := exec.ExecSQL(ctx, ag.Namespace, secondaryPod, containerName, saPassword,
		sqlutil.SecondaryAGDatabaseStatesSQL())
	if err != nil {
		return nil
	}
	var states []string
	for line := range strings.SplitSeq(res.Stdout, "\n") {
		s := strings.TrimSpace(line)
		if s != "" {
			states = append(states, s)
		}
	}
	return states
}

// queryNotSynchronizingPods returns the pod names of secondaries with databases
// in NOT SYNCHRONIZING state, as seen from the primary, and which of them are CONNECTED.
func (r *SQLServerAvailabilityGroupReconciler) queryNotSynchronizingPods(
	ctx context.Context,
	ag *sqlv1alpha1.SQLServerAvailabilityGroup,
	exec *sqlutil.Executor,
	saPassword string,
) (pods []string, connected map[string]bool) {
	result, err := exec.ExecSQL(ctx, ag.Namespace, ag.Status.PrimaryReplica, containerName, saPassword,
		sqlutil.NotSynchronizingReplicasSQL(ag.Spec.AGName))
	if err != nil {
		logf.FromContext(ctx).Info("Could not query NOT SYNCHRONIZING replicas from primary", "err", err)
		return nil, nil
	}
	agPrefix := ag.Name + "-"
	connected = map[string]bool{}
	for line := range strings.SplitSeq(result.Stdout, "\n") {
		replicaName, state, ok := strings.Cut(strings.TrimSpace(line), "|")
		if !ok || !strings.HasPrefix(replicaName, agPrefix) {
			continue
		}
		pods = append(pods, replicaName)
		connected[replicaName] = state == "CONNECTED"
	}
	return pods, connected
}

// failoverHeadlessAG handles the "headless AG" scenario: the recorded primary pod
// is K8s-Ready but is serving as SECONDARY/RESOLVING (e.g. after an unplanned kill +
// pod restart), leaving the AG with no active primary.
//
// Issues ALTER AVAILABILITY GROUP FAILOVER (not FORCE_FAILOVER_ALLOW_DATA_LOSS) on the
// best synchronous secondary. SQL Server verifies synchronization state locally and rejects
// the command with error 41142 if the target was not synchronized; the operator retries on
// the next reconcile rather than forcing a potentially lossy failover.
//
// Returns a non-empty ctrl.Result when it handled the situation (corrected status, issued
// failover, or queued a retry). Returns ctrl.Result{} when the pod is genuinely
// serving as PRIMARY (or SQL is unreachable — we treat that conservatively as healthy).
func (r *SQLServerAvailabilityGroupReconciler) failoverHeadlessAG(
	ctx context.Context,
	ag *sqlv1alpha1.SQLServerAvailabilityGroup,
	primaryPodName string,
	patch client.Patch,
) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	saPassword, pwErr := r.getSAPassword(ctx, ag)
	if pwErr != nil {
		return ctrl.Result{}, nil // can't verify — treat conservatively as healthy
	}
	exec := &sqlutil.Executor{Client: r.KubeClient, RestConfig: r.RestConfig}

	actualRole, _ := exec.GetAGRole(ctx, ag.Namespace, primaryPodName, containerName, saPassword, ag.Spec.AGName)
	if actualRole != agRoleSecondary && actualRole != agRoleResolving {
		return ctrl.Result{}, nil // pod IS primary (or SQL unreachable) — nothing to do
	}

	// Pod is K8s-Ready but NOT serving as primary. Check if another pod is.
	// Track how many peers were actually reachable so we can distinguish
	// "every pod is unreachable" (transient networking / API blip) from
	// "pods are reachable and none are PRIMARY" (genuine headless AG).
	// Without this gate, mass unreachability incorrectly looks like a headless
	// AG and triggers an unnecessary failover the moment SQL comes back.
	observations := observeReplicas(ctx, ag, exec, saPassword)
	reachablePeers := 0
	for _, o := range observations {
		if o.Pod != primaryPodName && o.Reachable {
			reachablePeers++
		}
	}
	actualPrimary, ambiguous := resolvePrimary(observations)
	if ambiguous {
		log.Info("Several replicas report PRIMARY with the same sequence number; not failing over")
		return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
	}
	if actualPrimary == primaryPodName {
		return ctrl.Result{}, nil
	}
	if actualPrimary != "" {
		log.Info("Correcting stale primary record; another pod is PRIMARY",
			"old", primaryPodName, "new", actualPrimary)
		setPrimary(ag, actualPrimary)
		ag.Status.PrimaryNotReadySince = nil
		clearFailoverBlockedCondition(ag, "PrimaryRecovered")
		if sErr := r.Status().Patch(ctx, ag, patch); sErr != nil {
			return ctrl.Result{}, fmt.Errorf("could not update primary record: %w", sErr)
		}
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}
	if hasHiddenPrimary(observations) {
		log.Info("A secondary is still connected to a primary the operator cannot reach; not failing over")
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	if reachablePeers == 0 {
		// Every peer's SQL endpoint was unreachable and the recorded primary is
		// not serving as PRIMARY. This is almost always transient (cluster-wide
		// API slowdown, operator\u2014SQL network blip) rather than a genuine
		// headless AG. Skip failover and let the next reconcile re-check once
		// pods are reachable again.
		log.Info("All peers unreachable; deferring headless AG decision until pods are reachable",
			"recordedPrimary", primaryPodName)
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	// No pod is PRIMARY \u2014 the AG is headless. Trigger immediate failover.
	log.Info("AG is headless (no primary); triggering immediate failover",
		"recordedPrimary", primaryPodName)

	// PrimaryNotReadySince may still be nil here: this path can be reached without
	// the pod ever having gone K8s-NotReady (it restarted fast and reconnected as
	// SECONDARY/RESOLVING instead of PRIMARY). Stamp a start time so repeated 41142
	// rejections can still be timed and reported via setFailoverBlockedIfStuck.
	if ag.Status.PrimaryNotReadySince == nil {
		now := metav1.Now()
		ag.Status.PrimaryNotReadySince = &now
		if sErr := r.Status().Patch(ctx, ag, patch); sErr != nil {
			log.Error(sErr, "Could not record headless AG start time")
		}
		// The original base has no timestamp, so diffing against it would never clear this one.
		patch = client.MergeFrom(ag.DeepCopy())
	}

	targetPod := chooseHeadlessTarget(ag, observations, primaryPodName)
	if targetPod == "" {
		var selErr error
		if targetPod, selErr = r.selectFailoverTarget(ctx, ag); selErr != nil || targetPod == "" {
			log.Info("No eligible failover target for headless AG; will retry", "err", selErr)
			return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
		}
	}

	foRes, foErr := exec.ExecSQL(ctx, ag.Namespace, targetPod, containerName, saPassword,
		sqlutil.FailoverSQL(ag.Spec.AGName))
	if foErr != nil {
		if isUnsynchronizedError(foRes, foErr) {
			log.Info("Failover target not synchronized (error 41142); will retry", "target", targetPod)
			r.setFailoverBlockedIfStuck(ctx, ag, patch, ag.Status.PrimaryNotReadySince.Time)
		} else {
			log.Error(foErr, "Failover command failed for headless AG; will retry", "target", targetPod)
		}
		return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
	}

	now := metav1.Now()
	if err := r.completeFailover(ctx, ag, exec, saPassword, patch, targetPod, metav1.Condition{
		Type:               "Failover",
		Status:             metav1.ConditionTrue,
		Reason:             "HeadlessAGFailover",
		Message:            fmt.Sprintf("Failover from headless AG: %s → %s", primaryPodName, targetPod),
		ObservedGeneration: ag.Generation,
		LastTransitionTime: now,
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("could not update status after headless failover: %w", err)
	}
	log.Info("Headless AG failover succeeded", "ag", ag.Spec.AGName, "newPrimary", targetPod, "formerPrimary", primaryPodName)
	return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
}

// completeFailover moves the listener to the new primary, records it, and waits until a secondary follows it.
func (r *SQLServerAvailabilityGroupReconciler) completeFailover(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, exec *sqlutil.Executor,
	saPassword string, patch client.Patch, newPrimary string, condition metav1.Condition,
) error {
	setPrimary(ag, newPrimary)
	ag.Status.PrimaryNotReadySince = nil
	ag.Status.Phase = sqlv1alpha1.AGPhaseRunning
	clearFailoverBlockedCondition(ag, "FailoverSucceeded")
	apimeta.SetStatusCondition(&ag.Status.Conditions, condition)
	if err := r.reconcilePodLabels(ctx, ag); err != nil {
		logf.FromContext(ctx).Error(err, "Could not point the listener at the new primary; will retry", "pod", newPrimary)
	}
	if err := r.Status().Patch(ctx, ag, patch); err != nil {
		return err
	}
	r.reattachSecondaries(ctx, ag, exec, saPassword)
	return nil
}

// isUnsynchronizedError returns true when a failover exec result contains SQL Server
// error 41142, which indicates the target replica was not synchronized with the primary
// at the time of the failover and SQL Server rejected the FAILOVER command rather than
// risking data loss. The operator retries on the next reconcile cycle.
//
// This matches Microsoft's mssql-server-ha behaviour: ag-helper checks for this error
// and returns OCF_ERR_GENERIC to Pacemaker, never falling back to FORCE_FAILOVER.
func isUnsynchronizedError(res sqlutil.ExecResult, err error) bool {
	return sqlutil.HasSQLError(res, err, sqlutil.ErrCodeNotSynchronized)
}

// failoverBlockedGracePeriod is added on top of the failover threshold before the
// operator surfaces FailoverBlocked. A single 41142 rejection is routine (the
// target may still be mid-transition); only a primary failure that has stayed
// unresolved for several minutes indicates every candidate is genuinely
// unsynchronized and needs an operator's attention.
const failoverBlockedGracePeriod = 5 * time.Minute

// shouldSetFailoverBlocked is the pure predicate behind setFailoverBlockedIfStuck,
// extracted so the threshold math can be unit tested without a live client.
func shouldSetFailoverBlocked(af *sqlv1alpha1.AutomaticFailoverSpec, since, now time.Time) bool {
	threshold := 30 * time.Second
	if af != nil && af.FailoverThresholdSeconds > 0 {
		threshold = max(time.Duration(af.FailoverThresholdSeconds)*time.Second, 10*time.Second)
	}
	return now.Sub(since) > threshold+failoverBlockedGracePeriod
}

// setFailoverBlockedIfStuck sets FailoverBlocked=True once a primary failure has
// gone unresolved for longer than the failover threshold plus
// failoverBlockedGracePeriod. Both automatic-failover paths—the NotReady timer in
// reconcileFailover and the headless-AG path in failoverHeadlessAG—can have every
// candidate rejected with error 41142; sharing this helper ensures whichever path
// is active still surfaces the stuck state instead of retrying silently forever.
func (r *SQLServerAvailabilityGroupReconciler) setFailoverBlockedIfStuck(
	ctx context.Context,
	ag *sqlv1alpha1.SQLServerAvailabilityGroup,
	patch client.Patch,
	since time.Time,
) {
	log := logf.FromContext(ctx)
	now := time.Now()
	if !shouldSetFailoverBlocked(ag.Spec.AutomaticFailover, since, now) {
		return
	}
	apimeta.SetStatusCondition(&ag.Status.Conditions, metav1.Condition{
		Type:   "FailoverBlocked",
		Status: metav1.ConditionTrue,
		Reason: "AllCandidatesUnsynchronized",
		Message: fmt.Sprintf("No primary for %s; all failover candidates returned error 41142 (not synchronized); manual intervention may be required",
			now.Sub(since).Round(time.Second)),
		ObservedGeneration: ag.Generation,
		LastTransitionTime: metav1.Now(),
	})
	if pErr := r.Status().Patch(ctx, ag, patch); pErr != nil {
		log.Error(pErr, "Could not set FailoverBlocked condition")
	}
}

// clearFailoverBlockedCondition resets FailoverBlocked=False. Callers fold this into
// the same status object as their other changes; it does not patch by itself.
func clearFailoverBlockedCondition(ag *sqlv1alpha1.SQLServerAvailabilityGroup, reason string) {
	apimeta.SetStatusCondition(&ag.Status.Conditions, metav1.Condition{
		Type:               "FailoverBlocked",
		Status:             metav1.ConditionFalse,
		Reason:             reason,
		ObservedGeneration: ag.Generation,
		LastTransitionTime: metav1.Now(),
	})
}

// evaluatePrimaryDiagsResult is the pure state-transition for primaryDiagsUnhealthy.
//
// Inputs:
//   - currentCount: the current Status.PrimaryDiagsFailures value.
//   - diag: the diagnostics sample (zero value if probeErr != nil).
//   - probeErr: non-nil if the probe itself failed (timeout, sqlcmd error).
//   - threshold: "system", "resource", or "query_processing".
//
// Outputs:
//   - newCount: the counter value that should be persisted.
//   - unhealthy: whether the caller should treat the primary as unhealthy.
//
// Semantics:
//   - probe error: increment counter (capped at maxPrimaryDiagsFailures). Return
//     unhealthy=true only once the counter reaches the cap.
//   - probe success: reset counter to 0. Return unhealthy based on diag.IsHealthyAt.
//
// Extracting this logic lets unit tests cover the counter math, cap behavior, and
// reset-on-success without requiring a live SQL Server or a mock Executor.
func evaluatePrimaryDiagsResult(
	currentCount int32,
	diag sqlutil.ServerDiagnostics,
	probeErr error,
	threshold string,
) (newCount int32, unhealthy bool) {
	if probeErr != nil {
		newCount = min(currentCount+1, maxPrimaryDiagsFailures)
		return newCount, newCount >= maxPrimaryDiagsFailures
	}
	return 0, !diag.IsHealthyAt(threshold)
}

// primaryDiagsUnhealthy runs sp_server_diagnostics on the named pod and returns true
// when the instance health fails the configured HealthThreshold. It matches Microsoft's
// OpenDBWithHealthCheck + Diagnose pattern from mssql-server-ha, with one important
// addition: a frozen primary (SIGSTOP, kernel deadlock, non-yielding scheduler) leaves
// the pod K8s-Ready but causes every diagnostic probe to time out. Without persistence,
// each "exec timeout" reconcile would treat the primary as healthy in isolation, and the
// failure mode would never trigger automatic failover.
//
// To close that gap the operator counts consecutive probe failures on the AG status
// (PrimaryDiagsFailures). Once the count crosses maxPrimaryDiagsFailures, the primary
// is treated as unhealthy and the caller starts the same threshold timer used by the
// K8s readiness path. A successful probe resets the counter to zero.
//
// The probe runs with a tight per-call deadline (primaryDiagsTimeout) so a frozen
// primary surfaces within seconds rather than the default 30s exec timeout.
func (r *SQLServerAvailabilityGroupReconciler) primaryDiagsUnhealthy(
	ctx context.Context,
	ag *sqlv1alpha1.SQLServerAvailabilityGroup,
	podName string,
) bool {
	log := logf.FromContext(ctx)

	threshold := "system" // matches Microsoft's default ServerCriticalError
	if ag.Spec.AutomaticFailover != nil && ag.Spec.AutomaticFailover.HealthThreshold != "" {
		threshold = ag.Spec.AutomaticFailover.HealthThreshold
	}

	saPassword, err := r.getSAPassword(ctx, ag)
	if err != nil {
		log.Info("Could not retrieve SA password for diagnostics check; treating as healthy", "err", err)
		return false
	}

	// Tight deadline so a frozen primary fails fast instead of holding the
	// reconcile for the full DefaultExecTimeout. Each consecutive timeout still
	// counts toward maxPrimaryDiagsFailures.
	probeCtx, cancel := context.WithTimeout(ctx, primaryDiagsTimeout)
	defer cancel()

	exec := &sqlutil.Executor{Client: r.KubeClient, RestConfig: r.RestConfig}
	diag, probeErr := exec.CheckServerDiagnostics(probeCtx, ag.Namespace, podName, containerName, saPassword)

	newCount, unhealthy := evaluatePrimaryDiagsResult(ag.Status.PrimaryDiagsFailures, diag, probeErr, threshold)

	r.recordPrimaryDiagsFailures(ctx, ag, newCount)

	switch {
	case probeErr != nil && unhealthy:
		log.Info("sp_server_diagnostics has failed for consecutive probes; treating primary as unhealthy",
			"pod", podName, "consecutiveFailures", newCount, "threshold", maxPrimaryDiagsFailures, "err", probeErr)
	case probeErr != nil:
		log.Info("Could not run sp_server_diagnostics; treating primary as healthy",
			"pod", podName, "consecutiveFailures", newCount, "threshold", maxPrimaryDiagsFailures, "err", probeErr)
	case unhealthy:
		log.Info("sp_server_diagnostics reports primary unhealthy",
			"pod", podName,
			"threshold", threshold,
			"system", diag.System,
			"resource", diag.Resource,
			"queryProcessing", diag.QueryProcessing,
			"ioSubsystemClean", diag.IOSubsystem)
	case !diag.IOSubsystem:
		log.Info("sp_server_diagnostics io_subsystem reports warning (long I/Os or latch timeouts); not a failover trigger",
			"pod", podName)
	}
	return unhealthy
}

// reconcileRequiredSyncSecondaries makes the AG's REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT
// match spec.requiredSynchronizedSecondariesToCommit. This is the same knob the Pacemaker
// resource agent manages on Linux: by refusing commits until N secondaries have hardened
// the log, the primary guarantees that a SYNCHRONIZED failover target exists at the
// moment it dies, so ALTER AG FAILOVER cannot be rejected with 41142.
//
// A nil spec value means "unmanaged" — the operator leaves whatever SQL Server has.
// Runs only after bootstrap so seeding is never blocked, and only against a pod that
// is actually PRIMARY (ALTER AG SET is a primary-only DDL).
func (r *SQLServerAvailabilityGroupReconciler) reconcileRequiredSyncSecondaries(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, observations []replicaObservation,
) error {
	log := logf.FromContext(ctx)
	want := ag.Spec.RequiredSynchronizedSecondariesToCommit
	if want == nil || !ag.Status.InitializationComplete || !isReachable(observations, ag.Status.PrimaryReplica) {
		return nil
	}
	saPassword, err := r.getSAPassword(ctx, ag)
	if err != nil {
		return err
	}
	exec := &sqlutil.Executor{Client: r.KubeClient, RestConfig: r.RestConfig}
	primary := ag.Status.PrimaryReplica

	role, err := exec.GetAGRole(ctx, ag.Namespace, primary, containerName, saPassword, ag.Spec.AGName)
	if err != nil {
		return err
	}
	if role != agRolePrimary {
		return nil // mid-failover; the next reconcile will see the real primary
	}

	current, err := exec.GetRequiredSyncSecondaries(ctx, ag.Namespace, primary, containerName, saPassword, ag.Spec.AGName)
	if err != nil {
		return err
	}
	if current != *want {
		if _, err := exec.ExecSQL(ctx, ag.Namespace, primary, containerName, saPassword,
			sqlutil.SetRequiredSyncSecondariesSQL(ag.Spec.AGName, *want)); err != nil {
			return err
		}
		log.Info("Set REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT", "ag", ag.Spec.AGName, "from", current, "to", *want)
		current = *want
	}

	if ag.Status.RequiredSynchronizedSecondariesToCommit == nil || *ag.Status.RequiredSynchronizedSecondariesToCommit != current {
		patch := client.MergeFrom(ag.DeepCopy())
		ag.Status.RequiredSynchronizedSecondariesToCommit = &current
		if err := r.Status().Patch(ctx, ag, patch); err != nil {
			return fmt.Errorf("could not record requiredSynchronizedSecondariesToCommit: %w", err)
		}
	}
	return nil
}

// reconcileFailover detects primary pod failures and automatically promotes a synchronous
// secondary. It is a no-op unless AutomaticFailover is enabled.
//
// With CLUSTER_TYPE = EXTERNAL the operator acts as the external cluster manager and issues
// ALTER AVAILABILITY GROUP FAILOVER (prefixed with sp_set_session_context to authorize the DDL).
// This mirrors the promote action in Microsoft's mssql-server-ha ag-helper, which always
// issues FAILOVER and surfaces error 41142 back to Pacemaker if the target is not synchronized,
// rather than falling back to FORCE_FAILOVER_ALLOW_DATA_LOSS.
//
// State machine:
//  1. Primary pod is Ready           → clear PrimaryNotReadySince, return.
//  2. Primary pod is NotReady        → record PrimaryNotReadySince (first observation), requeue.
//  3. NotReady for < threshold       → wait, requeue with remaining time.
//  4. NotReady for >= threshold      → select best synchronous target, issue FAILOVER,
//     update status.PrimaryReplica and clear PrimaryNotReadySince.
//     If target returns 41142 (not synchronized), log and retry next reconcile.
func (r *SQLServerAvailabilityGroupReconciler) reconcileFailover(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, latest []replicaObservation,
) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	af := ag.Spec.AutomaticFailover
	if af == nil || !af.Enabled {
		return ctrl.Result{}, nil
	}
	if !ag.Status.InitializationComplete || ag.Status.PrimaryReplica == "" {
		return ctrl.Result{}, nil
	}

	primaryPodName := ag.Status.PrimaryReplica
	primaryPod := &corev1.Pod{}
	podGetErr := r.Get(ctx, types.NamespacedName{Name: primaryPodName, Namespace: ag.Namespace}, primaryPod)
	if podGetErr != nil && !errors.IsNotFound(podGetErr) {
		return ctrl.Result{}, podGetErr
	}
	podReady := podGetErr == nil && isPodReady(primaryPod)
	answers := isReachable(latest, primaryPodName)

	patch := client.MergeFrom(ag.DeepCopy())

	if podReady && !answers {
		failed := r.primaryStoppedAnswering(ctx, ag, latest)
		patch = client.MergeFrom(ag.DeepCopy())
		if !failed {
			return ctrl.Result{RequeueAfter: primaryDownPoll}, nil
		}
	} else if podReady {
		// Supplementary SQL Server health check via sp_server_diagnostics.
		// Catches internal failures (non-yielding schedulers, memory pressure, worker
		// deadlocks) that don't immediately flip the pod to K8s-NotReady — matching
		// Microsoft's OpenDBWithHealthCheck + Diagnose pattern from mssql-server-ha.
		//
		// Conservative: if the exec fails (SQL temporarily unreachable), we treat the
		// pod as healthy and let the K8s readiness probe handle the real liveness signal.
		if r.primaryDiagsUnhealthy(ctx, ag, primaryPodName) {
			// Pod is K8s-Ready but SQL Server internally unhealthy — fall through to
			// the NotReady timer logic below so the same threshold/timer path is used.
			log.Info("Primary is K8s-Ready but sp_server_diagnostics reports unhealthy; treating as degraded",
				"pod", primaryPodName)
		} else {
			// The primary pod is K8s-Ready AND SQL is healthy, but it may have restarted
			// after being killed and come back as SECONDARY/RESOLVING, leaving the AG with
			// no active primary ("headless AG"). failoverHeadlessAG detects this via SQL
			// and issues an immediate failover without waiting for the NotReady timer.
			if result, hErr := r.failoverHeadlessAG(ctx, ag, primaryPodName, patch); hErr != nil || result != (ctrl.Result{}) {
				return result, hErr
			}

			// Pod is genuinely serving as PRIMARY (or SQL is unreachable — treated conservatively).
			if ag.Status.PrimaryNotReadySince != nil {
				log.Info("Primary pod recovered; clearing failover timer", "pod", primaryPodName)
				ag.Status.PrimaryNotReadySince = nil
				clearFailoverBlockedCondition(ag, "PrimaryRecovered")
				if err := r.Status().Patch(ctx, ag, patch); err != nil {
					return ctrl.Result{}, fmt.Errorf("could not clear PrimaryNotReadySince: %w", err)
				}
			}
			return ctrl.Result{}, nil
		}
	}

	// Primary is NotReady (or missing).
	if podGetErr == nil && startingUp(primaryPod, time.Now()) && r.servesAsPrimary(ctx, ag, primaryPodName) {
		log.Info("Primary has just started and is not Ready yet; not counting it as failed", "pod", primaryPodName)
		return ctrl.Result{}, nil
	}
	// After a restart it answers as RESOLVING long before it is Ready, so waiting for the threshold gains nothing.
	// A stopping pod is left alone, because its preStop hook may be promoting a secondary right now.
	if podGetErr == nil && !podReady && answers && primaryPod.DeletionTimestamp.IsZero() {
		if result, hErr := r.failoverHeadlessAG(ctx, ag, primaryPodName, patch); hErr != nil || result != (ctrl.Result{}) {
			return result, hErr
		}
	}
	threshold := max(time.Duration(af.FailoverThresholdSeconds)*time.Second, 10*time.Second)
	now := metav1.Now()

	if ag.Status.PrimaryNotReadySince == nil {
		log.Info("Primary pod NotReady; starting failover threshold timer",
			"pod", primaryPodName, "threshold", threshold)
		ag.Status.PrimaryNotReadySince = &now
		if err := r.Status().Patch(ctx, ag, patch); err != nil {
			return ctrl.Result{}, fmt.Errorf("could not set PrimaryNotReadySince: %w", err)
		}
		return ctrl.Result{RequeueAfter: primaryDownPoll}, nil
	}

	elapsed := time.Since(ag.Status.PrimaryNotReadySince.Time)
	if elapsed < threshold {
		remaining := threshold - elapsed
		log.Info("Primary pod NotReady; waiting for threshold",
			"pod", primaryPodName, "elapsed", elapsed.Round(time.Second), "remaining", remaining.Round(time.Second))
		return ctrl.Result{RequeueAfter: min(remaining, primaryDownPoll)}, nil
	}
	return r.failoverAfterThreshold(ctx, ag, primaryPodName, patch, elapsed)
}

func (r *SQLServerAvailabilityGroupReconciler) failoverAfterThreshold(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, primaryPodName string, patch client.Patch, elapsed time.Duration,
) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// Threshold exceeded — before issuing FAILOVER, verify that no other replica
	// has already taken over (e.g. via preStop on the outgoing primary). preStop
	// promotes a HEALTHY secondary and then the pod goes NotReady, which trips
	// this timer; without this guard the operator would race the preStop and
	// issue a second FAILOVER against a different replica.
	saPassword, err := r.getSAPassword(ctx, ag)
	if err != nil {
		return ctrl.Result{}, err
	}
	exec := &sqlutil.Executor{Client: r.KubeClient, RestConfig: r.RestConfig}
	observations := observeReplicas(ctx, ag, exec, saPassword)
	actualPrimary, ambiguous := resolvePrimary(observations)
	if ambiguous {
		log.Info("Several replicas report PRIMARY with the same sequence number; not failing over")
		return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
	}
	if actualPrimary != "" && actualPrimary != primaryPodName {
		log.Info("Detected preStop-promoted primary; updating status and skipping automatic failover",
			"newPrimary", actualPrimary, "formerPrimary", primaryPodName)
		setPrimary(ag, actualPrimary)
		ag.Status.PrimaryNotReadySince = nil
		ag.Status.Phase = sqlv1alpha1.AGPhaseRunning
		clearFailoverBlockedCondition(ag, "PreStopFailoverDetected")
		if sErr := r.Status().Patch(ctx, ag, patch); sErr != nil {
			return ctrl.Result{}, fmt.Errorf("could not update status after detecting preStop failover: %w", sErr)
		}
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	// Threshold exceeded and no peer is PRIMARY — select and promote the best synchronous secondary.
	log.Info("Primary NotReady threshold exceeded; selecting failover target",
		"pod", primaryPodName, "elapsed", elapsed.Round(time.Second))

	targetPod, selErr := r.selectFailoverTarget(ctx, ag)
	if selErr != nil || targetPod == "" {
		log.Info("No eligible failover target; will retry", "err", selErr)
		return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
	}

	var foRes sqlutil.ExecResult
	var foErr error
	// Fence only when the target is known to be ready, so a rejected failover cannot stop a working primary.
	if actualPrimary == primaryPodName && switchoverTarget(ag, observations, primaryPodName) == targetPod {
		foErr = switchover(ctx, ag, exec, saPassword, primaryPodName, targetPod, false)
	} else {
		foRes, foErr = exec.ExecSQL(ctx, ag.Namespace, targetPod, containerName, saPassword,
			sqlutil.FailoverSQL(ag.Spec.AGName))
	}
	if foErr != nil {
		if isUnsynchronizedError(foRes, foErr) {
			log.Info("Failover target not synchronized (error 41142); will retry with another candidate next reconcile", "target", targetPod)
			r.setFailoverBlockedIfStuck(ctx, ag, patch, ag.Status.PrimaryNotReadySince.Time)
		} else {
			log.Error(foErr, "Failover command failed; will retry", "target", targetPod)
		}
		return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
	}
	if err := r.completeFailover(ctx, ag, exec, saPassword, patch, targetPod, metav1.Condition{
		Type:               "Failover",
		Status:             metav1.ConditionTrue,
		Reason:             "UnplannedFailover",
		Message:            fmt.Sprintf("Automatic failover from %s to %s after primary was NotReady for %s", primaryPodName, targetPod, elapsed.Round(time.Second)),
		ObservedGeneration: ag.Generation,
		LastTransitionTime: metav1.Now(),
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("could not update status after failover: %w", err)
	}
	log.Info("Automatic unplanned failover succeeded", "ag", ag.Spec.AGName, "newPrimary", targetPod, "formerPrimary", primaryPodName)
	return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
}

// mapPodToAG maps an AG replica pod back to a reconcile request for its owning
// SQLServerAvailabilityGroup CR. AG pods carry the label "app: <agName>" set by
// buildAGStatefulSet. If the label is absent or the AG is not found the pod is
// ignored (returns nil).
func (r *SQLServerAvailabilityGroupReconciler) mapPodToAG(ctx context.Context, obj client.Object) []reconcile.Request {
	agName, ok := obj.GetLabels()["app"]
	if !ok {
		return nil
	}
	// Confirm the named AG actually exists before enqueuing.
	ag := &sqlv1alpha1.SQLServerAvailabilityGroup{}
	if err := r.Get(ctx, types.NamespacedName{Name: agName, Namespace: obj.GetNamespace()}, ag); err != nil {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: agName, Namespace: obj.GetNamespace()}}}
}

// reconcilePVCReclaimPolicy lists all PVCs for the AG's replicas (matched by the
// StatefulSet-generated name prefix "mssql-data-<agName>-") then patches each bound
// PV's reclaimPolicy to match spec.storage.reclaimPolicy. Defaults to Retain when the
// field is unset so data is never silently deleted on CR removal.
//
// Name-based matching is used rather than a label selector because earlier releases
// built the VolumeClaimTemplate without labels; existing deployments therefore have
// unlabeled PVCs, and VCTs are immutable on a live StatefulSet.
func (r *SQLServerAvailabilityGroupReconciler) reconcilePVCReclaimPolicy(ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup) error {
	log := logf.FromContext(ctx)
	desired := ag.Spec.Storage.ReclaimPolicy
	if desired == "" {
		desired = corev1.PersistentVolumeReclaimRetain
	}

	pvcList := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcList, client.InNamespace(ag.Namespace)); err != nil {
		return fmt.Errorf("could not list PVCs: %w", err)
	}

	for i := range pvcList.Items {
		pvc := &pvcList.Items[i]
		if !isDataPVCFor(pvc.Name, ag.Name) {
			continue
		}
		if pvc.Status.Phase != corev1.ClaimBound || pvc.Spec.VolumeName == "" {
			continue
		}
		pv := &corev1.PersistentVolume{}
		if err := r.Get(ctx, types.NamespacedName{Name: pvc.Spec.VolumeName}, pv); err != nil {
			return fmt.Errorf("could not get PV %s: %w", pvc.Spec.VolumeName, err)
		}
		if pv.Spec.PersistentVolumeReclaimPolicy == desired {
			continue
		}
		patch := client.MergeFrom(pv.DeepCopy())
		pv.Spec.PersistentVolumeReclaimPolicy = desired
		if err := r.Patch(ctx, pv, patch); err != nil {
			return fmt.Errorf("could not patch PV %s reclaimPolicy: %w", pv.Name, err)
		}
		log.Info("Patched PV reclaimPolicy", "ag", ag.Name, "namespace", ag.Namespace, "pv", pv.Name, "policy", desired)
	}
	return nil
}

// reconcilePVCSize grows every replica's data PVC in place when spec.storage.dataVolumeSize
// exceeds its current request. Only increases are ever applied — Kubernetes cannot shrink a
// bound PVC, and the validating webhook already rejects a spec decrease; this reconciler-side
// check is defense in depth since the webhook can be disabled
// (see README).
//
// The StatefulSet's volumeClaimTemplates entry is intentionally left untouched: that field is
// immutable on a live StatefulSet. The CR spec is the source of truth for existing PVCs going
// forward; a future *new* replica added by scaling up the AG would still use the template's
// original size unless the StatefulSet is recreated (documented in the README as a known
// limitation).
func (r *SQLServerAvailabilityGroupReconciler) reconcilePVCSize(ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup) error {
	log := logf.FromContext(ctx)
	desired := ag.Spec.Storage.DataVolumeSize
	if desired.IsZero() {
		return nil
	}

	pvcList := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcList, client.InNamespace(ag.Namespace)); err != nil {
		return fmt.Errorf("could not list PVCs: %w", err)
	}

	resizing := false
	var blockedReason string
	for i := range pvcList.Items {
		pvc := &pvcList.Items[i]
		if !isDataPVCFor(pvc.Name, ag.Name) {
			continue
		}
		current := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
		if current.Cmp(desired) >= 0 {
			continue
		}
		allowed, reason, aErr := storageClassAllowsExpansion(ctx, r.Client, pvc.Spec.StorageClassName)
		if aErr != nil {
			return fmt.Errorf("could not check StorageClass expansion support for PVC %s: %w", pvc.Name, aErr)
		}
		if !allowed {
			blockedReason = reason
			log.Info("PVC below desired size but StorageClass does not support expansion", "ag", ag.Name, "pvc", pvc.Name, "reason", reason)
			continue
		}
		patch := client.MergeFrom(pvc.DeepCopy())
		pvc.Spec.Resources.Requests[corev1.ResourceStorage] = desired
		if err := r.Patch(ctx, pvc, patch); err != nil {
			return fmt.Errorf("could not patch PVC %s size: %w", pvc.Name, err)
		}
		log.Info("Patched PVC size", "ag", ag.Name, "pvc", pvc.Name, "size", desired.String())
		resizing = true
	}

	patch := client.MergeFrom(ag.DeepCopy())
	switch {
	case blockedReason != "":
		apimeta.SetStatusCondition(&ag.Status.Conditions, metav1.Condition{
			Type:               "StorageResizing",
			Status:             metav1.ConditionFalse,
			Reason:             "ExpansionUnsupported",
			Message:            blockedReason,
			ObservedGeneration: ag.Generation,
			LastTransitionTime: metav1.Now(),
		})
	case resizing:
		apimeta.SetStatusCondition(&ag.Status.Conditions, metav1.Condition{
			Type:               "StorageResizing",
			Status:             metav1.ConditionTrue,
			Reason:             "ResizeInProgress",
			Message:            fmt.Sprintf("Growing PVCs to %s", desired.String()),
			ObservedGeneration: ag.Generation,
			LastTransitionTime: metav1.Now(),
		})
	default:
		apimeta.SetStatusCondition(&ag.Status.Conditions, metav1.Condition{
			Type:               "StorageResizing",
			Status:             metav1.ConditionFalse,
			Reason:             "ResizeComplete",
			ObservedGeneration: ag.Generation,
			LastTransitionTime: metav1.Now(),
		})
	}
	return r.Status().Patch(ctx, ag, patch)
}

// certExpiryWarningWindow is the lead time before certificate expiry at which
// the operator surfaces a CertificateExpiring condition. 90 days gives
// operators a full quarterly window to schedule a rotation.
const certExpiryWarningWindow = 90 * 24 * time.Hour

// reconcileCertificateExpiry queries every reachable replica for the expiry
// date of its AG endpoint certificate and sets a CertificateExpiring condition
// when the earliest expiry is within certExpiryWarningWindow.
//
// This does NOT rotate certificates — rotation requires coordinated peer
// redistribution and ALTER ENDPOINT AUTHENTICATION changes which are out of
// scope for this pass. The condition makes expiry visible so operators can
// plan a rotation before the AG fails silently.
func (r *SQLServerAvailabilityGroupReconciler) reconcileCertificateExpiry(ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup) error {
	log := logf.FromContext(ctx)
	saPassword, err := r.getSAPassword(ctx, ag)
	if err != nil {
		return err
	}
	exec := &sqlutil.Executor{Client: r.KubeClient, RestConfig: r.RestConfig}

	var earliest time.Time
	var earliestPod, earliestCert string
	for i := range ag.Spec.Replicas {
		podName := podNameForReplica(ag, i)
		certName := certNameForPod(podName)
		query := fmt.Sprintf(
			`SET NOCOUNT ON; SELECT CONVERT(varchar(19), expiry_date, 120) FROM sys.certificates WHERE name = '%s';`,
			certName,
		)
		res, execErr := exec.ExecSQL(ctx, ag.Namespace, podName, containerName, saPassword, query)
		if execErr != nil {
			// Pod unreachable or SQL unavailable — skip; next reconcile will retry.
			continue
		}
		out := strings.TrimSpace(res.Stdout)
		if out == "" {
			continue
		}
		// sqlcmd emits a header and a "----" separator before the value; take the
		// first line that parses as a timestamp.
		var expiry time.Time
		for line := range strings.SplitSeq(out, "\n") {
			if t, parseErr := time.Parse("2006-01-02 15:04:05", strings.TrimSpace(line)); parseErr == nil {
				expiry = t
				break
			}
		}
		if expiry.IsZero() {
			log.V(1).Info("Could not parse cert expiry date", "pod", podName, "raw", out)
			continue
		}
		if earliest.IsZero() || expiry.Before(earliest) {
			earliest = expiry
			earliestPod = podName
			earliestCert = certName
		}
	}

	if earliest.IsZero() {
		// No reachable pods returned an expiry — nothing to report this cycle.
		return nil
	}

	remaining := time.Until(earliest)
	patch := client.MergeFrom(ag.DeepCopy())
	if remaining <= certExpiryWarningWindow {
		apimeta.SetStatusCondition(&ag.Status.Conditions, metav1.Condition{
			Type:   "CertificateExpiring",
			Status: metav1.ConditionTrue,
			Reason: "CertificateNearingExpiry",
			Message: fmt.Sprintf(
				"Endpoint certificate %q on %s expires in %s (%s); schedule a manual rotation",
				earliestCert, earliestPod, remaining.Round(24*time.Hour), earliest.Format("2006-01-02"),
			),
			ObservedGeneration: ag.Generation,
			LastTransitionTime: metav1.Now(),
		})
	} else {
		apimeta.SetStatusCondition(&ag.Status.Conditions, metav1.Condition{
			Type:   "CertificateExpiring",
			Status: metav1.ConditionFalse,
			Reason: "CertificateHealthy",
			Message: fmt.Sprintf(
				"Earliest endpoint certificate expires %s (%s remaining)",
				earliest.Format("2006-01-02"), remaining.Round(24*time.Hour),
			),
			ObservedGeneration: ag.Generation,
			LastTransitionTime: metav1.Now(),
		})
	}
	if err := r.Status().Patch(ctx, ag, patch); err != nil {
		return fmt.Errorf("could not patch CertificateExpiring condition: %w", err)
	}
	return nil
}

// SetupWithManager sets up the AG controller with the Manager.
func (r *SQLServerAvailabilityGroupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// GenerationChangedPredicate suppresses status-only update events.
	// Status subresource patches never increment metadata.generation, so this
	// predicate breaks the status-patch → watch-event → reconcile feedback loop
	// that would otherwise cause ~1 Hz runaway reconciliation.
	genChanged := predicate.GenerationChangedPredicate{}

	// isManagedAGPod is true for pods created by this operator's AG StatefulSets.
	// These pods carry the "app.kubernetes.io/managed-by" label set in buildAGStatefulSet.
	// Watching them lets the controller react quickly to primary pod readiness changes
	// without waiting for the 60-second RequeueAfter poll interval.
	isManagedAGPod := predicate.NewPredicateFuncs(func(obj client.Object) bool {
		return obj.GetLabels()["app.kubernetes.io/managed-by"] == "sql-on-k8s-operator" &&
			obj.GetLabels()["role"] == "mssql-ag"
	})

	return ctrl.NewControllerManagedBy(mgr).
		For(&sqlv1alpha1.SQLServerAvailabilityGroup{}, builder.WithPredicates(genChanged)).
		Owns(&appsv1.StatefulSet{}, builder.WithPredicates(genChanged)).
		Owns(&corev1.Service{}, builder.WithPredicates(genChanged)).
		Owns(&corev1.ConfigMap{}, builder.WithPredicates(genChanged)).
		Watches(
			&corev1.Pod{},
			handler.EnqueueRequestsFromMapFunc(r.mapPodToAG),
			builder.WithPredicates(isManagedAGPod),
		).
		// SQL calls can block for up to 30s, so one slow AG must not delay failover for the rest.
		WithOptions(controller.Options{MaxConcurrentReconciles: 4}).
		Named("sqlserveravailabilitygroup").
		Complete(r)
}
