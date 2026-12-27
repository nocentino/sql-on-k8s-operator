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
	"fmt"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
)

// SQLServerInstanceReconciler reconciles a SQLServerInstance object.
type SQLServerInstanceReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=sql.mssql.microsoft.com,resources=sqlserverinstances,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=sql.mssql.microsoft.com,resources=sqlserverinstances/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=sql.mssql.microsoft.com,resources=sqlserverinstances/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=core,resources=services,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=core,resources=configmaps,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=core,resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=persistentvolumeclaims,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=core,resources=persistentvolumes,verbs=get;list;watch;patch

// Reconcile drives the desired state of a SQLServerInstance.
func (r *SQLServerInstanceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// Fetch the SQLServerInstance resource
	instance := &sqlv1alpha1.SQLServerInstance{}
	if err := r.Get(ctx, req.NamespacedName, instance); err != nil {
		if errors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	log.Info("Reconciling SQLServerInstance", "name", instance.Name)

	// --- 0. Pre-flight: verify SA password Secret exists. Without this check a
	// missing Secret results in a CrashLoopBackOff pod with no operator-level
	// signal. Instead we set Available=False with a precise reason and requeue.
	if result, ok, err := r.checkSAPasswordSecret(ctx, instance); !ok {
		return result, err
	}

	// --- 1. Reconcile ConfigMap (mssql.conf) ---
	if err := r.reconcileConfigMap(ctx, instance); err != nil {
		return ctrl.Result{}, fmt.Errorf("could not reconcile ConfigMap: %w", err)
	}

	// --- 2. Reconcile StatefulSet ---
	if err := r.reconcileStatefulSet(ctx, instance); err != nil {
		return ctrl.Result{}, fmt.Errorf("could not reconcile StatefulSet: %w", err)
	}

	// --- 3. Reconcile Services ---
	if err := r.reconcileServices(ctx, instance); err != nil {
		return ctrl.Result{}, fmt.Errorf("could not reconcile Services: %w", err)
	}

	// --- 4. Reconcile PV reclaim policy ---
	if err := r.reconcilePVCReclaimPolicy(ctx, instance); err != nil {
		return ctrl.Result{}, fmt.Errorf("could not reconcile PV reclaim policy: %w", err)
	}

	// --- 4b. Reconcile PVC size (online volume expansion) ---
	if err := r.reconcilePVCSize(ctx, instance); err != nil {
		return ctrl.Result{}, fmt.Errorf("could not reconcile PVC size: %w", err)
	}

	// --- 5. Update status ---
	if err := r.updateStatus(ctx, instance); err != nil {
		return ctrl.Result{}, fmt.Errorf("could not update status: %w", err)
	}

	return ctrl.Result{}, nil
}

// reconcileConfigMap ensures the mssql.conf ConfigMap exists and is up to date.
func (r *SQLServerInstanceReconciler) reconcileConfigMap(ctx context.Context, instance *sqlv1alpha1.SQLServerInstance) error {
	cm := &corev1.ConfigMap{}
	cmName := instance.Name + "-mssql-conf"
	err := r.Get(ctx, types.NamespacedName{Name: cmName, Namespace: instance.Namespace}, cm)

	desired := buildMSSQLConf(instance.Spec.MSSQLConf)
	if errors.IsNotFound(err) {
		newCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      cmName,
				Namespace: instance.Namespace,
			},
			Data: map[string]string{"mssql.conf": desired},
		}
		if err := controllerutil.SetControllerReference(instance, newCM, r.Scheme); err != nil {
			return err
		}
		if err := r.Create(ctx, newCM); err != nil {
			return err
		}
		logf.FromContext(ctx).Info("Created ConfigMap", "cr", instance.Name, "namespace", instance.Namespace, "name", newCM.Name)
		return nil
	}
	if err != nil {
		return err
	}

	cm.Data = map[string]string{"mssql.conf": desired}
	return r.Update(ctx, cm)
}

// reconcileStatefulSet ensures the StatefulSet for the SQL Server instance exists and matches spec.
func (r *SQLServerInstanceReconciler) reconcileStatefulSet(ctx context.Context, instance *sqlv1alpha1.SQLServerInstance) error {
	sts := &appsv1.StatefulSet{}
	err := r.Get(ctx, types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}, sts)

	desired := r.buildStatefulSet(instance)
	if errors.IsNotFound(err) {
		if err2 := controllerutil.SetControllerReference(instance, desired, r.Scheme); err2 != nil {
			return err2
		}
		if err2 := r.Create(ctx, desired); err2 != nil {
			return err2
		}
		logf.FromContext(ctx).Info("Created StatefulSet", "cr", instance.Name, "namespace", instance.Namespace, "name", desired.Name)
		return nil
	}
	if err != nil {
		return err
	}

	// Reconcile mutable fields from the desired StatefulSet into the live object.
	// VolumeClaimTemplates and Selector are immutable after creation so they are
	// intentionally left unchanged.
	if len(sts.Spec.Template.Spec.Containers) == 0 || len(desired.Spec.Template.Spec.Containers) == 0 {
		// Defensive: the StatefulSet we own should always have a container, but
		// an external actor (admin kubectl edit) could remove it. Skip the
		// mutable-field copy rather than panicking; the next reconcile will
		// retry once the STS is corrected.
		return fmt.Errorf("StatefulSet %s has no containers; skipping update", sts.Name)
	}
	sts.Spec.Template.Spec.Containers[0].Image = desired.Spec.Template.Spec.Containers[0].Image
	sts.Spec.Template.Spec.Containers[0].Resources = desired.Spec.Template.Spec.Containers[0].Resources
	sts.Spec.Template.Spec.Containers[0].Env = desired.Spec.Template.Spec.Containers[0].Env
	sts.Spec.Template.Spec.Containers[0].Ports = desired.Spec.Template.Spec.Containers[0].Ports
	sts.Spec.Template.Spec.Containers[0].LivenessProbe = desired.Spec.Template.Spec.Containers[0].LivenessProbe
	sts.Spec.Template.Spec.Containers[0].ReadinessProbe = desired.Spec.Template.Spec.Containers[0].ReadinessProbe
	sts.Spec.Template.Spec.NodeSelector = desired.Spec.Template.Spec.NodeSelector
	sts.Spec.Template.Spec.Tolerations = desired.Spec.Template.Spec.Tolerations
	syncConfigHash(&sts.Spec.Template, desired.Spec.Template)
	return r.Update(ctx, sts)
}

// reconcileServices ensures the headless Service (for StatefulSet DNS) and
// an optional ClusterIP service exist.
func (r *SQLServerInstanceReconciler) reconcileServices(ctx context.Context, instance *sqlv1alpha1.SQLServerInstance) error {
	// Headless service for StatefulSet stable DNS
	headless := &corev1.Service{}
	headlessName := instance.Name + "-headless"
	desiredHeadless := r.buildHeadlessService(instance)
	err := r.Get(ctx, types.NamespacedName{Name: headlessName, Namespace: instance.Namespace}, headless)
	if errors.IsNotFound(err) {
		if err2 := controllerutil.SetControllerReference(instance, desiredHeadless, r.Scheme); err2 != nil {
			return err2
		}
		if err2 := r.Create(ctx, desiredHeadless); err2 != nil {
			return err2
		}
		logf.FromContext(ctx).Info("Created Service", "cr", instance.Name, "namespace", instance.Namespace, "name", desiredHeadless.Name)
	} else if err != nil {
		return err
	} else {
		// Reconcile ports so Spec.Port changes propagate to the live Service.
		if !servicePortsEqual(headless.Spec.Ports, desiredHeadless.Spec.Ports) {
			headless.Spec.Ports = desiredHeadless.Spec.Ports
			if err2 := r.Update(ctx, headless); err2 != nil {
				return err2
			}
		}
	}

	// Client-facing service — create if missing, update type/ports if drifted.
	clientSvc := &corev1.Service{}
	desiredClient := r.buildClusterIPService(instance)
	err = r.Get(ctx, types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}, clientSvc)
	if errors.IsNotFound(err) {
		if err2 := controllerutil.SetControllerReference(instance, desiredClient, r.Scheme); err2 != nil {
			return err2
		}
		if err2 := r.Create(ctx, desiredClient); err2 != nil {
			return err2
		}
		logf.FromContext(ctx).Info("Created Service", "cr", instance.Name, "namespace", instance.Namespace, "name", desiredClient.Name)
		return nil
	}
	if err != nil {
		return err
	}
	changed := false
	if clientSvc.Spec.Type != desiredClient.Spec.Type {
		clientSvc.Spec.Type = desiredClient.Spec.Type
		changed = true
	}
	if !servicePortsEqual(clientSvc.Spec.Ports, desiredClient.Spec.Ports) {
		clientSvc.Spec.Ports = desiredClient.Spec.Ports
		changed = true
	}
	if changed {
		if err2 := r.Update(ctx, clientSvc); err2 != nil {
			return err2
		}
	}
	return nil
}

// servicePortsEqual compares two ServicePort lists by Name, Port, TargetPort,
// and Protocol. NodePort is intentionally not compared because Kubernetes assigns
// it when Type=NodePort and comparing would force a needless Update every reconcile.
func servicePortsEqual(a, b []corev1.ServicePort) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || a[i].Port != b[i].Port ||
			a[i].TargetPort != b[i].TargetPort || a[i].Protocol != b[i].Protocol {
			return false
		}
	}
	return true
}

// updateStatus refreshes the SQLServerInstance status subresource.
func (r *SQLServerInstanceReconciler) updateStatus(ctx context.Context, instance *sqlv1alpha1.SQLServerInstance) error {
	sts := &appsv1.StatefulSet{}
	if err := r.Get(ctx, types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}, sts); err != nil {
		return err
	}

	patch := client.MergeFrom(instance.DeepCopy())
	instance.Status.ReadyReplicas = sts.Status.ReadyReplicas
	// Reflect the image the live StatefulSet is actually running rather than the
	// desired spec so operators can distinguish "rollout pending" from "rollout
	// complete" by comparing Spec.Image vs Status.CurrentImage.
	var runningImage string
	if len(sts.Spec.Template.Spec.Containers) > 0 {
		runningImage = sts.Spec.Template.Spec.Containers[0].Image
		instance.Status.CurrentImage = runningImage
	}
	instance.Status.ServiceName = instance.Name + "-headless"

	switch {
	case runningImage != "" && runningImage != instance.Spec.Image:
		// The STS template has been updated but at least one pod still runs the
		// old image. Mark the instance as Upgrading until the rollout completes.
		instance.Status.Phase = sqlv1alpha1.PhaseUpgrading
		setCondition(&instance.Status.Conditions, metav1.Condition{
			Type:    sqlv1alpha1.ConditionAvailable,
			Status:  metav1.ConditionFalse,
			Reason:  "Upgrading",
			Message: fmt.Sprintf("Rolling from %s to %s", runningImage, instance.Spec.Image),
		}, instance.Generation)
	case sts.Status.ReadyReplicas > 0:
		instance.Status.Phase = sqlv1alpha1.PhaseRunning
		setCondition(&instance.Status.Conditions, metav1.Condition{
			Type:    sqlv1alpha1.ConditionAvailable,
			Status:  metav1.ConditionTrue,
			Reason:  "Running",
			Message: "SQL Server is ready",
		}, instance.Generation)
	default:
		instance.Status.Phase = sqlv1alpha1.PhasePending
		setCondition(&instance.Status.Conditions, metav1.Condition{
			Type:    sqlv1alpha1.ConditionAvailable,
			Status:  metav1.ConditionFalse,
			Reason:  "NotReady",
			Message: "Waiting for SQL Server pod to become ready",
		}, instance.Generation)
	}

	return r.Status().Patch(ctx, instance, patch)
}

// instanceProbeScript is probeScript for instances, which may listen on a custom spec.port.
const instanceProbeScript = `set -o pipefail; SQLCMDPASSWORD="${MSSQL_SA_PASSWORD}" /opt/mssql-tools18/bin/sqlcmd -S "localhost,${MSSQL_TCP_PORT:-1433}" -U sa -C -b -l 5 -t 5 -Q "SET NOCOUNT ON; SELECT 'PROBEOK'" 2>/dev/null | grep -q '^PROBEOK$'`

// buildStatefulSet constructs the desired StatefulSet for a SQLServerInstance.
func (r *SQLServerInstanceReconciler) buildStatefulSet(instance *sqlv1alpha1.SQLServerInstance) *appsv1.StatefulSet {
	labels := map[string]string{
		"app":                          instance.Name,
		"app.kubernetes.io/name":       "sqlserverinstance",
		"app.kubernetes.io/instance":   instance.Name,
		"app.kubernetes.io/managed-by": "sql-on-k8s-operator",
	}
	port := instance.Spec.Port
	if port == 0 {
		port = 1433
	}
	edition := instance.Spec.Edition
	if edition == "" {
		edition = "Developer"
	}
	acceptEULA := instance.Spec.AcceptEULA
	if acceptEULA == "" {
		acceptEULA = "Y"
	}

	// Build environment variables.
	// Both SA_PASSWORD (legacy) and MSSQL_SA_PASSWORD (current) are set from the
	// same secret so the image works regardless of SQL Server version. Microsoft
	// deprecated SA_PASSWORD starting with SQL Server 2019 CU; MSSQL_SA_PASSWORD
	// is the preferred name going forward.
	envVars := []corev1.EnvVar{
		{Name: "ACCEPT_EULA", Value: acceptEULA},
		{Name: "MSSQL_PID", Value: edition},
		{
			Name: "SA_PASSWORD",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &instance.Spec.SAPasswordSecretRef,
			},
		},
		{
			Name: "MSSQL_SA_PASSWORD",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &instance.Spec.SAPasswordSecretRef,
			},
		},
		{Name: "MSSQL_TCP_PORT", Value: fmt.Sprintf("%d", port)},
	}
	if instance.Spec.Timezone != "" {
		envVars = append(envVars, corev1.EnvVar{Name: "TZ", Value: instance.Spec.Timezone})
	}
	envVars = append(envVars, instance.Spec.AdditionalEnvVars...)

	// Storage access modes
	accessModes := instance.Spec.Storage.AccessModes
	if len(accessModes) == 0 {
		accessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	}
	dataSize := instance.Spec.Storage.DataVolumeSize
	if dataSize.IsZero() {
		dataSize = resource.MustParse("10Gi")
	}

	one := int32(1)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      instance.Name,
			Namespace: instance.Namespace,
			Labels:    labels,
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas:            &one,
			ServiceName:         instance.Name + "-headless",
			PodManagementPolicy: appsv1.OrderedReadyPodManagement,
			UpdateStrategy: appsv1.StatefulSetUpdateStrategy{
				Type: appsv1.RollingUpdateStatefulSetStrategyType,
			},
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: map[string]string{
					configHashAnnotation: configHash(buildMSSQLConf(instance.Spec.MSSQLConf))}},
				Spec: corev1.PodSpec{
					// fsGroup 10001 is the mssql group; required so the SQL Server
					// process can read/write data files on the mounted PVC volume.
					// See: https://learn.microsoft.com/en-us/sql/linux/sql-server-linux-kubernetes-best-practices-statefulsets
					SecurityContext: &corev1.PodSecurityContext{
						FSGroup: func() *int64 { g := int64(10001); return &g }(),
					},
					NodeSelector: instance.Spec.NodeSelector,
					Tolerations:  instance.Spec.Tolerations,
					Containers: []corev1.Container{
						{
							Name:      "mssql",
							Image:     instance.Spec.Image,
							Env:       envVars,
							Resources: instance.Spec.Resources,
							Ports: []corev1.ContainerPort{
								{Name: "mssql", ContainerPort: port, Protocol: corev1.ProtocolTCP},
							},
							VolumeMounts: []corev1.VolumeMount{
								{Name: "mssql-data", MountPath: "/var/opt/mssql"},
								{Name: "mssql-conf", MountPath: "/var/opt/mssql/mssql.conf", SubPath: "mssql.conf"},
							},
							LivenessProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									Exec: &corev1.ExecAction{
										Command: []string{"/bin/bash", "-c", instanceProbeScript},
									},
								},
								InitialDelaySeconds: 60,
								PeriodSeconds:       30,
								FailureThreshold:    5,
								TimeoutSeconds:      15,
							},
							ReadinessProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									Exec: &corev1.ExecAction{
										Command: []string{"/bin/bash", "-c", instanceProbeScript},
									},
								},
								InitialDelaySeconds: 30,
								PeriodSeconds:       10,
								FailureThreshold:    3,
								TimeoutSeconds:      10,
							},
						},
					},
					Volumes: []corev1.Volume{
						{
							Name: "mssql-conf",
							VolumeSource: corev1.VolumeSource{
								ConfigMap: &corev1.ConfigMapVolumeSource{
									LocalObjectReference: corev1.LocalObjectReference{
										Name: instance.Name + "-mssql-conf",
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
						StorageClassName: instance.Spec.Storage.StorageClassName,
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
	return sts
}

// buildHeadlessService creates the headless Service used by the StatefulSet for stable DNS names.
func (r *SQLServerInstanceReconciler) buildHeadlessService(instance *sqlv1alpha1.SQLServerInstance) *corev1.Service {
	labels := map[string]string{"app": instance.Name}
	port := instance.Spec.Port
	if port == 0 {
		port = 1433
	}
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      instance.Name + "-headless",
			Namespace: instance.Namespace,
			Labels:    labels,
		},
		Spec: corev1.ServiceSpec{
			ClusterIP: "None",
			Selector:  labels,
			Ports: []corev1.ServicePort{
				{Name: "mssql", Port: port, TargetPort: intstr.FromInt32(port)},
			},
		},
	}
}

// buildClientService creates the client-facing Service for SQL Server access.
// The service type defaults to ClusterIP but respects spec.serviceType when set.
func (r *SQLServerInstanceReconciler) buildClusterIPService(instance *sqlv1alpha1.SQLServerInstance) *corev1.Service {
	labels := map[string]string{"app": instance.Name}
	port := instance.Spec.Port
	if port == 0 {
		port = 1433
	}
	svcType := instance.Spec.ServiceType
	if svcType == "" {
		svcType = corev1.ServiceTypeClusterIP
	}
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      instance.Name,
			Namespace: instance.Namespace,
			Labels:    labels,
		},
		Spec: corev1.ServiceSpec{
			Type:     svcType,
			Selector: labels,
			Ports: []corev1.ServicePort{
				{Name: "mssql", Port: port, TargetPort: intstr.FromInt32(port)},
			},
		},
	}
}

// buildMSSQLConf generates an mssql.conf INI file from a key-value map.
// Keys are in "section.key" format (e.g., "memory.memorylimitmb").
// Each unique [section] is emitted once with all its key=value pairs.
//
// The output is deterministic: toplevel entries and sections are emitted in
// sorted order, and within a section keys are also sorted. Non-deterministic
// output would otherwise trigger unnecessary ConfigMap Update calls on every
// reconcile because Go map iteration order changes between runs.
func buildMSSQLConf(conf map[string]string) string {
	// SQL Server does not start with a file that has no section.
	if len(conf) == 0 {
		return "[network]\n"
	}
	sections := map[string][]string{}
	var toplevel []string

	for k, v := range conf {
		section, key, hasSection := strings.Cut(k, ".")
		if !hasSection {
			toplevel = append(toplevel, fmt.Sprintf("%s = %s", k, v))
			continue
		}
		sections[section] = append(sections[section], fmt.Sprintf("%s = %s", key, v))
	}

	sort.Strings(toplevel)
	sectionNames := make([]string, 0, len(sections))
	for name := range sections {
		sectionNames = append(sectionNames, name)
	}
	sort.Strings(sectionNames)

	var result strings.Builder
	for _, line := range toplevel {
		result.WriteString(line + "\n")
	}
	for _, section := range sectionNames {
		entries := sections[section]
		sort.Strings(entries)
		result.WriteString(fmt.Sprintf("[%s]\n", section))
		for _, e := range entries {
			result.WriteString(e + "\n")
		}
		result.WriteString("\n")
	}
	return result.String()
}

// setCondition updates or appends a condition in a condition list.
//
// When an existing condition of the same Type is found:
//   - Status, Reason, Message, ObservedGeneration are always refreshed.
//   - LastTransitionTime is preserved unless Status has actually changed.
//
// This respects the metav1.Condition contract: LastTransitionTime measures how
// long the condition has held its current Status, not when it was last patched.
func setCondition(conditions *[]metav1.Condition, cond metav1.Condition, observedGen int64) {
	cond.ObservedGeneration = observedGen
	now := metav1.Now()
	for i, existing := range *conditions {
		if existing.Type != cond.Type {
			continue
		}
		if existing.Status == cond.Status {
			// Status unchanged — preserve the original transition time.
			cond.LastTransitionTime = existing.LastTransitionTime
		} else {
			cond.LastTransitionTime = now
		}
		(*conditions)[i] = cond
		return
	}
	// New condition — stamp the current time.
	if cond.LastTransitionTime.IsZero() {
		cond.LastTransitionTime = now
	}
	*conditions = append(*conditions, cond)
}

// checkSAPasswordSecret pre-validates the Secret referenced by the spec so a
// misconfigured instance surfaces as a clear status condition rather than a
// CrashLoopBackOff pod. Returns (requeueResult, ok, err): when ok is false the
// caller must return the provided result/err to the reconcile loop.
func (r *SQLServerInstanceReconciler) checkSAPasswordSecret(ctx context.Context, instance *sqlv1alpha1.SQLServerInstance) (ctrl.Result, bool, error) {
	ref := instance.Spec.SAPasswordSecretRef
	secret := &corev1.Secret{}
	getErr := r.Get(ctx, types.NamespacedName{Namespace: instance.Namespace, Name: ref.Name}, secret)
	if getErr != nil {
		if !errors.IsNotFound(getErr) {
			return ctrl.Result{}, false, getErr
		}
		return r.patchUnavailable(ctx, instance, "SecretNotFound",
			fmt.Sprintf("Secret %q not found in namespace %q", ref.Name, instance.Namespace))
	}
	key := ref.Key
	if key == "" {
		key = "SA_PASSWORD"
	}
	if _, ok := secret.Data[key]; !ok {
		return r.patchUnavailable(ctx, instance, "SecretKeyNotFound",
			fmt.Sprintf("Key %q not found in Secret %q", key, ref.Name))
	}
	return ctrl.Result{}, true, nil
}

// patchUnavailable writes Available=False with the given reason/message and
// returns a short requeue so the operator retries once the Secret is fixed.
func (r *SQLServerInstanceReconciler) patchUnavailable(ctx context.Context, instance *sqlv1alpha1.SQLServerInstance, reason, message string) (ctrl.Result, bool, error) {
	patch := client.MergeFrom(instance.DeepCopy())
	instance.Status.Phase = sqlv1alpha1.PhasePending
	setCondition(&instance.Status.Conditions, metav1.Condition{
		Type:    sqlv1alpha1.ConditionAvailable,
		Status:  metav1.ConditionFalse,
		Reason:  reason,
		Message: message,
	}, instance.Generation)
	if err := r.Status().Patch(ctx, instance, patch); err != nil {
		return ctrl.Result{}, false, err
	}
	return ctrl.Result{RequeueAfter: 30 * time.Second}, false, nil
}

// reconcilePVCReclaimPolicy finds every PVC owned by the instance's StatefulSet and
// patches the bound PersistentVolume's reclaimPolicy to match spec.storage.reclaimPolicy.
// This is performed on every reconcile so drift (e.g. a StorageClass default overriding
// the desired policy) is continuously corrected.
//
// PVCs are discovered by StatefulSet-generated name prefix ("mssql-data-<instance>-")
// rather than by label selector. Earlier releases built the VolumeClaimTemplate without
// labels, so existing deployments have unlabeled PVCs; name-based matching works for
// both those and new (labeled) deployments without requiring a breaking STS recreate.
func (r *SQLServerInstanceReconciler) reconcilePVCReclaimPolicy(ctx context.Context, instance *sqlv1alpha1.SQLServerInstance) error {
	log := logf.FromContext(ctx)
	desired := instance.Spec.Storage.ReclaimPolicy
	if desired == "" {
		desired = corev1.PersistentVolumeReclaimRetain
	}

	pvcList := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcList, client.InNamespace(instance.Namespace)); err != nil {
		return fmt.Errorf("could not list PVCs: %w", err)
	}

	for i := range pvcList.Items {
		pvc := &pvcList.Items[i]
		if !isDataPVCFor(pvc.Name, instance.Name) {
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
		log.Info("Patched PV reclaimPolicy", "cr", instance.Name, "namespace", instance.Namespace, "pv", pv.Name, "policy", desired)
	}
	return nil
}

// reconcilePVCSize grows the instance's data PVC in place when spec.storage.dataVolumeSize
// exceeds the PVC's current request. Only increases are ever applied — Kubernetes cannot
// shrink a bound PVC, and the validating webhook already rejects a spec decrease; this
// reconciler-side check is defense in depth since the webhook can be disabled
// (see README).
//
// The StatefulSet's volumeClaimTemplates entry is intentionally left untouched: that field
// is immutable on a live StatefulSet. The CR spec is the source of truth for the existing
// PVC's size going forward; a future *new* replica created from a scaled-up STS would still
// use the template's original size unless the StatefulSet is recreated (documented in the
// README as a known limitation).
func (r *SQLServerInstanceReconciler) reconcilePVCSize(ctx context.Context, instance *sqlv1alpha1.SQLServerInstance) error {
	log := logf.FromContext(ctx)
	desired := instance.Spec.Storage.DataVolumeSize
	if desired.IsZero() {
		return nil
	}

	pvcList := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcList, client.InNamespace(instance.Namespace)); err != nil {
		return fmt.Errorf("could not list PVCs: %w", err)
	}

	resizing := false
	var blockedReason string
	for i := range pvcList.Items {
		pvc := &pvcList.Items[i]
		if !isDataPVCFor(pvc.Name, instance.Name) {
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
			log.Info("PVC below desired size but StorageClass does not support expansion", "cr", instance.Name, "pvc", pvc.Name, "reason", reason)
			continue
		}
		patch := client.MergeFrom(pvc.DeepCopy())
		pvc.Spec.Resources.Requests[corev1.ResourceStorage] = desired
		if err := r.Patch(ctx, pvc, patch); err != nil {
			return fmt.Errorf("could not patch PVC %s size: %w", pvc.Name, err)
		}
		log.Info("Patched PVC size", "cr", instance.Name, "pvc", pvc.Name, "size", desired.String())
		resizing = true
	}

	patch := client.MergeFrom(instance.DeepCopy())
	switch {
	case blockedReason != "":
		setCondition(&instance.Status.Conditions, metav1.Condition{
			Type:    "StorageResizing",
			Status:  metav1.ConditionFalse,
			Reason:  "ExpansionUnsupported",
			Message: blockedReason,
		}, instance.Generation)
	case resizing:
		setCondition(&instance.Status.Conditions, metav1.Condition{
			Type:    "StorageResizing",
			Status:  metav1.ConditionTrue,
			Reason:  "ResizeInProgress",
			Message: fmt.Sprintf("Growing PVC to %s", desired.String()),
		}, instance.Generation)
	default:
		setCondition(&instance.Status.Conditions, metav1.Condition{
			Type:    "StorageResizing",
			Status:  metav1.ConditionFalse,
			Reason:  "ResizeComplete",
			Message: "",
		}, instance.Generation)
	}
	return r.Status().Patch(ctx, instance, patch)
}

// SetupWithManager sets up the controller with the Manager.
func (r *SQLServerInstanceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&sqlv1alpha1.SQLServerInstance{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}).
		Named("sqlserverinstance").
		Complete(r)
}
