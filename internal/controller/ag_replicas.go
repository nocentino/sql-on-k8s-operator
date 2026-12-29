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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"strings"

	corev1 "k8s.io/api/core/v1"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
	"github.com/anocentino/sql-on-k8s-operator/internal/sqlutil"
)

// configHashAnnotation restarts pods on mssql.conf changes, which never reach a running pod (subPath mount).
const configHashAnnotation = "sql.mssql.microsoft.com/mssql-conf-hash"

func configHash(conf string) string {
	sum := sha256.Sum256([]byte(conf))
	return hex.EncodeToString(sum[:8])
}

func syncConfigHash(live *corev1.PodTemplateSpec, desired corev1.PodTemplateSpec) {
	if live.Annotations == nil {
		live.Annotations = map[string]string{}
	}
	live.Annotations[configHashAnnotation] = desired.Annotations[configHashAnnotation]
}

func agMSSQLConf(ag *sqlv1alpha1.SQLServerAvailabilityGroup) string {
	conf := maps.Clone(ag.Spec.MSSQLConf)
	if conf == nil {
		conf = map[string]string{}
	}
	conf["hadr.hadrenabled"] = "1"
	return buildMSSQLConf(conf)
}

func agEndpointPort(ag *sqlv1alpha1.SQLServerAvailabilityGroup) int32 {
	if ag.Spec.EndpointPort == 0 {
		return 5022
	}
	return ag.Spec.EndpointPort
}

func agReplicaInput(ag *sqlv1alpha1.SQLServerAvailabilityGroup, i int) sqlutil.AGReplicaInput {
	pod, spec := podNameForReplica(ag, i), effectiveReplica(ag, i)
	return sqlutil.AGReplicaInput{
		PodName:           pod,
		EndpointFQDN:      fmt.Sprintf("%s.%s-headless.%s.svc.cluster.local", pod, ag.Name, ag.Namespace),
		AvailabilityMode:  string(spec.AvailabilityMode),
		FailoverMode:      string(spec.FailoverMode),
		ReadableSecondary: spec.ReadableSecondary,
	}
}

// ensureEndpointTrust gives every replica a mirroring endpoint and the certificates of all its peers. Idempotent.
func (r *SQLServerAvailabilityGroupReconciler) ensureEndpointTrust(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, exec *sqlutil.Executor, saPassword string,
) error {
	masterKeyPw, err := r.getOrCreateMasterKeyPassword(ctx, ag)
	if err != nil {
		return fmt.Errorf("could not obtain master key password: %w", err)
	}
	certPath := func(pod string) string { return fmt.Sprintf("/var/opt/mssql/data/%s.cer", certNameForPod(pod)) }

	certs := make([][]byte, len(ag.Spec.Replicas))
	for i := range ag.Spec.Replicas {
		pod := podNameForReplica(ag, i)
		for _, q := range []string{
			sqlutil.CreateMasterKeySQL(masterKeyPw),
			sqlutil.CreateCertificateSQL(certNameForPod(pod), pod+" AG Certificate", certPath(pod)),
			sqlutil.CreateEndpointSQL(agEndpointName, certNameForPod(pod), agEndpointPort(ag)),
		} {
			if _, err := exec.ExecSQL(ctx, ag.Namespace, pod, containerName, saPassword, q); err != nil {
				return fmt.Errorf("cert/endpoint setup failed on %s: %w", pod, err)
			}
		}
		if certs[i], err = exec.ReadFileFromPod(ctx, ag.Namespace, pod, containerName, certPath(pod)); err != nil {
			return fmt.Errorf("could not read certificate from %s: %w", pod, err)
		}
	}

	// A connecting peer presents its certificate, which must map to a local login with CONNECT permission.
	for i := range ag.Spec.Replicas {
		target := podNameForReplica(ag, i)
		for j := range ag.Spec.Replicas {
			if i == j {
				continue
			}
			source := podNameForReplica(ag, j)
			if err := exec.WriteFileToPod(ctx, ag.Namespace, target, containerName, certPath(source), certs[j]); err != nil {
				return fmt.Errorf("could not write the certificate of %s to %s: %w", source, target, err)
			}
			login := strings.ReplaceAll(source, "-", "_") + "_login"
			for _, q := range []string{
				sqlutil.RestoreCertificateSQL(certNameForPod(source), certPath(source)),
				sqlutil.CreateLoginFromCertSQL(login, certNameForPod(source)),
				sqlutil.GrantEndpointConnectSQL(agEndpointName, login),
			} {
				if _, err := exec.ExecSQL(ctx, ag.Namespace, target, containerName, saPassword, q); err != nil {
					return fmt.Errorf("could not set up trust for %s on %s: %w", source, target, err)
				}
			}
		}
	}
	return nil
}

type replicaPlan struct {
	Add    []int    // spec indexes missing from the AG
	Modify []string // T-SQL to run on the primary
}

func planReplicas(ag *sqlv1alpha1.SQLServerAvailabilityGroup, current map[string]sqlutil.ReplicaConfig) replicaPlan {
	var plan replicaPlan
	for i := range ag.Spec.Replicas {
		input := agReplicaInput(ag, i)
		have, ok := current[input.PodName]
		if !ok {
			plan.Add = append(plan.Add, i)
			continue
		}
		want := input.Config()
		if have.AvailabilityMode != want.AvailabilityMode {
			plan.Modify = append(plan.Modify, sqlutil.SetReplicaAvailabilityModeSQL(ag.Spec.AGName, input.PodName, want.AvailabilityMode))
		}
		if have.AllowConnections != want.AllowConnections {
			plan.Modify = append(plan.Modify, sqlutil.SetReplicaAllowConnectionsSQL(ag.Spec.AGName, input.PodName, want.AllowConnections))
		}
	}
	return plan
}

// reconcileReplicas applies spec.replicas to a running AG: it adds new replicas and updates changed settings.
// waiting reports that a secondary is unavailable or has yet to catch up.
func (r *SQLServerAvailabilityGroupReconciler) reconcileReplicas(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, exec *sqlutil.Executor,
	saPassword string, observations []replicaObservation,
) (waiting bool, err error) {
	log := logf.FromContext(ctx)
	primary, _ := resolvePrimary(observations)
	if primary == "" {
		return false, nil
	}
	onPrimary := func(query string) error {
		_, err := exec.ExecSQL(ctx, ag.Namespace, primary, containerName, saPassword, query)
		return err
	}
	current, err := exec.GetReplicaConfig(ctx, ag.Namespace, primary, containerName, saPassword, ag.Spec.AGName)
	if err != nil {
		return false, fmt.Errorf("could not read replica settings: %w", err)
	}
	if waiting, err = r.reconcileDegraded(ctx, ag, current, observations, primary); err != nil {
		return waiting, err
	}
	plan := planReplicas(ag, current)
	for _, query := range plan.Modify {
		if err := onPrimary(query); err != nil {
			return waiting, fmt.Errorf("could not update replica settings: %w", err)
		}
		log.Info("Updated AG replica settings", "ag", ag.Spec.AGName, "statement", query)
	}

	if len(plan.Add) > 0 {
		for _, o := range observations {
			if !o.Reachable {
				log.Info("Waiting for every replica before adding new ones", "pod", o.Pod)
				return waiting, nil
			}
		}
		if err := r.ensureEndpointTrust(ctx, ag, exec, saPassword); err != nil {
			return waiting, err
		}
	}
	clusterType := effectiveClusterType(ag.Spec.ClusterType)
	for _, i := range plan.Add {
		input := agReplicaInput(ag, i)
		if err := onPrimary(sqlutil.AddReplicaSQL(ag.Spec.AGName, input, agEndpointPort(ag), clusterType)); err != nil {
			return waiting, fmt.Errorf("could not add replica %s: %w", input.PodName, err)
		}
		log.Info("Added replica to the AG", "ag", ag.Spec.AGName, "pod", input.PodName)
	}
	// Checked separately from Add, so a JOIN that failed after ADD REPLICA is retried.
	for _, o := range observations {
		if !o.Reachable || o.Role != "" {
			continue
		}
		statements := []string{sqlutil.JoinAGSQL(ag.Spec.AGName, clusterType)}
		if clusterType != agClusterTypeNone {
			statements = append(statements, sqlutil.SetRoleToSecondarySQL(ag.Spec.AGName))
		}
		for _, query := range statements {
			if _, err := exec.ExecSQL(ctx, ag.Namespace, o.Pod, containerName, saPassword, query); err != nil {
				return waiting, fmt.Errorf("could not join %s to the AG: %w", o.Pod, err)
			}
		}
		log.Info("Joined replica to the AG", "ag", ag.Spec.AGName, "pod", o.Pod)
	}
	return waiting, nil
}
