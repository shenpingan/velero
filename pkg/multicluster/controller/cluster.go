package controller

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/retry"

	mcv1alpha1 "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
)

// reconcileCluster verifies connectivity to a sub cluster and updates the
// ManagedCluster status. It returns whether the object still exists.
func (c *Controller) reconcileCluster(ctx context.Context, key string) (bool, error) {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		return false, nil
	}
	if namespace != c.opts.Namespace {
		return false, nil
	}

	u, err := c.dyn.Resource(managedClustersGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	mc, err := mcv1alpha1.FromUnstructured(u)
	if err != nil {
		return true, fmt.Errorf("decode ManagedCluster %s/%s: %w", namespace, name, err)
	}
	if mc.DeletionTimestamp != nil {
		return true, nil
	}

	status := mcv1alpha1.ManagedClusterStatus{
		ObservedGeneration: mc.Generation,
		ServerVersion:      mc.Status.ServerVersion,
		Conditions:         append([]metav1.Condition(nil), mc.Status.Conditions...),
	}
	now := metav1.NewTime(c.now().UTC())
	status.LastCheckedTime = &now

	if mc.Spec.Paused {
		status.Phase = mcv1alpha1.ClusterPhasePaused
		status.Message = "cluster is paused"
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type:               mcv1alpha1.ConditionReady,
			Status:             metav1.ConditionFalse,
			Reason:             "Paused",
			Message:            "cluster is paused",
			ObservedGeneration: mc.Generation,
		})
	} else if client, clientErr := c.getManagedClusterClient(ctx, mc); clientErr != nil {
		status.Phase = mcv1alpha1.ClusterPhaseUnreachable
		status.Message = clientErr.Error()
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type:               mcv1alpha1.ConditionReady,
			Status:             metav1.ConditionFalse,
			Reason:             "ClientError",
			Message:            status.Message,
			ObservedGeneration: mc.Generation,
		})
	} else if version, versionErr := client.ServerVersion(); versionErr != nil {
		status.Phase = mcv1alpha1.ClusterPhaseUnreachable
		status.Message = fmt.Sprintf("sub cluster API is unreachable: %v", versionErr)
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type:               mcv1alpha1.ConditionReady,
			Status:             metav1.ConditionFalse,
			Reason:             "Unreachable",
			Message:            status.Message,
			ObservedGeneration: mc.Generation,
		})
	} else {
		status.Phase = mcv1alpha1.ClusterPhaseReady
		status.ServerVersion = version
		status.Message = ""
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type:               mcv1alpha1.ConditionReady,
			Status:             metav1.ConditionTrue,
			Reason:             "Reachable",
			Message:            "sub cluster API is reachable",
			ObservedGeneration: mc.Generation,
		})
	}

	if err := c.updateManagedClusterStatus(ctx, name, status); err != nil {
		return true, err
	}
	if mc.Status.Phase != status.Phase || mc.Status.ServerVersion != status.ServerVersion {
		c.logger.Info("managed cluster status changed",
			"cluster", name, "phase", status.Phase, "version", status.ServerVersion, "message", status.Message)
	}
	return true, nil
}

func (c *Controller) updateManagedClusterStatus(ctx context.Context, name string, status mcv1alpha1.ManagedClusterStatus) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		u, err := c.dyn.Resource(managedClustersGVR).Namespace(c.opts.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		statusMap, err := mcv1alpha1.ToUnstructuredMap(status)
		if err != nil {
			return err
		}
		u.Object["status"] = statusMap
		_, err = c.dyn.Resource(managedClustersGVR).Namespace(c.opts.Namespace).UpdateStatus(ctx, u, metav1.UpdateOptions{})
		return err
	})
}
