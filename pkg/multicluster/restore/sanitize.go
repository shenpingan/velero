package restore

import (
	"fmt"
	"strings"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

const lastAppliedAnnotation = "kubectl.kubernetes.io/last-applied-configuration"

const (
	controllerUIDLabel      = "controller-uid"
	batchControllerUIDLabel = "batch.kubernetes.io/controller-uid"
)

// prepareObject returns a cleaned copy of item.Object ready to be created in
// the target cluster: effective namespace/name applied, cluster specific fields
// reset, built-in per-resource fixes applied, and metadata/status sanitized.
func prepareObject(item *Item, spec *velerov1.RestoreSpec) (*unstructured.Unstructured, error) {
	obj := item.Object.DeepCopy()
	obj.SetName(item.Name)
	if item.Namespace == "" {
		unstructured.RemoveNestedField(obj.Object, "metadata", "namespace")
	} else {
		obj.SetNamespace(item.Namespace)
	}

	if err := applyResourceActions(obj, item, spec); err != nil {
		return nil, err
	}
	resetMetadataAndStatus(obj)
	return obj, nil
}

// resetMetadataAndStatus removes fields that are specific to the source
// cluster (UIDs, resource versions, timestamps, owner references, ...) or that
// must be recomputed by the target cluster (status).
func resetMetadataAndStatus(obj *unstructured.Unstructured) {
	if meta, found, _ := unstructured.NestedMap(obj.Object, "metadata"); found {
		delete(meta, "generateName")
		delete(meta, "selfLink")
		delete(meta, "uid")
		delete(meta, "resourceVersion")
		delete(meta, "generation")
		delete(meta, "creationTimestamp")
		delete(meta, "deletionTimestamp")
		delete(meta, "deletionGracePeriodSeconds")
		delete(meta, "ownerReferences")
		delete(meta, "managedFields")
		if ann, ok := meta["annotations"].(map[string]interface{}); ok {
			delete(ann, lastAppliedAnnotation)
			if len(ann) == 0 {
				delete(meta, "annotations")
			}
		}
		obj.Object["metadata"] = meta
	}
	unstructured.RemoveNestedField(obj.Object, "status")
}

func applyResourceActions(obj *unstructured.Unstructured, item *Item, spec *velerov1.RestoreSpec) error {
	switch item.GVR.Resource {
	case "services":
		if item.GVR.Group != "" {
			return nil
		}
		return fixService(obj, spec.PreserveNodePorts != nil && *spec.PreserveNodePorts)
	case "serviceaccounts":
		if item.GVR.Group != "" {
			return nil
		}
		return fixServiceAccount(obj)
	case "pods":
		if item.GVR.Group != "" {
			return nil
		}
		return fixPod(obj)
	case "jobs":
		if item.GVR.Group != "batch" {
			return nil
		}
		return fixJob(obj)
	case "rolebindings":
		if item.GVR.Group != "rbac.authorization.k8s.io" {
			return nil
		}
		return remapRoleBindingSubjects(obj, spec.NamespaceMapping, true)
	case "clusterrolebindings":
		if item.GVR.Group != "rbac.authorization.k8s.io" {
			return nil
		}
		return remapRoleBindingSubjects(obj, spec.NamespaceMapping, false)
	case "mutatingwebhookconfigurations", "validatingwebhookconfigurations":
		if item.GVR.Group != "admissionregistration.k8s.io" || item.GVR.Version != "v1" {
			return nil
		}
		return fixWebhookConfig(obj)
	}
	return nil
}

func fromUnstructured(obj *unstructured.Unstructured, out interface{}) error {
	return runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, out)
}

func replaceObject(obj *unstructured.Unstructured, typed interface{}) error {
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(typed)
	if err != nil {
		return err
	}
	obj.Object = m
	return nil
}

// fixService clears cluster-allocated Service fields so the Service can be
// recreated in another cluster. NodePorts are released unless preserveNodePorts.
func fixService(obj *unstructured.Unstructured, preserveNodePorts bool) error {
	svc := &corev1.Service{}
	if err := fromUnstructured(obj, svc); err != nil {
		return fmt.Errorf("convert Service: %w", err)
	}
	if svc.Spec.ClusterIP != "None" {
		svc.Spec.ClusterIP = ""
		svc.Spec.ClusterIPs = nil
	}
	// Let the target cluster allocate IP families.
	svc.Spec.IPFamilies = nil
	svc.Spec.IPFamilyPolicy = nil
	if !preserveNodePorts {
		for i := range svc.Spec.Ports {
			svc.Spec.Ports[i].NodePort = 0
		}
		svc.Spec.HealthCheckNodePort = 0
	}
	return replaceObject(obj, svc)
}

// fixServiceAccount drops auto-generated token secrets from the ServiceAccount.
func fixServiceAccount(obj *unstructured.Unstructured) error {
	sa := &corev1.ServiceAccount{}
	if err := fromUnstructured(obj, sa); err != nil {
		return fmt.Errorf("convert ServiceAccount: %w", err)
	}
	prefix := sa.Name + "-token-"
	kept := make([]corev1.ObjectReference, 0, len(sa.Secrets))
	for _, ref := range sa.Secrets {
		if strings.HasPrefix(ref.Name, prefix) {
			continue
		}
		kept = append(kept, ref)
	}
	if len(kept) == 0 {
		sa.Secrets = nil
	} else {
		sa.Secrets = kept
	}
	return replaceObject(obj, sa)
}

// fixPod makes a backed up Pod schedulable in the target cluster: node binding
// and priority are cleared and legacy service account token volumes are dropped.
func fixPod(obj *unstructured.Unstructured) error {
	pod := &corev1.Pod{}
	if err := fromUnstructured(obj, pod); err != nil {
		return fmt.Errorf("convert Pod: %w", err)
	}
	pod.Spec.NodeName = ""
	pod.Spec.Priority = nil

	prefix := pod.Spec.ServiceAccountName + "-token-"
	volumes := make([]corev1.Volume, 0, len(pod.Spec.Volumes))
	for _, v := range pod.Spec.Volumes {
		if strings.HasPrefix(v.Name, prefix) {
			continue
		}
		volumes = append(volumes, v)
	}
	pod.Spec.Volumes = volumes
	for i := range pod.Spec.Containers {
		pod.Spec.Containers[i].VolumeMounts = filterTokenMounts(pod.Spec.Containers[i].VolumeMounts, prefix)
	}
	for i := range pod.Spec.InitContainers {
		pod.Spec.InitContainers[i].VolumeMounts = filterTokenMounts(pod.Spec.InitContainers[i].VolumeMounts, prefix)
	}
	for i := range pod.Spec.EphemeralContainers {
		pod.Spec.EphemeralContainers[i].VolumeMounts = filterTokenMounts(pod.Spec.EphemeralContainers[i].VolumeMounts, prefix)
	}
	return replaceObject(obj, pod)
}

func filterTokenMounts(mounts []corev1.VolumeMount, prefix string) []corev1.VolumeMount {
	out := make([]corev1.VolumeMount, 0, len(mounts))
	for _, m := range mounts {
		if strings.HasPrefix(m.Name, prefix) {
			continue
		}
		out = append(out, m)
	}
	return out
}

// fixJob removes the Job controller's UID based selector labels so the target
// cluster can generate a new controller UID for the restored Job.
func fixJob(obj *unstructured.Unstructured) error {
	job := &batchv1.Job{}
	if err := fromUnstructured(obj, job); err != nil {
		return fmt.Errorf("convert Job: %w", err)
	}
	if job.Spec.Template.Labels != nil {
		delete(job.Spec.Template.Labels, controllerUIDLabel)
		delete(job.Spec.Template.Labels, batchControllerUIDLabel)
	}
	if job.Spec.Selector != nil {
		delete(job.Spec.Selector.MatchLabels, controllerUIDLabel)
		delete(job.Spec.Selector.MatchLabels, batchControllerUIDLabel)
		if len(job.Spec.Selector.MatchLabels) == 0 && len(job.Spec.Selector.MatchExpressions) == 0 {
			job.Spec.Selector = nil
		}
	}
	return replaceObject(obj, job)
}

// remapRoleBindingSubjects rewrites RoleBinding/ClusterRoleBinding subject
// namespaces according to restore.spec.namespaceMapping.
func remapRoleBindingSubjects(obj *unstructured.Unstructured, mapping map[string]string, namespacedBinding bool) error {
	if len(mapping) == 0 {
		return nil
	}
	if namespacedBinding {
		rb := &rbacv1.RoleBinding{}
		if err := fromUnstructured(obj, rb); err != nil {
			return fmt.Errorf("convert RoleBinding: %w", err)
		}
		for i := range rb.Subjects {
			if target, ok := mapping[rb.Subjects[i].Namespace]; ok {
				rb.Subjects[i].Namespace = target
			}
		}
		return replaceObject(obj, rb)
	}
	crb := &rbacv1.ClusterRoleBinding{}
	if err := fromUnstructured(obj, crb); err != nil {
		return fmt.Errorf("convert ClusterRoleBinding: %w", err)
	}
	for i := range crb.Subjects {
		if target, ok := mapping[crb.Subjects[i].Namespace]; ok {
			crb.Subjects[i].Namespace = target
		}
	}
	return replaceObject(obj, crb)
}

// fixWebhookConfig mirrors Velero's admission webhook restore action: webhook
// sideEffects values not accepted by admissionregistration.k8s.io/v1 are reset.
func fixWebhookConfig(obj *unstructured.Unstructured) error {
	webhooks, found, err := unstructured.NestedSlice(obj.Object, "webhooks")
	if err != nil || !found {
		return nil
	}
	for i, raw := range webhooks {
		w, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		sideEffects, _, _ := unstructured.NestedString(w, "sideEffects")
		if sideEffects != "None" && sideEffects != "NoneOnDryRun" {
			w["sideEffects"] = "None"
		}
		webhooks[i] = w
	}
	if err := unstructured.SetNestedSlice(obj.Object, webhooks, "webhooks"); err != nil {
		return fmt.Errorf("set webhooks: %w", err)
	}
	return nil
}
