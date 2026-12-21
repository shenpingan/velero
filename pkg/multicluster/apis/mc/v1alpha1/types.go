// Package v1alpha1 contains the API types of the velero-mc multi-cluster extension.
//
// velero-mc defines native CRDs in the mc.velero.io group: ManagedCluster
// registers a sub cluster, and Backup/Restore are the multi-cluster backup and
// restore requests that select their target cluster through spec.cluster.
// For compatibility, velero.io/v1 Backup/Restore objects annotated with
// mc.velero.io/cluster are still accepted as well.
package v1alpha1

import (
	"encoding/json"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sjson "k8s.io/apimachinery/pkg/util/json"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
)

const (
	// GroupName is the API group of the multi-cluster extension.
	GroupName = "mc.velero.io"
	// Version is the API version of the multi-cluster extension.
	Version = "v1alpha1"
	// KindManagedCluster is the kind of a registered sub cluster.
	KindManagedCluster = "ManagedCluster"
	// KindBackup is the kind of a native multi-cluster backup request.
	KindBackup = "Backup"
	// KindRestore is the kind of a native multi-cluster restore request.
	KindRestore = "Restore"
)

// SchemeGroupVersion is group version used to register these objects.
var SchemeGroupVersion = schema.GroupVersion{Group: GroupName, Version: Version}

// GVRs of the mc.velero.io resources.
var (
	// ManagedClusterGVR is the GroupVersionResource for ManagedCluster objects.
	ManagedClusterGVR = SchemeGroupVersion.WithResource("managedclusters")
	// BackupGVR is the GroupVersionResource for mc.velero.io Backup objects.
	BackupGVR = SchemeGroupVersion.WithResource("backups")
	// RestoreGVR is the GroupVersionResource for mc.velero.io Restore objects.
	RestoreGVR = SchemeGroupVersion.WithResource("restores")
)

const (
	// AnnotationCluster selects the target sub cluster (a ManagedCluster name in
	// the controller namespace) for a velero.io/v1 Backup or Restore. The native
	// mc.velero.io/v1alpha1 Backup/Restore resources use spec.cluster instead;
	// this annotation is kept for compatibility with Velero resources.
	AnnotationCluster = "mc.velero.io/cluster"

	// AnnotationStorageLocation overrides the BackupStorageLocation used for a
	// velero.io/v1 Backup or Restore. For Backups the precedence is:
	// annotation > backup.spec.storageLocation > ManagedCluster.spec.storageLocation > default BSL.
	AnnotationStorageLocation = "mc.velero.io/storage-location"

	// AnnotationStoragePrefix overrides the cluster-relative directory (a path
	// under the BackupStorageLocation prefix) used to store the objects of a
	// velero.io/v1 Backup or Restore. Example: "clusters/prod-a". The native
	// mc.velero.io/v1alpha1 resources use spec.storagePrefix instead.
	AnnotationStoragePrefix = "mc.velero.io/storage-prefix"
)

// ManagedCluster phases.
const (
	ClusterPhaseReady       = "Ready"
	ClusterPhaseUnreachable = "Unreachable"
	ClusterPhasePaused      = "Paused"
)

// ConditionReady is the condition type that reports API reachability of the sub cluster.
const ConditionReady = "Ready"

// ManagedCluster registers a Kubernetes cluster ("sub cluster") that is managed
// by the velero-mc controller running on the master cluster.
type ManagedCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ManagedClusterSpec   `json:"spec,omitempty"`
	Status ManagedClusterStatus `json:"status,omitempty"`
}

// ManagedClusterSpec defines the desired state of a ManagedCluster.
type ManagedClusterSpec struct {
	// KubeconfigSecretRef points to a Secret in the controller namespace that
	// contains the kubeconfig used to access the sub cluster. Multiple
	// ManagedClusters may reference the same Secret/key to share one kubeconfig.
	KubeconfigSecretRef corev1.SecretKeySelector `json:"kubeconfigSecretRef"`

	// KubeconfigContext selects a context from the kubeconfig referenced by
	// KubeconfigSecretRef. It allows multiple sub clusters to share a single
	// multi-context kubeconfig Secret. If empty, the kubeconfig's
	// current-context is used.
	KubeconfigContext string `json:"kubeconfigContext,omitempty"`

	// StorageLocation is the name of a velero.io/v1 BackupStorageLocation in the
	// controller namespace used for this cluster when a Backup does not select
	// one explicitly. If empty, the namespace's default BSL is used.
	StorageLocation string `json:"storageLocation,omitempty"`

	// StoragePrefix is the directory (relative to the BSL prefix) in which this
	// cluster's backups are stored. If empty it defaults to "clusters/<name>".
	StoragePrefix string `json:"storagePrefix,omitempty"`

	// ExcludedResources are additional resources excluded from backups of and
	// restores into this cluster. PVC and PV resources are always excluded and
	// cannot be re-enabled through this field.
	ExcludedResources []string `json:"excludedResources,omitempty"`

	// Paused stops the controller from running backups/restores against this cluster.
	Paused bool `json:"paused,omitempty"`
}

// ManagedClusterStatus defines the observed state of a ManagedCluster.
type ManagedClusterStatus struct {
	// Phase is Ready, Unreachable or Paused.
	Phase string `json:"phase,omitempty"`

	// ServerVersion is the Kubernetes git version reported by the sub cluster.
	ServerVersion string `json:"serverVersion,omitempty"`

	// Message contains a human readable reason for the current phase.
	Message string `json:"message,omitempty"`

	// ObservedGeneration is the generation of the spec that was last reconciled.
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// LastCheckedTime is the last time connectivity to the sub cluster was verified.
	LastCheckedTime *metav1.Time `json:"lastCheckedTime,omitempty"`

	// Conditions contains detailed connectivity conditions.
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Backup is a native velero-mc backup request. It selects its target cluster
// through the typed spec.cluster field and embeds Velero's BackupSpec, so all
// Velero backup options (ttl, includedNamespaces, storageLocation, filters...)
// keep their original field names. A velero.io/v1 Backup annotated with
// mc.velero.io/cluster is still supported and behaves identically.
type Backup struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   BackupSpec   `json:"spec,omitempty"`
	Status BackupStatus `json:"status,omitempty"`
}

// BackupSpec defines the desired state of a mc.velero.io Backup.
type BackupSpec struct {
	// Cluster is the name of the ManagedCluster (in the controller namespace)
	// that is backed up.
	Cluster string `json:"cluster"`

	// StoragePrefix overrides the cluster directory (a path under the
	// BackupStorageLocation prefix) for this backup only. If empty,
	// ManagedCluster.spec.storagePrefix (default "clusters/<cluster>") is used.
	StoragePrefix string `json:"storagePrefix,omitempty"`

	// BackupSpec holds the standard Velero backup options (ttl,
	// includedNamespaces, excludedResources, labelSelector, storageLocation...).
	velerov1.BackupSpec `json:",inline"`
}

// BackupStatus defines the observed state of a mc.velero.io Backup. It has the
// same shape as velero.io/v1 BackupStatus.
type BackupStatus struct {
	velerov1.BackupStatus `json:",inline"`
}

// Restore is a native velero-mc restore request. It selects its target cluster
// through the typed spec.cluster field and embeds Velero's RestoreSpec, so all
// Velero restore options (backupName, namespaceMapping,
// existingResourcePolicy...) keep their original field names. A velero.io/v1
// Restore annotated with mc.velero.io/cluster is still supported.
type Restore struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   RestoreSpec   `json:"spec,omitempty"`
	Status RestoreStatus `json:"status,omitempty"`
}

// RestoreSpec defines the desired state of a mc.velero.io Restore.
type RestoreSpec struct {
	// Cluster is the name of the ManagedCluster (in the controller namespace)
	// that is restored into.
	Cluster string `json:"cluster"`

	// StoragePrefix overrides the cluster directory (a path under the
	// BackupStorageLocation prefix) that the backup is read from. It is used
	// for cross-cluster restores, e.g. "clusters/prod-a" to restore a prod-a
	// backup into another cluster. If empty, the target cluster's directory is
	// used.
	StoragePrefix string `json:"storagePrefix,omitempty"`

	// RestoreSpec holds the standard Velero restore options (backupName,
	// namespaceMapping, includedNamespaces, existingResourcePolicy...).
	velerov1.RestoreSpec `json:",inline"`
}

// RestoreStatus defines the observed state of a mc.velero.io Restore. It has
// the same shape as velero.io/v1 RestoreStatus.
type RestoreStatus struct {
	velerov1.RestoreStatus `json:",inline"`
}

// FromUnstructured converts an unstructured ManagedCluster into its typed form.
func FromUnstructured(u *unstructured.Unstructured) (*ManagedCluster, error) {
	var mc ManagedCluster
	if err := FromUnstructuredMap(u.Object, &mc); err != nil {
		return nil, err
	}
	return &mc, nil
}

// FromUnstructuredMap converts an unstructured map into the given typed object
// using a JSON round trip. It works for both our types and Velero's API types.
func FromUnstructuredMap(in map[string]interface{}, out interface{}) error {
	raw, err := json.Marshal(in)
	if err != nil {
		return err
	}
	return k8sjson.Unmarshal(raw, out)
}

// ToUnstructuredMap converts a typed object into a plain map using a JSON round
// trip. k8sjson.Unmarshal preserves integers as int64, as required by
// unstructured objects.
func ToUnstructuredMap(in interface{}) (map[string]interface{}, error) {
	raw, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	var out map[string]interface{}
	if err := k8sjson.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}
