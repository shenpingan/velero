package controller

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"os"
	"sort"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	mcv1alpha1 "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
	"github.com/velero-io/velero/pkg/multicluster/storage"
)

// validationError marks configuration or spec problems. Reconcilers turn these
// into terminal FailedValidation phases instead of retrying forever.
type validationError struct {
	msg string
}

func (e *validationError) Error() string { return e.msg }

func newValidationError(format string, args ...interface{}) error {
	return &validationError{msg: fmt.Sprintf(format, args...)}
}

func isValidationError(err error) bool {
	var ve *validationError
	return errors.As(err, &ve)
}

// resolveBSL resolves which Velero BackupStorageLocation to use:
// explicitName (annotation / backup.spec.storageLocation) > ManagedCluster default > BSL with spec.default=true.
func (c *Controller) resolveBSL(ctx context.Context, explicitName string, mc *mcv1alpha1.ManagedCluster) (*velerov1.BackupStorageLocation, error) {
	name := explicitName
	if name == "" && mc == nil {
		return nil, newValidationError("missing storage location in archive reference")
	}
	if name == "" {
		name = mc.Spec.StorageLocation
	}
	if name != "" {
		u, err := c.dyn.Resource(bslsGVR).Namespace(c.opts.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil, newValidationError("BackupStorageLocation %q not found in namespace %q", name, c.opts.Namespace)
			}
			return nil, err
		}
		bsl := &velerov1.BackupStorageLocation{}
		if err := mcv1alpha1.FromUnstructuredMap(u.Object, bsl); err != nil {
			return nil, fmt.Errorf("decode BackupStorageLocation %q: %w", name, err)
		}
		return bsl, nil
	}

	list, err := c.dyn.Resource(bslsGVR).Namespace(c.opts.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list BackupStorageLocations: %w", err)
	}
	var defaults []*velerov1.BackupStorageLocation
	for i := range list.Items {
		bsl := &velerov1.BackupStorageLocation{}
		if err := mcv1alpha1.FromUnstructuredMap(list.Items[i].Object, bsl); err != nil {
			continue
		}
		if bsl.Spec.Default {
			defaults = append(defaults, bsl)
		}
	}
	if len(defaults) == 0 {
		return nil, newValidationError("no storageLocation configured for cluster %q and no default BackupStorageLocation (spec.default=true) exists in namespace %q", mc.Name, c.opts.Namespace)
	}
	sort.Slice(defaults, func(i, j int) bool { return defaults[i].Name < defaults[j].Name })
	return defaults[0], nil
}

func bslBasePrefix(bsl *velerov1.BackupStorageLocation) string {
	if bsl.Spec.ObjectStorage == nil {
		return ""
	}
	return bsl.Spec.ObjectStorage.Prefix
}

// storagePrefixForCluster resolves the effective directory under the BSL
// prefix for a cluster's backups and restores:
//
//	<bsl.spec.objectStorage.prefix>/<clusterPrefix>
//
// where clusterPrefix is the request annotation override, or
// ManagedCluster.spec.storagePrefix, or "clusters/<clusterName>".
func storagePrefixForCluster(bsl *velerov1.BackupStorageLocation, clusterName string, mc *mcv1alpha1.ManagedCluster, override string) (string, error) {
	rel, err := storage.ClusterPrefix(clusterName, mc.Spec.StoragePrefix, override)
	if err != nil {
		return "", newValidationError("invalid storage prefix for cluster %q: %v", clusterName, err)
	}
	prefix, err := storage.EffectivePrefix(bslBasePrefix(bsl), rel)
	if err != nil {
		return "", newValidationError("invalid effective storage prefix for cluster %q: %v", clusterName, err)
	}
	return prefix, nil
}

func (c *Controller) uploadFile(ctx context.Context, store storage.ObjectStore, key, filePath, contentType string) error {
	f, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("open %s: %w", filePath, err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat %s: %w", filePath, err)
	}
	return store.Put(ctx, key, f, st.Size(), contentType)
}

func (c *Controller) putBytes(ctx context.Context, store storage.ObjectStore, key string, data []byte, contentType string) error {
	return store.Put(ctx, key, bytes.NewReader(data), int64(len(data)), contentType)
}

func gzipBytes(data []byte) ([]byte, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(data); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
