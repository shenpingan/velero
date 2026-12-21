package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	velero "github.com/velero-io/velero/pkg/apis/velero/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	mc "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
	"github.com/velero-io/velero/pkg/multicluster/cluster"
	"github.com/velero-io/velero/pkg/multicluster/storage"
)

const (
	digestKey      = mc.GroupName + "/sha256"
	attemptKey     = mc.GroupName + "/attempt"
	destinationUID = mc.GroupName + "/target-uid"
)

func readOnly(bsl *velero.BackupStorageLocation) bool {
	return bsl.Spec.AccessMode == velero.BackupStorageLocationAccessModeReadOnly
}

func clusterIdentity(ctx context.Context, client cluster.Client) (types.UID, error) {
	ns, err := client.Dynamic().Resource(core.SchemeGroupVersion.WithResource("namespaces")).Get(ctx, "kube-system", metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("identify remote cluster via kube-system: %w", err)
	}
	if ns.GetUID() == "" {
		return "", errors.New("missing kube-system UID")
	}
	return ns.GetUID(), nil
}

func checkIdentity(u *unstructured.Unstructured, uid types.UID) error {
	if u.GetUID() != uid || u.GetDeletionTimestamp() != nil {
		return fmt.Errorf("%s %q was replaced or deleted", u.GetKind(), u.GetName())
	}
	return nil
}

// Bind before starting external work. A conflicting spec/identity change forces
// a fresh reconcile, never a blind retry against a replacement object.
func (c *Controller) bind(ctx context.Context, u *unstructured.Unstructured, ref mc.Archive, target string, targetID types.UID) error {
	if u.GetUID() == "" {
		return nil
	}
	resource := "backups"
	if target != "" {
		resource = "restores"
	}
	copy := u.DeepCopy()
	ann := copy.GetAnnotations()
	if ann == nil {
		ann = map[string]string{}
	}
	raw, err := json.Marshal(ref)
	if err != nil {
		return err
	}
	if existing := ann[mc.ArchiveAnnotation]; existing != "" {
		if existing != string(raw) || ann[mc.TargetAnnotation] != target || ann[destinationUID] != string(targetID) {
			return newValidationError("archive or target identity changed")
		}
		return nil
	}
	ann[mc.ArchiveAnnotation] = string(raw)
	if target != "" {
		ann[mc.TargetAnnotation] = target
		ann[destinationUID] = string(targetID)
	}
	copy.SetAnnotations(ann)
	_, err = c.dyn.Resource(u.GroupVersionKind().GroupVersion().WithResource(resource)).Namespace(c.opts.Namespace).Update(ctx, copy, metav1.UpdateOptions{})
	return err
}

func archivePrefix(ref mc.Archive) string {
	if ref.UID == "" {
		return ref.Prefix
	}
	return storage.JoinPrefix(ref.Prefix, "runs", string(ref.UID))
}

func checkLocation(bsl *velero.BackupStorageLocation, ref mc.Archive) error {
	if strings.ContainsAny(ref.Endpoint, "@?#") {
		return errors.New("use a plain S3 endpoint and a credential Secret")
	}
	if err := storage.ValidateName("backup", ref.Name); err != nil {
		return err
	}
	if bsl.Spec.ObjectStorage == nil || bsl.Name != ref.Location || bsl.Spec.ObjectStorage.Bucket != ref.Bucket || bsl.Spec.Config["s3Url"] != ref.Endpoint {
		return fmt.Errorf("backup storage location %q changed", ref.Location)
	}
	if _, err := storage.NormalizePrefix(ref.Prefix); err != nil {
		return err
	}
	if ref.UID != "" {
		return storage.ValidateName("archive UID", string(ref.UID))
	}
	return nil
}

func loadManifest(ctx context.Context, s storage.ObjectStore, ref mc.Archive) (*velero.Backup, string, error) {
	prefix := archivePrefix(ref)
	key := storage.BackupMetadataKey(prefix, ref.Name)
	reader, err := s.Get(ctx, key)
	if err != nil {
		return nil, "", err
	}
	defer reader.Close()
	data, err := io.ReadAll(io.LimitReader(reader, 4<<20))
	if err != nil {
		return nil, "", err
	}
	var b velero.Backup
	if err = json.Unmarshal(data, &b); err != nil {
		return nil, "", fmt.Errorf("decode %s: %w", key, err)
	}
	if b.Name != ref.Name || b.Kind != "Backup" || (b.Status.Phase != velero.BackupPhaseCompleted && b.Status.Phase != velero.BackupPhasePartiallyFailed) {
		return nil, "", fmt.Errorf("invalid backup metadata for %q, phase %q", ref.Name, b.Status.Phase)
	}
	if ref.Cluster != "" && b.Annotations[mc.AnnotationCluster] != "" && b.Annotations[mc.AnnotationCluster] != ref.Cluster {
		return nil, "", errors.New("backup source cluster mismatch")
	}
	if ref.UID != "" {
		persisted, err := mc.ArchiveOf(&b)
		// Immediately after a successful commit, the master may still have
		// the pending reference without an object key or digest.
		if ref.ObjectKey == "" && ref.SHA256 == "" {
			ref.ObjectKey, ref.SHA256 = persisted.ObjectKey, persisted.SHA256
		}
		if err != nil || persisted != ref || b.UID != ref.UID || len(b.Annotations[digestKey]) != 64 {
			return nil, "", errors.New("archive reference or digest mismatch")
		}
		attempt := b.Annotations[attemptKey]
		if err := storage.ValidateName("attempt", attempt); err != nil {
			return nil, "", err
		}
		prefix = storage.JoinPrefix(prefix, attempt)
		if ref.ObjectKey != storage.BackupTarballKey(prefix, ref.Name) || ref.SHA256 != b.Annotations[digestKey] {
			return nil, "", errors.New("committed object key or checksum changed")
		}
	}
	return &b, prefix, nil
}

// Publish the committed key and digest before reporting success. Replaying
// this operation never needs to connect to the original cluster.
func (c *Controller) publishCommit(ctx context.Context, req *backupRequest, b *velero.Backup) error {
	if req.object.GetUID() != "" && req.object.GetAnnotations()[mc.ImportedAnnotation] != "true" {
		ri := c.dyn.Resource(req.object.GroupVersionKind().GroupVersion().WithResource("backups")).Namespace(c.opts.Namespace)
		u, err := ri.Get(ctx, req.name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if err = checkIdentity(u, req.object.GetUID()); err != nil {
			return err
		}
		ann := u.GetAnnotations()
		if raw := b.Annotations[mc.ArchiveAnnotation]; ann[mc.ArchiveAnnotation] != raw {
			pending, err := mc.ArchiveOf(u)
			if err != nil {
				return err
			}
			committed, err := mc.ArchiveOf(b)
			if err != nil {
				return err
			}
			committed.ObjectKey, committed.SHA256 = "", ""
			if pending != committed {
				return errors.New("archive binding changed before status update")
			}
			ann[mc.ArchiveAnnotation] = raw
			u.SetAnnotations(ann)
			if _, err = ri.Update(ctx, u, metav1.UpdateOptions{}); err != nil {
				return err
			}
		}
	}
	return req.setStatus(ctx, func(st *velero.BackupStatus) { *st = b.Status })
}

func checksum(r io.Reader) (string, error) {
	h := sha256.New()
	if _, err := io.Copy(h, r); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

func fileChecksum(name string) (string, error) {
	f, err := os.Open(name)
	if err != nil {
		return "", err
	}
	defer f.Close()
	return checksum(f)
}

// Verify the entire object before making the first remote API write.
func downloadVerified(ctx context.Context, s storage.ObjectStore, key, digest string) (*os.File, error) {
	r, err := s.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	f, err := os.CreateTemp("", "mc-restore-*")
	if err != nil {
		return nil, err
	}
	defer os.Remove(f.Name())
	sum, err := checksum(io.TeeReader(r, f))
	if err == nil && digest != "" && sum != digest {
		err = fmt.Errorf("checksum mismatch for %s", key)
	}
	if err == nil {
		_, err = f.Seek(0, io.SeekStart)
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// Store compressed chunks in the master namespace. Kubernetes garbage collects
// them with the request. Users need only get on configmaps, never S3 secrets.
func (c *Controller) publishLogs(ctx context.Context, u *unstructured.Unstructured, log string) {
	if u.GetUID() == "" {
		return
	}
	owner := metav1.OwnerReference{APIVersion: u.GetAPIVersion(), Kind: u.GetKind(), Name: u.GetName(), UID: u.GetUID()}
	r := bytes.NewBufferString(log)
	for i := 0; i == 0 || r.Len() > 0; i++ {
		data, err := gzipBytes(r.Next(512 << 10))
		if err != nil {
			c.logger.Warn("compress logs", "error", err)
			return
		}
		cm := &core.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:            fmt.Sprintf("mc-log-%s-%d", u.GetUID(), i),
				Namespace:       c.opts.Namespace,
				OwnerReferences: []metav1.OwnerReference{owner},
			},
			BinaryData: map[string][]byte{"log.gz": data},
		}
		if r.Len() > 0 {
			cm.Data = map[string]string{"next": "true"}
		}
		_, err = c.kube.CoreV1().ConfigMaps(c.opts.Namespace).Create(ctx, cm, metav1.CreateOptions{})
		if err != nil && !apierrors.IsAlreadyExists(err) {
			c.logger.Warn("store master log", "error", err)
			return
		}
	}
}

// A restore with an explicit legacy storage prefix can still use an archive
// created before this master was installed.
func (c *Controller) resolveSource(ctx context.Context, req *restoreRequest) (mc.Archive, error) {
	u := req.object
	if ref, err := mc.ArchiveOf(u); err != nil || ref.Name != "" {
		return ref, err
	}
	ann := u.GetAnnotations()
	name, schedule := req.spec.BackupName, req.spec.ScheduleName
	if (name == "") == (schedule == "") {
		return mc.Archive{}, errors.New("spec.backupName is required unless spec.scheduleName is provided; choose exactly one")
	}
	var obj *unstructured.Unstructured
	var err error
	if schedule != "" {
		obj, err = mc.Latest(ctx, c.dyn, c.opts.Namespace, schedule, c.now())
	} else {
		if err := storage.ValidateName("backup", name); err != nil {
			return mc.Archive{}, err
		}
		obj, err = mc.Lookup(ctx, c.dyn, c.opts.Namespace, "backups", name, ann[mc.SourceAPIAnnotation])
	}
	if err != nil {
		if schedule == "" && apierrors.IsNotFound(err) && ann[mc.SourceUIDAnnotation] == "" {
			if req.clusterName == "" {
				return mc.Archive{}, fmt.Errorf("spec.cluster is required for unindexed backup %q", name)
			}
			return mc.Archive{Name: name, Cluster: req.clusterName}, nil
		}
		return mc.Archive{}, err
	}
	if id := ann[mc.SourceUIDAnnotation]; id != "" && string(obj.GetUID()) != id {
		return mc.Archive{}, errors.New("source backup was replaced")
	}
	var b mc.Backup
	if err = mc.FromUnstructuredMap(obj.Object, &b); err != nil {
		return mc.Archive{}, err
	}
	if obj.GetDeletionTimestamp() != nil || b.Status.Phase != velero.BackupPhaseCompleted {
		return mc.Archive{}, fmt.Errorf("backup %q is not completed", b.Name)
	}
	if b.Status.Expiration != nil && !c.now().Before(b.Status.Expiration.Time) {
		return mc.Archive{}, fmt.Errorf("backup %q has expired", b.Name)
	}
	if ref, err := mc.ArchiveOf(obj); err != nil || ref.Name != "" {
		if err != nil {
			return mc.Archive{}, err
		}
		if obj.GetAnnotations()[mc.ImportedAnnotation] != "true" && (ref.Name != obj.GetName() || ref.API != obj.GroupVersionKind().Group || ref.UID != obj.GetUID() || ref.Cluster != mc.ClusterName(obj)) {
			return mc.Archive{}, errors.New("source backup does not match its archive")
		}
		return ref, nil
	}
	// Legacy backup with no pinned location.
	clusterName := mc.ClusterName(obj)
	src, err := c.getManagedCluster(ctx, clusterName)
	if err != nil {
		return mc.Archive{}, err
	}
	location := b.Annotations[mc.AnnotationStorageLocation]
	if location == "" {
		location = b.Spec.StorageLocation
	}
	if req.storageLocation != "" {
		location = req.storageLocation
	}
	bsl, err := c.resolveBSL(ctx, location, src)
	if err != nil {
		return mc.Archive{}, err
	}
	rel := b.Spec.StoragePrefix
	if rel == "" {
		rel = b.Annotations[mc.AnnotationStoragePrefix]
	}
	if req.storagePrefix != "" {
		rel = req.storagePrefix
	}
	prefix, err := storagePrefixForCluster(bsl, clusterName, src, rel)
	if err != nil {
		return mc.Archive{}, err
	}
	return makeRef(bsl, prefix, clusterName, b.Name), nil
}

func makeRef(bsl *velero.BackupStorageLocation, prefix, clusterName, name string) mc.Archive {
	ref := mc.Archive{Location: bsl.Name, Cluster: clusterName, Prefix: prefix, Name: name, Endpoint: bsl.Spec.Config["s3Url"]}
	if bsl.Spec.ObjectStorage != nil {
		ref.Bucket = bsl.Spec.ObjectStorage.Bucket
	}
	return ref
}
