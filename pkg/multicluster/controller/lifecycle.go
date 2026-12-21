package controller

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	velero "github.com/velero-io/velero/pkg/apis/velero/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	mc "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
	"github.com/velero-io/velero/pkg/multicluster/storage"
)

func (c *Controller) reconcileRetention(ctx context.Context, u *unstructured.Unstructured) error {
	var b mc.Backup
	if err := mc.FromUnstructuredMap(u.Object, &b); err != nil {
		return err
	}
	if b.Annotations[mc.ImportedAnnotation] == "true" || b.Status.StartTimestamp == nil || b.Status.Expiration == nil || (b.Status.Phase != velero.BackupPhaseCompleted && b.Status.Phase != velero.BackupPhasePartiallyFailed) {
		return nil
	}
	ttl := b.Spec.TTL.Duration
	if ttl <= 0 {
		ttl = defaultBackupTTL
	}
	expiration := metav1.NewTime(b.Status.StartTimestamp.Add(ttl).Truncate(time.Second))
	if b.Status.Expiration.Equal(&expiration) {
		return nil
	}
	ref, err := mc.ArchiveOf(u)
	if err != nil {
		return err
	}
	if ref.Name == "" || ref.UID != b.UID || ref.API != u.GroupVersionKind().Group || ref.Name != b.Name {
		return nil
	}
	c.archiveMu.Lock()
	defer c.archiveMu.Unlock()
	bsl, err := c.resolveBSL(ctx, ref.Location, nil)
	if err != nil {
		return err
	}
	if readOnly(bsl) {
		return fmt.Errorf("read-only location %q", ref.Location)
	}
	if err = checkLocation(bsl, ref); err != nil {
		return err
	}
	store, err := c.storeFactory(ctx, bsl)
	if err != nil {
		return err
	}
	manifest, _, err := loadManifest(ctx, store, ref)
	if err != nil {
		return err
	}
	manifest.Spec.TTL = b.Spec.TTL
	manifest.Status.Expiration = &expiration
	data, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	if err = c.putBytes(ctx, store, storage.BackupMetadataKey(archivePrefix(ref), ref.Name), data, "application/json"); err != nil {
		return err
	}
	update := c.setMCBackupStatus
	if u.GroupVersionKind().Group != mc.GroupName {
		update = c.setBackupStatus
	}
	return update(ctx, b.Name, b.UID, func(status *velero.BackupStatus) { status.Expiration = &expiration })
}

// Garbage collection is disabled unless explicitly enabled. Limit deletion to
// manifests owned by this live Backup, never inferred keys in legacy layouts.
func (c *Controller) runGC(ctx context.Context) {
	ticker := time.NewTicker(c.opts.GCInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		for _, gvr := range []schema.GroupVersionResource{mcBackupsGVR, backupsGVR} {
			list, err := c.dyn.Resource(gvr).Namespace(c.opts.Namespace).List(ctx, metav1.ListOptions{})
			if err != nil {
				c.logger.Warn("list backups for GC", "error", err)
				continue
			}
			for i := range list.Items {
				u := &list.Items[i]
				if mc.ClusterName(u) == "" || u.GetAnnotations()[mc.ArchiveAnnotation] == "" {
					continue
				}
				if err := c.collect(ctx, gvr, u); err != nil {
					c.logger.Warn("collect backup", "backup", u.GetName(), "error", err)
				}
			}
		}
	}
}

func (c *Controller) collect(ctx context.Context, gvr schema.GroupVersionResource, u *unstructured.Unstructured) error {
	var b mc.Backup
	if err := mc.FromUnstructuredMap(u.Object, &b); err != nil {
		return err
	}
	if b.DeletionTimestamp != nil || b.Status.Expiration == nil || b.Status.Expiration.After(c.now()) || !isBackupTerminal(b.Status.Phase) {
		return nil
	}
	ref, err := mc.ArchiveOf(u)
	if err != nil {
		return err
	}
	if ref.UID == "" || ref.UID != b.UID || ref.Name != b.Name || ref.API != gvr.Group {
		return nil
	}
	c.archiveMu.Lock()
	defer c.archiveMu.Unlock()
	ri := c.dyn.Resource(gvr).Namespace(c.opts.Namespace)
	live, err := ri.Get(ctx, b.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if live.GetResourceVersion() != b.ResourceVersion || live.GetUID() != b.UID {
		return nil
	}
	for _, rg := range []schema.GroupVersionResource{mcRestoresGVR, restoresGVR} {
		list, err := c.dyn.Resource(rg).Namespace(c.opts.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			return err
		}
		for i := range list.Items {
			r := &list.Items[i]
			phase, _, _ := unstructured.NestedString(r.Object, "status", "phase")
			bound, _ := mc.ArchiveOf(r)
			name, _, _ := unstructured.NestedString(r.Object, "spec", "backupName")
			if !isRestoreTerminal(velero.RestorePhase(phase)) && (bound.UID == ref.UID || name == ref.Name) {
				return nil
			}
		}
	}
	bsl, err := c.resolveBSL(ctx, ref.Location, nil)
	if err != nil {
		return err
	}
	if readOnly(bsl) {
		return nil
	}
	if err = checkLocation(bsl, ref); err != nil {
		return err
	}
	s, err := c.storeFactory(ctx, bsl)
	if err != nil {
		return err
	}
	manifest, prefix, err := loadManifest(ctx, s, ref)
	if err != nil && !errors.Is(err, storage.ErrObjectNotFound) {
		return err
	}
	if err == nil {
		if manifest.Status.Expiration == nil || !manifest.Status.Expiration.Equal(b.Status.Expiration) || manifest.Spec.TTL != b.Spec.TTL {
			return nil
		}
		for _, key := range []string{storage.BackupLogsKey(prefix, b.Name), storage.BackupTarballKey(prefix, b.Name), storage.BackupMetadataKey(archivePrefix(ref), b.Name)} {
			if err := s.Delete(ctx, key); err != nil {
				return err
			}
		}
	}
	return ri.Delete(ctx, b.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &b.UID, ResourceVersion: &b.ResourceVersion}})
}

// Rebuild the index only on explicit startup request. Importing a snapshot
// never contacts the source cluster or launches a fresh backup.
func (c *Controller) syncArchives(ctx context.Context) error {
	list, err := c.dyn.Resource(bslsGVR).Namespace(c.opts.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	for i := range list.Items {
		var bsl velero.BackupStorageLocation
		if err := mc.FromUnstructuredMap(list.Items[i].Object, &bsl); err != nil {
			return err
		}
		s, err := c.storeFactory(ctx, &bsl)
		if err != nil {
			return err
		}
		base, err := storage.NormalizePrefix(bslBasePrefix(&bsl))
		if err != nil {
			return err
		}
		if base != "" {
			base += "/"
		}
		keys, err := s.List(ctx, base)
		if err != nil {
			return err
		}
		for _, key := range keys {
			if !strings.HasSuffix(key, "/velero-backup.json") {
				continue
			}
			if err := c.importArchive(ctx, &bsl, s, key); err != nil {
				c.logger.Warn("skip backup manifest", "key", key, "error", err)
			}
		}
	}
	return nil
}

func (c *Controller) importArchive(ctx context.Context, bsl *velero.BackupStorageLocation, s storage.ObjectStore, key string) error {
	reader, err := s.Get(ctx, key)
	if err != nil {
		return err
	}
	defer reader.Close()
	var b velero.Backup
	if err = json.NewDecoder(io.LimitReader(reader, 4<<20)).Decode(&b); err != nil {
		return err
	}
	if err = storage.ValidateName("backup", b.Name); err != nil {
		return err
	}
	ref, err := mc.ArchiveOf(&b)
	if err != nil {
		return err
	}
	if ref.Name == "" {
		cluster := b.Annotations[mc.AnnotationCluster]
		if cluster == "" {
			return fmt.Errorf("source cluster unknown")
		}
		prefix := strings.TrimSuffix(strings.TrimSuffix(key, storage.BackupMetadataKey("", b.Name)), "/")
		ref = makeRef(bsl, prefix, cluster, b.Name)
	}
	if ref.Location != bsl.Name || storage.BackupMetadataKey(archivePrefix(ref), ref.Name) != key {
		return nil
	}
	if err = checkLocation(bsl, ref); err != nil {
		return err
	}
	if _, _, err = loadManifest(ctx, s, ref); err != nil {
		return err
	}
	raw, err := json.Marshal(ref)
	if err != nil {
		return err
	}
	// Look for the same archive under either API or its deterministic alias.
	// Deleting a newer object must not make an old alias reappear a second time.
	digest := sha256.Sum256(raw)
	suffix := fmt.Sprintf("-import-%x", digest[:8])
	alias := strings.TrimRight(b.Name[:min(len(b.Name), 253-len(suffix))], ".-") + suffix
	name := b.Name
	for _, lookup := range []struct {
		resource schema.GroupVersionResource
		name     string
	}{{backupsGVR, b.Name}, {mcBackupsGVR, b.Name}, {mcBackupsGVR, alias}} {
		existing, err := c.dyn.Resource(lookup.resource).Namespace(c.opts.Namespace).Get(ctx, lookup.name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return err
		}
		if current, err := mc.ArchiveOf(existing); err == nil && (current == ref || (ref.UID != "" && current.UID == ref.UID)) {
			return nil
		}
		if lookup.name == b.Name {
			name = alias
		}
	}
	annotations := map[string]string{mc.ImportedAnnotation: "true", mc.ArchiveAnnotation: string(raw)}
	if schedule := b.Annotations[mc.ScheduleNameAnnotation]; schedule != "" {
		annotations[mc.ScheduleNameAnnotation] = schedule
	}
	obj := mc.Backup{
		TypeMeta:   metav1.TypeMeta{APIVersion: mc.SchemeGroupVersion.String(), Kind: "Backup"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.opts.Namespace, Labels: b.Labels, Annotations: annotations},
		Spec:       mc.BackupSpec{Cluster: ref.Cluster, BackupSpec: b.Spec},
	}
	m, err := mc.ToUnstructuredMap(obj)
	if err != nil {
		return err
	}
	_, err = c.dyn.Resource(mcBackupsGVR).Namespace(c.opts.Namespace).Create(ctx, &unstructured.Unstructured{Object: m}, metav1.CreateOptions{})
	return err
}
