package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/retry"

	mcv1alpha1 "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
	"github.com/velero-io/velero/pkg/multicluster/backup"
	"github.com/velero-io/velero/pkg/multicluster/storage"
)

const defaultBackupTTL = 30 * 24 * time.Hour

func isBackupTerminal(phase velerov1.BackupPhase) bool {
	switch phase {
	case velerov1.BackupPhaseCompleted, velerov1.BackupPhasePartiallyFailed,
		velerov1.BackupPhaseFailed, velerov1.BackupPhaseFailedValidation:
		return true
	}
	return false
}

// backupRequest is the normalized form of a backup request, built either from
// a native mc.velero.io/v1alpha1 Backup (target cluster in spec.cluster) or
// from a velero.io/v1 Backup annotated with mc.velero.io/cluster.
type backupRequest struct {
	object      *unstructured.Unstructured
	name        string
	clusterName string
	// storageLocation is a request-level BSL override (annotation). When empty
	// the BSL is taken from spec.storageLocation, then the ManagedCluster
	// default, then the namespace default BSL.
	storageLocation string
	// storagePrefix is a request-level directory override (annotation or
	// spec.storagePrefix). When empty the ManagedCluster prefix is used.
	storagePrefix string
	spec          *velerov1.BackupSpec
	// metadataBase is the Velero Backup recorded into velero-backup.json.
	metadataBase *velerov1.Backup
	setStatus    func(ctx context.Context, mutate func(*velerov1.BackupStatus)) error
	// clusterHint explains where the target cluster comes from, for messages.
	clusterHint string
}

// reconcileBackup runs a velero.io/v1 Backup that is annotated with a target
// ManagedCluster against the sub cluster and uploads the result to S3.
func (c *Controller) reconcileBackup(ctx context.Context, key string) error {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil || namespace != c.opts.Namespace {
		return nil
	}

	u, err := c.dyn.Resource(backupsGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	b := &velerov1.Backup{}
	if err := mcv1alpha1.FromUnstructuredMap(u.Object, b); err != nil {
		return fmt.Errorf("decode Backup %s/%s: %w", namespace, name, err)
	}
	clusterName := b.Annotations[mcv1alpha1.AnnotationCluster]
	if clusterName == "" {
		// Not managed by velero-mc.
		return nil
	}
	if u.GetDeletionTimestamp() != nil {
		return nil
	}
	if isBackupTerminal(b.Status.Phase) {
		return c.reconcileRetention(ctx, u)
	}

	return c.executeBackup(ctx, &backupRequest{
		object:          u,
		name:            name,
		clusterName:     clusterName,
		storageLocation: b.Annotations[mcv1alpha1.AnnotationStorageLocation],
		storagePrefix:   b.Annotations[mcv1alpha1.AnnotationStoragePrefix],
		spec:            &b.Spec,
		metadataBase:    b,
		setStatus: func(ctx context.Context, mutate func(*velerov1.BackupStatus)) error {
			return c.setBackupStatus(ctx, name, u.GetUID(), mutate)
		},
		clusterHint: fmt.Sprintf("set annotation %s on the Backup", mcv1alpha1.AnnotationCluster),
	})
}

// reconcileMCBackup runs a native mc.velero.io/v1alpha1 Backup against the
// ManagedCluster named in spec.cluster.
func (c *Controller) reconcileMCBackup(ctx context.Context, key string) error {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil || namespace != c.opts.Namespace {
		return nil
	}

	u, err := c.dyn.Resource(mcBackupsGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	b := &mcv1alpha1.Backup{}
	if err := mcv1alpha1.FromUnstructuredMap(u.Object, b); err != nil {
		return fmt.Errorf("decode mc.velero.io Backup %s/%s: %w", namespace, name, err)
	}
	if u.GetDeletionTimestamp() != nil {
		return nil
	}
	if isBackupTerminal(b.Status.Phase) {
		return c.reconcileRetention(ctx, u)
	}

	return c.executeBackup(ctx, &backupRequest{
		object:        u,
		name:          name,
		clusterName:   b.Spec.Cluster,
		storagePrefix: b.Spec.StoragePrefix,
		spec:          &b.Spec.BackupSpec,
		metadataBase:  mcBackupMetadata(b),
		setStatus: func(ctx context.Context, mutate func(*velerov1.BackupStatus)) error {
			return c.setMCBackupStatus(ctx, name, u.GetUID(), mutate)
		},
		clusterHint: "set spec.cluster on the Backup",
	})
}

// mcBackupMetadata builds the velero.io/v1 Backup that is recorded into
// velero-backup.json for a mc.velero.io Backup, keeping the standard Velero
// archive metadata format.
func mcBackupMetadata(b *mcv1alpha1.Backup) *velerov1.Backup {
	return &velerov1.Backup{
		TypeMeta: metav1.TypeMeta{
			APIVersion: velerov1.SchemeGroupVersion.String(),
			Kind:       "Backup",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:        b.Name,
			UID:         b.UID,
			Namespace:   b.Namespace,
			Labels:      b.Labels,
			Annotations: b.Annotations,
		},
		Spec: b.Spec.BackupSpec,
	}
}

// executeBackup performs the backup described by req, regardless of whether
// the request came from a mc.velero.io or a velero.io Backup object.
func (c *Controller) executeBackup(ctx context.Context, req *backupRequest) error {
	name := req.name
	clusterName := req.clusterName
	logger := c.logger.With("backup", name, "cluster", clusterName)
	failValidation := func(msg string) error {
		logger.Warn("backup validation failed", "reason", msg)
		return req.setStatus(ctx, func(st *velerov1.BackupStatus) {
			markBackupFailedValidation(st, msg, metav1.NewTime(c.now().UTC()))
		})
	}

	if clusterName == "" {
		return failValidation(fmt.Sprintf("spec.cluster is required (%s)", req.clusterHint))
	}
	if err := storage.ValidateName("backup", name); err != nil {
		return failValidation(err.Error())
	}

	ref, err := mcv1alpha1.ArchiveOf(req.object)
	if err != nil {
		return failValidation(err.Error())
	}
	imported := req.object.GetAnnotations()[mcv1alpha1.ImportedAnnotation] == "true"
	var mc *mcv1alpha1.ManagedCluster
	if imported && ref.Name == "" {
		return failValidation("imported archive reference missing")
	}
	location := req.storageLocation
	if location == "" {
		location = req.spec.StorageLocation
	}
	if ref.Name != "" {
		location = ref.Location
	} else {
		mc, err = c.getManagedCluster(ctx, clusterName)
		if apierrors.IsNotFound(err) {
			return failValidation(fmt.Sprintf("ManagedCluster %q not found in namespace %q (%s)", clusterName, c.opts.Namespace, req.clusterHint))
		}
		if err != nil {
			return err
		}
		if mc.Spec.Paused {
			return failValidation(fmt.Sprintf("ManagedCluster %q is paused", clusterName))
		}
	}
	bsl, err := c.resolveBSL(ctx, location, mc)
	if err != nil {
		if isValidationError(err) {
			return failValidation(err.Error())
		}
		return err
	}
	if ref.Name == "" {
		if readOnly(bsl) {
			return failValidation("backup storage location is ReadOnly")
		}
		base, err := storagePrefixForCluster(bsl, clusterName, mc, req.storagePrefix)
		if err != nil {
			return failValidation(err.Error())
		}
		ref = makeRef(bsl, base, clusterName, name)
		ref.UID = req.object.GetUID()
		ref.API = req.object.GroupVersionKind().Group
	}
	if !imported && (ref.Name != name || ref.UID != req.object.GetUID() || ref.Cluster != clusterName || ref.API != req.object.GroupVersionKind().Group) {
		return failValidation("backup identity changed")
	}
	if err := checkLocation(bsl, ref); err != nil {
		return failValidation(err.Error())
	}
	store, err := c.storeFactory(ctx, bsl)
	if err != nil {
		return failValidation(fmt.Sprintf("storage location %q is not usable: %v", bsl.Name, err))
	}
	committed, _, err := loadManifest(ctx, store, ref)
	if err == nil {
		return c.publishCommit(ctx, req, committed)
	}
	if !errors.Is(err, storage.ErrObjectNotFound) {
		return fmt.Errorf("check committed backup: %w", err)
	}
	if imported || ref.ObjectKey != "" {
		return failValidation("committed manifest is missing")
	}
	if readOnly(bsl) {
		return failValidation("backup storage location is ReadOnly")
	}
	if mc == nil {
		// A retry must check for an existing commit even if the source is offline.
		mc, err = c.getManagedCluster(ctx, clusterName)
		if err != nil {
			return err
		}
		if mc.Spec.Paused {
			return failValidation(fmt.Sprintf("ManagedCluster %q is paused", clusterName))
		}
	}
	remoteClient, err := c.getManagedClusterClient(ctx, mc)
	if err != nil {
		return failValidation(err.Error())
	}
	if ref.UID != "" {
		id, err := clusterIdentity(ctx, remoteClient)
		if err != nil {
			return failValidation(err.Error())
		}
		if ref.ClusterUID != "" && ref.ClusterUID != id {
			return failValidation("cluster identity changed")
		}
		ref.ClusterUID = id
	}
	if err := c.bind(ctx, req.object, ref, "", ""); err != nil {
		if isValidationError(err) {
			return failValidation(err.Error())
		}
		return err
	}
	prefix := archivePrefix(ref)
	attempt := ""
	if ref.UID != "" {
		attempt = uuid.NewString()
		prefix = storage.JoinPrefix(prefix, attempt)
	}

	// Transition to InProgress.
	startTime := c.now().UTC()
	start := metav1.NewTime(startTime)
	ttl := req.spec.TTL.Duration
	if ttl <= 0 {
		ttl = defaultBackupTTL
	}
	expiration := metav1.NewTime(startTime.Add(ttl))
	inProgress := velerov1.BackupStatus{
		Version:        1,
		FormatVersion:  backup.BackupFormatVersion,
		Phase:          velerov1.BackupPhaseInProgress,
		StartTimestamp: &start,
		Expiration:     &expiration,
	}
	if err := req.setStatus(ctx, func(st *velerov1.BackupStatus) { *st = inProgress }); err != nil {
		return err
	}
	logger.Info("starting backup", "storageLocation", bsl.Name, "prefix", prefix, "kubernetesNamespace", c.opts.Namespace)

	res, runErr := backup.Run(ctx, logger, remoteClient, req.spec, backup.Options{ExcludedResources: mc.Spec.ExcludedResources})
	if runErr != nil {
		if ctx.Err() != nil {
			// Controller is shutting down: leave the backup InProgress so it is
			// re-run after restart.
			return ctx.Err()
		}
		logger.Error("backup failed", "error", runErr)
		return c.finishBackupFailure(ctx, req, start, &expiration, c.now().UTC(),
			fmt.Sprintf("run backup: %v", runErr))
	}
	defer os.Remove(res.ArchivePath)

	// 1. Upload the backup archive.
	digest, err := fileChecksum(res.ArchivePath)
	if err != nil {
		return err
	}
	tarballKey := storage.BackupTarballKey(prefix, name)
	if err := c.uploadFile(ctx, store, tarballKey, res.ArchivePath, "application/gzip"); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		logger.Error("upload backup archive failed", "key", tarballKey, "error", err)
		res.Log.Errorf("Upload backup archive to %s failed: %v", tarballKey, err)
		return c.finishBackupFailure(ctx, req, start, &expiration, c.now().UTC(),
			fmt.Sprintf("upload backup archive: %v", err))
	}
	res.Log.Infof("Backup archive uploaded to %s (%d bytes)", tarballKey, res.ArchiveSize)

	// 2. Upload the log file (best effort).
	warnings := append([]string(nil), res.Warnings...)
	logsKey := storage.BackupLogsKey(prefix, name)
	c.publishLogs(ctx, req.object, res.Log.String())
	logData, gzErr := gzipBytes([]byte(res.Log.String()))
	if gzErr != nil {
		warnings = append(warnings, fmt.Sprintf("compress backup logs: %v", gzErr))
	} else if err := c.putBytes(ctx, store, logsKey, logData, "application/gzip"); err != nil {
		logger.Warn("upload backup logs failed", "key", logsKey, "error", err)
		warnings = append(warnings, fmt.Sprintf("upload backup logs: %v", err))
	}

	// 3. Commit the backup by uploading velero-backup.json last.
	phase := velerov1.BackupPhaseCompleted
	if len(res.Errors) > 0 {
		phase = velerov1.BackupPhasePartiallyFailed
	}
	completionTime := c.now().UTC()
	completion := metav1.NewTime(completionTime)
	finalStatus := velerov1.BackupStatus{
		Version:             1,
		FormatVersion:       backup.BackupFormatVersion,
		Phase:               phase,
		StartTimestamp:      &start,
		CompletionTimestamp: &completion,
		Expiration:          &expiration,
		Warnings:            len(warnings),
		Errors:              len(res.Errors),
		Progress: &velerov1.BackupProgress{
			TotalItems:    res.TotalItems,
			ItemsBackedUp: res.ItemsBackedUp,
		},
	}
	metadataBackup := req.metadataBase.DeepCopy()
	metadataBackup.ManagedFields = nil
	// Keep the target cluster traceable in the archived metadata, whichever
	// API (mc.velero.io spec.cluster or velero.io annotation) was used.
	if metadataBackup.Annotations == nil {
		metadataBackup.Annotations = map[string]string{}
	}
	metadataBackup.Annotations[mcv1alpha1.AnnotationCluster] = clusterName
	metadataBackup.Annotations[digestKey] = digest
	ref.ObjectKey, ref.SHA256 = tarballKey, digest
	rawRef, err := json.Marshal(ref)
	if err != nil {
		return err
	}
	metadataBackup.Annotations[mcv1alpha1.ArchiveAnnotation] = string(rawRef)
	metadataBackup.Annotations[attemptKey] = attempt
	metadataBackup.Status = finalStatus
	metadataBytes, err := json.Marshal(metadataBackup)
	if err != nil {
		return c.finishBackupFailure(ctx, req, start, &expiration, completionTime,
			fmt.Sprintf("marshal backup metadata: %v", err))
	}
	metadataKey := storage.BackupMetadataKey(archivePrefix(ref), name)
	if err := store.Create(ctx, metadataKey, metadataBytes); err != nil {
		// A lost response may already have committed our manifest. Retry from
		// the durable marker instead of replacing a successful snapshot.
		if ctx.Err() != nil {
			return ctx.Err()
		}
		pending := ref
		pending.ObjectKey, pending.SHA256 = "", ""
		existing, _, checkErr := loadManifest(ctx, store, pending)
		if checkErr == nil {
			return c.publishCommit(ctx, req, existing)
		}
		if errors.Is(checkErr, storage.ErrObjectNotFound) {
			return c.finishBackupFailure(ctx, req, start, &expiration, c.now().UTC(), fmt.Sprintf("commit backup %s: %v", name, err))
		}
		return fmt.Errorf("check backup after commit error %v: %w", err, checkErr)
	}

	// 4. Publish the final status on the master Backup object.
	if err := c.publishCommit(ctx, req, metadataBackup); err != nil {
		return err
	}
	logger.Info("backup finished",
		"phase", phase, "items", res.ItemsBackedUp, "errors", len(res.Errors),
		"warnings", len(warnings), "prefix", prefix)
	return nil
}

func markBackupFailedValidation(st *velerov1.BackupStatus, msg string, now metav1.Time) {
	st.Phase = velerov1.BackupPhaseFailedValidation
	st.ValidationErrors = append(st.ValidationErrors, msg)
	st.FailureReason = msg
	st.CompletionTimestamp = &now
}

func (c *Controller) finishBackupFailure(ctx context.Context, req *backupRequest, start metav1.Time, expiration *metav1.Time, completionTime time.Time, reason string) error {
	completion := metav1.NewTime(completionTime)
	status := velerov1.BackupStatus{
		Version:             1,
		FormatVersion:       backup.BackupFormatVersion,
		Phase:               velerov1.BackupPhaseFailed,
		StartTimestamp:      &start,
		CompletionTimestamp: &completion,
		Expiration:          expiration,
		FailureReason:       reason,
		Errors:              1,
	}
	return req.setStatus(ctx, func(st *velerov1.BackupStatus) { *st = status })
}

// setBackupStatus updates the status of a velero.io/v1 Backup.
//
// The upstream velero.io CRD does not enable the status subresource
// (subresources: {}), so PUT .../status is rejected with 404 by a real
// apiserver; the whole object is updated instead, like Velero's own
// controllers do. Updating the full object also replaces status exactly (a
// JSON merge patch would keep stale fields from the previous status).
func (c *Controller) setBackupStatus(ctx context.Context, name string, uid types.UID, mutate func(*velerov1.BackupStatus)) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		u, err := c.dyn.Resource(backupsGVR).Namespace(c.opts.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if err := checkIdentity(u, uid); err != nil {
			return err
		}
		b := &velerov1.Backup{}
		if err := mcv1alpha1.FromUnstructuredMap(u.Object, b); err != nil {
			return err
		}
		mutate(&b.Status)
		statusMap, err := mcv1alpha1.ToUnstructuredMap(b.Status)
		if err != nil {
			return err
		}
		u.Object["status"] = statusMap
		_, err = c.dyn.Resource(backupsGVR).Namespace(c.opts.Namespace).Update(ctx, u, metav1.UpdateOptions{})
		return err
	})
}

// setMCBackupStatus updates the status of a mc.velero.io/v1alpha1 Backup.
func (c *Controller) setMCBackupStatus(ctx context.Context, name string, uid types.UID, mutate func(*velerov1.BackupStatus)) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		u, err := c.dyn.Resource(mcBackupsGVR).Namespace(c.opts.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if err := checkIdentity(u, uid); err != nil {
			return err
		}
		b := &mcv1alpha1.Backup{}
		if err := mcv1alpha1.FromUnstructuredMap(u.Object, b); err != nil {
			return err
		}
		mutate(&b.Status.BackupStatus)
		statusMap, err := mcv1alpha1.ToUnstructuredMap(b.Status)
		if err != nil {
			return err
		}
		u.Object["status"] = statusMap
		_, err = c.dyn.Resource(mcBackupsGVR).Namespace(c.opts.Namespace).UpdateStatus(ctx, u, metav1.UpdateOptions{})
		return err
	})
}
