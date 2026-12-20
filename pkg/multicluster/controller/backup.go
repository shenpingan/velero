package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

// reconcileBackup runs a Velero Backup that is annotated with a target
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
	if isBackupTerminal(b.Status.Phase) {
		return nil
	}

	logger := c.logger.With("backup", name, "cluster", clusterName)
	failValidation := func(msg string) error {
		logger.Warn("backup validation failed", "reason", msg)
		return c.setBackupFailedValidation(ctx, name, msg)
	}

	if err := storage.ValidateName("backup", name); err != nil {
		return failValidation(err.Error())
	}

	mc, err := c.getManagedCluster(ctx, clusterName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return failValidation(fmt.Sprintf("ManagedCluster %q not found in namespace %q (set annotation %s on the Backup)", clusterName, c.opts.Namespace, mcv1alpha1.AnnotationCluster))
		}
		return err
	}
	if mc.Spec.Paused {
		return failValidation(fmt.Sprintf("ManagedCluster %q is paused", clusterName))
	}

	explicitLocation := b.Annotations[mcv1alpha1.AnnotationStorageLocation]
	if explicitLocation == "" {
		explicitLocation = b.Spec.StorageLocation
	}
	bsl, err := c.resolveBSL(ctx, explicitLocation, mc)
	if err != nil {
		if isValidationError(err) {
			return failValidation(err.Error())
		}
		return err
	}
	prefix, err := storagePrefixForCluster(bsl, clusterName, mc, b.Annotations[mcv1alpha1.AnnotationStoragePrefix])
	if err != nil {
		return failValidation(err.Error())
	}

	store, err := c.storeFactory(ctx, bsl)
	if err != nil {
		return failValidation(fmt.Sprintf("storage location %q is not usable: %v", bsl.Name, err))
	}
	remoteClient, err := c.getManagedClusterClient(ctx, mc)
	if err != nil {
		return failValidation(err.Error())
	}

	// Transition to InProgress.
	startTime := c.now().UTC()
	start := metav1.NewTime(startTime)
	ttl := b.Spec.TTL.Duration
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
	if err := c.setBackupStatus(ctx, name, func(st *velerov1.BackupStatus) { *st = inProgress }); err != nil {
		return err
	}
	logger.Info("starting backup", "storageLocation", bsl.Name, "prefix", prefix, "kubernetesNamespace", namespace)

	res, runErr := backup.Run(ctx, logger, remoteClient, &b.Spec, backup.Options{ExcludedResources: mc.Spec.ExcludedResources})
	if runErr != nil {
		if ctx.Err() != nil {
			// Controller is shutting down: leave the backup InProgress so it is
			// re-run after restart.
			return ctx.Err()
		}
		logger.Error("backup failed", "error", runErr)
		return c.finishBackupFailure(ctx, name, start, &expiration, c.now().UTC(),
			fmt.Sprintf("run backup: %v", runErr))
	}
	defer os.Remove(res.ArchivePath)

	// 1. Upload the backup archive.
	tarballKey := storage.BackupTarballKey(prefix, name)
	if err := c.uploadFile(ctx, store, tarballKey, res.ArchivePath, "application/gzip"); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		logger.Error("upload backup archive failed", "key", tarballKey, "error", err)
		res.Log.Errorf("Upload backup archive to %s failed: %v", tarballKey, err)
		return c.finishBackupFailure(ctx, name, start, &expiration, c.now().UTC(),
			fmt.Sprintf("upload backup archive: %v", err))
	}
	res.Log.Infof("Backup archive uploaded to %s (%d bytes)", tarballKey, res.ArchiveSize)

	// 2. Upload the log file (best effort).
	warnings := append([]string(nil), res.Warnings...)
	logsKey := storage.BackupLogsKey(prefix, name)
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
	metadataBackup := b.DeepCopy()
	metadataBackup.ManagedFields = nil
	metadataBackup.Status = finalStatus
	metadataBytes, err := json.Marshal(metadataBackup)
	if err != nil {
		return c.finishBackupFailure(ctx, name, start, &expiration, completionTime,
			fmt.Sprintf("marshal backup metadata: %v", err))
	}
	metadataKey := storage.BackupMetadataKey(prefix, name)
	if err := c.putBytes(ctx, store, metadataKey, metadataBytes, "application/json"); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		logger.Error("upload backup metadata failed", "key", metadataKey, "error", err)
		res.Log.Errorf("Upload backup metadata to %s failed: %v", metadataKey, err)
		return c.finishBackupFailure(ctx, name, start, &expiration, c.now().UTC(),
			fmt.Sprintf("upload backup metadata: %v", err))
	}

	// 4. Publish the final status on the master Backup object.
	if err := c.setBackupStatus(ctx, name, func(st *velerov1.BackupStatus) { *st = finalStatus }); err != nil {
		return err
	}
	logger.Info("backup finished",
		"phase", phase, "items", res.ItemsBackedUp, "errors", len(res.Errors),
		"warnings", len(warnings), "prefix", prefix)
	return nil
}

func (c *Controller) finishBackupFailure(ctx context.Context, name string, start metav1.Time, expiration *metav1.Time, completionTime time.Time, reason string) error {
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
	return c.setBackupStatus(ctx, name, func(st *velerov1.BackupStatus) { *st = status })
}

func (c *Controller) setBackupFailedValidation(ctx context.Context, name, msg string) error {
	return c.setBackupStatus(ctx, name, func(st *velerov1.BackupStatus) {
		now := metav1.NewTime(c.now().UTC())
		st.Phase = velerov1.BackupPhaseFailedValidation
		st.ValidationErrors = append(st.ValidationErrors, msg)
		st.FailureReason = msg
		st.CompletionTimestamp = &now
	})
}

func (c *Controller) setBackupStatus(ctx context.Context, name string, mutate func(*velerov1.BackupStatus)) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		u, err := c.dyn.Resource(backupsGVR).Namespace(c.opts.Namespace).Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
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
		_, err = c.dyn.Resource(backupsGVR).Namespace(c.opts.Namespace).UpdateStatus(ctx, u, metav1.UpdateOptions{})
		return err
	})
}
