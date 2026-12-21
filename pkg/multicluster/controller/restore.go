package controller

import (
	"context"
	"errors"
	"fmt"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/retry"

	mcv1alpha1 "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
	"github.com/velero-io/velero/pkg/multicluster/restore"
	"github.com/velero-io/velero/pkg/multicluster/storage"
)

func isRestoreTerminal(phase velerov1.RestorePhase) bool {
	switch phase {
	case velerov1.RestorePhaseCompleted, velerov1.RestorePhasePartiallyFailed,
		velerov1.RestorePhaseFailed, velerov1.RestorePhaseFailedValidation:
		return true
	}
	return false
}

// restoreRequest is the normalized form of a restore request, built either
// from a native mc.velero.io/v1alpha1 Restore (target cluster in spec.cluster)
// or from a velero.io/v1 Restore annotated with mc.velero.io/cluster.
type restoreRequest struct {
	name            string
	clusterName     string
	storageLocation string
	storagePrefix   string
	spec            *velerov1.RestoreSpec
	setStatus       func(ctx context.Context, mutate func(*velerov1.RestoreStatus)) error
	// clusterHint explains where the target cluster comes from, for messages.
	clusterHint string
}

// reconcileRestore restores a velero.io/v1 Restore that is annotated with a
// target ManagedCluster from S3 into the sub cluster.
func (c *Controller) reconcileRestore(ctx context.Context, key string) error {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil || namespace != c.opts.Namespace {
		return nil
	}

	u, err := c.dyn.Resource(restoresGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	r := &velerov1.Restore{}
	if err := mcv1alpha1.FromUnstructuredMap(u.Object, r); err != nil {
		return fmt.Errorf("decode Restore %s/%s: %w", namespace, name, err)
	}
	clusterName := r.Annotations[mcv1alpha1.AnnotationCluster]
	if clusterName == "" {
		return nil
	}
	if isRestoreTerminal(r.Status.Phase) {
		return nil
	}

	return c.executeRestore(ctx, &restoreRequest{
		name:            name,
		clusterName:     clusterName,
		storageLocation: r.Annotations[mcv1alpha1.AnnotationStorageLocation],
		storagePrefix:   r.Annotations[mcv1alpha1.AnnotationStoragePrefix],
		spec:            &r.Spec,
		setStatus: func(ctx context.Context, mutate func(*velerov1.RestoreStatus)) error {
			return c.setRestoreStatus(ctx, name, mutate)
		},
		clusterHint: fmt.Sprintf("set annotation %s on the Restore", mcv1alpha1.AnnotationCluster),
	})
}

// reconcileMCRestore restores a native mc.velero.io/v1alpha1 Restore into the
// ManagedCluster named in spec.cluster.
func (c *Controller) reconcileMCRestore(ctx context.Context, key string) error {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil || namespace != c.opts.Namespace {
		return nil
	}

	u, err := c.dyn.Resource(mcRestoresGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	r := &mcv1alpha1.Restore{}
	if err := mcv1alpha1.FromUnstructuredMap(u.Object, r); err != nil {
		return fmt.Errorf("decode mc.velero.io Restore %s/%s: %w", namespace, name, err)
	}
	if isRestoreTerminal(r.Status.Phase) {
		return nil
	}

	return c.executeRestore(ctx, &restoreRequest{
		name:          name,
		clusterName:   r.Spec.Cluster,
		storagePrefix: r.Spec.StoragePrefix,
		spec:          &r.Spec.RestoreSpec,
		setStatus: func(ctx context.Context, mutate func(*velerov1.RestoreStatus)) error {
			return c.setMCRestoreStatus(ctx, name, mutate)
		},
		clusterHint: "set spec.cluster on the Restore",
	})
}

// executeRestore performs the restore described by req, regardless of whether
// the request came from a mc.velero.io or a velero.io Restore object.
func (c *Controller) executeRestore(ctx context.Context, req *restoreRequest) error {
	name := req.name
	clusterName := req.clusterName
	logger := c.logger.With("restore", name, "cluster", clusterName)
	failValidation := func(msg string) error {
		logger.Warn("restore validation failed", "reason", msg)
		return req.setStatus(ctx, func(st *velerov1.RestoreStatus) {
			markRestoreFailedValidation(st, msg, metav1.NewTime(c.now().UTC()))
		})
	}

	if clusterName == "" {
		return failValidation(fmt.Sprintf("spec.cluster is required (%s)", req.clusterHint))
	}

	backupName := req.spec.BackupName
	if backupName == "" {
		return failValidation("spec.backupName is required")
	}
	if err := storage.ValidateName("backup", backupName); err != nil {
		return failValidation(err.Error())
	}

	mc, err := c.getManagedCluster(ctx, clusterName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return failValidation(fmt.Sprintf("ManagedCluster %q not found in namespace %q (%s)", clusterName, c.opts.Namespace, req.clusterHint))
		}
		return err
	}
	if mc.Spec.Paused {
		return failValidation(fmt.Sprintf("ManagedCluster %q is paused", clusterName))
	}

	bsl, err := c.resolveBSL(ctx, req.storageLocation, mc)
	if err != nil {
		if isValidationError(err) {
			return failValidation(err.Error())
		}
		return err
	}
	prefix, err := storagePrefixForCluster(bsl, clusterName, mc, req.storagePrefix)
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
	inProgress := velerov1.RestoreStatus{
		Phase:          velerov1.RestorePhaseInProgress,
		StartTimestamp: &start,
	}
	if err := req.setStatus(ctx, func(st *velerov1.RestoreStatus) { *st = inProgress }); err != nil {
		return err
	}
	logger.Info("starting restore", "backup", backupName, "storageLocation", bsl.Name, "prefix", prefix)

	// The backup must exist in the cluster's directory: velero-backup.json is
	// written last during backup, so its presence marks a complete backup.
	metadataKey := storage.BackupMetadataKey(prefix, backupName)
	if _, err := store.Stat(ctx, metadataKey); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		reason := fmt.Sprintf("backup %q not found in storage location %q at prefix %q (%v)", backupName, bsl.Name, prefix, err)
		if !errors.Is(err, storage.ErrObjectNotFound) {
			reason = fmt.Sprintf("check backup %q in storage location %q: %v", backupName, bsl.Name, err)
		}
		logger.Error("restore pre-check failed", "reason", reason)
		return c.finishRestoreFailure(ctx, req, &start, reason)
	}

	tarballKey := storage.BackupTarballKey(prefix, backupName)
	tarball, err := store.Get(ctx, tarballKey)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		reason := fmt.Sprintf("download backup archive %q: %v", tarballKey, err)
		logger.Error("restore pre-check failed", "reason", reason)
		return c.finishRestoreFailure(ctx, req, &start, reason)
	}
	defer tarball.Close()

	res, runErr := restore.Run(ctx, logger, remoteClient, req.spec, tarball, restore.Options{
		ExcludedResources: mc.Spec.ExcludedResources,
	})
	if runErr != nil {
		if ctx.Err() != nil {
			// Controller is shutting down: leave the restore InProgress so it is
			// resumed after restart (existing resources are skipped by default).
			return ctx.Err()
		}
		logger.Error("restore failed", "error", runErr)
		return c.finishRestoreFailure(ctx, req, &start, fmt.Sprintf("run restore: %v", runErr))
	}

	warnings := append([]string(nil), res.Warnings...)
	completionTime := c.now().UTC()
	res.Log.Infof("Restore log will be stored at %s", storage.RestoreLogsKey(prefix, name))

	// Upload restore logs (best effort).
	logsKey := storage.RestoreLogsKey(prefix, name)
	if logData, gzErr := gzipBytes([]byte(res.Log.String())); gzErr != nil {
		warnings = append(warnings, fmt.Sprintf("compress restore logs: %v", gzErr))
	} else if err := c.putBytes(ctx, store, logsKey, logData, "application/gzip"); err != nil {
		logger.Warn("upload restore logs failed", "key", logsKey, "error", err)
		warnings = append(warnings, fmt.Sprintf("upload restore logs: %v", err))
	}

	phase := velerov1.RestorePhaseCompleted
	if len(res.Errors) > 0 {
		phase = velerov1.RestorePhasePartiallyFailed
	}
	completion := metav1.NewTime(completionTime)
	finalStatus := velerov1.RestoreStatus{
		Phase:               phase,
		StartTimestamp:      &start,
		CompletionTimestamp: &completion,
		Warnings:            len(warnings),
		Errors:              len(res.Errors),
		Progress: &velerov1.RestoreProgress{
			TotalItems:    res.TotalItems,
			ItemsRestored: res.ItemsRestored,
		},
	}
	if err := req.setStatus(ctx, func(st *velerov1.RestoreStatus) { *st = finalStatus }); err != nil {
		return err
	}
	logger.Info("restore finished",
		"phase", phase, "total", res.TotalItems, "restored", res.ItemsRestored,
		"skipped", res.ItemsSkipped, "errors", len(res.Errors), "warnings", len(warnings), "prefix", prefix)
	return nil
}

func markRestoreFailedValidation(st *velerov1.RestoreStatus, msg string, now metav1.Time) {
	st.Phase = velerov1.RestorePhaseFailedValidation
	st.ValidationErrors = append(st.ValidationErrors, msg)
	st.FailureReason = msg
	st.CompletionTimestamp = &now
}

func (c *Controller) finishRestoreFailure(ctx context.Context, req *restoreRequest, start *metav1.Time, reason string) error {
	completion := metav1.NewTime(c.now().UTC())
	status := velerov1.RestoreStatus{
		Phase:               velerov1.RestorePhaseFailed,
		StartTimestamp:      start,
		CompletionTimestamp: &completion,
		FailureReason:       reason,
		Errors:              1,
	}
	return req.setStatus(ctx, func(st *velerov1.RestoreStatus) { *st = status })
}

// setRestoreStatus updates the status of a velero.io/v1 Restore.
//
// Like setBackupStatus, the upstream velero.io CRD has no status subresource,
// so the whole object is updated instead of calling UpdateStatus.
func (c *Controller) setRestoreStatus(ctx context.Context, name string, mutate func(*velerov1.RestoreStatus)) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		u, err := c.dyn.Resource(restoresGVR).Namespace(c.opts.Namespace).Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		r := &velerov1.Restore{}
		if err := mcv1alpha1.FromUnstructuredMap(u.Object, r); err != nil {
			return err
		}
		mutate(&r.Status)
		statusMap, err := mcv1alpha1.ToUnstructuredMap(r.Status)
		if err != nil {
			return err
		}
		u.Object["status"] = statusMap
		_, err = c.dyn.Resource(restoresGVR).Namespace(c.opts.Namespace).Update(ctx, u, metav1.UpdateOptions{})
		return err
	})
}

// setMCRestoreStatus updates the status of a mc.velero.io/v1alpha1 Restore.
func (c *Controller) setMCRestoreStatus(ctx context.Context, name string, mutate func(*velerov1.RestoreStatus)) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		u, err := c.dyn.Resource(mcRestoresGVR).Namespace(c.opts.Namespace).Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		r := &mcv1alpha1.Restore{}
		if err := mcv1alpha1.FromUnstructuredMap(u.Object, r); err != nil {
			return err
		}
		mutate(&r.Status.RestoreStatus)
		statusMap, err := mcv1alpha1.ToUnstructuredMap(r.Status)
		if err != nil {
			return err
		}
		u.Object["status"] = statusMap
		_, err = c.dyn.Resource(mcRestoresGVR).Namespace(c.opts.Namespace).UpdateStatus(ctx, u, metav1.UpdateOptions{})
		return err
	})
}
