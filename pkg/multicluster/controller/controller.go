// Package controller implements the velero-mc master controller. It watches
// ManagedCluster objects and Velero Backup/Restore objects on the master
// cluster, talks to sub clusters through their kubeconfig, and stores backups
// in S3 under per-cluster directories.
package controller

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"sync"
	"time"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	mcv1alpha1 "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
	"github.com/velero-io/velero/pkg/multicluster/cluster"
	"github.com/velero-io/velero/pkg/multicluster/storage"
	"github.com/velero-io/velero/pkg/multicluster/version"
)

var (
	backupsGVR         = velerov1.SchemeGroupVersion.WithResource("backups")
	restoresGVR        = velerov1.SchemeGroupVersion.WithResource("restores")
	bslsGVR            = velerov1.SchemeGroupVersion.WithResource("backupstoragelocations")
	managedClustersGVR = mcv1alpha1.ManagedClusterGVR
	mcBackupsGVR       = mcv1alpha1.BackupGVR
	mcRestoresGVR      = mcv1alpha1.RestoreGVR
)

// Options configures the controller.
type Options struct {
	// Namespace is the master namespace holding ManagedClusters, BackupStorageLocations,
	// Backups, Restores and kubeconfig/credential Secrets. Defaults to "velero".
	Namespace string
	// Workers is the number of concurrent workers per queue.
	Workers int
	// ClusterCheckInterval is how often sub cluster connectivity is re-checked.
	ClusterCheckInterval time.Duration
	// ResyncPeriod is the informer resync period.
	ResyncPeriod time.Duration
	GCInterval   time.Duration
	SyncOnStart  bool
}

// RemoteClientFactory builds a sub cluster client from kubeconfig bytes and an
// optional context name (empty means the kubeconfig's current-context).
type RemoteClientFactory func(kubeconfig []byte, contextName string) (cluster.Client, error)

// StoreFactory builds an ObjectStore from a BackupStorageLocation.
type StoreFactory func(ctx context.Context, bsl *velerov1.BackupStorageLocation) (storage.ObjectStore, error)

// Controller reconciles ManagedCluster, Backup and Restore objects on the master cluster.
type Controller struct {
	archiveMu sync.RWMutex
	opts      Options
	logger    *slog.Logger

	dyn  dynamic.Interface
	kube kubernetes.Interface

	factory dynamicinformer.DynamicSharedInformerFactory

	backupQueue  workqueue.TypedRateLimitingInterface[string]
	restoreQueue workqueue.TypedRateLimitingInterface[string]
	clusterQueue workqueue.TypedRateLimitingInterface[string]

	// Queues for the native mc.velero.io Backup/Restore resources. They are
	// kept separate from the velero.io queues because both resources can use
	// the same namespace/name key.
	mcBackupQueue  workqueue.TypedRateLimitingInterface[string]
	mcRestoreQueue workqueue.TypedRateLimitingInterface[string]

	remoteClientFactory RemoteClientFactory
	storeFactory        StoreFactory
	now                 func() time.Time
}

// New creates a Controller on the master cluster described by clientConfig.
func New(clientConfig *rest.Config, opts Options, logger *slog.Logger) (*Controller, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if opts.Namespace == "" {
		opts.Namespace = velerov1.DefaultNamespace
	}
	if opts.Workers <= 0 {
		opts.Workers = 2
	}
	if opts.ClusterCheckInterval <= 0 {
		opts.ClusterCheckInterval = 60 * time.Second
	}
	if opts.ResyncPeriod <= 0 {
		opts.ResyncPeriod = 10 * time.Minute
	}

	cfg := rest.CopyConfig(clientConfig)
	cfg.QPS = 50
	cfg.Burst = 100
	cfg.UserAgent = "velero-mc/" + version.Version

	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("create master dynamic client: %w", err)
	}
	kube, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("create master kubernetes client: %w", err)
	}

	c := &Controller{
		opts:   opts,
		logger: logger,
		dyn:    dyn,
		kube:   kube,
		backupQueue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[string](),
			workqueue.TypedRateLimitingQueueConfig[string]{Name: "backups"},
		),
		restoreQueue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[string](),
			workqueue.TypedRateLimitingQueueConfig[string]{Name: "restores"},
		),
		clusterQueue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[string](),
			workqueue.TypedRateLimitingQueueConfig[string]{Name: "managedclusters"},
		),
		mcBackupQueue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[string](),
			workqueue.TypedRateLimitingQueueConfig[string]{Name: "mc-backups"},
		),
		mcRestoreQueue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[string](),
			workqueue.TypedRateLimitingQueueConfig[string]{Name: "mc-restores"},
		),
		now: time.Now,
	}
	c.remoteClientFactory = defaultRemoteClientFactory
	c.storeFactory = c.defaultStoreFactory

	c.factory = dynamicinformer.NewFilteredDynamicSharedInformerFactory(dyn, opts.ResyncPeriod, opts.Namespace, nil)

	// Register informers and event handlers. Informers are namespaced to the
	// controller namespace because Velero API objects live in a single namespace.
	clusterInformer := c.factory.ForResource(managedClustersGVR).Informer()
	if _, err := clusterInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) { c.enqueue(c.clusterQueue, obj, false) },
		UpdateFunc: func(oldObj, newObj interface{}) {
			c.enqueueUpdate(c.clusterQueue, oldObj, newObj, false)
		},
		DeleteFunc: func(obj interface{}) { c.enqueue(c.clusterQueue, obj, false) },
	}); err != nil {
		return nil, fmt.Errorf("register ManagedCluster handler: %w", err)
	}

	// velero.io/v1 Backup/Restore are only managed when they carry the
	// mc.velero.io/cluster annotation.
	backupInformer := c.factory.ForResource(backupsGVR).Informer()
	if _, err := backupInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) { c.enqueue(c.backupQueue, obj, true) },
		UpdateFunc: func(oldObj, newObj interface{}) {
			c.enqueueUpdate(c.backupQueue, oldObj, newObj, true)
		},
		DeleteFunc: func(obj interface{}) { c.enqueue(c.backupQueue, obj, true) },
	}); err != nil {
		return nil, fmt.Errorf("register Backup handler: %w", err)
	}

	restoreInformer := c.factory.ForResource(restoresGVR).Informer()
	if _, err := restoreInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) { c.enqueue(c.restoreQueue, obj, true) },
		UpdateFunc: func(oldObj, newObj interface{}) {
			c.enqueueUpdate(c.restoreQueue, oldObj, newObj, true)
		},
		DeleteFunc: func(obj interface{}) { c.enqueue(c.restoreQueue, obj, true) },
	}); err != nil {
		return nil, fmt.Errorf("register Restore handler: %w", err)
	}

	// mc.velero.io/v1alpha1 Backup/Restore are native velero-mc resources, so
	// every object in the controller namespace is managed (spec.cluster is the
	// target cluster).
	mcBackupInformer := c.factory.ForResource(mcBackupsGVR).Informer()
	if _, err := mcBackupInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) { c.enqueue(c.mcBackupQueue, obj, false) },
		UpdateFunc: func(oldObj, newObj interface{}) {
			c.enqueueUpdate(c.mcBackupQueue, oldObj, newObj, false)
		},
		DeleteFunc: func(obj interface{}) { c.enqueue(c.mcBackupQueue, obj, false) },
	}); err != nil {
		return nil, fmt.Errorf("register mc.velero.io Backup handler: %w", err)
	}

	mcRestoreInformer := c.factory.ForResource(mcRestoresGVR).Informer()
	if _, err := mcRestoreInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) { c.enqueue(c.mcRestoreQueue, obj, false) },
		UpdateFunc: func(oldObj, newObj interface{}) {
			c.enqueueUpdate(c.mcRestoreQueue, oldObj, newObj, false)
		},
		DeleteFunc: func(obj interface{}) { c.enqueue(c.mcRestoreQueue, obj, false) },
	}); err != nil {
		return nil, fmt.Errorf("register mc.velero.io Restore handler: %w", err)
	}

	return c, nil
}

func defaultRemoteClientFactory(kubeconfig []byte, contextName string) (cluster.Client, error) {
	cfg, err := cluster.RESTConfig(kubeconfig, contextName)
	if err != nil {
		return nil, err
	}
	return cluster.NewClient(cfg)
}

// SetRemoteClientFactory overrides how sub cluster clients are built (used by tests).
func (c *Controller) SetRemoteClientFactory(f RemoteClientFactory) {
	if f != nil {
		c.remoteClientFactory = f
	}
}

// SetStoreFactory overrides how object stores are built (used by tests).
func (c *Controller) SetStoreFactory(f StoreFactory) {
	if f != nil {
		c.storeFactory = f
	}
}

func (c *Controller) enqueueUpdate(q workqueue.TypedRateLimitingInterface[string], oldObj, newObj interface{}, requireClusterAnnotation bool) {
	oldU, okOld := objectFromInterface(oldObj)
	newU, okNew := objectFromInterface(newObj)
	if !okOld || !okNew {
		return
	}
	// Ignore status-only updates made by this controller to avoid reconcile loops.
	if oldU.GetGeneration() == newU.GetGeneration() &&
		maps.Equal(oldU.GetAnnotations(), newU.GetAnnotations()) &&
		maps.Equal(oldU.GetLabels(), newU.GetLabels()) &&
		oldU.GetDeletionTimestamp().Equal(newU.GetDeletionTimestamp()) {
		return
	}
	c.enqueue(q, newObj, requireClusterAnnotation)
}

func (c *Controller) enqueue(q workqueue.TypedRateLimitingInterface[string], obj interface{}, requireClusterAnnotation bool) {
	u, ok := objectFromInterface(obj)
	if !ok {
		return
	}
	if requireClusterAnnotation {
		// Only velero.io/v1 Backup/Restore objects that target a sub cluster
		// through the annotation are managed here.
		if u.GetAnnotations()[mcv1alpha1.AnnotationCluster] == "" {
			return
		}
	}
	if u.GetNamespace() != c.opts.Namespace {
		return
	}
	key, err := cache.MetaNamespaceKeyFunc(u)
	if err != nil {
		c.logger.Warn("cannot compute object key", "error", err)
		return
	}
	q.Add(key)
}

func objectFromInterface(obj interface{}) (*unstructured.Unstructured, bool) {
	switch o := obj.(type) {
	case *unstructured.Unstructured:
		return o, true
	case cache.DeletedFinalStateUnknown:
		u, ok := o.Obj.(*unstructured.Unstructured)
		return u, ok
	case *cache.DeletedFinalStateUnknown:
		u, ok := o.Obj.(*unstructured.Unstructured)
		return u, ok
	}
	return nil, false
}

// Run starts informers and workers and blocks until ctx is cancelled.
func (c *Controller) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	defer func() {
		c.backupQueue.ShutDown()
		c.restoreQueue.ShutDown()
		c.clusterQueue.ShutDown()
		c.mcBackupQueue.ShutDown()
		c.mcRestoreQueue.ShutDown()
		wg.Wait()
	}()

	if c.opts.SyncOnStart {
		if err := c.syncArchives(ctx); err != nil {
			return fmt.Errorf("sync archives: %w", err)
		}
	}
	c.factory.Start(ctx.Done())
	syncs := c.factory.WaitForCacheSync(ctx.Done())
	for gvr, ok := range syncs {
		if !ok {
			return fmt.Errorf("informer cache for %s did not sync", gvr.String())
		}
	}
	c.logger.Info("informer caches synced", "namespace", c.opts.Namespace)

	wg.Go(func() { c.runSchedules(ctx) })
	if c.opts.GCInterval > 0 {
		wg.Go(func() { c.runGC(ctx) })
	}
	for i := 0; i < c.opts.Workers; i++ {
		wg.Add(5)
		go func() {
			defer wg.Done()
			for c.processNextBackup(ctx) {
			}
		}()
		go func() {
			defer wg.Done()
			for c.processNextRestore(ctx) {
			}
		}()
		go func() {
			defer wg.Done()
			for c.processNextCluster(ctx) {
			}
		}()
		go func() {
			defer wg.Done()
			for c.processNextMCBackup(ctx) {
			}
		}()
		go func() {
			defer wg.Done()
			for c.processNextMCRestore(ctx) {
			}
		}()
	}

	<-ctx.Done()
	return nil
}

func (c *Controller) processNextBackup(ctx context.Context) bool {
	key, shutdown := c.backupQueue.Get()
	if shutdown {
		return false
	}
	defer c.backupQueue.Done(key)

	if err := c.reconcileBackup(ctx, key); err != nil {
		c.logger.Error("reconcile Backup failed; will retry", "key", key, "error", err)
		c.backupQueue.AddRateLimited(key)
		return true
	}
	c.backupQueue.Forget(key)
	return true
}

func (c *Controller) processNextRestore(ctx context.Context) bool {
	key, shutdown := c.restoreQueue.Get()
	if shutdown {
		return false
	}
	defer c.restoreQueue.Done(key)

	if err := c.reconcileRestore(ctx, key); err != nil {
		c.logger.Error("reconcile Restore failed; will retry", "key", key, "error", err)
		c.restoreQueue.AddRateLimited(key)
		return true
	}
	c.restoreQueue.Forget(key)
	return true
}

func (c *Controller) processNextMCBackup(ctx context.Context) bool {
	key, shutdown := c.mcBackupQueue.Get()
	if shutdown {
		return false
	}
	defer c.mcBackupQueue.Done(key)

	if err := c.reconcileMCBackup(ctx, key); err != nil {
		c.logger.Error("reconcile mc.velero.io Backup failed; will retry", "key", key, "error", err)
		c.mcBackupQueue.AddRateLimited(key)
		return true
	}
	c.mcBackupQueue.Forget(key)
	return true
}

func (c *Controller) processNextMCRestore(ctx context.Context) bool {
	key, shutdown := c.mcRestoreQueue.Get()
	if shutdown {
		return false
	}
	defer c.mcRestoreQueue.Done(key)

	if err := c.reconcileMCRestore(ctx, key); err != nil {
		c.logger.Error("reconcile mc.velero.io Restore failed; will retry", "key", key, "error", err)
		c.mcRestoreQueue.AddRateLimited(key)
		return true
	}
	c.mcRestoreQueue.Forget(key)
	return true
}

func (c *Controller) processNextCluster(ctx context.Context) bool {
	key, shutdown := c.clusterQueue.Get()
	if shutdown {
		return false
	}
	defer c.clusterQueue.Done(key)

	exists, err := c.reconcileCluster(ctx, key)
	if err != nil {
		c.logger.Error("reconcile ManagedCluster failed; will retry", "key", key, "error", err)
		c.clusterQueue.AddRateLimited(key)
		return true
	}
	c.clusterQueue.Forget(key)
	if exists {
		c.clusterQueue.AddAfter(key, c.opts.ClusterCheckInterval)
	}
	return true
}

// getSecretValue reads a key from a Secret in the controller namespace.
func (c *Controller) getSecretValue(ctx context.Context, name, key string) ([]byte, error) {
	secret, err := c.kube.CoreV1().Secrets(c.opts.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	data, ok := secret.Data[key]
	if !ok {
		return nil, fmt.Errorf("secret %s/%s has no key %q", c.opts.Namespace, name, key)
	}
	return data, nil
}

// defaultStoreFactory builds an S3 object store from a Velero BackupStorageLocation.
func (c *Controller) defaultStoreFactory(ctx context.Context, bsl *velerov1.BackupStorageLocation) (storage.ObjectStore, error) {
	cfg, err := storage.S3ConfigFromBSL(ctx, bsl, c.getSecretValue)
	if err != nil {
		return nil, err
	}
	return storage.NewS3Store(*cfg)
}

// getManagedCluster fetches a ManagedCluster from the master cluster.
func (c *Controller) getManagedCluster(ctx context.Context, name string) (*mcv1alpha1.ManagedCluster, error) {
	u, err := c.dyn.Resource(managedClustersGVR).Namespace(c.opts.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	return mcv1alpha1.FromUnstructured(u)
}

// getManagedClusterClient builds a client for the sub cluster from the
// kubeconfig stored in the Secret referenced by the ManagedCluster.
func (c *Controller) getManagedClusterClient(ctx context.Context, mc *mcv1alpha1.ManagedCluster) (cluster.Client, error) {
	ref := mc.Spec.KubeconfigSecretRef
	if ref.Name == "" {
		return nil, fmt.Errorf("managed cluster %q: spec.kubeconfigSecretRef.name is required", mc.Name)
	}
	key := ref.Key
	if key == "" {
		key = "kubeconfig"
	}
	kubeconfig, err := c.getSecretValue(ctx, ref.Name, key)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("managed cluster %q: kubeconfig secret %s/%s not found", mc.Name, c.opts.Namespace, ref.Name)
		}
		return nil, fmt.Errorf("managed cluster %q: read kubeconfig secret %s/%s: %w", mc.Name, c.opts.Namespace, ref.Name, err)
	}
	client, err := c.remoteClientFactory(kubeconfig, mc.Spec.KubeconfigContext)
	if err != nil {
		if mc.Spec.KubeconfigContext != "" {
			return nil, fmt.Errorf("managed cluster %q: build client from secret %s/%s key %q context %q: %w", mc.Name, c.opts.Namespace, ref.Name, key, mc.Spec.KubeconfigContext, err)
		}
		return nil, fmt.Errorf("managed cluster %q: build client from secret %s/%s key %q: %w", mc.Name, c.opts.Namespace, ref.Name, key, err)
	}
	return client, nil
}
