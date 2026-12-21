package controller

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/util/workqueue"

	mcv1alpha1 "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
	"github.com/velero-io/velero/pkg/multicluster/cluster"
	"github.com/velero-io/velero/pkg/multicluster/internal/testutil"
	"github.com/velero-io/velero/pkg/multicluster/storage"
)

var masterListKinds = map[schema.GroupVersionResource]string{
	{Group: "velero.io", Version: "v1", Resource: "backups"}:                  "BackupList",
	{Group: "velero.io", Version: "v1", Resource: "restores"}:                 "RestoreList",
	{Group: "velero.io", Version: "v1", Resource: "backupstoragelocations"}:   "BackupStorageLocationList",
	{Group: "mc.velero.io", Version: "v1alpha1", Resource: "managedclusters"}: "ManagedClusterList",
	{Group: "mc.velero.io", Version: "v1alpha1", Resource: "backups"}:         "BackupList",
	{Group: "mc.velero.io", Version: "v1alpha1", Resource: "restores"}:        "RestoreList",
}

func fixedNow() time.Time {
	return time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
}

func clusterObj(name, secretName, storageLocation, storagePrefix string, paused bool) *unstructured.Unstructured {
	spec := map[string]interface{}{
		"kubeconfigSecretRef": map[string]interface{}{"name": secretName, "key": "kubeconfig"},
	}
	if storageLocation != "" {
		spec["storageLocation"] = storageLocation
	}
	if storagePrefix != "" {
		spec["storagePrefix"] = storagePrefix
	}
	if paused {
		spec["paused"] = true
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "mc.velero.io/v1alpha1",
		"kind":       "ManagedCluster",
		"metadata":   map[string]interface{}{"name": name, "namespace": "velero"},
		"spec":       spec,
	}}
}

func clusterObjWithContext(name, secretName, contextName, storageLocation, storagePrefix string, paused bool) *unstructured.Unstructured {
	u := clusterObj(name, secretName, storageLocation, storagePrefix, paused)
	u.Object["spec"].(map[string]interface{})["kubeconfigContext"] = contextName
	return u
}

func bslObj(name, prefix string, isDefault bool) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "velero.io/v1",
		"kind":       "BackupStorageLocation",
		"metadata":   map[string]interface{}{"name": name, "namespace": "velero"},
		"spec": map[string]interface{}{
			"provider":      "aws",
			"objectStorage": map[string]interface{}{"bucket": "k8s-backups", "prefix": prefix},
			"config":        map[string]interface{}{"region": "us-east-1", "s3Url": "http://minio:9000"},
			"default":       isDefault,
		},
	}}
}

func backupObj(name, clusterName string, annotations map[string]interface{}, spec map[string]interface{}) *unstructured.Unstructured {
	meta := map[string]interface{}{"name": name, "namespace": "velero"}
	ann := map[string]interface{}{}
	if clusterName != "" {
		ann[mcv1alpha1.AnnotationCluster] = clusterName
	}
	for k, v := range annotations {
		ann[k] = v
	}
	if len(ann) > 0 {
		meta["annotations"] = ann
	}
	obj := map[string]interface{}{
		"apiVersion": "velero.io/v1",
		"kind":       "Backup",
		"metadata":   meta,
	}
	if spec != nil {
		obj["spec"] = spec
	}
	return &unstructured.Unstructured{Object: obj}
}

func restoreObj(name, clusterName string, annotations map[string]interface{}, backupName string) *unstructured.Unstructured {
	meta := map[string]interface{}{"name": name, "namespace": "velero"}
	ann := map[string]interface{}{}
	if clusterName != "" {
		ann[mcv1alpha1.AnnotationCluster] = clusterName
	}
	for k, v := range annotations {
		ann[k] = v
	}
	if len(ann) > 0 {
		meta["annotations"] = ann
	}
	spec := map[string]interface{}{}
	if backupName != "" {
		spec["backupName"] = backupName
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "velero.io/v1",
		"kind":       "Restore",
		"metadata":   meta,
		"spec":       spec,
	}}
}

func masterSecret(name, key string, data []byte) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "velero"},
		Data:       map[string][]byte{key: data},
	}
}

func sourceClusterObjects() []*unstructured.Unstructured {
	return []*unstructured.Unstructured{
		testutil.Obj("v1", "Namespace", "", "default", nil),
		testutil.Obj("apps/v1", "Deployment", "default", "web", func(o map[string]interface{}) {
			o["spec"] = map[string]interface{}{"replicas": int64(2)}
		}),
		testutil.Obj("v1", "ConfigMap", "default", "cfg", func(o map[string]interface{}) {
			o["data"] = map[string]interface{}{"k": "v"}
		}),
		testutil.Obj("v1", "Service", "default", "web", func(o map[string]interface{}) {
			o["spec"] = map[string]interface{}{"clusterIP": "10.0.0.1", "ports": []interface{}{map[string]interface{}{"port": int64(80)}}}
		}),
		testutil.Obj("v1", "PersistentVolumeClaim", "default", "data", nil),
		testutil.Obj("v1", "PersistentVolume", "", "pv-1", nil),
	}
}

func newTestController(t *testing.T, masterObjs []runtime.Object, kubeObjs []runtime.Object, remoteClients map[string]cluster.Client, store storage.ObjectStore) (*Controller, *dynamicfake.FakeDynamicClient) {
	t.Helper()
	fakeDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), masterListKinds, masterObjs...)
	fakeKube := kubefake.NewSimpleClientset(kubeObjs...)
	c := &Controller{
		opts:   Options{Namespace: "velero"},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		dyn:    fakeDyn,
		kube:   fakeKube,
		now:    fixedNow,
	}
	c.remoteClientFactory = func(kubeconfig []byte, contextName string) (cluster.Client, error) {
		if client, ok := remoteClients[string(kubeconfig)+"@"+contextName]; ok {
			return client, nil
		}
		if contextName == "" {
			if client, ok := remoteClients[string(kubeconfig)]; ok {
				return client, nil
			}
		}
		return nil, fmt.Errorf("unexpected kubeconfig %q context %q", string(kubeconfig), contextName)
	}
	c.storeFactory = func(ctx context.Context, bsl *velerov1.BackupStorageLocation) (storage.ObjectStore, error) {
		if store == nil {
			return nil, fmt.Errorf("no store configured")
		}
		return store, nil
	}
	return c, fakeDyn
}

func getBackupTyped(t *testing.T, c *Controller, name string) *velerov1.Backup {
	t.Helper()
	u, err := c.dyn.Resource(backupsGVR).Namespace("velero").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get Backup %s: %v", name, err)
	}
	b := &velerov1.Backup{}
	if err := mcv1alpha1.FromUnstructuredMap(u.Object, b); err != nil {
		t.Fatalf("decode Backup %s: %v", name, err)
	}
	return b
}

func getRestoreTyped(t *testing.T, c *Controller, name string) *velerov1.Restore {
	t.Helper()
	u, err := c.dyn.Resource(restoresGVR).Namespace("velero").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get Restore %s: %v", name, err)
	}
	r := &velerov1.Restore{}
	if err := mcv1alpha1.FromUnstructuredMap(u.Object, r); err != nil {
		t.Fatalf("decode Restore %s: %v", name, err)
	}
	return r
}

func getClusterTyped(t *testing.T, c *Controller, name string) *mcv1alpha1.ManagedCluster {
	t.Helper()
	u, err := c.dyn.Resource(managedClustersGVR).Namespace("velero").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get ManagedCluster %s: %v", name, err)
	}
	mc, err := mcv1alpha1.FromUnstructured(u)
	if err != nil {
		t.Fatalf("decode ManagedCluster %s: %v", name, err)
	}
	return mc
}

func readStoreObject(t *testing.T, ctx context.Context, store storage.ObjectStore, key string) []byte {
	t.Helper()
	rc, err := store.Get(ctx, key)
	if err != nil {
		t.Fatalf("get %s from store: %v", key, err)
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	return data
}

func TestBackupAndCrossClusterRestoreFlow(t *testing.T) {
	ctx := context.Background()
	source := testutil.NewFakeCluster(sourceClusterObjects()...)
	dest := testutil.NewFakeCluster()
	store := storage.NewMemoryStore()
	remote := map[string]cluster.Client{"cluster-a": source, "cluster-b": dest}

	masterObjs := []runtime.Object{
		clusterObj("dir-a", "kubeconfig-a", "s3-main", "", false),
		clusterObj("dir-b", "kubeconfig-b", "s3-main", "", false),
		bslObj("s3-main", "velero", false),
		backupObj("b1", "dir-a", nil, map[string]interface{}{"ttl": "24h0m0s"}),
		restoreObj("r1", "dir-b", map[string]interface{}{
			mcv1alpha1.AnnotationStoragePrefix: "clusters/dir-a",
		}, "b1"),
	}
	kubeObjs := []runtime.Object{
		masterSecret("kubeconfig-a", "kubeconfig", []byte("cluster-a")),
		masterSecret("kubeconfig-b", "kubeconfig", []byte("cluster-b")),
	}
	c, _ := newTestController(t, masterObjs, kubeObjs, remote, store)

	// --- Backup b1 on dir-a ---
	if err := c.reconcileBackup(ctx, "velero/b1"); err != nil {
		t.Fatalf("reconcileBackup: %v", err)
	}
	b := getBackupTyped(t, c, "b1")
	if b.Status.Phase != velerov1.BackupPhaseCompleted {
		t.Fatalf("backup phase = %q, failure=%q, validation=%v", b.Status.Phase, b.Status.FailureReason, b.Status.ValidationErrors)
	}
	if b.Status.FormatVersion != "1.1.0" || b.Status.Version != 1 {
		t.Errorf("unexpected format version: %+v", b.Status)
	}
	if b.Status.StartTimestamp == nil || !b.Status.StartTimestamp.Time.Equal(fixedNow()) {
		t.Errorf("start timestamp = %v", b.Status.StartTimestamp)
	}
	if b.Status.Expiration == nil || !b.Status.Expiration.Time.Equal(fixedNow().Add(24*time.Hour)) {
		t.Errorf("expiration = %v, want start+24h", b.Status.Expiration)
	}
	if b.Status.Progress == nil || b.Status.Progress.TotalItems == 0 || b.Status.Progress.TotalItems != b.Status.Progress.ItemsBackedUp {
		t.Errorf("progress = %+v", b.Status.Progress)
	}
	if b.Status.Warnings != 0 || b.Status.Errors != 0 {
		t.Errorf("unexpected warnings/errors: %d/%d", b.Status.Warnings, b.Status.Errors)
	}

	prefix := "velero/clusters/dir-a"
	tarKey := storage.BackupTarballKey(prefix, "b1")
	metaKey := storage.BackupMetadataKey(prefix, "b1")
	logsKey := storage.BackupLogsKey(prefix, "b1")
	for _, key := range []string{tarKey, metaKey, logsKey} {
		if _, err := store.Stat(ctx, key); err != nil {
			t.Errorf("expected object %s in store: %v", key, err)
		}
	}
	// The other cluster's directory must stay untouched.
	if _, err := store.Stat(ctx, storage.BackupMetadataKey("velero/clusters/dir-b", "b1")); err == nil {
		t.Error("backup must only be stored under the target cluster's directory")
	}

	var metaBackup map[string]interface{}
	if err := json.Unmarshal(readStoreObject(t, ctx, store, metaKey), &metaBackup); err != nil {
		t.Fatalf("decode velero-backup.json: %v", err)
	}
	metaMap := metaBackup["metadata"].(map[string]interface{})
	if metaMap["name"] != "b1" {
		t.Errorf("velero-backup.json metadata.name = %v", metaMap["name"])
	}
	statusMap := metaBackup["status"].(map[string]interface{})
	if statusMap["phase"] != "Completed" {
		t.Errorf("velero-backup.json status.phase = %v", statusMap["phase"])
	}

	// Backup logs are gzipped text containing upload info.
	logGz := readStoreObject(t, ctx, store, logsKey)
	zr, err := gzip.NewReader(bytes.NewReader(logGz))
	if err != nil {
		t.Fatalf("backup logs are not gzip: %v", err)
	}
	logText, _ := io.ReadAll(zr)
	_ = zr.Close()
	if !strings.Contains(string(logText), "Backup archive uploaded to "+tarKey) {
		t.Errorf("backup log missing upload line:\n%s", logText)
	}

	// --- Restore r1 into dir-b from dir-a's directory (prefix override) ---
	if err := c.reconcileRestore(ctx, "velero/r1"); err != nil {
		t.Fatalf("reconcileRestore: %v", err)
	}
	r := getRestoreTyped(t, c, "r1")
	if r.Status.Phase != velerov1.RestorePhaseCompleted {
		t.Fatalf("restore phase = %q, failure=%q, validation=%v", r.Status.Phase, r.Status.FailureReason, r.Status.ValidationErrors)
	}
	if r.Status.Progress == nil || r.Status.Progress.ItemsRestored == 0 || r.Status.Progress.ItemsRestored != r.Status.Progress.TotalItems {
		t.Errorf("restore progress = %+v", r.Status.Progress)
	}
	if r.Status.Errors != 0 {
		t.Errorf("restore errors = %d", r.Status.Errors)
	}

	// Destination cluster received the restored objects, but never PVC/PV.
	dyn := dest.Dynamic()
	if _, err := dyn.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).
		Namespace("default").Get(ctx, "web", metav1.GetOptions{}); err != nil {
		t.Errorf("deployment not restored into dir-b: %v", err)
	}
	if _, err := dyn.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).
		Namespace("default").Get(ctx, "cfg", metav1.GetOptions{}); err != nil {
		t.Errorf("configmap not restored into dir-b: %v", err)
	}
	if _, err := dyn.Resource(schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}).
		Namespace("default").Get(ctx, "data", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("PVC must not be restored, got err=%v", err)
	}
	if _, err := dyn.Resource(schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumes"}).
		Get(ctx, "pv-1", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("PV must not be restored, got err=%v", err)
	}

	// Restore logs are written under the prefix used by the restore.
	restoreLogsKey := storage.RestoreLogsKey(prefix, "r1")
	if _, err := store.Stat(ctx, restoreLogsKey); err != nil {
		t.Errorf("expected restore logs at %s: %v", restoreLogsKey, err)
	}
}

func TestBackupStorageLocationPrecedenceAndClusterDirectories(t *testing.T) {
	ctx := context.Background()
	source := testutil.NewFakeCluster(sourceClusterObjects()...)
	store := storage.NewMemoryStore()
	remote := map[string]cluster.Client{"cluster-a": source}

	masterObjs := []runtime.Object{
		clusterObj("dir-a", "kubeconfig-a", "", "", false),
		bslObj("s3-default", "base", true),
		bslObj("s3-other", "other", false),
		// No spec.storageLocation -> falls back to the default BSL("base").
		backupObj("b-default", "dir-a", nil, nil),
		// spec.storageLocation wins over the cluster default and annotation.
		backupObj("b-spec", "dir-a", nil, map[string]interface{}{"storageLocation": "s3-other"}),
		// Annotation overrides spec.storageLocation.
		backupObj("b-ann", "dir-a", map[string]interface{}{
			mcv1alpha1.AnnotationStorageLocation: "s3-default",
			mcv1alpha1.AnnotationStoragePrefix:   "custom/dir",
		}, map[string]interface{}{"storageLocation": "s3-other"}),
	}
	c, _ := newTestController(t, masterObjs, []runtime.Object{
		masterSecret("kubeconfig-a", "kubeconfig", []byte("cluster-a")),
	}, remote, store)

	for _, name := range []string{"b-default", "b-spec", "b-ann"} {
		if err := c.reconcileBackup(ctx, "velero/"+name); err != nil {
			t.Fatalf("reconcileBackup(%s): %v", name, err)
		}
		if b := getBackupTyped(t, c, name); b.Status.Phase != velerov1.BackupPhaseCompleted {
			t.Fatalf("backup %s phase = %q failure=%q validation=%v", name, b.Status.Phase, b.Status.FailureReason, b.Status.ValidationErrors)
		}
	}
	for _, key := range []string{
		"base/clusters/dir-a/backups/b-default/velero-backup.json",
		"other/clusters/dir-a/backups/b-spec/velero-backup.json",
		"base/custom/dir/backups/b-ann/velero-backup.json",
	} {
		if _, err := store.Stat(ctx, key); err != nil {
			t.Errorf("expected backup metadata at %s: %v", key, err)
		}
	}
}

func TestBackupValidationFailures(t *testing.T) {
	ctx := context.Background()
	source := testutil.NewFakeCluster(sourceClusterObjects()...)
	store := storage.NewMemoryStore()
	remote := map[string]cluster.Client{"cluster-a": source}

	tests := []struct {
		name        string
		backup      *unstructured.Unstructured
		clusterObjs []runtime.Object
		kubeObjs    []runtime.Object
		wantSubstr  string
	}{
		{
			name:       "missing managed cluster",
			backup:     backupObj("b1", "ghost", nil, nil),
			wantSubstr: "ManagedCluster \"ghost\" not found",
		},
		{
			name:       "paused cluster",
			backup:     backupObj("b1", "dir-a", nil, nil),
			wantSubstr: "is paused",
		},
		{
			name:       "missing BSL",
			backup:     backupObj("b1", "dir-a", nil, nil),
			wantSubstr: "BackupStorageLocation",
		},
		{
			name:       "missing kubeconfig secret",
			backup:     backupObj("b1", "dir-a", nil, nil),
			wantSubstr: "kubeconfig secret",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clusterObjs := []runtime.Object{clusterObj("dir-a", "kubeconfig-a", "s3-main", "", false)}
			kubeObjs := []runtime.Object{masterSecret("kubeconfig-a", "kubeconfig", []byte("cluster-a"))}
			switch tc.name {
			case "paused cluster":
				clusterObjs = []runtime.Object{clusterObj("dir-a", "kubeconfig-a", "s3-main", "", true)}
			case "missing BSL":
				// cluster references a BSL that does not exist
			case "missing kubeconfig secret":
				clusterObjs = append(clusterObjs, bslObj("s3-main", "velero", false))
				kubeObjs = nil
			default:
				clusterObjs = append(clusterObjs, bslObj("s3-main", "velero", false))
			}
			if tc.name == "missing managed cluster" {
				clusterObjs = nil
			}
			objs := append(clusterObjs, tc.backup)
			c, _ := newTestController(t, objs, kubeObjs, remote, store)
			if err := c.reconcileBackup(ctx, "velero/b1"); err != nil {
				t.Fatalf("reconcileBackup: %v", err)
			}
			b := getBackupTyped(t, c, "b1")
			if b.Status.Phase != velerov1.BackupPhaseFailedValidation {
				t.Fatalf("phase = %q, want FailedValidation (validation=%v failure=%q)", b.Status.Phase, b.Status.ValidationErrors, b.Status.FailureReason)
			}
			if len(b.Status.ValidationErrors) == 0 || !strings.Contains(b.Status.ValidationErrors[0], tc.wantSubstr) {
				t.Errorf("validation errors = %v, want substring %q", b.Status.ValidationErrors, tc.wantSubstr)
			}
		})
	}

	t.Run("no BSL configured and no default", func(t *testing.T) {
		c, _ := newTestController(t, []runtime.Object{
			clusterObj("dir-a", "kubeconfig-a", "", "", false),
			bslObj("s3-main", "velero", false),
			backupObj("b1", "dir-a", nil, nil),
		}, []runtime.Object{masterSecret("kubeconfig-a", "kubeconfig", []byte("cluster-a"))}, remote, store)
		if err := c.reconcileBackup(ctx, "velero/b1"); err != nil {
			t.Fatal(err)
		}
		b := getBackupTyped(t, c, "b1")
		if b.Status.Phase != velerov1.BackupPhaseFailedValidation || !strings.Contains(b.Status.FailureReason, "no default BackupStorageLocation") {
			t.Errorf("phase=%q failure=%q", b.Status.Phase, b.Status.FailureReason)
		}
	})
}

func TestBackupWithoutClusterAnnotationIsIgnored(t *testing.T) {
	ctx := context.Background()
	store := storage.NewMemoryStore()
	c, _ := newTestController(t, []runtime.Object{
		backupObj("plain", "", nil, nil),
	}, nil, nil, store)
	if err := c.reconcileBackup(ctx, "velero/plain"); err != nil {
		t.Fatalf("reconcileBackup: %v", err)
	}
	b := getBackupTyped(t, c, "plain")
	if b.Status.Phase != "" {
		t.Errorf("backup without cluster annotation should be ignored, phase=%q", b.Status.Phase)
	}
	if keys := store.Keys(); len(keys) != 0 {
		t.Errorf("no objects should be stored, got %v", keys)
	}
}

func TestTerminalBackupIsNotRerun(t *testing.T) {
	ctx := context.Background()
	source := testutil.NewFakeCluster(sourceClusterObjects()...)
	store := storage.NewMemoryStore()
	c, _ := newTestController(t, []runtime.Object{
		clusterObj("dir-a", "kubeconfig-a", "s3-main", "", false),
		bslObj("s3-main", "velero", false),
		backupObj("b1", "dir-a", nil, nil),
		backupObj("b-done", "dir-a", nil, nil),
	}, []runtime.Object{masterSecret("kubeconfig-a", "kubeconfig", []byte("cluster-a"))},
		map[string]cluster.Client{"cluster-a": source}, store)
	if err := c.reconcileBackup(ctx, "velero/b1"); err != nil {
		t.Fatal(err)
	}
	// Mark completed backup with a distinctive value, then reconcile again.
	if err := c.setBackupStatus(ctx, "b-done", "", func(st *velerov1.BackupStatus) {
		st.Phase = velerov1.BackupPhaseCompleted
		st.FailureReason = "sentinel"
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.reconcileBackup(ctx, "velero/b-done"); err != nil {
		t.Fatal(err)
	}
	b := getBackupTyped(t, c, "b-done")
	if b.Status.FailureReason != "sentinel" {
		t.Errorf("terminal backup was modified: %+v", b.Status)
	}
}

func TestRestoreValidationFailures(t *testing.T) {
	ctx := context.Background()
	dest := testutil.NewFakeCluster()
	store := storage.NewMemoryStore()
	remote := map[string]cluster.Client{"cluster-b": dest}

	t.Run("empty backupName", func(t *testing.T) {
		c, _ := newTestController(t, []runtime.Object{
			clusterObj("dir-b", "kubeconfig-b", "s3-main", "", false),
			bslObj("s3-main", "velero", false),
			restoreObj("r1", "dir-b", nil, ""),
		}, []runtime.Object{masterSecret("kubeconfig-b", "kubeconfig", []byte("cluster-b"))}, remote, store)
		if err := c.reconcileRestore(ctx, "velero/r1"); err != nil {
			t.Fatal(err)
		}
		r := getRestoreTyped(t, c, "r1")
		if r.Status.Phase != velerov1.RestorePhaseFailedValidation || !strings.Contains(r.Status.FailureReason, "backupName") {
			t.Errorf("phase=%q failure=%q", r.Status.Phase, r.Status.FailureReason)
		}
	})

	t.Run("backup not found", func(t *testing.T) {
		c, _ := newTestController(t, []runtime.Object{
			clusterObj("dir-b", "kubeconfig-b", "s3-main", "", false),
			bslObj("s3-main", "velero", false),
			restoreObj("r1", "dir-b", nil, "missing-backup"),
		}, []runtime.Object{masterSecret("kubeconfig-b", "kubeconfig", []byte("cluster-b"))}, remote, store)
		if err := c.reconcileRestore(ctx, "velero/r1"); err != nil {
			t.Fatal(err)
		}
		r := getRestoreTyped(t, c, "r1")
		if r.Status.Phase != velerov1.RestorePhaseFailed || !strings.Contains(r.Status.FailureReason, "not found") {
			t.Errorf("phase=%q failure=%q", r.Status.Phase, r.Status.FailureReason)
		}
	})

	t.Run("missing managed cluster", func(t *testing.T) {
		c, _ := newTestController(t, []runtime.Object{
			restoreObj("r1", "ghost", nil, "b1"),
		}, nil, remote, store)
		if err := c.reconcileRestore(ctx, "velero/r1"); err != nil {
			t.Fatal(err)
		}
		r := getRestoreTyped(t, c, "r1")
		if r.Status.Phase != velerov1.RestorePhaseFailedValidation || !strings.Contains(r.Status.FailureReason, "ManagedCluster") {
			t.Errorf("phase=%q failure=%q", r.Status.Phase, r.Status.FailureReason)
		}
	})
}

func TestReconcileCluster(t *testing.T) {
	ctx := context.Background()
	source := testutil.NewFakeCluster(sourceClusterObjects()...)
	remote := map[string]cluster.Client{"cluster-a": source}

	c, _ := newTestController(t, []runtime.Object{
		clusterObj("dir-a", "kubeconfig-a", "s3-main", "", false),
		clusterObj("paused", "kubeconfig-a", "s3-main", "", true),
		clusterObj("broken", "missing-secret", "s3-main", "", false),
		clusterObjWithContext("badctx", "kubeconfig-a", "nope", "s3-main", "", false),
	}, []runtime.Object{
		masterSecret("kubeconfig-a", "kubeconfig", []byte("cluster-a")),
	}, remote, storage.NewMemoryStore())

	exists, err := c.reconcileCluster(ctx, "velero/dir-a")
	if err != nil || !exists {
		t.Fatalf("reconcileCluster(dir-a) = %v, %v", exists, err)
	}
	mc := getClusterTyped(t, c, "dir-a")
	if mc.Status.Phase != mcv1alpha1.ClusterPhaseReady || mc.Status.ServerVersion != "v1.31.0-fake" {
		t.Errorf("cluster status = %+v", mc.Status)
	}
	if mc.Status.LastCheckedTime == nil || !mc.Status.LastCheckedTime.Time.Equal(fixedNow()) {
		t.Errorf("lastCheckedTime = %v", mc.Status.LastCheckedTime)
	}

	if _, err := c.reconcileCluster(ctx, "velero/paused"); err != nil {
		t.Fatal(err)
	}
	if mc := getClusterTyped(t, c, "paused"); mc.Status.Phase != mcv1alpha1.ClusterPhasePaused {
		t.Errorf("paused cluster phase = %q", mc.Status.Phase)
	}

	if _, err := c.reconcileCluster(ctx, "velero/broken"); err != nil {
		t.Fatal(err)
	}
	mc = getClusterTyped(t, c, "broken")
	if mc.Status.Phase != mcv1alpha1.ClusterPhaseUnreachable || !strings.Contains(mc.Status.Message, "kubeconfig secret") {
		t.Errorf("broken cluster status = %+v", mc.Status)
	}

	if _, err := c.reconcileCluster(ctx, "velero/badctx"); err != nil {
		t.Fatal(err)
	}
	mc = getClusterTyped(t, c, "badctx")
	if mc.Status.Phase != mcv1alpha1.ClusterPhaseUnreachable || !strings.Contains(mc.Status.Message, "nope") {
		t.Errorf("bad context cluster status = %+v", mc.Status)
	}

	exists, err = c.reconcileCluster(ctx, "velero/does-not-exist")
	if err != nil || exists {
		t.Errorf("reconcileCluster(missing) = %v, %v; want false, nil", exists, err)
	}
}

func TestEnqueueFiltering(t *testing.T) {
	c := &Controller{
		opts:         Options{Namespace: "velero"},
		logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		backupQueue:  workqueue.NewTypedRateLimitingQueueWithConfig(workqueue.DefaultTypedControllerRateLimiter[string](), workqueue.TypedRateLimitingQueueConfig[string]{Name: "test-backups"}),
		restoreQueue: workqueue.NewTypedRateLimitingQueueWithConfig(workqueue.DefaultTypedControllerRateLimiter[string](), workqueue.TypedRateLimitingQueueConfig[string]{Name: "test-restores"}),
	}
	defer c.backupQueue.ShutDown()
	defer c.restoreQueue.ShutDown()

	// Without the cluster annotation nothing is enqueued.
	c.enqueue(c.backupQueue, backupObj("plain", "", nil, nil), true)
	if c.backupQueue.Len() != 0 {
		t.Fatalf("backup without annotation should not be enqueued, len=%d", c.backupQueue.Len())
	}

	// With the annotation the key is enqueued.
	b := backupObj("b1", "dir-a", nil, nil)
	c.enqueue(c.backupQueue, b, true)
	if c.backupQueue.Len() != 1 {
		t.Fatalf("annotated backup should be enqueued, len=%d", c.backupQueue.Len())
	}
	key, _ := c.backupQueue.Get()
	if key != "velero/b1" {
		t.Errorf("queued key = %q, want velero/b1", key)
	}
	c.backupQueue.Done(key)

	// Status-only updates are ignored to avoid reconcile loops.
	updated := b.DeepCopy()
	updated.Object["status"] = map[string]interface{}{"phase": "Completed"}
	c.enqueueUpdate(c.backupQueue, b, updated, true)
	if c.backupQueue.Len() != 0 {
		t.Errorf("status-only update should be ignored, len=%d", c.backupQueue.Len())
	}

	// Spec changes (generation bump) are enqueued.
	specChanged := b.DeepCopy()
	specChanged.SetGeneration(2)
	c.enqueueUpdate(c.backupQueue, b, specChanged, true)
	if c.backupQueue.Len() != 1 {
		t.Errorf("generation change should be enqueued, len=%d", c.backupQueue.Len())
	}

	// ManagedCluster objects are enqueued regardless of annotations.
	mc := clusterObj("dir-a", "kubeconfig-a", "s3-main", "", false)
	c.clusterQueue = workqueue.NewTypedRateLimitingQueueWithConfig(workqueue.DefaultTypedControllerRateLimiter[string](), workqueue.TypedRateLimitingQueueConfig[string]{Name: "test-clusters"})
	defer c.clusterQueue.ShutDown()
	c.enqueue(c.clusterQueue, mc, false)
	if c.clusterQueue.Len() != 1 {
		t.Errorf("managed cluster should be enqueued, len=%d", c.clusterQueue.Len())
	}
}

func tarEntryNames(t *testing.T, data []byte) map[string]bool {
	t.Helper()
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("open gzip archive: %v", err)
	}
	defer zr.Close()
	tr := tar.NewReader(zr)
	names := map[string]bool{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read tar archive: %v", err)
		}
		names[hdr.Name] = true
	}
	return names
}

func TestMultipleSubClustersSharedKubeconfig(t *testing.T) {
	ctx := context.Background()
	clusterNames := []string{"prod-a", "prod-b", "prod-c"}
	sharedKubeconfig := []byte("shared-multi-context-kubeconfig")

	// All ManagedClusters share one kubeconfig Secret and one BackupStorageLocation
	// (the same S3 bucket); each chooses a different context and directory prefix.
	// prod-a/prod-b use the default prefix (clusters/<name>), prod-c sets a
	// custom storagePrefix (teams/payments).
	customPrefixes := map[string]string{"prod-c": "teams/payments"}
	expectedPrefixes := map[string]string{
		"prod-a": "velero/clusters/prod-a",
		"prod-b": "velero/clusters/prod-b",
		"prod-c": "velero/teams/payments",
	}
	remote := map[string]cluster.Client{}
	masterObjs := []runtime.Object{bslObj("s3-main", "velero", false)}
	for _, name := range clusterNames {
		remote["shared-multi-context-kubeconfig@"+name] = testutil.NewFakeCluster(
			testutil.Obj("v1", "Namespace", "", "default", nil),
			testutil.Obj("v1", "ConfigMap", "default", "from-"+name, nil),
		)
		masterObjs = append(masterObjs,
			clusterObjWithContext(name, "kubeconfig-shared", name, "s3-main", customPrefixes[name], false),
			backupObj("backup-"+name, name, nil, nil),
		)
	}
	kubeObjs := []runtime.Object{masterSecret("kubeconfig-shared", "kubeconfig", sharedKubeconfig)}
	store := storage.NewMemoryStore()
	c, _ := newTestController(t, masterObjs, kubeObjs, remote, store)

	for _, name := range clusterNames {
		exists, err := c.reconcileCluster(ctx, "velero/"+name)
		if err != nil || !exists {
			t.Fatalf("reconcileCluster(%s) = %v, %v", name, exists, err)
		}
		mc := getClusterTyped(t, c, name)
		if mc.Status.Phase != mcv1alpha1.ClusterPhaseReady || mc.Status.ServerVersion != "v1.31.0-fake" {
			t.Errorf("cluster %s status = %+v", name, mc.Status)
		}
	}

	for _, name := range clusterNames {
		if err := c.reconcileBackup(ctx, "velero/backup-"+name); err != nil {
			t.Fatalf("reconcileBackup(backup-%s): %v", name, err)
		}
		b := getBackupTyped(t, c, "backup-"+name)
		if b.Status.Phase != velerov1.BackupPhaseCompleted {
			t.Fatalf("backup-%s phase = %q failure=%q validation=%v", name, b.Status.Phase, b.Status.FailureReason, b.Status.ValidationErrors)
		}
	}

	for _, name := range clusterNames {
		prefix := expectedPrefixes[name]
		entries := tarEntryNames(t, readStoreObject(t, ctx, store, storage.BackupTarballKey(prefix, "backup-"+name)))
		own := "resources/configmaps/namespaces/default/from-" + name + ".json"
		if !entries[own] {
			t.Errorf("backup of %s is missing its own configmap %s; entries=%v", name, own, entries)
		}
		for _, other := range clusterNames {
			if other == name {
				continue
			}
			foreign := "resources/configmaps/namespaces/default/from-" + other + ".json"
			if entries[foreign] {
				t.Errorf("backup of %s unexpectedly contains %s from cluster %s", name, foreign, other)
			}
		}
		if _, err := store.Stat(ctx, storage.BackupMetadataKey(prefix, "backup-"+name)); err != nil {
			t.Errorf("backup of %s not stored under its own directory %s: %v", name, prefix, err)
		}
	}
}

func mcBackupObj(name, clusterName string, spec map[string]interface{}) *unstructured.Unstructured {
	s := map[string]interface{}{}
	for k, v := range spec {
		s[k] = v
	}
	if clusterName != "" {
		s["cluster"] = clusterName
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "mc.velero.io/v1alpha1",
		"kind":       "Backup",
		"metadata":   map[string]interface{}{"name": name, "namespace": "velero"},
		"spec":       s,
	}}
}

func mcRestoreObj(name, clusterName string, spec map[string]interface{}) *unstructured.Unstructured {
	s := map[string]interface{}{}
	for k, v := range spec {
		s[k] = v
	}
	if clusterName != "" {
		s["cluster"] = clusterName
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "mc.velero.io/v1alpha1",
		"kind":       "Restore",
		"metadata":   map[string]interface{}{"name": name, "namespace": "velero"},
		"spec":       s,
	}}
}

func getMCBackupTyped(t *testing.T, c *Controller, name string) *mcv1alpha1.Backup {
	t.Helper()
	u, err := c.dyn.Resource(mcBackupsGVR).Namespace("velero").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get mc.velero.io Backup %s: %v", name, err)
	}
	b := &mcv1alpha1.Backup{}
	if err := mcv1alpha1.FromUnstructuredMap(u.Object, b); err != nil {
		t.Fatalf("decode mc.velero.io Backup %s: %v", name, err)
	}
	return b
}

func getMCRestoreTyped(t *testing.T, c *Controller, name string) *mcv1alpha1.Restore {
	t.Helper()
	u, err := c.dyn.Resource(mcRestoresGVR).Namespace("velero").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get mc.velero.io Restore %s: %v", name, err)
	}
	r := &mcv1alpha1.Restore{}
	if err := mcv1alpha1.FromUnstructuredMap(u.Object, r); err != nil {
		t.Fatalf("decode mc.velero.io Restore %s: %v", name, err)
	}
	return r
}

func TestMCBackupAndRestoreFlow(t *testing.T) {
	ctx := context.Background()
	source := testutil.NewFakeCluster(sourceClusterObjects()...)
	dest := testutil.NewFakeCluster()
	store := storage.NewMemoryStore()
	remote := map[string]cluster.Client{"cluster-a": source, "cluster-b": dest}

	masterObjs := []runtime.Object{
		clusterObj("prod-a", "kubeconfig-a", "s3-main", "", false),
		clusterObj("prod-b", "kubeconfig-b", "s3-main", "", false),
		bslObj("s3-main", "velero", false),
		mcBackupObj("mc-b1", "prod-a", map[string]interface{}{
			"ttl": "24h0m0s",
		}),
		mcRestoreObj("mc-r1", "prod-b", map[string]interface{}{
			"backupName":    "mc-b1",
			"storagePrefix": "clusters/prod-a",
		}),
	}
	kubeObjs := []runtime.Object{
		masterSecret("kubeconfig-a", "kubeconfig", []byte("cluster-a")),
		masterSecret("kubeconfig-b", "kubeconfig", []byte("cluster-b")),
	}
	c, _ := newTestController(t, masterObjs, kubeObjs, remote, store)

	// --- mc.velero.io Backup mc-b1 on prod-a (cluster from spec.cluster) ---
	if err := c.reconcileMCBackup(ctx, "velero/mc-b1"); err != nil {
		t.Fatalf("reconcileMCBackup: %v", err)
	}
	b := getMCBackupTyped(t, c, "mc-b1")
	if b.Status.Phase != velerov1.BackupPhaseCompleted {
		t.Fatalf("backup phase = %q, failure=%q, validation=%v", b.Status.Phase, b.Status.FailureReason, b.Status.ValidationErrors)
	}
	if b.Status.FormatVersion != "1.1.0" || b.Status.Version != 1 {
		t.Errorf("unexpected format version: %+v", b.Status)
	}
	if b.Status.Expiration == nil || !b.Status.Expiration.Time.Equal(fixedNow().Add(24*time.Hour)) {
		t.Errorf("expiration = %v, want start+24h", b.Status.Expiration)
	}
	if b.Status.Progress == nil || b.Status.Progress.TotalItems == 0 || b.Status.Progress.TotalItems != b.Status.Progress.ItemsBackedUp {
		t.Errorf("progress = %+v", b.Status.Progress)
	}

	prefix := "velero/clusters/prod-a"
	for _, key := range []string{
		storage.BackupTarballKey(prefix, "mc-b1"),
		storage.BackupMetadataKey(prefix, "mc-b1"),
		storage.BackupLogsKey(prefix, "mc-b1"),
	} {
		if _, err := store.Stat(ctx, key); err != nil {
			t.Errorf("expected object %s in store: %v", key, err)
		}
	}

	// velero-backup.json keeps the standard Velero format and records the cluster.
	var metaBackup map[string]interface{}
	if err := json.Unmarshal(readStoreObject(t, ctx, store, storage.BackupMetadataKey(prefix, "mc-b1")), &metaBackup); err != nil {
		t.Fatalf("decode velero-backup.json: %v", err)
	}
	if metaBackup["apiVersion"] != "velero.io/v1" || metaBackup["kind"] != "Backup" {
		t.Errorf("velero-backup.json type = %v/%v, want velero.io/v1 Backup", metaBackup["apiVersion"], metaBackup["kind"])
	}
	metaMap := metaBackup["metadata"].(map[string]interface{})
	if metaMap["name"] != "mc-b1" {
		t.Errorf("velero-backup.json metadata.name = %v", metaMap["name"])
	}
	ann, _ := metaMap["annotations"].(map[string]interface{})
	if ann[mcv1alpha1.AnnotationCluster] != "prod-a" {
		t.Errorf("velero-backup.json annotations = %v, want %s=prod-a", ann, mcv1alpha1.AnnotationCluster)
	}
	if statusMap := metaBackup["status"].(map[string]interface{}); statusMap["phase"] != "Completed" {
		t.Errorf("velero-backup.json status.phase = %v", statusMap["phase"])
	}

	// --- mc.velero.io Restore mc-r1 into prod-b reading prod-a's directory ---
	if err := c.reconcileMCRestore(ctx, "velero/mc-r1"); err != nil {
		t.Fatalf("reconcileMCRestore: %v", err)
	}
	r := getMCRestoreTyped(t, c, "mc-r1")
	if r.Status.Phase != velerov1.RestorePhaseCompleted {
		t.Fatalf("restore phase = %q, failure=%q, validation=%v", r.Status.Phase, r.Status.FailureReason, r.Status.ValidationErrors)
	}
	if r.Status.Progress == nil || r.Status.Progress.ItemsRestored == 0 || r.Status.Progress.ItemsRestored != r.Status.Progress.TotalItems {
		t.Errorf("restore progress = %+v", r.Status.Progress)
	}

	dyn := dest.Dynamic()
	if _, err := dyn.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).
		Namespace("default").Get(ctx, "web", metav1.GetOptions{}); err != nil {
		t.Errorf("deployment not restored into prod-b: %v", err)
	}
	if _, err := dyn.Resource(schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}).
		Namespace("default").Get(ctx, "data", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("PVC must not be restored, got err=%v", err)
	}
	if _, err := store.Stat(ctx, storage.RestoreLogsKey(prefix, "mc-r1")); err != nil {
		t.Errorf("expected restore logs under the source prefix: %v", err)
	}
}

func TestMCBackupStorageOverrides(t *testing.T) {
	ctx := context.Background()
	source := testutil.NewFakeCluster(sourceClusterObjects()...)
	store := storage.NewMemoryStore()
	remote := map[string]cluster.Client{"cluster-a": source}

	c, _ := newTestController(t, []runtime.Object{
		clusterObj("dir-a", "kubeconfig-a", "", "", false),
		bslObj("s3-default", "base", true),
		bslObj("s3-other", "other", false),
		// No spec.storageLocation -> default BSL "s3-default", default cluster prefix.
		mcBackupObj("mc-default", "dir-a", nil),
		// spec.storageLocation + spec.storagePrefix override BSL and directory.
		mcBackupObj("mc-spec", "dir-a", map[string]interface{}{
			"storageLocation": "s3-other",
			"storagePrefix":   "teams/payments",
		}),
	}, []runtime.Object{masterSecret("kubeconfig-a", "kubeconfig", []byte("cluster-a"))}, remote, store)

	for _, name := range []string{"mc-default", "mc-spec"} {
		if err := c.reconcileMCBackup(ctx, "velero/"+name); err != nil {
			t.Fatalf("reconcileMCBackup(%s): %v", name, err)
		}
		if b := getMCBackupTyped(t, c, name); b.Status.Phase != velerov1.BackupPhaseCompleted {
			t.Fatalf("backup %s phase = %q failure=%q validation=%v", name, b.Status.Phase, b.Status.FailureReason, b.Status.ValidationErrors)
		}
	}
	for _, key := range []string{
		"base/clusters/dir-a/backups/mc-default/velero-backup.json",
		"other/teams/payments/backups/mc-spec/velero-backup.json",
	} {
		if _, err := store.Stat(ctx, key); err != nil {
			t.Errorf("expected backup metadata at %s: %v", key, err)
		}
	}
}

func TestMCBackupValidationFailures(t *testing.T) {
	ctx := context.Background()
	source := testutil.NewFakeCluster(sourceClusterObjects()...)
	store := storage.NewMemoryStore()
	remote := map[string]cluster.Client{"cluster-a": source}

	tests := []struct {
		name       string
		backup     *unstructured.Unstructured
		clusterObj *unstructured.Unstructured
		wantSubstr string
	}{
		{
			name:       "missing spec.cluster",
			backup:     mcBackupObj("b1", "", nil),
			clusterObj: clusterObj("dir-a", "kubeconfig-a", "s3-main", "", false),
			wantSubstr: "spec.cluster is required",
		},
		{
			name:       "missing managed cluster",
			backup:     mcBackupObj("b1", "ghost", nil),
			clusterObj: clusterObj("dir-a", "kubeconfig-a", "s3-main", "", false),
			wantSubstr: "ManagedCluster \"ghost\" not found",
		},
		{
			name:       "paused cluster",
			backup:     mcBackupObj("b1", "dir-a", nil),
			clusterObj: clusterObj("dir-a", "kubeconfig-a", "s3-main", "", true),
			wantSubstr: "is paused",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := newTestController(t, []runtime.Object{
				tc.clusterObj,
				bslObj("s3-main", "velero", false),
				tc.backup,
			}, []runtime.Object{masterSecret("kubeconfig-a", "kubeconfig", []byte("cluster-a"))}, remote, store)
			if err := c.reconcileMCBackup(ctx, "velero/b1"); err != nil {
				t.Fatalf("reconcileMCBackup: %v", err)
			}
			b := getMCBackupTyped(t, c, "b1")
			if b.Status.Phase != velerov1.BackupPhaseFailedValidation {
				t.Fatalf("phase = %q, want FailedValidation (validation=%v failure=%q)", b.Status.Phase, b.Status.ValidationErrors, b.Status.FailureReason)
			}
			if len(b.Status.ValidationErrors) == 0 || !strings.Contains(b.Status.ValidationErrors[0], tc.wantSubstr) {
				t.Errorf("validation errors = %v, want substring %q", b.Status.ValidationErrors, tc.wantSubstr)
			}
		})
	}
}

func TestMCRestoreValidationFailures(t *testing.T) {
	ctx := context.Background()
	dest := testutil.NewFakeCluster()
	store := storage.NewMemoryStore()
	remote := map[string]cluster.Client{"cluster-b": dest}

	t.Run("missing spec.cluster", func(t *testing.T) {
		c, _ := newTestController(t, []runtime.Object{
			mcRestoreObj("r1", "", map[string]interface{}{"backupName": "b1"}),
		}, nil, remote, store)
		if err := c.reconcileMCRestore(ctx, "velero/r1"); err != nil {
			t.Fatal(err)
		}
		r := getMCRestoreTyped(t, c, "r1")
		if r.Status.Phase != velerov1.RestorePhaseFailedValidation || !strings.Contains(r.Status.FailureReason, "spec.cluster is required") {
			t.Errorf("phase=%q failure=%q", r.Status.Phase, r.Status.FailureReason)
		}
	})

	t.Run("missing backupName", func(t *testing.T) {
		c, _ := newTestController(t, []runtime.Object{
			clusterObj("dir-b", "kubeconfig-b", "s3-main", "", false),
			bslObj("s3-main", "velero", false),
			mcRestoreObj("r1", "dir-b", nil),
		}, []runtime.Object{masterSecret("kubeconfig-b", "kubeconfig", []byte("cluster-b"))}, remote, store)
		if err := c.reconcileMCRestore(ctx, "velero/r1"); err != nil {
			t.Fatal(err)
		}
		r := getMCRestoreTyped(t, c, "r1")
		if r.Status.Phase != velerov1.RestorePhaseFailedValidation || !strings.Contains(r.Status.FailureReason, "backupName") {
			t.Errorf("phase=%q failure=%q", r.Status.Phase, r.Status.FailureReason)
		}
	})

	t.Run("missing managed cluster", func(t *testing.T) {
		c, _ := newTestController(t, []runtime.Object{
			mcRestoreObj("r1", "ghost", map[string]interface{}{"backupName": "b1"}),
		}, nil, remote, store)
		if err := c.reconcileMCRestore(ctx, "velero/r1"); err != nil {
			t.Fatal(err)
		}
		r := getMCRestoreTyped(t, c, "r1")
		if r.Status.Phase != velerov1.RestorePhaseFailedValidation || !strings.Contains(r.Status.FailureReason, "ManagedCluster") {
			t.Errorf("phase=%q failure=%q", r.Status.Phase, r.Status.FailureReason)
		}
	})
}

func TestVeleroAndMCBackupWithSameNameCoexist(t *testing.T) {
	ctx := context.Background()
	store := storage.NewMemoryStore()
	remote := map[string]cluster.Client{
		"cluster-a": testutil.NewFakeCluster(
			testutil.Obj("v1", "Namespace", "", "default", nil),
			testutil.Obj("v1", "ConfigMap", "default", "from-a", nil),
		),
		"cluster-b": testutil.NewFakeCluster(
			testutil.Obj("v1", "Namespace", "", "default", nil),
			testutil.Obj("v1", "ConfigMap", "default", "from-b", nil),
		),
	}
	c, _ := newTestController(t, []runtime.Object{
		clusterObj("prod-a", "kubeconfig-a", "s3-main", "", false),
		clusterObj("prod-b", "kubeconfig-b", "s3-main", "", false),
		bslObj("s3-main", "velero", false),
		// Same metadata.name on both APIs, pointing at different clusters.
		backupObj("shared", "prod-a", nil, nil),
		mcBackupObj("shared", "prod-b", nil),
	}, []runtime.Object{
		masterSecret("kubeconfig-a", "kubeconfig", []byte("cluster-a")),
		masterSecret("kubeconfig-b", "kubeconfig", []byte("cluster-b")),
	}, remote, store)

	if err := c.reconcileBackup(ctx, "velero/shared"); err != nil {
		t.Fatalf("reconcileBackup: %v", err)
	}
	if err := c.reconcileMCBackup(ctx, "velero/shared"); err != nil {
		t.Fatalf("reconcileMCBackup: %v", err)
	}

	if b := getBackupTyped(t, c, "shared"); b.Status.Phase != velerov1.BackupPhaseCompleted {
		t.Fatalf("velero.io Backup phase = %q failure=%q", b.Status.Phase, b.Status.FailureReason)
	}
	if b := getMCBackupTyped(t, c, "shared"); b.Status.Phase != velerov1.BackupPhaseCompleted {
		t.Fatalf("mc.velero.io Backup phase = %q failure=%q", b.Status.Phase, b.Status.FailureReason)
	}

	entriesA := tarEntryNames(t, readStoreObject(t, ctx, store, storage.BackupTarballKey("velero/clusters/prod-a", "shared")))
	if !entriesA["resources/configmaps/namespaces/default/from-a.json"] || entriesA["resources/configmaps/namespaces/default/from-b.json"] {
		t.Errorf("velero.io Backup archive entries = %v, want only from-a", entriesA)
	}
	entriesB := tarEntryNames(t, readStoreObject(t, ctx, store, storage.BackupTarballKey("velero/clusters/prod-b", "shared")))
	if !entriesB["resources/configmaps/namespaces/default/from-b.json"] || entriesB["resources/configmaps/namespaces/default/from-a.json"] {
		t.Errorf("mc.velero.io Backup archive entries = %v, want only from-b", entriesB)
	}
}

func TestMCBackupEnqueuedWithoutAnnotation(t *testing.T) {
	c := &Controller{
		opts:          Options{Namespace: "velero"},
		logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		mcBackupQueue: workqueue.NewTypedRateLimitingQueueWithConfig(workqueue.DefaultTypedControllerRateLimiter[string](), workqueue.TypedRateLimitingQueueConfig[string]{Name: "test-mc-backups"}),
	}
	defer c.mcBackupQueue.ShutDown()

	// Native mc.velero.io Backups need no annotation: spec.cluster selects the cluster.
	c.enqueue(c.mcBackupQueue, mcBackupObj("mc-b1", "prod-a", nil), false)
	if c.mcBackupQueue.Len() != 1 {
		t.Fatalf("mc.velero.io backup should be enqueued, len=%d", c.mcBackupQueue.Len())
	}
	key, _ := c.mcBackupQueue.Get()
	if key != "velero/mc-b1" {
		t.Errorf("queued key = %q, want velero/mc-b1", key)
	}
	c.mcBackupQueue.Done(key)

	// Objects from another namespace are ignored.
	other := mcBackupObj("mc-b2", "prod-a", nil)
	other.SetNamespace("other")
	c.enqueue(c.mcBackupQueue, other, false)
	if c.mcBackupQueue.Len() != 0 {
		t.Errorf("object from another namespace should not be enqueued, len=%d", c.mcBackupQueue.Len())
	}
}

// TestStatusWritePathsMatchCRDSubresources simulates a real apiserver:
//   - upstream velero.io CRDs have no status subresource (subresources: {}), so
//     PUT .../status is rejected with 404; the controller must update the main
//     resource instead.
//   - mc.velero.io CRDs enable the status subresource, so UpdateStatus works.
func TestStatusWritePathsMatchCRDSubresources(t *testing.T) {
	ctx := context.Background()
	source := testutil.NewFakeCluster(sourceClusterObjects()...)
	dest := testutil.NewFakeCluster()
	store := storage.NewMemoryStore()
	remote := map[string]cluster.Client{"cluster-a": source, "cluster-b": dest}

	c, fakeDyn := newTestController(t, []runtime.Object{
		clusterObj("prod-a", "kubeconfig-a", "s3-main", "", false),
		clusterObj("prod-b", "kubeconfig-b", "s3-main", "", false),
		bslObj("s3-main", "velero", false),
		backupObj("b1", "prod-a", nil, nil),
		restoreObj("r1", "prod-b", map[string]interface{}{mcv1alpha1.AnnotationStoragePrefix: "clusters/prod-a"}, "b1"),
		mcBackupObj("mc-b1", "prod-a", nil),
		mcRestoreObj("mc-r1", "prod-b", map[string]interface{}{
			"backupName":    "mc-b1",
			"storagePrefix": "clusters/prod-a",
		}),
	}, []runtime.Object{
		masterSecret("kubeconfig-a", "kubeconfig", []byte("cluster-a")),
		masterSecret("kubeconfig-b", "kubeconfig", []byte("cluster-b")),
	}, remote, store)

	veleroStatusWrites := 0
	mcStatusWrites := 0
	fakeDyn.PrependReactor("*", "*", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "status" {
			return false, nil, nil
		}
		switch action.GetResource().Group {
		case "velero.io":
			// Mirror apiextensions-apiserver: no status subresource -> 404.
			veleroStatusWrites++
			return true, nil, apierrors.NewNotFound(action.GetResource().GroupResource(), "status-subresource-disabled")
		case "mc.velero.io":
			mcStatusWrites++
		}
		return false, nil, nil
	})

	// velero.io compatibility path.
	if err := c.reconcileBackup(ctx, "velero/b1"); err != nil {
		t.Fatalf("reconcileBackup: %v", err)
	}
	if b := getBackupTyped(t, c, "b1"); b.Status.Phase != velerov1.BackupPhaseCompleted {
		t.Fatalf("velero.io Backup phase = %q, failure=%q, validation=%v", b.Status.Phase, b.Status.FailureReason, b.Status.ValidationErrors)
	}
	if err := c.reconcileRestore(ctx, "velero/r1"); err != nil {
		t.Fatalf("reconcileRestore: %v", err)
	}
	if r := getRestoreTyped(t, c, "r1"); r.Status.Phase != velerov1.RestorePhaseCompleted {
		t.Fatalf("velero.io Restore phase = %q, failure=%q, validation=%v", r.Status.Phase, r.Status.FailureReason, r.Status.ValidationErrors)
	}

	// mc.velero.io native path.
	if err := c.reconcileMCBackup(ctx, "velero/mc-b1"); err != nil {
		t.Fatalf("reconcileMCBackup: %v", err)
	}
	if b := getMCBackupTyped(t, c, "mc-b1"); b.Status.Phase != velerov1.BackupPhaseCompleted {
		t.Fatalf("mc.velero.io Backup phase = %q, failure=%q, validation=%v", b.Status.Phase, b.Status.FailureReason, b.Status.ValidationErrors)
	}
	if err := c.reconcileMCRestore(ctx, "velero/mc-r1"); err != nil {
		t.Fatalf("reconcileMCRestore: %v", err)
	}
	if r := getMCRestoreTyped(t, c, "mc-r1"); r.Status.Phase != velerov1.RestorePhaseCompleted {
		t.Fatalf("mc.velero.io Restore phase = %q, failure=%q, validation=%v", r.Status.Phase, r.Status.FailureReason, r.Status.ValidationErrors)
	}

	if veleroStatusWrites != 0 {
		t.Errorf("velero.io status subresource was used %d times, want 0 (must update the main resource)", veleroStatusWrites)
	}
	if mcStatusWrites == 0 {
		t.Error("mc.velero.io status subresource was never used, want UpdateStatus on the status subresource")
	}

	// Writing the status must not touch spec or metadata.
	if b := getBackupTyped(t, c, "b1"); b.Spec.TTL.Duration != 0 || b.Name != "b1" {
		t.Errorf("velero.io Backup spec/metadata changed unexpectedly: name=%q ttl=%v", b.Name, b.Spec.TTL.Duration)
	}
}
