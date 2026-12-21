package cli

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"

	mcv1alpha1 "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
	"github.com/velero-io/velero/pkg/multicluster/storage"
)

var testListKinds = map[schema.GroupVersionResource]string{
	{Group: "velero.io", Version: "v1", Resource: "backups"}:                  "BackupList",
	{Group: "velero.io", Version: "v1", Resource: "restores"}:                 "RestoreList",
	{Group: "velero.io", Version: "v1", Resource: "backupstoragelocations"}:   "BackupStorageLocationList",
	{Group: "mc.velero.io", Version: "v1alpha1", Resource: "managedclusters"}: "ManagedClusterList",
	{Group: "mc.velero.io", Version: "v1alpha1", Resource: "backups"}:         "BackupList",
	{Group: "mc.velero.io", Version: "v1alpha1", Resource: "restores"}:        "RestoreList",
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

func mcObj(name, storageLocation, storagePrefix string) *unstructured.Unstructured {
	spec := map[string]interface{}{
		"kubeconfigSecretRef": map[string]interface{}{"name": "kubeconfig-" + name, "key": "kubeconfig"},
	}
	if storageLocation != "" {
		spec["storageLocation"] = storageLocation
	}
	if storagePrefix != "" {
		spec["storagePrefix"] = storagePrefix
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "mc.velero.io/v1alpha1",
		"kind":       "ManagedCluster",
		"metadata":   map[string]interface{}{"name": name, "namespace": "velero"},
		"spec":       spec,
	}}
}

func rawMCBackup(name, cluster string, status map[string]interface{}) *unstructured.Unstructured {
	obj := map[string]interface{}{
		"apiVersion": "mc.velero.io/v1alpha1",
		"kind":       "Backup",
		"metadata":   map[string]interface{}{"name": name, "namespace": "velero"},
		"spec":       map[string]interface{}{"cluster": cluster},
	}
	if status != nil {
		obj["status"] = status
	}
	return &unstructured.Unstructured{Object: obj}
}

func rawMCRestore(name, cluster, backupName, storagePrefix string, status map[string]interface{}) *unstructured.Unstructured {
	spec := map[string]interface{}{"cluster": cluster, "backupName": backupName}
	if storagePrefix != "" {
		spec["storagePrefix"] = storagePrefix
	}
	obj := map[string]interface{}{
		"apiVersion": "mc.velero.io/v1alpha1",
		"kind":       "Restore",
		"metadata":   map[string]interface{}{"name": name, "namespace": "velero"},
		"spec":       spec,
	}
	if status != nil {
		obj["status"] = status
	}
	return &unstructured.Unstructured{Object: obj}
}

func rawVeleroBackup(name string, annotations map[string]interface{}) *unstructured.Unstructured {
	meta := map[string]interface{}{"name": name, "namespace": "velero"}
	if len(annotations) > 0 {
		meta["annotations"] = annotations
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "velero.io/v1",
		"kind":       "Backup",
		"metadata":   meta,
		"spec":       map[string]interface{}{"ttl": "24h0m0s"},
	}}
}

type testApp struct {
	app  *App
	dyn  *dynamicfake.FakeDynamicClient
	out  *bytes.Buffer
	errO *bytes.Buffer
}

func newTestApp(t *testing.T, objs []runtime.Object, store storage.ObjectStore) *testApp {
	t.Helper()
	fakeDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), testListKinds, objs...)
	fakeKube := kubefake.NewSimpleClientset()
	out, errOut := &bytes.Buffer{}, &bytes.Buffer{}
	app := &App{
		Namespace:    "velero",
		Out:          out,
		ErrOut:       errOut,
		dyn:          fakeDyn,
		kube:         fakeKube,
		waitInterval: 5 * time.Millisecond,
		storeFactory: func(ctx context.Context, bsl *velerov1.BackupStorageLocation) (storage.ObjectStore, error) {
			if store == nil {
				return nil, fmt.Errorf("no store configured")
			}
			return store, nil
		},
	}
	return &testApp{app: app, dyn: fakeDyn, out: out, errO: errOut}
}

func (ta *testApp) run(args ...string) error {
	cmd := ta.app.Command()
	cmd.SetArgs(args)
	cmd.SetOut(ta.out)
	cmd.SetErr(ta.errO)
	return cmd.Execute()
}

func (ta *testApp) resetBuffers() {
	ta.out.Reset()
	ta.errO.Reset()
}

func TestBackupCreateGetDescribeNative(t *testing.T) {
	ta := newTestApp(t, []runtime.Object{
		bslObj("s3-main", "velero", false),
		mcObj("prod-a", "s3-main", ""),
	}, storage.NewMemoryStore())

	if err := ta.run("backup", "create", "b1", "--cluster", "prod-a",
		"--include-namespaces", "app,web",
		"--ttl", "24h",
		"--storage-prefix", "teams/a",
		"--storage-location", "s3-main",
		"--selector", "app=web",
		"--include-cluster-resources=false",
	); err != nil {
		t.Fatalf("backup create: %v", err)
	}
	if !strings.Contains(ta.out.String(), `Backup "b1" created (api mc.velero.io/v1alpha1, cluster prod-a)`) {
		t.Errorf("unexpected create output: %q", ta.out.String())
	}

	u, err := ta.dyn.Resource(mcBackupsGVR).Namespace("velero").Get(context.Background(), "b1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get created Backup: %v", err)
	}
	b := &mcv1alpha1.Backup{}
	if err := mcv1alpha1.FromUnstructuredMap(u.Object, b); err != nil {
		t.Fatal(err)
	}
	if b.Spec.Cluster != "prod-a" || b.Spec.StoragePrefix != "teams/a" {
		t.Errorf("spec cluster/prefix = %q/%q", b.Spec.Cluster, b.Spec.StoragePrefix)
	}
	if b.Spec.StorageLocation != "s3-main" {
		t.Errorf("spec.storageLocation = %q", b.Spec.StorageLocation)
	}
	if got := strings.Join(b.Spec.IncludedNamespaces, ","); got != "app,web" {
		t.Errorf("includedNamespaces = %q", got)
	}
	if b.Spec.TTL.Duration != 24*time.Hour {
		t.Errorf("ttl = %v", b.Spec.TTL.Duration)
	}
	if b.Spec.LabelSelector == nil || b.Spec.LabelSelector.MatchLabels["app"] != "web" {
		t.Errorf("labelSelector = %+v", b.Spec.LabelSelector)
	}
	if b.Spec.IncludeClusterResources == nil || *b.Spec.IncludeClusterResources {
		t.Errorf("includeClusterResources = %v, want pointer to false", b.Spec.IncludeClusterResources)
	}

	ta.resetBuffers()
	if err := ta.run("backup", "get"); err != nil {
		t.Fatalf("backup get: %v", err)
	}
	out := ta.out.String()
	for _, want := range []string{"NAME", "b1", "mc.velero.io", "prod-a", "New"} {
		if !strings.Contains(out, want) {
			t.Errorf("backup get output missing %q:\n%s", want, out)
		}
	}

	ta.resetBuffers()
	if err := ta.run("backup", "describe", "b1"); err != nil {
		t.Fatalf("backup describe: %v", err)
	}
	out = ta.out.String()
	for _, want := range []string{"Name:", "b1", "API:", "mc.velero.io/v1alpha1", "Cluster:", "prod-a", "StorageLocation:", "s3-main"} {
		if !strings.Contains(out, want) {
			t.Errorf("backup describe output missing %q:\n%s", want, out)
		}
	}
}

func TestBackupCreateCompatAPI(t *testing.T) {
	ta := newTestApp(t, []runtime.Object{mcObj("prod-a", "", "")}, storage.NewMemoryStore())

	if err := ta.run("backup", "create", "b2", "--cluster", "prod-a",
		"--storage-prefix", "clusters/x", "--storage-location", "s3-other", "--velero-api"); err != nil {
		t.Fatalf("backup create --velero-api: %v", err)
	}
	if !strings.Contains(ta.out.String(), "api velero.io/v1") {
		t.Errorf("unexpected create output: %q", ta.out.String())
	}

	u, err := ta.dyn.Resource(backupsGVR).Namespace("velero").Get(context.Background(), "b2", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get velero.io Backup: %v", err)
	}
	b := &velerov1.Backup{}
	if err := mcv1alpha1.FromUnstructuredMap(u.Object, b); err != nil {
		t.Fatal(err)
	}
	if b.Annotations[mcv1alpha1.AnnotationCluster] != "prod-a" {
		t.Errorf("annotation cluster = %q", b.Annotations[mcv1alpha1.AnnotationCluster])
	}
	if b.Annotations[mcv1alpha1.AnnotationStoragePrefix] != "clusters/x" {
		t.Errorf("annotation storage-prefix = %q", b.Annotations[mcv1alpha1.AnnotationStoragePrefix])
	}
	if b.Spec.StorageLocation != "s3-other" {
		t.Errorf("spec.storageLocation = %q", b.Spec.StorageLocation)
	}
	// No native object must be created.
	if _, err := ta.dyn.Resource(mcBackupsGVR).Namespace("velero").Get(context.Background(), "b2", metav1.GetOptions{}); err == nil {
		t.Error("velero-api mode must not create a mc.velero.io Backup")
	}
}

func TestRestoreCreateNativeAndCompat(t *testing.T) {
	ta := newTestApp(t, []runtime.Object{
		mcObj("prod-b", "", ""),
	}, storage.NewMemoryStore())

	if err := ta.run("restore", "create", "r1", "--cluster", "prod-b",
		"--from-backup", "b1",
		"--storage-prefix", "clusters/prod-a",
		"--namespace-mappings", "app:app2,web:web2",
		"--existing-resource-policy", "update",
		"--preserve-nodeports",
		"--include-cluster-resources=false",
	); err != nil {
		t.Fatalf("restore create: %v", err)
	}
	u, err := ta.dyn.Resource(mcRestoresGVR).Namespace("velero").Get(context.Background(), "r1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get created Restore: %v", err)
	}
	r := &mcv1alpha1.Restore{}
	if err := mcv1alpha1.FromUnstructuredMap(u.Object, r); err != nil {
		t.Fatal(err)
	}
	if r.Spec.Cluster != "prod-b" || r.Spec.StoragePrefix != "clusters/prod-a" {
		t.Errorf("spec cluster/prefix = %q/%q", r.Spec.Cluster, r.Spec.StoragePrefix)
	}
	if r.Spec.BackupName != "b1" {
		t.Errorf("spec.backupName = %q", r.Spec.BackupName)
	}
	if r.Spec.NamespaceMapping["app"] != "app2" || r.Spec.NamespaceMapping["web"] != "web2" {
		t.Errorf("namespaceMapping = %v", r.Spec.NamespaceMapping)
	}
	if r.Spec.ExistingResourcePolicy != "update" {
		t.Errorf("existingResourcePolicy = %q", r.Spec.ExistingResourcePolicy)
	}
	if r.Spec.PreserveNodePorts == nil || !*r.Spec.PreserveNodePorts {
		t.Errorf("preserveNodePorts = %v", r.Spec.PreserveNodePorts)
	}
	if r.Spec.IncludeClusterResources == nil || *r.Spec.IncludeClusterResources {
		t.Errorf("includeClusterResources = %v", r.Spec.IncludeClusterResources)
	}

	// Compat API.
	if err := ta.run("restore", "create", "r2", "--cluster", "prod-b", "--from-backup", "b1",
		"--storage-prefix", "clusters/prod-a", "--velero-api"); err != nil {
		t.Fatalf("restore create --velero-api: %v", err)
	}
	u, err = ta.dyn.Resource(restoresGVR).Namespace("velero").Get(context.Background(), "r2", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get velero.io Restore: %v", err)
	}
	rv := &velerov1.Restore{}
	if err := mcv1alpha1.FromUnstructuredMap(u.Object, rv); err != nil {
		t.Fatal(err)
	}
	if rv.Annotations[mcv1alpha1.AnnotationCluster] != "prod-b" ||
		rv.Annotations[mcv1alpha1.AnnotationStoragePrefix] != "clusters/prod-a" {
		t.Errorf("annotations = %v", rv.Annotations)
	}
	if rv.Spec.BackupName != "b1" {
		t.Errorf("spec.backupName = %q", rv.Spec.BackupName)
	}

	ta.resetBuffers()
	if err := ta.run("restore", "get"); err != nil {
		t.Fatalf("restore get: %v", err)
	}
	out := ta.out.String()
	for _, want := range []string{"r1", "r2", "prod-b", "b1", "mc.velero.io", "velero.io"} {
		if !strings.Contains(out, want) {
			t.Errorf("restore get output missing %q:\n%s", want, out)
		}
	}
}

func TestGetListsBothAPIsAndFiltersPlainVelero(t *testing.T) {
	ta := newTestApp(t, []runtime.Object{
		rawMCBackup("mc-b", "prod-a", map[string]interface{}{"phase": "Completed", "errors": int64(0), "warnings": int64(0)}),
		rawVeleroBackup("v1-b", map[string]interface{}{mcv1alpha1.AnnotationCluster: "prod-a"}),
		rawVeleroBackup("plain", nil),
	}, storage.NewMemoryStore())

	if err := ta.run("backup", "get"); err != nil {
		t.Fatalf("backup get: %v", err)
	}
	out := ta.out.String()
	if !strings.Contains(out, "mc-b") || !strings.Contains(out, "v1-b") {
		t.Errorf("backup get should list both APIs:\n%s", out)
	}
	if strings.Contains(out, "plain") {
		t.Errorf("backup get must skip velero.io Backups without the cluster annotation:\n%s", out)
	}

	if err := ta.run("backup", "get", "plain"); err == nil || !strings.Contains(err.Error(), "not managed by velero-mc") {
		t.Errorf("get plain velero.io Backup error = %v, want not managed", err)
	}
}

func gzipBytes(t *testing.T, s string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write([]byte(s)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestBackupAndRestoreLogs(t *testing.T) {
	ctx := context.Background()
	store := storage.NewMemoryStore()
	if err := store.Put(ctx, storage.BackupLogsKey("velero/clusters/prod-a", "b1"), bytes.NewReader(gzipBytes(t, "backup log line\n")), 0, ""); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, storage.RestoreLogsKey("velero/clusters/prod-a", "r1"), bytes.NewReader(gzipBytes(t, "restore log line\n")), 0, ""); err != nil {
		t.Fatal(err)
	}

	ta := newTestApp(t, []runtime.Object{
		bslObj("s3-main", "velero", false),
		mcObj("prod-a", "s3-main", ""),
		mcObj("prod-b", "s3-main", ""),
		rawMCBackup("b1", "prod-a", map[string]interface{}{"phase": "Completed"}),
		rawMCRestore("r1", "prod-b", "b1", "clusters/prod-a", map[string]interface{}{"phase": "Completed"}),
	}, store)

	if err := ta.run("backup", "logs", "b1", "--direct-s3"); err != nil {
		t.Fatalf("backup logs: %v", err)
	}
	if ta.out.String() != "backup log line\n" {
		t.Errorf("backup logs output = %q", ta.out.String())
	}

	ta.resetBuffers()
	if err := ta.run("restore", "logs", "r1", "--direct-s3"); err != nil {
		t.Fatalf("restore logs: %v", err)
	}
	if ta.out.String() != "restore log line\n" {
		t.Errorf("restore logs output = %q", ta.out.String())
	}
}

func TestDeleteRequiresConfirmAndWorksOnBothAPIs(t *testing.T) {
	ta := newTestApp(t, []runtime.Object{
		rawMCBackup("mc-b", "prod-a", nil),
		rawVeleroBackup("v1-b", map[string]interface{}{mcv1alpha1.AnnotationCluster: "prod-a"}),
	}, storage.NewMemoryStore())

	if err := ta.run("backup", "delete", "mc-b"); err == nil || !strings.Contains(err.Error(), "--confirm") {
		t.Fatalf("delete without --confirm error = %v", err)
	}
	if _, err := ta.dyn.Resource(mcBackupsGVR).Namespace("velero").Get(context.Background(), "mc-b", metav1.GetOptions{}); err != nil {
		t.Fatalf("backup must still exist after refused delete: %v", err)
	}

	if err := ta.run("backup", "delete", "mc-b", "--confirm"); err != nil {
		t.Fatalf("delete mc.velero.io backup: %v", err)
	}
	if _, err := ta.dyn.Resource(mcBackupsGVR).Namespace("velero").Get(context.Background(), "mc-b", metav1.GetOptions{}); err == nil {
		t.Error("mc.velero.io backup should be deleted")
	}

	if err := ta.run("backup", "delete", "v1-b", "--confirm"); err != nil {
		t.Fatalf("delete velero.io backup: %v", err)
	}
	if _, err := ta.dyn.Resource(backupsGVR).Namespace("velero").Get(context.Background(), "v1-b", metav1.GetOptions{}); err == nil {
		t.Error("velero.io backup should be deleted")
	}
}

func TestWaitForBackupTransitions(t *testing.T) {
	ctx := context.Background()
	ta := newTestApp(t, []runtime.Object{
		rawMCBackup("b-wait", "prod-a", map[string]interface{}{"phase": "InProgress"}),
	}, storage.NewMemoryStore())

	// Simulate the controller finishing the backup shortly after --wait starts.
	go func() {
		time.Sleep(20 * time.Millisecond)
		u, err := ta.dyn.Resource(mcBackupsGVR).Namespace("velero").Get(ctx, "b-wait", metav1.GetOptions{})
		if err != nil {
			return
		}
		u.Object["status"] = map[string]interface{}{"phase": "Completed"}
		_, _ = ta.dyn.Resource(mcBackupsGVR).Namespace("velero").UpdateStatus(ctx, u, metav1.UpdateOptions{})
	}()

	if err := ta.app.waitRequest(ctx, "Backup", apiMC, "b-wait", "", 3*time.Second); err != nil {
		t.Fatalf("waitForBackup: %v", err)
	}
	if !strings.Contains(ta.errO.String(), "phase: Completed") {
		t.Errorf("wait output = %q, want phase transition log", ta.errO.String())
	}
}

func TestWaitForBackupFailureAndTimeout(t *testing.T) {
	ctx := context.Background()
	ta := newTestApp(t, []runtime.Object{
		rawMCBackup("b-fail", "prod-a", map[string]interface{}{"phase": "Failed", "failureReason": "boom"}),
		rawMCBackup("b-new", "prod-a", map[string]interface{}{"phase": "New"}),
	}, storage.NewMemoryStore())

	if err := ta.app.waitRequest(ctx, "Backup", apiMC, "b-fail", "", time.Second); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Errorf("waitForBackup(Failed) error = %v, want failure reason", err)
	}
	if err := ta.app.waitRequest(ctx, "Backup", apiMC, "b-new", "", 50*time.Millisecond); err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Errorf("waitForBackup(timeout) error = %v, want timeout", err)
	}
}

func TestCreateValidationErrors(t *testing.T) {
	ta := newTestApp(t, nil, storage.NewMemoryStore())

	cases := [][]string{
		{"backup", "create", "b1"},
		{"backup", "create", "b1", "--cluster", "prod-a", "--ttl", "-1h"},
		{"backup", "create", "b1", "--cluster", "prod-a", "--selector", "bad"},
		{"backup", "create", "Bad_Name", "--cluster", "prod-a"},
		{"restore", "create", "r1", "--cluster", "prod-b"},
		{"restore", "create", "r1", "--from-backup", "b1"},
		{"restore", "create", "r1", "--cluster", "prod-b", "--from-backup", "b1", "--existing-resource-policy", "bogus"},
		{"restore", "create", "r1", "--cluster", "prod-b", "--from-backup", "b1", "--namespace-mappings", "badmapping"},
	}
	for _, args := range cases {
		ta.resetBuffers()
		if err := ta.run(args...); err == nil {
			t.Errorf("args %v: expected error, got nil", args)
		}
	}
}
