package backup

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"

	"github.com/velero-io/velero/pkg/multicluster/internal/testutil"
)

func withLabels(kv map[string]string) func(map[string]interface{}) {
	return func(obj map[string]interface{}) {
		meta, ok := obj["metadata"].(map[string]interface{})
		if !ok {
			meta = map[string]interface{}{}
			obj["metadata"] = meta
		}
		l := map[string]interface{}{}
		for k, v := range kv {
			l[k] = v
		}
		meta["labels"] = l
	}
}

func fixtureObjects() []*unstructured.Unstructured {
	webDeploy := testutil.Obj("apps/v1", "Deployment", "default", "web", func(obj map[string]interface{}) {
		withLabels(map[string]string{"app": "web"})(obj)
		meta := obj["metadata"].(map[string]interface{})
		meta["uid"] = "old-uid"
		meta["resourceVersion"] = "42"
		meta["managedFields"] = []interface{}{map[string]interface{}{"manager": "kubectl"}}
		obj["spec"] = map[string]interface{}{"replicas": int64(2)}
	})

	return []*unstructured.Unstructured{
		testutil.Obj("v1", "Namespace", "", "default", withLabels(map[string]string{"team": "platform"})),
		testutil.Obj("v1", "Namespace", "", "app", withLabels(map[string]string{"app": "web"})),
		testutil.Obj("v1", "Namespace", "", "kube-system", nil),
		webDeploy,
		testutil.Obj("apps/v1", "Deployment", "app", "web", withLabels(map[string]string{"app": "web"})),
		testutil.Obj("apps/v1", "Deployment", "default", "api", withLabels(map[string]string{"app": "api"})),
		testutil.Obj("v1", "ConfigMap", "app", "cfg1", func(obj map[string]interface{}) {
			withLabels(map[string]string{"app": "web"})(obj)
			obj["data"] = map[string]interface{}{"k": "v"}
		}),
		testutil.Obj("v1", "ConfigMap", "app", "skip", withLabels(map[string]string{
			"app": "web", "velero.io/exclude-from-backup": "true",
		})),
		testutil.Obj("v1", "ConfigMap", "default", "cfg2", withLabels(map[string]string{"app": "api"})),
		testutil.Obj("v1", "Service", "default", "web", func(obj map[string]interface{}) {
			withLabels(map[string]string{"app": "web"})(obj)
			obj["spec"] = map[string]interface{}{
				"clusterIP": "10.0.0.10",
				"ports":     []interface{}{map[string]interface{}{"port": int64(80)}},
			}
		}),
		testutil.Obj("v1", "Secret", "app", "db-secret", withLabels(map[string]string{"app": "web"})),
		testutil.Obj("v1", "ServiceAccount", "default", "default", nil),
		testutil.Obj("v1", "Pod", "default", "web-pod", func(obj map[string]interface{}) {
			withLabels(map[string]string{"app": "web"})(obj)
			meta := obj["metadata"].(map[string]interface{})
			meta["ownerReferences"] = []interface{}{map[string]interface{}{"kind": "ReplicaSet", "name": "web-rs", "uid": "rs-uid"}}
			obj["status"] = map[string]interface{}{"phase": "Running"}
		}),
		testutil.Obj("v1", "PersistentVolumeClaim", "app", "data", func(obj map[string]interface{}) {
			withLabels(map[string]string{"app": "web"})(obj)
			obj["spec"] = map[string]interface{}{"accessModes": []interface{}{"ReadWriteOnce"}}
		}),
		testutil.Obj("v1", "PersistentVolume", "", "pv-1", func(obj map[string]interface{}) {
			withLabels(map[string]string{"app": "web"})(obj)
		}),
		testutil.Obj("v1", "Event", "default", "ev1", nil),
		testutil.Obj("events.k8s.io/v1", "Event", "default", "ev2", nil),
		testutil.Obj("rbac.authorization.k8s.io/v1", "ClusterRole", "", "web-admin", withLabels(map[string]string{"app": "web"})),
	}
}

func newLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func readEntries(t *testing.T, path string) map[string][]byte {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open archive: %v", err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	out := map[string][]byte{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("tar next: %v", err)
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			t.Fatalf("read tar entry %s: %v", hdr.Name, err)
		}
		out[hdr.Name] = data
	}
	return out
}

func assertHasEntry(t *testing.T, entries map[string][]byte, key string) []byte {
	t.Helper()
	data, ok := entries[key]
	if !ok {
		keys := make([]string, 0, len(entries))
		for k := range entries {
			keys = append(keys, k)
		}
		t.Fatalf("archive is missing %q; have %v", key, keys)
	}
	return data
}

func assertNoEntryPrefix(t *testing.T, entries map[string][]byte, substr string) {
	t.Helper()
	for k := range entries {
		if strings.Contains(k, substr) {
			t.Fatalf("archive unexpectedly contains entry %q (matched %q)", k, substr)
		}
	}
}

func TestBackupDefaultExcludesPVCPVAndDefaults(t *testing.T) {
	cluster := testutil.NewFakeCluster(fixtureObjects()...)
	res, err := Run(context.Background(), newLogger(), cluster, &velerov1.BackupSpec{}, Options{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	defer os.Remove(res.ArchivePath)
	if len(res.Errors) != 0 {
		t.Fatalf("unexpected item errors: %v", res.Errors)
	}
	if len(res.Warnings) != 0 {
		t.Fatalf("unexpected warnings: %v", res.Warnings)
	}

	entries := readEntries(t, res.ArchivePath)
	if got := string(assertHasEntry(t, entries, "metadata/version")); got != BackupFormatVersion+"\n" {
		t.Errorf("metadata/version = %q", got)
	}
	for _, key := range []string{
		"resources/namespaces/cluster/default.json",
		"resources/namespaces/cluster/app.json",
		"resources/namespaces/cluster/kube-system.json",
		"resources/deployments.apps/namespaces/default/web.json",
		"resources/deployments.apps/namespaces/app/web.json",
		"resources/deployments.apps/namespaces/default/api.json",
		"resources/configmaps/namespaces/app/cfg1.json",
		"resources/configmaps/namespaces/default/cfg2.json",
		"resources/services/namespaces/default/web.json",
		"resources/secrets/namespaces/app/db-secret.json",
		"resources/serviceaccounts/namespaces/default/default.json",
		"resources/pods/namespaces/default/web-pod.json",
		"resources/clusterroles.rbac.authorization.k8s.io/cluster/web-admin.json",
	} {
		assertHasEntry(t, entries, key)
	}
	// PVC / PV are never backed up, even though they match labels.
	assertNoEntryPrefix(t, entries, "persistentvolume")
	// Events and label-excluded objects are skipped.
	assertNoEntryPrefix(t, entries, "events")
	assertNoEntryPrefix(t, entries, "skip.json")

	if res.TotalItems != 13 || res.ItemsBackedUp != 13 {
		t.Errorf("items = %d/%d, want 13/13", res.TotalItems, res.ItemsBackedUp)
	}
	if len(entries) != 14 { // 13 items + metadata/version
		t.Errorf("archive entries = %d, want 14", len(entries))
	}

	// managedFields must be stripped at backup time.
	var deploy map[string]interface{}
	if err := json.Unmarshal(assertHasEntry(t, entries, "resources/deployments.apps/namespaces/default/web.json"), &deploy); err != nil {
		t.Fatal(err)
	}
	meta := deploy["metadata"].(map[string]interface{})
	if _, ok := meta["managedFields"]; ok {
		t.Error("managedFields should be removed from stored objects")
	}
	if meta["name"] != "web" || meta["namespace"] != "default" {
		t.Errorf("unexpected metadata: %v", meta)
	}
}

func TestBackupNamespaceAndLabelFilters(t *testing.T) {
	cluster := testutil.NewFakeCluster(fixtureObjects()...)
	spec := &velerov1.BackupSpec{
		IncludedNamespaces: []string{"app"},
		LabelSelector:      &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
	}
	res, err := Run(context.Background(), newLogger(), cluster, spec, Options{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	defer os.Remove(res.ArchivePath)
	if len(res.Errors) != 0 {
		t.Fatalf("unexpected errors: %v", res.Errors)
	}
	entries := readEntries(t, res.ArchivePath)
	for _, key := range []string{
		"resources/namespaces/cluster/app.json",
		"resources/deployments.apps/namespaces/app/web.json",
		"resources/configmaps/namespaces/app/cfg1.json",
		"resources/secrets/namespaces/app/db-secret.json",
	} {
		assertHasEntry(t, entries, key)
	}
	// Namespace not in includedNamespaces.
	assertNoEntryPrefix(t, entries, "namespaces/default/web.json")
	// Cluster-scoped resources excluded by default when namespace/label filters are used.
	assertNoEntryPrefix(t, entries, "clusterroles")
	// Label selector filters.
	assertNoEntryPrefix(t, entries, "skip.json")
	if res.ItemsBackedUp != 4 {
		t.Errorf("ItemsBackedUp = %d, want 4", res.ItemsBackedUp)
	}

	// Explicitly requesting cluster-scoped resources includes matching ClusterRoles.
	includeCluster := true
	spec.IncludeClusterResources = &includeCluster
	res2, err := Run(context.Background(), newLogger(), cluster, spec, Options{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	defer os.Remove(res2.ArchivePath)
	entries2 := readEntries(t, res2.ArchivePath)
	assertHasEntry(t, entries2, "resources/clusterroles.rbac.authorization.k8s.io/cluster/web-admin.json")
}

func TestBackupCannotForceIncludeVolumes(t *testing.T) {
	cluster := testutil.NewFakeCluster(fixtureObjects()...)
	includeCluster := true
	spec := &velerov1.BackupSpec{
		IncludedResources:       []string{"persistentvolumeclaims", "persistentvolumes", "configmaps", "pvc", "pv"},
		IncludeClusterResources: &includeCluster,
	}
	res, err := Run(context.Background(), newLogger(), cluster, spec, Options{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	defer os.Remove(res.ArchivePath)
	entries := readEntries(t, res.ArchivePath)
	assertHasEntry(t, entries, "resources/configmaps/namespaces/app/cfg1.json")
	assertHasEntry(t, entries, "resources/configmaps/namespaces/default/cfg2.json")
	assertNoEntryPrefix(t, entries, "persistentvolume")
	assertNoEntryPrefix(t, entries, "pvc")
	if res.ItemsBackedUp != 2 {
		t.Errorf("ItemsBackedUp = %d, want 2", res.ItemsBackedUp)
	}
	// Forced PVC/PV exclusion log line should be present.
	if !strings.Contains(res.Log.String(), "PVC/PV are never backed up") {
		t.Errorf("expected PVC/PV exclusion note in log, got: %s", res.Log.String())
	}
}

func TestBackupClusterExcludedResourcesOption(t *testing.T) {
	cluster := testutil.NewFakeCluster(fixtureObjects()...)
	res, err := Run(context.Background(), newLogger(), cluster, &velerov1.BackupSpec{}, Options{
		ExcludedResources: []string{"deployments.apps"},
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	defer os.Remove(res.ArchivePath)
	entries := readEntries(t, res.ArchivePath)
	assertNoEntryPrefix(t, entries, "deployments")
	assertHasEntry(t, entries, "resources/configmaps/namespaces/default/cfg2.json")
}

func TestBackupPartialFailureOnListError(t *testing.T) {
	cluster := testutil.NewFakeCluster(fixtureObjects()...)
	cluster.FakeDynamic.PrependReactor("list", "deployments", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, fmt.Errorf("deployments is forbidden")
	})
	res, err := Run(context.Background(), newLogger(), cluster, &velerov1.BackupSpec{}, Options{})
	if err != nil {
		t.Fatalf("Run returned fatal error: %v", err)
	}
	defer os.Remove(res.ArchivePath)
	if len(res.Errors) != 1 || !strings.Contains(res.Errors[0], "error listing deployments.apps") {
		t.Fatalf("expected one deployments listing error, got %v", res.Errors)
	}
	entries := readEntries(t, res.ArchivePath)
	assertNoEntryPrefix(t, entries, "deployments")
	assertHasEntry(t, entries, "resources/configmaps/namespaces/default/cfg2.json")
	if !strings.Contains(strings.Join(res.Log.Lines(), "\n"), "level=error") {
		t.Error("log buffer should contain an error line")
	}
}
