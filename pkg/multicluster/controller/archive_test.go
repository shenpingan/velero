package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	velero "github.com/velero-io/velero/pkg/apis/velero/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	ktesting "k8s.io/client-go/testing"

	mc "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
	"github.com/velero-io/velero/pkg/multicluster/cluster"
	"github.com/velero-io/velero/pkg/multicluster/internal/testutil"
	"github.com/velero-io/velero/pkg/multicluster/storage"
)

func remoteWithIdentity(id types.UID, items ...*unstructured.Unstructured) *testutil.FakeCluster {
	ns := testutil.Obj("v1", "Namespace", "", "kube-system", nil)
	ns.SetUID(id)
	return testutil.NewFakeCluster(append(items, ns)...)
}

func archiveFixture(t *testing.T, extra ...runtime.Object) (*Controller, *dynamicfake.FakeDynamicClient, *storage.MemoryStore, *testutil.FakeCluster) {
	t.Helper()
	store := storage.NewMemoryStore()
	source := remoteWithIdentity("source-id", sourceClusterObjects()...)
	dest := remoteWithIdentity("target-id")
	b := mcBackupObj("point", "source", map[string]any{"storageLocation": "other", "includedResources": []any{"configmaps"}})
	b.SetUID("point-id")
	objects := []runtime.Object{clusterObj("source", "source", "main", "", false), clusterObj("dest", "dest", "main", "", false), bslObj("main", "default", true), bslObj("other", "archive", false), b}
	c, d := newTestController(t, append(objects, extra...), []runtime.Object{masterSecret("source", "kubeconfig", []byte("source")), masterSecret("dest", "kubeconfig", []byte("dest"))}, map[string]cluster.Client{"source": source, "dest": dest}, store)
	return c, d, store, dest
}

func TestRetryAfterCommitWithOfflineSource(t *testing.T) {
	ctx := context.Background()
	c, d, store, _ := archiveFixture(t)
	lost := true
	d.PrependReactor("update", "backups", func(a ktesting.Action) (bool, runtime.Object, error) {
		u := a.(ktesting.UpdateAction).GetObject().(*unstructured.Unstructured)
		phase, _, _ := unstructured.NestedString(u.Object, "status", "phase")
		if a.GetSubresource() == "status" && phase == "Completed" && lost {
			lost = false
			return true, nil, errors.New("status write interrupted")
		}
		return false, nil, nil
	})
	if err := c.reconcileMCBackup(ctx, "velero/point"); err == nil || lost {
		t.Fatalf("expected lost final status: %v", err)
	}
	if err := d.Resource(mc.ManagedClusterGVR).Namespace("velero").Delete(ctx, "source", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := c.reconcileMCBackup(ctx, "velero/point"); err != nil {
		t.Fatal(err)
	}
	b := getMCBackupTyped(t, c, "point")
	if b.Status.Phase != "Completed" || b.Status.Progress.ItemsBackedUp != 1 || len(store.Keys()) != 3 {
		t.Fatalf("retry changed snapshot: %+v %v", b.Status, store.Keys())
	}
	if err := c.setMCBackupStatus(ctx, "point", "other-uid", func(*velero.BackupStatus) { t.Fatal("mutated stale object") }); err == nil {
		t.Fatal("UID check missing")
	}
	r := mcRestoreObj("across", "dest", map[string]any{"backupName": "point"})
	r.SetUID("restore-uid")
	if _, err := d.Resource(mc.RestoreGVR).Namespace("velero").Create(ctx, r, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := c.reconcileMCRestore(ctx, "velero/across"); err != nil {
		t.Fatal(err)
	}
	if got := getMCRestoreTyped(t, c, "across"); got.Status.Phase != "Completed" || got.Status.Progress.ItemsRestored != 1 {
		t.Fatalf("offline cross-cluster restore: %+v", got.Status)
	}
}

func TestSameNameAndPrefixAndReimport(t *testing.T) {
	ctx := context.Background()
	compat := backupObj("point", "source", nil, map[string]any{"storageLocation": "other", "includedResources": []any{"deployments.apps"}})
	compat.SetUID("compat-id")
	c, d, store, _ := archiveFixture(t, compat)
	done := make(chan error, 2)
	go func() { done <- c.reconcileMCBackup(ctx, "velero/point") }()
	go func() { done <- c.reconcileBackup(ctx, "velero/point") }()
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	for _, obj := range []metav1.Object{getMCBackupTyped(t, c, "point"), getBackupTyped(t, c, "point")} {
		ref, err := mc.ArchiveOf(obj)
		if err != nil || ref.UID != obj.GetUID() || ref.Prefix != "archive/clusters/source" {
			t.Fatalf("archive: %+v %v", ref, err)
		}
		manifest, prefix, err := loadManifest(ctx, store, ref)
		if err != nil || manifest.Status.Progress.ItemsBackedUp != 1 {
			t.Fatalf("manifest %v: %v", ref, err)
		}
		data := readStoreObject(t, ctx, store, storage.BackupTarballKey(prefix, "point"))
		if strings.Contains(mustArchiveNames(t, data), "configmaps") != (ref.UID == "point-id") {
			t.Fatalf("wrong archive for %v", ref)
		}
	}
	if err := d.Resource(backupsGVR).Namespace("velero").Delete(ctx, "point", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := c.syncArchives(ctx); err != nil {
			t.Fatal(err)
		}
	}
	list, err := d.Resource(mc.BackupGVR).Namespace("velero").List(ctx, metav1.ListOptions{})
	if err != nil || len(list.Items) != 2 {
		t.Fatalf("expected two records, got %v, %v", list, err)
	}
	for _, u := range list.Items {
		if u.GetName() == "point" {
			continue
		}
		if err := c.reconcileMCBackup(ctx, "velero/"+u.GetName()); err != nil {
			t.Fatal(err)
		}
		b := getMCBackupTyped(t, c, u.GetName())
		if b.Annotations[mc.ImportedAnnotation] != "true" || b.Status.Phase != "Completed" || len(store.Keys()) != 6 {
			t.Fatalf("import changed archives: %+v", b.Status)
		}
	}
}

func mustArchiveNames(t *testing.T, data []byte) string {
	var names []string
	for k := range tarEntryNames(t, data) {
		names = append(names, k)
	}
	return strings.Join(names, " ")
}

func TestDamagedBackupNeverWritesTarget(t *testing.T) {
	for _, part := range []string{"manifest", "archive"} {
		t.Run(part, func(t *testing.T) {
			ctx := context.Background()
			r := mcRestoreObj("r", "dest", map[string]any{"backupName": "point"})
			r.SetUID("restore-id")
			c, _, store, dest := archiveFixture(t, r)
			if err := c.reconcileMCBackup(ctx, "velero/point"); err != nil {
				t.Fatal(err)
			}
			ref, err := mc.ArchiveOf(getMCBackupTyped(t, c, "point"))
			if err != nil {
				t.Fatal(err)
			}
			_, prefix, err := loadManifest(ctx, store, ref)
			if err != nil {
				t.Fatal(err)
			}
			key := storage.BackupMetadataKey(archivePrefix(ref), "point")
			if part == "archive" {
				key = storage.BackupTarballKey(prefix, "point")
			}
			if err := store.Put(ctx, key, strings.NewReader("corrupt"), 7, ""); err != nil {
				t.Fatal(err)
			}
			if err := c.reconcileMCRestore(ctx, "velero/r"); err != nil {
				t.Fatal(err)
			}
			if got := getMCRestoreTyped(t, c, "r"); got.Status.Phase != "Failed" {
				t.Fatalf("phase: %+v", got.Status)
			}
			for _, action := range dest.FakeDynamic.Actions() {
				if action.GetVerb() != "get" && action.GetVerb() != "list" {
					t.Fatalf("unexpected destination write: %s", action.GetVerb())
				}
			}
		})
	}
}

func TestRetentionAndReadOnly(t *testing.T) {
	ctx := context.Background()
	c, d, store, _ := archiveFixture(t)
	if err := c.reconcileMCBackup(ctx, "velero/point"); err != nil {
		t.Fatal(err)
	}
	ri := d.Resource(mc.BackupGVR).Namespace("velero")
	b, err := ri.Get(ctx, "point", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedField(b.Object, "1h", "spec", "ttl"); err != nil {
		t.Fatal(err)
	}
	if _, err = ri.Update(ctx, b, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err = c.reconcileMCBackup(ctx, "velero/point"); err != nil {
		t.Fatal(err)
	}
	b, err = ri.Get(ctx, "point", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := mc.ArchiveOf(b)
	if err != nil {
		t.Fatal(err)
	}
	meta, _, err := loadManifest(ctx, store, ref)
	if err != nil || !meta.Status.Expiration.Time.Equal(fixedNow().Add(time.Hour)) {
		t.Fatalf("retention: %v, %v", meta, err)
	}
	c.now = func() time.Time { return fixedNow().Add(2 * time.Hour) }
	bsl := bslObj("other", "archive", false)
	locations := d.Resource(bslsGVR).Namespace("velero")
	pending := mcRestoreObj("active", "dest", map[string]any{"backupName": "point"})
	restores := d.Resource(mc.RestoreGVR).Namespace("velero")
	if _, err := restores.Create(ctx, pending, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := c.collect(ctx, mc.BackupGVR, b); err != nil || len(store.Keys()) != 3 {
		t.Fatalf("GC removed active restore source: %v %v", store.Keys(), err)
	}
	if err := restores.Delete(ctx, "active", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"ReadOnly", "ReadWrite"} {
		if err := unstructured.SetNestedField(bsl.Object, mode, "spec", "accessMode"); err != nil {
			t.Fatal(err)
		}
		if _, err := locations.Update(ctx, bsl, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := c.collect(ctx, mc.BackupGVR, b); err != nil {
			t.Fatal(err)
		}
		if (mode == "ReadOnly" && len(store.Keys()) != 3) || (mode == "ReadWrite" && len(store.Keys()) != 0) {
			t.Fatalf("GC %s: %v", mode, store.Keys())
		}
	}
}

// Pre-UID backups used a single name-based directory. The original Backup CR
// and even the original managed cluster may no longer be present.
func TestLegacyArchiveCrossClusterWithoutIndex(t *testing.T) {
	ctx := context.Background()
	r := mcRestoreObj("legacy-restore", "dest", map[string]any{"backupName": "legacy", "storagePrefix": "clusters/source"})
	r.SetUID("legacy-restore-id")
	c, _, store, _ := archiveFixture(t, r)
	if err := c.reconcileMCBackup(ctx, "velero/point"); err != nil {
		t.Fatal(err)
	}
	ref, err := mc.ArchiveOf(getMCBackupTyped(t, c, "point"))
	if err != nil {
		t.Fatal(err)
	}
	data := readStoreObject(t, ctx, store, ref.ObjectKey)
	meta := velero.Backup{
		TypeMeta:   metav1.TypeMeta{Kind: "Backup", APIVersion: "velero.io/v1"},
		ObjectMeta: metav1.ObjectMeta{Name: "legacy", Annotations: map[string]string{mc.AnnotationCluster: "source"}},
		Status:     velero.BackupStatus{Phase: velero.BackupPhaseCompleted},
	}
	encoded, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	prefix := "default/clusters/source"
	if err := store.Put(ctx, storage.BackupMetadataKey(prefix, "legacy"), bytes.NewReader(encoded), int64(len(encoded)), "application/json"); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, storage.BackupTarballKey(prefix, "legacy"), bytes.NewReader(data), int64(len(data)), "application/gzip"); err != nil {
		t.Fatal(err)
	}
	if err := c.reconcileMCRestore(ctx, "velero/legacy-restore"); err != nil {
		t.Fatal(err)
	}
	got := getMCRestoreTyped(t, c, "legacy-restore")
	if got.Status.Phase != "Completed" || got.Status.Progress.ItemsRestored != 1 {
		t.Fatalf("legacy restore: %+v", got.Status)
	}
	if err := c.syncArchives(ctx); err != nil {
		t.Fatal(err)
	}
	imported := getMCBackupTyped(t, c, "legacy")
	if imported.Spec.Cluster != "source" || imported.Annotations[mc.ImportedAnnotation] != "true" {
		t.Fatalf("legacy index: %+v", imported)
	}
}
