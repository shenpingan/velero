package restore

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strings"
	"testing"
	"time"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/velero-io/velero/pkg/multicluster/internal/testutil"
)

type obj = map[string]interface{}

func makeObj(apiVersion, kind, namespace, name string, mutate func(obj)) obj {
	o := obj{
		"apiVersion": apiVersion,
		"kind":       kind,
		"metadata":   obj{"name": name},
	}
	if namespace != "" {
		o["metadata"].(obj)["namespace"] = namespace
	}
	if mutate != nil {
		mutate(o)
	}
	return o
}

func meta(o obj) obj { return o["metadata"].(obj) }

// buildArchive builds a Velero format tar.gz archive from path -> object JSON.
func buildArchive(t *testing.T, version string, entries map[string]obj) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	if version != "" {
		data := []byte(version + "\n")
		if err := tw.WriteHeader(&tar.Header{Name: "metadata/version", Size: int64(len(data)), Mode: 0o644}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	paths := make([]string, 0, len(entries))
	for p := range entries {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		data, err := json.Marshal(entries[p])
		if err != nil {
			t.Fatal(err)
		}
		if err := tw.WriteHeader(&tar.Header{Name: p, Size: int64(len(data)), Mode: 0o644}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func logger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func defaultArchive(t *testing.T) []byte {
	entries := map[string]obj{
		"resources/namespaces/cluster/app.json": makeObj("v1", "Namespace", "", "app", func(o obj) {
			meta(o)["uid"] = "ns-uid"
			meta(o)["labels"] = obj{"team": "payments"}
			o["status"] = obj{"phase": "Active"}
		}),
		"resources/namespaces/cluster/default.json": makeObj("v1", "Namespace", "", "default", nil),
		// Versioned duplicate (written first) must lose to the unversioned copy.
		"resources/deployments.apps/v1/namespaces/app/web.json": makeObj("apps/v1", "Deployment", "app", "web", func(o obj) {
			o["spec"] = obj{"replicas": int64(99)}
		}),
		"resources/deployments.apps/namespaces/app/web.json": makeObj("apps/v1", "Deployment", "app", "web", func(o obj) {
			meta(o)["labels"] = obj{"app": "web"}
			meta(o)["uid"] = "deploy-uid"
			meta(o)["resourceVersion"] = "7"
			meta(o)["creationTimestamp"] = "2026-01-01T00:00:00Z"
			meta(o)["ownerReferences"] = []interface{}{obj{"kind": "Foo", "name": "bar", "uid": "x"}}
			meta(o)["managedFields"] = []interface{}{obj{"manager": "kubectl"}}
			meta(o)["annotations"] = obj{"kubectl.kubernetes.io/last-applied-configuration": "{}"}
			o["spec"] = obj{"replicas": int64(2)}
			o["status"] = obj{"availableReplicas": int64(2)}
		}),
		"resources/configmaps/namespaces/app/cfg.json": makeObj("v1", "ConfigMap", "app", "cfg", func(o obj) {
			meta(o)["labels"] = obj{"app": "web"}
			o["data"] = obj{"k": "v"}
		}),
		"resources/services/namespaces/app/svc.json": makeObj("v1", "Service", "app", "svc", func(o obj) {
			o["spec"] = obj{
				"clusterIP":      "10.0.0.1",
				"clusterIPs":     []interface{}{"10.0.0.1"},
				"ipFamilies":     []interface{}{"IPv4"},
				"ipFamilyPolicy": "SingleStack",
				"ports": []interface{}{
					obj{"name": "http", "port": int64(80), "targetPort": int64(8080), "nodePort": int64(30080)},
				},
				"selector": obj{"app": "web"},
				"type":     "NodePort",
			}
		}),
		"resources/serviceaccounts/namespaces/app/sa.json": makeObj("v1", "ServiceAccount", "app", "sa", func(o obj) {
			o["secrets"] = []interface{}{
				obj{"name": "sa-token-abc"},
				obj{"name": "pull-secret"},
			}
		}),
		"resources/pods/namespaces/app/pod-1.json": makeObj("v1", "Pod", "app", "pod-1", func(o obj) {
			meta(o)["labels"] = obj{"app": "web"}
			o["spec"] = obj{
				"nodeName":           "node-1",
				"serviceAccountName": "sa",
				"containers": []interface{}{
					obj{
						"name":  "c",
						"image": "busybox",
						"volumeMounts": []interface{}{
							obj{"name": "sa-token-abc", "mountPath": "/var/run/secrets"},
							obj{"name": "data", "mountPath": "/data"},
						},
					},
				},
				"volumes": []interface{}{
					obj{"name": "sa-token-abc", "emptyDir": obj{}},
					obj{"name": "data", "emptyDir": obj{}},
				},
			}
			o["status"] = obj{"phase": "Running"}
		}),
		"resources/jobs.batch/namespaces/app/job1.json": makeObj("batch/v1", "Job", "app", "job1", func(o obj) {
			o["spec"] = obj{
				"selector": obj{"matchLabels": obj{"controller-uid": "uuid-1", "job-name": "job1"}},
				"template": obj{
					"metadata": obj{"labels": obj{"controller-uid": "uuid-1", "job-name": "job1"}},
					"spec": obj{"containers": []interface{}{
						obj{"name": "c", "image": "busybox"},
					}},
				},
			}
		}),
		"resources/rolebindings.rbac.authorization.k8s.io/namespaces/app/rb.json": makeObj("rbac.authorization.k8s.io/v1", "RoleBinding", "app", "rb", func(o obj) {
			o["subjects"] = []interface{}{
				obj{"kind": "ServiceAccount", "name": "sa", "namespace": "app"},
				obj{"kind": "User", "name": "alice"},
			}
			o["roleRef"] = obj{"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "app-admin"}
		}),
		"resources/clusterroles.rbac.authorization.k8s.io/cluster/app-admin.json": makeObj("rbac.authorization.k8s.io/v1", "ClusterRole", "", "app-admin", func(o obj) {
			meta(o)["labels"] = obj{"app": "web"}
			o["rules"] = []interface{}{}
		}),
		// Even if an archive (for example one written by upstream Velero)
		// contains PVC/PV objects, restore must not create them.
		"resources/persistentvolumeclaims/namespaces/app/data.json": makeObj("v1", "PersistentVolumeClaim", "app", "data", func(o obj) {
			o["spec"] = obj{"accessModes": []interface{}{"ReadWriteOnce"}}
		}),
		"resources/persistentvolumes/cluster/pv-1.json": makeObj("v1", "PersistentVolume", "", "pv-1", func(o obj) {
			o["spec"] = obj{"capacity": obj{"storage": "1Gi"}}
		}),
	}
	return buildArchive(t, "1.1.0", entries)
}

func getObj(t *testing.T, cluster *testutil.FakeCluster, group, version, resource, namespace, name string) (*unstructured.Unstructured, error) {
	t.Helper()
	gvr := schema.GroupVersionResource{Group: group, Version: version, Resource: resource}
	resourceClient := cluster.Dynamic().Resource(gvr)
	var ri dynamic.ResourceInterface = resourceClient
	if namespace != "" {
		ri = resourceClient.Namespace(namespace)
	}
	return ri.Get(context.Background(), name, metav1.GetOptions{})
}

func TestRestoreFiltersAndTransforms(t *testing.T) {
	dest := testutil.NewFakeCluster()
	spec := &velerov1.RestoreSpec{BackupName: "b1"}
	res, err := Run(context.Background(), logger(), dest, spec, bytes.NewReader(defaultArchive(t)), Options{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(res.Errors) != 0 {
		t.Fatalf("unexpected errors: %v", res.Errors)
	}

	// Namespaces restored.
	for _, ns := range []string{"app", "default"} {
		if _, err := getObj(t, dest, "", "v1", "namespaces", "", ns); err != nil {
			t.Errorf("namespace %s not restored: %v", ns, err)
		}
	}
	appNS, _ := getObj(t, dest, "", "v1", "namespaces", "", "app")
	if appNS.GetLabels()["team"] != "payments" {
		t.Errorf("namespace labels not restored: %v", appNS.GetLabels())
	}
	if _, found, _ := unstructured.NestedMap(appNS.Object, "status"); found {
		t.Error("namespace status should be stripped")
	}

	// Deployment sanitized: preferred version wins, stale metadata/status removed.
	dep, err := getObj(t, dest, "apps", "v1", "deployments", "app", "web")
	if err != nil {
		t.Fatalf("deployment not restored: %v", err)
	}
	replicas, _, _ := unstructured.NestedInt64(dep.Object, "spec", "replicas")
	if replicas != 2 {
		t.Errorf("deployment replicas = %d, want 2 (unversioned item should win)", replicas)
	}
	for _, field := range []string{"uid", "resourceVersion", "creationTimestamp", "ownerReferences", "managedFields"} {
		if _, found, _ := unstructured.NestedFieldNoCopy(dep.Object, "metadata", field); found {
			t.Errorf("deployment metadata.%s should be stripped", field)
		}
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(dep.Object, "status"); found {
		t.Error("deployment status should be stripped")
	}
	if ann := dep.GetAnnotations(); ann != nil {
		if _, ok := ann["kubectl.kubernetes.io/last-applied-configuration"]; ok {
			t.Error("last-applied-configuration annotation should be stripped")
		}
	}

	// PVC/PV must never be restored.
	if _, err := getObj(t, dest, "", "v1", "persistentvolumeclaims", "app", "data"); !apierrors.IsNotFound(err) {
		t.Errorf("PVC should not be restored, got err=%v", err)
	}
	if _, err := getObj(t, dest, "", "v1", "persistentvolumes", "", "pv-1"); !apierrors.IsNotFound(err) {
		t.Errorf("PV should not be restored, got err=%v", err)
	}

	// Service cluster-allocated fields cleared.
	svc, err := getObj(t, dest, "", "v1", "services", "app", "svc")
	if err != nil {
		t.Fatalf("service not restored: %v", err)
	}
	if v, _, _ := unstructured.NestedString(svc.Object, "spec", "clusterIP"); v != "" {
		t.Errorf("service clusterIP = %q, want empty", v)
	}
	if v, found, _ := unstructured.NestedFieldNoCopy(svc.Object, "spec", "clusterIPs"); found && v != nil {
		t.Errorf("service clusterIPs should be cleared, got %v", v)
	}
	ports, _, _ := unstructured.NestedSlice(svc.Object, "spec", "ports")
	if len(ports) != 1 {
		t.Fatalf("service ports = %v", ports)
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(ports[0].(map[string]interface{}), "nodePort"); found {
		t.Errorf("service nodePort should be cleared unless preserveNodePorts is set: %v", ports[0])
	}

	// ServiceAccount token secret removed, other secret kept.
	sa, err := getObj(t, dest, "", "v1", "serviceaccounts", "app", "sa")
	if err != nil {
		t.Fatalf("serviceaccount not restored: %v", err)
	}
	secrets, _, _ := unstructured.NestedSlice(sa.Object, "secrets")
	if len(secrets) != 1 || secrets[0].(map[string]interface{})["name"] != "pull-secret" {
		t.Errorf("serviceaccount secrets = %v, want only pull-secret", secrets)
	}

	// Pod: nodeName cleared, token volume and mount removed.
	pod, err := getObj(t, dest, "", "v1", "pods", "app", "pod-1")
	if err != nil {
		t.Fatalf("pod not restored: %v", err)
	}
	if v, _, _ := unstructured.NestedString(pod.Object, "spec", "nodeName"); v != "" {
		t.Errorf("pod nodeName = %q, want empty", v)
	}
	volumes, _, _ := unstructured.NestedSlice(pod.Object, "spec", "volumes")
	if len(volumes) != 1 || volumes[0].(map[string]interface{})["name"] != "data" {
		t.Errorf("pod volumes = %v, want only data", volumes)
	}
	containers, _, _ := unstructured.NestedSlice(pod.Object, "spec", "containers")
	mounts, _, _ := unstructured.NestedSlice(containers[0].(map[string]interface{}), "volumeMounts")
	if len(mounts) != 1 || mounts[0].(map[string]interface{})["name"] != "data" {
		t.Errorf("pod volumeMounts = %v, want only data", mounts)
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(pod.Object, "status"); found {
		t.Error("pod status should be stripped")
	}

	// Job: controller-uid selector labels removed; remaining selector kept.
	job, err := getObj(t, dest, "batch", "v1", "jobs", "app", "job1")
	if err != nil {
		t.Fatalf("job not restored: %v", err)
	}
	labels, _, _ := unstructured.NestedStringMap(job.Object, "spec", "selector", "matchLabels")
	if _, ok := labels["controller-uid"]; ok {
		t.Errorf("job selector still contains controller-uid: %v", labels)
	}
	if labels["job-name"] != "job1" {
		t.Errorf("job selector lost job-name label: %v", labels)
	}
	tplLabels, _, _ := unstructured.NestedStringMap(job.Object, "spec", "template", "metadata", "labels")
	if _, ok := tplLabels["controller-uid"]; ok {
		t.Errorf("job template still contains controller-uid: %v", tplLabels)
	}

	// RoleBinding + ClusterRole restored.
	if _, err := getObj(t, dest, "rbac.authorization.k8s.io", "v1", "rolebindings", "app", "rb"); err != nil {
		t.Errorf("rolebinding not restored: %v", err)
	}
	if _, err := getObj(t, dest, "rbac.authorization.k8s.io", "v1", "clusterroles", "", "app-admin"); err != nil {
		t.Errorf("clusterrole not restored: %v", err)
	}

	// 10 restorable items: 2 namespaces, deployment, configmap, service, sa, pod, job, rolebinding, clusterrole.
	if res.TotalItems != 10 || res.ItemsRestored != 10 || res.ItemsSkipped != 0 {
		t.Errorf("stats total=%d restored=%d skipped=%d, want 10/10/0", res.TotalItems, res.ItemsRestored, res.ItemsSkipped)
	}
}

func TestRestoreNamespaceMapping(t *testing.T) {
	entries := map[string]obj{
		"resources/namespaces/cluster/app.json": makeObj("v1", "Namespace", "", "app", func(o obj) {
			meta(o)["labels"] = obj{"team": "payments"}
		}),
		"resources/deployments.apps/namespaces/app/web.json": makeObj("apps/v1", "Deployment", "app", "web", func(o obj) {
			o["spec"] = obj{"replicas": int64(1)}
		}),
		"resources/rolebindings.rbac.authorization.k8s.io/namespaces/app/rb.json": makeObj("rbac.authorization.k8s.io/v1", "RoleBinding", "app", "rb", func(o obj) {
			o["subjects"] = []interface{}{obj{"kind": "ServiceAccount", "name": "sa", "namespace": "app"}}
			o["roleRef"] = obj{"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "app-admin"}
		}),
	}
	dest := testutil.NewFakeCluster()
	spec := &velerov1.RestoreSpec{
		BackupName:         "b1",
		NamespaceMapping:   map[string]string{"app": "restored-app"},
		IncludedNamespaces: []string{"app"},
	}
	res, err := Run(context.Background(), logger(), dest, spec, bytes.NewReader(buildArchive(t, "1.1.0", entries)), Options{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(res.Errors) != 0 {
		t.Fatalf("unexpected errors: %v", res.Errors)
	}
	if _, err := getObj(t, dest, "apps", "v1", "deployments", "restored-app", "web"); err != nil {
		t.Errorf("deployment not restored into mapped namespace: %v", err)
	}
	if _, err := getObj(t, dest, "apps", "v1", "deployments", "app", "web"); !apierrors.IsNotFound(err) {
		t.Errorf("deployment should not be restored into original namespace, err=%v", err)
	}
	ns, err := getObj(t, dest, "", "v1", "namespaces", "", "restored-app")
	if err != nil {
		t.Fatalf("mapped namespace not restored: %v", err)
	}
	if ns.GetLabels()["team"] != "payments" {
		t.Errorf("mapped namespace lost labels: %v", ns.GetLabels())
	}
	if _, err := getObj(t, dest, "", "v1", "namespaces", "", "app"); !apierrors.IsNotFound(err) {
		t.Errorf("original namespace should not be created when mapped, err=%v", err)
	}
	rb, err := getObj(t, dest, "rbac.authorization.k8s.io", "v1", "rolebindings", "restored-app", "rb")
	if err != nil {
		t.Fatalf("rolebinding not restored: %v", err)
	}
	subjects, _, _ := unstructured.NestedSlice(rb.Object, "subjects")
	if ns, _, _ := unstructured.NestedString(subjects[0].(map[string]interface{}), "namespace"); ns != "restored-app" {
		t.Errorf("rolebinding subject namespace = %q, want restored-app", ns)
	}
}

func TestRestoreAutoCreatesMappedNamespace(t *testing.T) {
	// The archive has no Namespace object for "app"; the mapped namespace must still be created.
	entries := map[string]obj{
		"resources/configmaps/namespaces/app/cfg.json": makeObj("v1", "ConfigMap", "app", "cfg", func(o obj) {
			o["data"] = obj{"k": "v"}
		}),
	}
	dest := testutil.NewFakeCluster()
	spec := &velerov1.RestoreSpec{
		BackupName:       "b1",
		NamespaceMapping: map[string]string{"app": "brand-new"},
	}
	res, err := Run(context.Background(), logger(), dest, spec, bytes.NewReader(buildArchive(t, "1.1.0", entries)), Options{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(res.Errors) != 0 {
		t.Fatalf("unexpected errors: %v", res.Errors)
	}
	if _, err := getObj(t, dest, "", "v1", "namespaces", "", "brand-new"); err != nil {
		t.Errorf("mapped namespace was not auto-created: %v", err)
	}
	if _, err := getObj(t, dest, "", "v1", "configmaps", "brand-new", "cfg"); err != nil {
		t.Errorf("configmap not restored into mapped namespace: %v", err)
	}
}

func TestRestoreExistingResourcePolicy(t *testing.T) {
	existingCfg := testutil.Obj("v1", "ConfigMap", "app", "cfg", func(o map[string]interface{}) {
		o["data"] = map[string]interface{}{"keep": "old"}
	})
	existingSvc := testutil.Obj("v1", "Service", "app", "svc", func(o map[string]interface{}) {
		o["spec"] = map[string]interface{}{"clusterIP": "10.9.9.9", "clusterIPs": []interface{}{"10.9.9.9"}}
	})
	existingDep := testutil.Obj("apps/v1", "Deployment", "app", "web", func(o map[string]interface{}) {
		o["spec"] = map[string]interface{}{"replicas": int64(5)}
	})
	dest := testutil.NewFakeCluster(existingCfg, existingSvc, existingDep)

	// Default policy: none -> existing objects are not modified.
	spec := &velerov1.RestoreSpec{BackupName: "b1"}
	res, err := Run(context.Background(), logger(), dest, spec, bytes.NewReader(defaultArchive(t)), Options{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(res.Errors) != 0 {
		t.Fatalf("unexpected errors: %v", res.Errors)
	}
	if res.ItemsSkipped != 3 {
		t.Errorf("ItemsSkipped = %d, want 3", res.ItemsSkipped)
	}
	cfg, _ := getObj(t, dest, "", "v1", "configmaps", "app", "cfg")
	if data, _, _ := unstructured.NestedStringMap(cfg.Object, "data"); data["keep"] != "old" {
		t.Errorf("existing configmap was modified under policy none: %v", data)
	}
	dep, _ := getObj(t, dest, "apps", "v1", "deployments", "app", "web")
	if replicas, _, _ := unstructured.NestedInt64(dep.Object, "spec", "replicas"); replicas != 5 {
		t.Errorf("existing deployment was modified under policy none: replicas=%d", replicas)
	}

	// Update policy: existing objects are updated, Service keeps its allocated clusterIP.
	spec = &velerov1.RestoreSpec{BackupName: "b1", ExistingResourcePolicy: ExistingResourcePolicyUpdate}
	res, err = Run(context.Background(), logger(), dest, spec, bytes.NewReader(defaultArchive(t)), Options{})
	if err != nil {
		t.Fatalf("Run update: %v", err)
	}
	if len(res.Errors) != 0 {
		t.Fatalf("unexpected errors under update policy: %v", res.Errors)
	}
	cfg, _ = getObj(t, dest, "", "v1", "configmaps", "app", "cfg")
	if data, _, _ := unstructured.NestedStringMap(cfg.Object, "data"); data["k"] != "v" {
		t.Errorf("existing configmap was not updated: %v", data)
	}
	dep, _ = getObj(t, dest, "apps", "v1", "deployments", "app", "web")
	if replicas, _, _ := unstructured.NestedInt64(dep.Object, "spec", "replicas"); replicas != 2 {
		t.Errorf("existing deployment was not updated: replicas=%d", replicas)
	}
	svc, _ := getObj(t, dest, "", "v1", "services", "app", "svc")
	if ip, _, _ := unstructured.NestedString(svc.Object, "spec", "clusterIP"); ip != "10.9.9.9" {
		t.Errorf("service clusterIP = %q, want existing 10.9.9.9 preserved on update", ip)
	}
	if res.ItemsRestored == 0 {
		t.Error("update policy should report restored/updated items")
	}

	// Unsupported policy.
	spec = &velerov1.RestoreSpec{BackupName: "b1", ExistingResourcePolicy: "replace"}
	if _, err := Run(context.Background(), logger(), testutil.NewFakeCluster(), spec, bytes.NewReader(defaultArchive(t)), Options{}); err == nil {
		t.Error("expected error for unsupported existingResourcePolicy")
	}
}

func TestRestoreFilters(t *testing.T) {
	entries := map[string]obj{
		"resources/namespaces/cluster/app.json":         makeObj("v1", "Namespace", "", "app", nil),
		"resources/namespaces/cluster/kube-system.json": makeObj("v1", "Namespace", "", "kube-system", nil),
		"resources/deployments.apps/namespaces/app/web.json": makeObj("apps/v1", "Deployment", "app", "web", func(o obj) {
			meta(o)["labels"] = obj{"app": "web"}
		}),
		"resources/deployments.apps/namespaces/app/api.json": makeObj("apps/v1", "Deployment", "app", "api", func(o obj) {
			meta(o)["labels"] = obj{"app": "api"}
		}),
		"resources/deployments.apps/namespaces/kube-system/coredns.json":          makeObj("apps/v1", "Deployment", "kube-system", "coredns", nil),
		"resources/services/namespaces/app/svc.json":                              makeObj("v1", "Service", "app", "svc", nil),
		"resources/clusterroles.rbac.authorization.k8s.io/cluster/app-admin.json": makeObj("rbac.authorization.k8s.io/v1", "ClusterRole", "", "app-admin", nil),
	}
	archive := buildArchive(t, "1.1.0", entries)

	t.Run("includedNamespaces keeps cluster scoped by default", func(t *testing.T) {
		dest := testutil.NewFakeCluster()
		spec := &velerov1.RestoreSpec{BackupName: "b1", IncludedNamespaces: []string{"app"}}
		if _, err := Run(context.Background(), logger(), dest, spec, bytes.NewReader(archive), Options{}); err != nil {
			t.Fatal(err)
		}
		if _, err := getObj(t, dest, "apps", "v1", "deployments", "app", "web"); err != nil {
			t.Error("deployment web should be restored")
		}
		if _, err := getObj(t, dest, "apps", "v1", "deployments", "kube-system", "coredns"); !apierrors.IsNotFound(err) {
			t.Error("coredns should be excluded by includedNamespaces")
		}
		if _, err := getObj(t, dest, "", "v1", "namespaces", "", "kube-system"); !apierrors.IsNotFound(err) {
			t.Error("kube-system namespace should be excluded")
		}
		if _, err := getObj(t, dest, "rbac.authorization.k8s.io", "v1", "clusterroles", "", "app-admin"); err != nil {
			t.Error("cluster-scoped resources should be restored by default")
		}
	})

	t.Run("includeClusterResources false", func(t *testing.T) {
		dest := testutil.NewFakeCluster()
		include := false
		spec := &velerov1.RestoreSpec{BackupName: "b1", IncludedNamespaces: []string{"app"}, IncludeClusterResources: &include}
		if _, err := Run(context.Background(), logger(), dest, spec, bytes.NewReader(archive), Options{}); err != nil {
			t.Fatal(err)
		}
		if _, err := getObj(t, dest, "rbac.authorization.k8s.io", "v1", "clusterroles", "", "app-admin"); !apierrors.IsNotFound(err) {
			t.Error("clusterrole should be skipped when includeClusterResources=false")
		}
		if _, err := getObj(t, dest, "apps", "v1", "deployments", "app", "web"); err != nil {
			t.Error("namespaced resources must still be restored")
		}
		if _, err := getObj(t, dest, "", "v1", "namespaces", "", "app"); err != nil {
			t.Error("namespace object should still be restored")
		}
	})

	t.Run("excludedResources and label selector", func(t *testing.T) {
		dest := testutil.NewFakeCluster()
		spec := &velerov1.RestoreSpec{
			BackupName:         "b1",
			ExcludedNamespaces: []string{"kube-system"},
			ExcludedResources:  []string{"services"},
			LabelSelector:      &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
		}
		if _, err := Run(context.Background(), logger(), dest, spec, bytes.NewReader(archive), Options{}); err != nil {
			t.Fatal(err)
		}
		if _, err := getObj(t, dest, "apps", "v1", "deployments", "app", "web"); err != nil {
			t.Error("web deployment should be restored")
		}
		if _, err := getObj(t, dest, "apps", "v1", "deployments", "app", "api"); !apierrors.IsNotFound(err) {
			t.Error("api deployment should be filtered by label selector")
		}
		if _, err := getObj(t, dest, "", "v1", "services", "app", "svc"); !apierrors.IsNotFound(err) {
			t.Error("service should be excluded by excludedResources")
		}
	})

	t.Run("includedResources", func(t *testing.T) {
		dest := testutil.NewFakeCluster()
		spec := &velerov1.RestoreSpec{BackupName: "b1", IncludedResources: []string{"deployments"}}
		if _, err := Run(context.Background(), logger(), dest, spec, bytes.NewReader(archive), Options{}); err != nil {
			t.Fatal(err)
		}
		if _, err := getObj(t, dest, "apps", "v1", "deployments", "app", "web"); err != nil {
			t.Error("deployment should be restored")
		}
		if _, err := getObj(t, dest, "", "v1", "services", "app", "svc"); !apierrors.IsNotFound(err) {
			t.Error("service should not be restored when only deployments are included")
		}
		if _, err := getObj(t, dest, "rbac.authorization.k8s.io", "v1", "clusterroles", "", "app-admin"); !apierrors.IsNotFound(err) {
			t.Error("clusterrole should not be restored when only deployments are included")
		}
		// Namespace is auto-created so the deployment can be restored.
		if _, err := getObj(t, dest, "", "v1", "namespaces", "", "app"); err != nil {
			t.Error("target namespace should be auto-created")
		}
	})
}

func TestRestoreRejectsInvalidArchives(t *testing.T) {
	spec := &velerov1.RestoreSpec{BackupName: "b1"}
	if _, err := Run(context.Background(), logger(), testutil.NewFakeCluster(), spec, bytes.NewReader([]byte("not a tar.gz")), Options{}); err == nil {
		t.Error("expected error for garbage archive")
	}
	archive := buildArchive(t, "2.0.0", map[string]obj{
		"resources/configmaps/namespaces/app/cfg.json": makeObj("v1", "ConfigMap", "app", "cfg", nil),
	})
	if _, err := Run(context.Background(), logger(), testutil.NewFakeCluster(), spec, bytes.NewReader(archive), Options{}); err == nil {
		t.Error("expected error for unsupported archive version")
	}
	// Empty but valid archive restores nothing without error.
	empty := buildArchive(t, "1.1.0", map[string]obj{})
	res, err := Run(context.Background(), logger(), testutil.NewFakeCluster(), spec, bytes.NewReader(empty), Options{})
	if err != nil {
		t.Fatalf("empty archive should be valid: %v", err)
	}
	if res.TotalItems != 0 || res.ItemsRestored != 0 {
		t.Errorf("empty archive stats = %+v", res)
	}
}

func TestRestoreCRDWaitsForEstablished(t *testing.T) {
	entries := map[string]obj{
		"resources/customresourcedefinitions.apiextensions.k8s.io/cluster/widgets.example.com.json": makeObj(
			"apiextensions.k8s.io/v1", "CustomResourceDefinition", "", "widgets.example.com", func(o obj) {
				o["spec"] = obj{"group": "example.com", "names": obj{"plural": "widgets", "kind": "Widget"}, "scope": "Namespaced"}
			}),
	}
	dest := testutil.NewFakeCluster()
	spec := &velerov1.RestoreSpec{BackupName: "b1"}
	res, err := Run(context.Background(), logger(), dest, spec, bytes.NewReader(buildArchive(t, "1.1.0", entries)), Options{
		CRDEstablishTimeout: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(res.Errors) == 0 {
		t.Fatal("expected CRD not-established error because the fake CRD has no Established condition")
	}
	if want := fmt.Sprintf("CRD %q was created but is not established", "widgets.example.com"); !strings.Contains(res.Errors[0], want) {
		t.Errorf("unexpected error: %v", res.Errors)
	}
}
