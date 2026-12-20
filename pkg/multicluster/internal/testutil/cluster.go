// Package testutil provides fake sub clusters and helpers shared by tests.
package testutil

import (
	"sort"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

type resourceDef struct {
	gvr        schema.GroupVersionResource
	kind       string
	listKind   string
	namespaced bool
	singular   string
	shortNames []string
}

func defaultResourceDefs() []resourceDef {
	core := func(resource, kind, listKind, singular string, namespaced bool, short ...string) resourceDef {
		return resourceDef{
			gvr:        schema.GroupVersionResource{Version: "v1", Resource: resource},
			kind:       kind,
			listKind:   listKind,
			namespaced: namespaced,
			singular:   singular,
			shortNames: short,
		}
	}
	group := func(group, version, resource, kind, listKind, singular string, namespaced bool, short ...string) resourceDef {
		return resourceDef{
			gvr:        schema.GroupVersionResource{Group: group, Version: version, Resource: resource},
			kind:       kind,
			listKind:   listKind,
			namespaced: namespaced,
			singular:   singular,
			shortNames: short,
		}
	}
	return []resourceDef{
		core("namespaces", "Namespace", "NamespaceList", "namespace", false, "ns"),
		core("configmaps", "ConfigMap", "ConfigMapList", "configmap", true, "cm"),
		core("secrets", "Secret", "SecretList", "secret", true),
		core("services", "Service", "ServiceList", "service", true, "svc"),
		core("serviceaccounts", "ServiceAccount", "ServiceAccountList", "serviceaccount", true, "sa"),
		core("pods", "Pod", "PodList", "pod", true, "po"),
		core("persistentvolumeclaims", "PersistentVolumeClaim", "PersistentVolumeClaimList", "persistentvolumeclaim", true, "pvc"),
		core("persistentvolumes", "PersistentVolume", "PersistentVolumeList", "persistentvolume", false, "pv"),
		core("events", "Event", "EventList", "event", true, "ev"),
		group("apps", "v1", "deployments", "Deployment", "DeploymentList", "deployment", true, "deploy"),
		group("apps", "v1", "replicasets", "ReplicaSet", "ReplicaSetList", "replicaset", true, "rs"),
		group("batch", "v1", "jobs", "Job", "JobList", "job", true),
		group("rbac.authorization.k8s.io", "v1", "roles", "Role", "RoleList", "role", true),
		group("rbac.authorization.k8s.io", "v1", "rolebindings", "RoleBinding", "RoleBindingList", "rolebinding", true),
		group("rbac.authorization.k8s.io", "v1", "clusterroles", "ClusterRole", "ClusterRoleList", "clusterrole", false),
		group("rbac.authorization.k8s.io", "v1", "clusterrolebindings", "ClusterRoleBinding", "ClusterRoleBindingList", "clusterrolebinding", false),
		group("events.k8s.io", "v1", "events", "Event", "EventList", "event", true),
	}
}

// FakeCluster is an in-memory sub cluster implementing cluster.Client.
type FakeCluster struct {
	FakeDynamic *dynamicfake.FakeDynamicClient
	resources   []*metav1.APIResourceList
	version     string
}

// NewFakeCluster builds a fake cluster seeded with objects.
func NewFakeCluster(objects ...*unstructured.Unstructured) *FakeCluster {
	defs := defaultResourceDefs()
	gvrToListKind := make(map[schema.GroupVersionResource]string, len(defs))
	byGroupVersion := map[string]*metav1.APIResourceList{}
	for _, d := range defs {
		gvrToListKind[d.gvr] = d.listKind
		gv := d.gvr.GroupVersion().String()
		list, ok := byGroupVersion[gv]
		if !ok {
			list = &metav1.APIResourceList{GroupVersion: gv}
			byGroupVersion[gv] = list
		}
		list.APIResources = append(list.APIResources, metav1.APIResource{
			Name:         d.gvr.Resource,
			SingularName: d.singular,
			Namespaced:   d.namespaced,
			Kind:         d.kind,
			Verbs:        metav1.Verbs{"get", "list", "watch", "create", "update", "patch", "delete"},
			ShortNames:   d.shortNames,
		})
	}
	var resources []*metav1.APIResourceList
	for _, list := range byGroupVersion {
		resources = append(resources, list)
	}
	sort.Slice(resources, func(i, j int) bool { return resources[i].GroupVersion < resources[j].GroupVersion })

	runtimeObjs := make([]runtime.Object, 0, len(objects))
	for _, o := range objects {
		runtimeObjs = append(runtimeObjs, o)
	}
	fakeDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), gvrToListKind, runtimeObjs...)
	return &FakeCluster{FakeDynamic: fakeDyn, resources: resources, version: "v1.31.0-fake"}
}

// ServerVersion implements cluster.Client.
func (f *FakeCluster) ServerVersion() (string, error) { return f.version, nil }

// Discovery implements cluster.Client.
func (f *FakeCluster) Discovery() ([]*metav1.APIResourceList, []string, error) {
	return f.resources, nil, nil
}

// Dynamic implements cluster.Client.
func (f *FakeCluster) Dynamic() dynamic.Interface { return f.FakeDynamic }

// Obj builds an unstructured object for test fixtures.
func Obj(apiVersion, kind, namespace, name string, mutate func(map[string]interface{})) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": apiVersion,
		"kind":       kind,
	}}
	u.SetName(name)
	if namespace != "" {
		u.SetNamespace(namespace)
	}
	if mutate != nil {
		mutate(u.Object)
	}
	return u
}
