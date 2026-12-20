package backup

import (
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func deploymentRT(group string) ResourceType {
	return ResourceType{
		GVR:          schema.GroupVersionResource{Group: group, Version: "v1", Resource: "deployments"},
		Kind:         "Deployment",
		SingularName: "deployment",
		Namespaced:   true,
		ShortNames:   []string{"deploy"},
	}
}

func configMapRT() ResourceType {
	return ResourceType{
		GVR:          schema.GroupVersionResource{Version: "v1", Resource: "configmaps"},
		Kind:         "ConfigMap",
		SingularName: "configmap",
		Namespaced:   true,
		ShortNames:   []string{"cm"},
	}
}

func pvcRT() ResourceType {
	return ResourceType{
		GVR:          schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"},
		Kind:         "PersistentVolumeClaim",
		SingularName: "persistentvolumeclaim",
		Namespaced:   true,
		ShortNames:   []string{"pvc"},
	}
}

func pvRT() ResourceType {
	return ResourceType{
		GVR:          schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumes"},
		Kind:         "PersistentVolume",
		SingularName: "persistentvolume",
	}
}

func TestResourceMatcher(t *testing.T) {
	deployApps := deploymentRT("apps")
	deployExt := deploymentRT("extensions")
	cm := configMapRT()

	tests := []struct {
		name     string
		included []string
		excluded []string
		rt       ResourceType
		want     bool
	}{
		{"default includes deployment", nil, nil, deployApps, true},
		{"default includes configmap", nil, nil, cm, true},
		{"pvc always excluded", []string{"persistentvolumeclaims"}, nil, pvcRT(), false},
		{"pv always excluded", []string{"*"}, nil, pvRT(), false},
		{"pvc excluded even when explicitly included", []string{"pvc", "*"}, nil, pvcRT(), false},
		{"short name include", []string{"deploy"}, nil, deployApps, true},
		{"kind include", []string{"Deployment"}, nil, deployApps, true},
		{"singular include", []string{"configmap"}, nil, cm, true},
		{"group qualified include matches", []string{"deployments.apps"}, nil, deployApps, true},
		{"group qualified include does not match other group", []string{"deployments.apps"}, nil, deployExt, false},
		{"unqualified include matches any group", []string{"deployments"}, nil, deployExt, true},
		{"include restricts", []string{"configmaps"}, nil, deployApps, false},
		{"wildcard include", []string{"*"}, nil, deployApps, true},
		{"exclude wins over include", []string{"*"}, []string{"deployments.apps"}, deployApps, false},
		{"exclude other group keeps resource", nil, []string{"deployments.extensions"}, deployApps, true},
		{"exclude short name", nil, []string{"cm"}, cm, false},
		{"exclude everything", nil, []string{"*"}, deployApps, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := NewResourceMatcher(tc.included, tc.excluded)
			if got := m.Allows(tc.rt); got != tc.want {
				t.Errorf("Allows() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestLabelFilter(t *testing.T) {
	f, err := NewLabelFilter(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !f.Empty() || !f.Matches(map[string]string{"a": "b"}) {
		t.Error("nil filter should match everything")
	}

	f, err = NewLabelFilter(&metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !f.Matches(map[string]string{"app": "web", "tier": "front"}) {
		t.Error("expected match")
	}
	if f.Matches(map[string]string{"app": "api"}) {
		t.Error("unexpected match")
	}
	if f.ServerSelector() == "" {
		t.Error("expected non-empty server selector")
	}

	orFilter, err := NewLabelFilter(nil, []*metav1.LabelSelector{
		{MatchLabels: map[string]string{"app": "web"}},
		{MatchLabels: map[string]string{"app": "api"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !orFilter.Matches(map[string]string{"app": "api"}) || !orFilter.Matches(map[string]string{"app": "web"}) {
		t.Error("OR selectors should match either")
	}
	if orFilter.Matches(map[string]string{"app": "db"}) {
		t.Error("OR selectors matched unexpected labels")
	}
	if orFilter.ServerSelector() != "" {
		t.Error("OR selectors cannot be represented as a single server selector")
	}

	if _, err := NewLabelFilter(&metav1.LabelSelector{}, []*metav1.LabelSelector{{}}); err == nil {
		t.Error("expected error when both labelSelector and orLabelSelectors are set")
	}
}

func TestItemPath(t *testing.T) {
	deployApps := deploymentRT("apps")
	got, err := itemPath(deployApps, "default", "web")
	if err != nil || got != "resources/deployments.apps/namespaces/default/web.json" {
		t.Fatalf("namespaced item path = %q, %v", got, err)
	}
	got, err = itemPath(ResourceType{GVR: schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}}, "", "default")
	if err != nil || got != "resources/namespaces/cluster/default.json" {
		t.Fatalf("cluster item path = %q, %v", got, err)
	}
	if _, err := itemPath(deployApps, "default", "../evil"); err == nil {
		t.Error("expected error for path traversal in name")
	}
	if _, err := itemPath(deployApps, "..", "web"); err == nil {
		t.Error("expected error for path traversal in namespace")
	}
	if strings.Contains(got, `\`) {
		t.Errorf("path must use forward slashes: %q", got)
	}
}
