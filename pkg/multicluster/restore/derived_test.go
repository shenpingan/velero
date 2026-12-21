package restore

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestDerivedAndFinishedWorkloads(t *testing.T) {
	for _, resource := range []string{"pods", "replicasets.apps", "jobs.batch", "deployments.apps"} {
		obj := &unstructured.Unstructured{Object: map[string]any{}}
		item := Item{Object: obj, GroupResource: resource}
		if derivedWorkload(item) {
			t.Fatalf("unexpected exclusion of standalone %s", resource)
		}
		obj.Object["metadata"] = map[string]any{"ownerReferences": []any{map[string]any{"controller": true, "kind": "Owner", "name": "parent", "uid": "abc", "apiVersion": "v1"}}}
		if derivedWorkload(item) != (resource != "deployments.apps") {
			t.Fatalf("wrong controller handling for %s", resource)
		}
		delete(obj.Object, "metadata")
		for _, phase := range []string{"Failed", "Complete", "Suspended"} {
			obj.Object["status"] = map[string]any{"conditions": []any{map[string]any{"type": phase, "status": "True"}}}
			if derivedWorkload(item) != (resource == "jobs.batch" && phase != "Suspended") {
				t.Fatalf("wrong condition handling for %s/%s", resource, phase)
			}
		}
	}
}
