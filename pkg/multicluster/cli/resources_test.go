package cli

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	mc "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
)

func TestAPISelectionAndWaitIdentity(t *testing.T) {
	for _, kind := range []string{"backup", "restore"} {
		t.Run(kind, func(t *testing.T) {
			a := rawMCBackup("task", "a", map[string]any{"phase": "Completed"})
			b := rawVeleroBackup("task", map[string]any{mc.AnnotationCluster: "b"})
			name := "Backup"
			if kind == "restore" {
				a = rawMCRestore("task", "a", "point", "", map[string]any{"phase": "Completed"})
				b.SetKind("Restore")
				name = "Restore"
			}
			a.SetUID("native")
			b.SetUID("compat")
			b.Object["status"] = map[string]any{"phase": "PartiallyFailed"}
			ta := newTestApp(t, []runtime.Object{a, b}, nil)
			for _, sub := range []string{"get", "describe", "logs", "update", "delete"} {
				args := []string{kind, sub, "task"}
				if sub == "delete" {
					args = append(args, "--confirm")
				}
				if err := ta.run(args...); err == nil || !strings.Contains(err.Error(), "ambiguous") {
					t.Fatalf("%v: %v", args, err)
				}
			}
			if err := ta.app.waitRequest(context.Background(), name, apiVelero, "task", "compat", time.Second); !errors.Is(err, errPartial) {
				t.Fatalf("partial result: %v", err)
			}
			if err := ta.app.waitRequest(context.Background(), name, apiMC, "task", "old-uid", time.Second); err == nil || !strings.Contains(err.Error(), "replaced") {
				t.Fatalf("replacement: %v", err)
			}
			if err := ta.run(kind, "update", "task", "--label", "team=test", "--api", apiMC); err != nil {
				t.Fatal(err)
			}
			ta.resetBuffers()
			if err := ta.run(kind, "list", "--cluster", "a", "-o", "json"); err != nil {
				t.Fatal(err)
			}
			var list unstructured.UnstructuredList
			if err := json.Unmarshal(ta.out.Bytes(), &list); err != nil || len(list.Items) != 1 || list.Items[0].GetLabels()["team"] != "test" {
				t.Fatalf("list: %s (%v)", ta.out, err)
			}
			if err := ta.run(kind, "delete", "task", "--api", apiVelero, "--confirm"); err != nil {
				t.Fatal(err)
			}
			if err := ta.app.waitRequest(context.Background(), name, apiVelero, "task", "compat", time.Second); err == nil {
				t.Fatal("deleted request passed wait")
			}
			if err := ta.run(kind, "get", "task", "-o", "yaml"); err != nil {
				t.Fatal(err)
			}
			if err := ta.run(kind, "misspelled"); err == nil {
				t.Fatal("unknown verb accepted")
			}
		})
	}
}

func TestScheduleUsesOriginalSourceAndCurrentScheduleUID(t *testing.T) {
	s := &unstructured.Unstructured{Object: map[string]any{"apiVersion": mc.SchemeGroupVersion.String(), "kind": "Schedule", "metadata": map[string]any{"name": "daily", "namespace": "velero", "uid": "current"}, "spec": map[string]any{"template": map[string]any{"cluster": "new-target"}, "schedule": "0 1 * * *"}}}
	objects := []runtime.Object{s}
	for i, row := range []struct{ name, phase, owner, expires string }{
		{"good", "Completed", "current", "2099-01-01T00:00:00Z"},
		{"expired", "Completed", "current", "2020-01-01T00:00:00Z"},
		{"failed", "Failed", "current", "2099-01-01T00:00:00Z"},
		{"old", "Completed", "replaced", "2099-01-01T00:00:00Z"},
	} {
		b := rawMCBackup(row.name, "original", map[string]any{"phase": row.phase, "expiration": row.expires, "completionTimestamp": time.Date(2022, 1, i+1, 0, 0, 0, 0, time.UTC).Format(time.RFC3339)})
		b.SetUID(types.UID(row.name + "-uid"))
		b.SetAnnotations(map[string]string{mc.ScheduleNameAnnotation: "daily"})
		b.SetLabels(map[string]string{mc.ScheduleUIDLabel: row.owner})
		objects = append(objects, b)
	}
	ta := newTestApp(t, objects, nil)
	if err := ta.run("restore", "create", "r", "--from-schedule", "daily"); err != nil {
		t.Fatal(err)
	}
	r, err := ta.app.getRestore(context.Background(), "r")
	if err != nil || r.Cluster != "original" || r.Spec.BackupName != "good" || r.Object.GetAnnotations()[mc.SourceUIDAnnotation] != "good-uid" {
		t.Fatalf("incorrect source: %+v %v", r, err)
	}
	if err := ta.run("schedule", "pause", "daily"); err != nil {
		t.Fatal(err)
	}
	if err := ta.run("schedule", "run", "daily"); err == nil {
		t.Fatal("paused schedule ran")
	}
	if err := ta.run("schedule", "update", "daily", "--timezone", "invalid-zone"); err == nil {
		t.Fatal("invalid timezone accepted")
	}
	if err := ta.run("schedule", "resume", "daily"); err != nil {
		t.Fatal(err)
	}
	if err := ta.run("schedule", "run", "daily"); err != nil {
		t.Fatal(err)
	}
}

func TestLogsFromMasterOnly(t *testing.T) {
	b := rawMCBackup("point", "prod", nil)
	b.SetUID("backup-id")
	ta := newTestApp(t, []runtime.Object{b}, nil)
	for i, part := range []string{"first", "second"} {
		cm := &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "mc-log-backup-id-" + strconv.Itoa(i)}, BinaryData: map[string][]byte{"log.gz": gzipBytes(t, part)}}
		if i == 0 {
			cm.Data = map[string]string{"next": "true"}
		}
		if _, err := ta.app.kube.CoreV1().ConfigMaps("velero").Create(context.Background(), cm, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := ta.run("backup", "logs", "point"); err != nil || ta.out.String() != "firstsecond" {
		t.Fatalf("logs: %q %v", ta.out, err)
	}
}
