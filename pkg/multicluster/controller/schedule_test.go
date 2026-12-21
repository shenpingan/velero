package controller

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	mc "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
)

func TestScheduleDueRetryPauseAndResume(t *testing.T) {
	ctx := context.Background()
	s := mc.Schedule{
		TypeMeta:   metav1.TypeMeta{APIVersion: mc.SchemeGroupVersion.String(), Kind: "Schedule"},
		ObjectMeta: metav1.ObjectMeta{Name: "daily", Namespace: "velero", Generation: 1, UID: "schedule-id", CreationTimestamp: metav1.NewTime(fixedNow().Add(-time.Minute))},
		Spec:       mc.ScheduleSpec{Schedule: "0 18 * * *", Timezone: "Asia/Shanghai", Template: mc.BackupSpec{Cluster: "a"}},
	}
	m, err := mc.ToUnstructuredMap(s)
	if err != nil {
		t.Fatal(err)
	}
	u := &unstructured.Unstructured{Object: m}
	c, d := newTestController(t, []runtime.Object{u}, nil, nil, nil)
	for range 2 {
		// The second invocation sees the old status, like a restart after Create.
		if err := c.reconcileSchedule(ctx, u.DeepCopy()); err != nil {
			t.Fatal(err)
		}
	}
	ri := d.Resource(mc.ScheduleGVR).Namespace("velero")
	read := func() *unstructured.Unstructured {
		t.Helper()
		obj, err := ri.Get(ctx, "daily", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err = mc.FromUnstructuredMap(obj.Object, &s); err != nil {
			t.Fatal(err)
		}
		return obj
	}
	obj := read()
	if s.Status.LastBackup == nil || !s.Status.LastBackup.Time.Equal(fixedNow()) || !s.Status.NextRun.Time.Equal(fixedNow().Add(24*time.Hour)) {
		t.Fatalf("incorrect cron: %+v", s.Status)
	}
	for i, paused := range []bool{true, false} {
		c.now = func() time.Time { return fixedNow().Add(time.Duration(i+1) * 25 * time.Hour) }
		if err := unstructured.SetNestedField(obj.Object, paused, "spec", "paused"); err != nil {
			t.Fatal(err)
		}
		obj.SetGeneration(int64(i + 2))
		if err := c.reconcileSchedule(ctx, obj); err != nil {
			t.Fatal(err)
		}
		obj = read()
		if paused && s.Status.Phase != "Paused" || !paused && (s.Status.NextRun == nil || !s.Status.NextRun.After(c.now())) {
			t.Fatalf("pause/resume: %+v", s.Status)
		}
	}
	backups, err := d.Resource(mc.BackupGVR).Namespace("velero").List(ctx, metav1.ListOptions{})
	if err != nil || len(backups.Items) != 1 || backups.Items[0].GetLabels()[mc.ScheduleUIDLabel] != "schedule-id" {
		t.Fatalf("scheduled backups: %+v %v", backups, err)
	}
}
