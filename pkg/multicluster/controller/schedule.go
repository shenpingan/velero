package controller

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	mc "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
)

// A short periodic scan keeps the clock independent of informer resyncs.
func (c *Controller) runSchedules(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		list, err := c.dyn.Resource(mc.ScheduleGVR).Namespace(c.opts.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			c.logger.Error("list schedules", "error", err)
		} else {
			for i := range list.Items {
				if err := c.reconcileSchedule(ctx, &list.Items[i]); err != nil {
					c.logger.Error("reconcile schedule", "name", list.Items[i].GetName(), "error", err)
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *Controller) reconcileSchedule(ctx context.Context, obj *unstructured.Unstructured) error {
	var s mc.Schedule
	if err := mc.FromUnstructuredMap(obj.Object, &s); err != nil {
		return err
	}
	if s.DeletionTimestamp != nil {
		return nil
	}
	now := c.now().UTC()
	st := mc.ScheduleStatus{ObservedGeneration: s.Generation, LastBackup: s.Status.LastBackup}
	cron, parseErr := s.Spec.Cron()
	switch {
	case s.Spec.Paused:
		st.Phase = "Paused"
	case parseErr != nil:
		st.Phase = "FailedValidation"
		st.Message = parseErr.Error()
	default:
		st.Phase = "Enabled"
		// Edits and resume apply prospectively. After downtime, coalesce missed
		// executions into one run at the oldest outstanding scheduled instant.
		due := s.Status.NextRun
		if due == nil || s.Status.ObservedGeneration != s.Generation {
			base := now
			if s.Status.ObservedGeneration == 0 && !s.CreationTimestamp.IsZero() {
				base = s.CreationTimestamp.Time
			}
			t := metav1.NewTime(cron.Next(base).UTC())
			due = &t
		}
		if due.IsZero() {
			st.Phase = "FailedValidation"
			st.Message = "no future execution"
			break
		}
		if !now.Before(due.Time) {
			if err := c.submitScheduledBackup(ctx, &s, due.Time); err != nil {
				return err
			}
			st.LastBackup = due
			next := metav1.NewTime(cron.Next(now).UTC())
			due = &next
		}
		st.NextRun = due
	}
	if reflect.DeepEqual(st, s.Status) {
		return nil
	}
	status, err := mc.ToUnstructuredMap(st)
	if err != nil {
		return err
	}
	obj.Object["status"] = status
	_, err = c.dyn.Resource(mc.ScheduleGVR).Namespace(c.opts.Namespace).UpdateStatus(ctx, obj, metav1.UpdateOptions{})
	return err
}

func (c *Controller) submitScheduledBackup(ctx context.Context, s *mc.Schedule, due time.Time) error {
	suffix := fmt.Sprintf("-%s-%s", s.UID, due.UTC().Format("20060102150405"))
	base := s.Name
	if len(base)+len(suffix) > 253 {
		base = strings.TrimRight(base[:253-len(suffix)], ".-")
	}
	obj, err := mc.ToUnstructuredMap(s.Backup(base + suffix))
	if err != nil {
		return err
	}
	ri := c.dyn.Resource(mc.BackupGVR).Namespace(s.Namespace)
	_, err = ri.Create(ctx, &unstructured.Unstructured{Object: obj}, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		existing, getErr := ri.Get(ctx, base+suffix, metav1.GetOptions{})
		if getErr != nil {
			return getErr
		}
		if existing.GetLabels()[mc.ScheduleUIDLabel] == string(s.UID) {
			return nil
		}
	}
	return err
}
