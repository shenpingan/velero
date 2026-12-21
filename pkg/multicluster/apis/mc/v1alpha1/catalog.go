package v1alpha1

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	_ "time/tzdata"

	cron "github.com/netresearch/go-cron"
	velero "github.com/velero-io/velero/pkg/apis/velero/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

const (
	ArchiveAnnotation      = GroupName + "/archive"
	SourceAPIAnnotation    = GroupName + "/source-api"
	SourceUIDAnnotation    = GroupName + "/source-uid"
	TargetAnnotation       = GroupName + "/resolved-target"
	ScheduleUIDLabel       = GroupName + "/schedule-uid"
	ScheduleNameAnnotation = GroupName + "/schedule-name"
	ImportedAnnotation     = GroupName + "/imported"
)

// ScheduleGVR identifies native schedules on the management cluster.
var ScheduleGVR = SchemeGroupVersion.WithResource("schedules")

// Archive identifies the immutable source. No credentials are persisted.
type Archive struct {
	Name       string    `json:"name"`
	UID        types.UID `json:"uid,omitempty"`
	API        string    `json:"api"`
	Cluster    string    `json:"cluster"`
	ClusterUID types.UID `json:"clusterUID,omitempty"`
	Location   string    `json:"location"`
	Bucket     string    `json:"bucket"`
	Endpoint   string    `json:"endpoint,omitempty"`
	Prefix     string    `json:"prefix"`
	ObjectKey  string    `json:"objectKey,omitempty"`
	SHA256     string    `json:"sha256,omitempty"`
}

func ArchiveOf(obj metav1.Object) (Archive, error) {
	var ref Archive
	if raw := obj.GetAnnotations()[ArchiveAnnotation]; raw != "" {
		if err := json.Unmarshal([]byte(raw), &ref); err != nil || ref.Name == "" || ref.Cluster == "" || ref.Location == "" || ref.Bucket == "" {
			return Archive{}, fmt.Errorf("invalid archive reference on %q", obj.GetName())
		}
	}
	return ref, nil
}

func ClusterName(u *unstructured.Unstructured) string {
	if u.GroupVersionKind().Group == GroupName {
		name, _, _ := unstructured.NestedString(u.Object, "spec", "cluster")
		if name != "" {
			return name
		}
		return u.GetAnnotations()[TargetAnnotation]
	}
	return u.GetAnnotations()[AnnotationCluster]
}

// Lookup refuses ambiguous names, including for reads used by destructive commands.
func Lookup(ctx context.Context, dyn dynamic.Interface, ns, resource, name, api string) (*unstructured.Unstructured, error) {
	var found *unstructured.Unstructured
	unmanaged := false
	if api != "" && api != GroupName && api != velero.SchemeGroupVersion.Group {
		return nil, fmt.Errorf("invalid API %q", api)
	}
	for _, gv := range []schema.GroupVersion{SchemeGroupVersion, velero.SchemeGroupVersion} {
		if api != "" && gv.Group != api {
			continue
		}
		obj, err := dyn.Resource(gv.WithResource(resource)).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if gv.Group != GroupName && ClusterName(obj) == "" {
			unmanaged = true
			continue
		}
		if found != nil {
			return nil, fmt.Errorf("ambiguous %s %q: %s (cluster %s uid %s), %s (cluster %s uid %s); specify --api or --source-api", resource, name, found.GetAPIVersion(), ClusterName(found), found.GetUID(), obj.GetAPIVersion(), ClusterName(obj), obj.GetUID())
		}
		found = obj
	}
	if found == nil {
		if unmanaged {
			return nil, fmt.Errorf("%s %q is not managed by velero-mc", resource, name)
		}
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: api, Resource: resource}, name)
	}
	return found, nil
}

type Schedule struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata"`
	Spec              ScheduleSpec   `json:"spec"`
	Status            ScheduleStatus `json:"status,omitempty"`
}

type ScheduleSpec struct {
	Schedule string     `json:"schedule"`
	Timezone string     `json:"timezone,omitempty"`
	Paused   bool       `json:"paused,omitempty"`
	Template BackupSpec `json:"template"`
}
type ScheduleStatus struct {
	Phase              string       `json:"phase"`
	Message            string       `json:"message,omitempty"`
	LastBackup         *metav1.Time `json:"lastBackup,omitempty"`
	NextRun            *metav1.Time `json:"nextRun,omitempty"`
	ObservedGeneration int64        `json:"observedGeneration"`
}

func (s ScheduleSpec) Cron() (cron.Schedule, error) {
	if s.Template.Cluster == "" {
		return nil, fmt.Errorf("cluster is required")
	}
	if s.Template.TTL.Duration < 0 {
		return nil, fmt.Errorf("negative ttl")
	}
	tz := s.Timezone
	if tz == "" {
		tz = "UTC"
	}
	if _, err := time.LoadLocation(tz); err != nil {
		return nil, err
	}
	if len(strings.Fields(s.Schedule)) != 5 {
		return nil, fmt.Errorf("expected five cron fields")
	}
	return cron.ParseStandard("CRON_TZ=" + tz + " " + s.Schedule)
}

func (s *Schedule) Backup(name string) *Backup {
	return &Backup{
		TypeMeta:   metav1.TypeMeta{APIVersion: SchemeGroupVersion.String(), Kind: KindBackup},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: s.Namespace, Labels: map[string]string{ScheduleUIDLabel: string(s.UID)}, Annotations: map[string]string{ScheduleNameAnnotation: s.Name}},
		Spec:       s.Spec.Template,
	}
}

// Latest returns only completed points owned by the current schedule UID.
// Discarding expired points here also keeps selection independent of GC.
func Latest(ctx context.Context, dyn dynamic.Interface, ns, name string, now time.Time) (*unstructured.Unstructured, error) {
	s, err := dyn.Resource(ScheduleGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	list, err := dyn.Resource(BackupGVR).Namespace(ns).List(ctx, metav1.ListOptions{LabelSelector: ScheduleUIDLabel + "=" + string(s.GetUID())})
	if err != nil {
		return nil, err
	}
	var latest *unstructured.Unstructured
	var stamp time.Time
	for i := range list.Items {
		obj := &list.Items[i]
		var b Backup
		if err := FromUnstructuredMap(obj.Object, &b); err != nil {
			return nil, err
		}
		if b.DeletionTimestamp != nil || b.Status.Phase != velero.BackupPhaseCompleted || b.Status.CompletionTimestamp == nil || b.Annotations[ScheduleNameAnnotation] != name || b.Status.Expiration != nil && !now.Before(b.Status.Expiration.Time) {
			continue
		}
		if b.Status.CompletionTimestamp.Time.After(stamp) || (latest != nil && b.Status.CompletionTimestamp.Time.Equal(stamp) && b.Name > latest.GetName()) {
			stamp = b.Status.CompletionTimestamp.Time
			latest = obj
		}
	}
	if latest == nil {
		return nil, fmt.Errorf("no completed unexpired backup for schedule %q", name)
	}
	return latest, nil
}
