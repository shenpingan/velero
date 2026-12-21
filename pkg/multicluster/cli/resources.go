package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/spf13/cobra"
	velero "github.com/velero-io/velero/pkg/apis/velero/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/yaml"

	mc "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
)

var errPartial = errors.New("task partially failed, see logs")
var errUsage = errors.New("invalid command or arguments")

func group(name, short string) *cobra.Command {
	return &cobra.Command{Use: name, Aliases: []string{name + "s"}, Short: short, RunE: func(cmd *cobra.Command, args []string) error {
		if len(args) == 0 {
			return cmd.Help()
		}
		return fmt.Errorf("%w: unknown %s command %q", errUsage, name, args[0])
	}}
}

func (a *App) output(objects []*unstructured.Unstructured, single bool, format string) error {
	var data any = map[string]any{"apiVersion": "v1", "kind": "List", "items": objects}
	if single {
		data = objects[0]
	}
	switch format {
	case "json":
		enc := json.NewEncoder(a.Out)
		enc.SetIndent("", "  ")
		return enc.Encode(data)
	case "yaml":
		b, err := yaml.Marshal(data)
		if err != nil {
			return err
		}
		_, err = a.Out.Write(b)
		return err
	default:
		return fmt.Errorf("%w: expected -o json or yaml", errUsage)
	}
}

func (a *App) queryCommand(kind string, list bool, table func([]*unstructured.Unstructured) error) *cobra.Command {
	var cluster, schedule, source, format string
	cmd := &cobra.Command{Use: "get [NAME]", Args: cobra.MaximumNArgs(1), Short: "Get one " + kind + " or list all", RunE: func(cmd *cobra.Command, args []string) error {
		if err := a.ensureClients(); err != nil {
			return err
		}
		ctx := cmd.Context()
		objects := []*unstructured.Unstructured{}
		if len(args) > 0 {
			obj, err := mc.Lookup(ctx, a.dyn, a.Namespace, kind+"s", args[0], a.api)
			if err != nil {
				return err
			}
			objects = append(objects, obj)
		} else {
			for _, gv := range []schema.GroupVersion{mc.SchemeGroupVersion, velero.SchemeGroupVersion} {
				if a.api != "" && a.api != gv.Group {
					continue
				}
				items, err := a.dyn.Resource(gv.WithResource(kind+"s")).Namespace(a.Namespace).List(ctx, metav1.ListOptions{})
				if apierrors.IsNotFound(err) {
					continue
				}
				if err != nil {
					return err
				}
				for i := range items.Items {
					u := &items.Items[i]
					if gv.Group == apiVelero && mc.ClusterName(u) == "" {
						continue
					}
					objects = append(objects, u)
				}
			}
		}
		filtered := objects[:0]
		for _, u := range objects {
			if cluster != "" && cluster != mc.ClusterName(u) {
				continue
			}
			if schedule != "" && schedule != u.GetAnnotations()[mc.ScheduleNameAnnotation] && schedule != u.GetLabels()[velero.ScheduleNameLabel] {
				plan, _, _ := unstructured.NestedString(u.Object, "spec", "scheduleName")
				if plan != schedule {
					continue
				}
			}
			if source != "" {
				name, _, _ := unstructured.NestedString(u.Object, "spec", "backupName")
				ref, err := mc.ArchiveOf(u)
				if err != nil {
					return err
				}
				if source != name && source != ref.Name {
					continue
				}
			}
			filtered = append(filtered, u)
		}
		if len(args) > 0 && len(filtered) == 0 {
			return fmt.Errorf("%s %s does not match filters", kind, args[0])
		}
		sort.SliceStable(filtered, func(i, j int) bool { return filtered[i].GetName() < filtered[j].GetName() })
		if format != "" {
			return a.output(filtered, len(args) > 0, format)
		}
		return table(filtered)
	}}
	if list {
		cmd.Use = "list"
		cmd.Args = cobra.NoArgs
		cmd.Short = "List " + kind + "s"
	}
	cmd.Flags().StringVar(&cluster, "cluster", "", "Filter by managed cluster")
	cmd.Flags().StringVarP(&format, "output", "o", "", "json or yaml")
	cmd.Flags().StringVar(&schedule, "schedule", "", "Filter by schedule name")
	if kind == "restore" {
		cmd.Flags().StringVar(&source, "from-backup", "", "Filter by source backup name")
	}
	return cmd
}

func (a *App) updateCommand(kind string) *cobra.Command {
	var labels, notes []string
	var ttl time.Duration
	cmd := &cobra.Command{Use: "update NAME", Short: "Update labels, annotations or backup retention", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		if err := a.ensureClients(); err != nil {
			return err
		}
		ctx := cmd.Context()
		u, err := mc.Lookup(ctx, a.dyn, a.Namespace, kind+"s", args[0], a.api)
		if err != nil {
			return err
		}
		if len(labels)+len(notes) == 0 && !cmd.Flags().Changed("ttl") {
			return fmt.Errorf("%w: supply --label, --annotation or --ttl", errUsage)
		}
		for _, field := range []struct {
			values []string
			name   string
		}{{labels, "labels"}, {notes, "annotations"}} {
			for _, entry := range field.values {
				key, value, ok := strings.Cut(entry, "=")
				if !ok || key == "" || strings.HasPrefix(key, apiMC+"/") || strings.HasPrefix(key, apiVelero+"/") {
					return fmt.Errorf("invalid or reserved metadata field %q", key)
				}
				if err := unstructured.SetNestedField(u.Object, value, "metadata", field.name, key); err != nil {
					return err
				}
			}
		}
		if cmd.Flags().Changed("ttl") {
			ref, err := mc.ArchiveOf(u)
			if err != nil {
				return err
			}
			if ref.UID == "" || ref.UID != u.GetUID() || u.GetAnnotations()[mc.ImportedAnnotation] == "true" {
				return errors.New("retention can only be changed on the original UID-bound backup")
			}
			location, err := a.dyn.Resource(bslsGVR).Namespace(a.Namespace).Get(ctx, ref.Location, metav1.GetOptions{})
			if err != nil {
				return err
			}
			if mode, _, _ := unstructured.NestedString(location.Object, "spec", "accessMode"); mode == "ReadOnly" {
				return fmt.Errorf("storage location %q is ReadOnly", ref.Location)
			}
			if ttl <= 0 {
				return fmt.Errorf("--ttl must be positive")
			}
			phase, _, _ := unstructured.NestedString(u.Object, "status", "phase")
			if phase != "Completed" && phase != "PartiallyFailed" {
				return errors.New("change retention only on committed backups")
			}
			if err := unstructured.SetNestedField(u.Object, ttl.String(), "spec", "ttl"); err != nil {
				return err
			}
		}
		gvr := u.GroupVersionKind().GroupVersion().WithResource(kind + "s")
		if _, err = a.dyn.Resource(gvr).Namespace(a.Namespace).Update(ctx, u, metav1.UpdateOptions{}); err != nil {
			return err
		}
		fmt.Fprintf(a.Out, "%s %q updated (%s)\n", kind, u.GetName(), u.GetAPIVersion())
		return nil
	}}
	cmd.Flags().StringArrayVar(&labels, "label", nil, "Set a label (key=value, repeatable)")
	cmd.Flags().StringArrayVar(&notes, "annotation", nil, "Set an annotation (key=value, repeatable)")
	if kind == "backup" {
		cmd.Flags().DurationVar(&ttl, "ttl", 0, "Retention measured from backup start (e.g. 168h)")
	}
	return cmd
}

func (a *App) deleteCommand(kind string) *cobra.Command {
	var confirm bool
	cmd := &cobra.Command{Use: "delete NAME", Short: "Delete a request; keep stored data and restored resources", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		if !confirm {
			return fmt.Errorf("refusing to delete %s without --confirm", kind)
		}
		if err := a.ensureClients(); err != nil {
			return err
		}
		var u *unstructured.Unstructured
		var err error
		ctx := cmd.Context()
		if kind == "schedule" {
			u, err = a.dyn.Resource(mc.ScheduleGVR).Namespace(a.Namespace).Get(ctx, args[0], metav1.GetOptions{})
		} else {
			u, err = mc.Lookup(ctx, a.dyn, a.Namespace, kind+"s", args[0], a.api)
		}
		if err != nil {
			return err
		}
		phase, _, _ := unstructured.NestedString(u.Object, "status", "phase")
		if phase == "InProgress" || ((phase == "" || phase == "New") && u.GetAnnotations()[mc.ArchiveAnnotation] != "" && u.GetAnnotations()[mc.ImportedAnnotation] != "true") {
			return fmt.Errorf("%s %q still running", kind, u.GetName())
		}
		id, version := u.GetUID(), u.GetResourceVersion()
		gvr := u.GroupVersionKind().GroupVersion().WithResource(kind + "s")
		opts := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &id, ResourceVersion: &version}}
		if err = a.dyn.Resource(gvr).Namespace(a.Namespace).Delete(ctx, u.GetName(), opts); err != nil {
			return err
		}
		fmt.Fprintf(a.Out, "%s %q deleted (%s). Stored backups and restored resources are kept.\n", kind, u.GetName(), u.GetAPIVersion())
		return nil
	}}
	cmd.Flags().BoolVar(&confirm, "confirm", false, "Confirm removal of this record")
	return cmd
}
