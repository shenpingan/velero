package cli

import (
	"context"
	"fmt"
	"text/tabwriter"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	mc "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
)

func (a *App) newScheduleCommand() *cobra.Command {
	cmd := group("schedule", "Manage recurring backups on the master")
	cmd.AddCommand(a.deleteCommand("schedule"))
	for _, verb := range []string{"get", "list", "create", "update", "pause", "resume", "run"} {
		var cluster, format, cron, tz, location, prefix, selector string
		var ttl, timeout time.Duration
		var wait, includeCluster bool
		var included, excluded, resources, skip []string
		sub := &cobra.Command{Use: verb + " NAME", Args: cobra.ExactArgs(1), Short: verb + " a backup schedule", RunE: func(cmd *cobra.Command, args []string) error {
			if err := a.ensureClients(); err != nil {
				return err
			}
			ctx := cmd.Context()
			ri := a.dyn.Resource(mc.ScheduleGVR).Namespace(a.Namespace)
			var name string
			if len(args) > 0 {
				name = args[0]
			}
			if verb == "list" || verb == "get" {
				return a.showSchedules(ctx, name, cluster, format)
			}
			var s mc.Schedule
			var original *unstructured.Unstructured
			if verb == "create" {
				s.TypeMeta = metav1.TypeMeta{APIVersion: mc.SchemeGroupVersion.String(), Kind: "Schedule"}
				s.Name = name
				s.Namespace = a.Namespace
				s.Spec.Timezone = "UTC"
			} else {
				u, err := ri.Get(ctx, name, metav1.GetOptions{})
				if err != nil {
					return err
				}
				original = u
				if err := mc.FromUnstructuredMap(u.Object, &s); err != nil {
					return err
				}
			}
			if verb == "run" {
				return a.runSchedule(ctx, &s, wait, timeout)
			}
			if verb == "pause" || verb == "resume" {
				s.Spec.Paused = verb == "pause"
			}
			flags := cmd.Flags()
			changed := false
			cmd.LocalNonPersistentFlags().VisitAll(func(f *pflag.Flag) {
				if f.Changed {
					changed = true
				}
			})
			if verb == "update" && !changed {
				return fmt.Errorf("%w: supply a schedule option", errUsage)
			}
			if flags.Changed("schedule") {
				s.Spec.Schedule = cron
			}
			if flags.Changed("timezone") {
				s.Spec.Timezone = tz
			}
			t := &s.Spec.Template
			if flags.Changed("cluster") {
				t.Cluster = cluster
			}
			if flags.Changed("storage-location") {
				t.StorageLocation = location
			}
			if flags.Changed("storage-prefix") {
				t.StoragePrefix = prefix
			}
			if flags.Changed("ttl") {
				t.TTL = metav1.Duration{Duration: ttl}
			}
			if flags.Changed("selector") {
				t.LabelSelector = nil
				if selector != "" {
					labels, err := parseMatchLabels(selector)
					if err != nil {
						return err
					}
					t.LabelSelector = &metav1.LabelSelector{MatchLabels: labels}
				}
			}
			if flags.Changed("include-cluster-resources") {
				t.IncludeClusterResources = &includeCluster
			}
			if flags.Changed("include-namespaces") {
				t.IncludedNamespaces = included
			}
			if flags.Changed("exclude-namespaces") {
				t.ExcludedNamespaces = excluded
			}
			if flags.Changed("include-resources") {
				t.IncludedResources = resources
			}
			if flags.Changed("exclude-resources") {
				t.ExcludedResources = skip
			}
			if _, err := s.Spec.Cron(); err != nil && verb != "pause" {
				return fmt.Errorf("%w: %v", errUsage, err)
			}
			obj, err := toUnstructured(&s)
			if err != nil {
				return err
			}
			if verb == "create" {
				_, err = ri.Create(ctx, obj, metav1.CreateOptions{})
			} else {
				original.Object["spec"] = obj.Object["spec"]
				_, err = ri.Update(ctx, original, metav1.UpdateOptions{})
			}
			if err != nil {
				return err
			}
			fmt.Fprintf(a.Out, "schedule %s: %s accepted\n", name, verb)
			return nil
		}}
		f := sub.Flags()
		switch verb {
		case "get", "list":
			sub.Use = verb
			if verb == "get" {
				sub.Use += " [NAME]"
				sub.Args = cobra.MaximumNArgs(1)
			} else {
				sub.Args = cobra.NoArgs
			}
			f.StringVarP(&format, "output", "o", "", "json or yaml")
			if verb == "list" {
				f.StringVar(&cluster, "cluster", "", "Filter by managed cluster")
			}
		case "run":
			f.BoolVar(&wait, "wait", false, "Wait for the backup to finish")
			f.DurationVar(&timeout, "timeout", 0, "Timeout for --wait")
		case "create", "update":
			f.StringVar(&cluster, "cluster", "", "Managed cluster")
			f.StringVar(&cron, "schedule", "", "Five-field cron expression")
			f.StringVar(&tz, "timezone", "", "Time zone, e.g. Asia/Shanghai (default UTC)")
			f.DurationVar(&ttl, "ttl", 0, "Backup retention")
			f.StringVar(&location, "storage-location", "", "Storage location")
			f.StringVar(&prefix, "storage-prefix", "", "Cluster storage directory")
			f.StringVarP(&selector, "selector", "l", "", "Only back up matching resources (key=value)")
			f.BoolVar(&includeCluster, "include-cluster-resources", true, "Include cluster-scoped resources")
			f.StringSliceVar(&included, "include-namespaces", nil, "Namespaces to include")
			f.StringSliceVar(&excluded, "exclude-namespaces", nil, "Namespaces to exclude")
			f.StringSliceVar(&resources, "include-resources", nil, "Resource names to include")
			f.StringSliceVar(&skip, "exclude-resources", nil, "Resource names to exclude")
		}
		cmd.AddCommand(sub)
	}
	return cmd
}

func (a *App) showSchedules(ctx context.Context, name, cluster, format string) error {
	ri := a.dyn.Resource(mc.ScheduleGVR).Namespace(a.Namespace)
	objects := []*unstructured.Unstructured{}
	if name == "" {
		list, err := ri.List(ctx, metav1.ListOptions{})
		if err != nil {
			return err
		}
		for i := range list.Items {
			u := &list.Items[i]
			c, _, _ := unstructured.NestedString(u.Object, "spec", "template", "cluster")
			if cluster == "" || cluster == c {
				objects = append(objects, u)
			}
		}
	} else {
		obj, err := ri.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		objects = append(objects, obj)
	}
	if format != "" {
		return a.output(objects, name != "", format)
	}
	w := tabwriter.NewWriter(a.Out, 0, 0, 3, ' ', 0)
	fmt.Fprintln(w, "NAME\tCLUSTER\tCRON\tTIMEZONE\tPHASE\tLAST BACKUP\tNEXT RUN\tMESSAGE")
	for _, u := range objects {
		var s mc.Schedule
		if err := mc.FromUnstructuredMap(u.Object, &s); err != nil {
			return err
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", s.Name, s.Spec.Template.Cluster, s.Spec.Schedule, firstNonEmpty(s.Spec.Timezone, "UTC"), phaseOrNew(s.Status.Phase), formatTime(s.Status.LastBackup), formatTime(s.Status.NextRun), s.Status.Message)
	}
	return w.Flush()
}

func (a *App) runSchedule(ctx context.Context, s *mc.Schedule, wait bool, timeout time.Duration) error {
	if s.Spec.Paused {
		return fmt.Errorf("schedule %s is paused", s.Name)
	}
	if _, err := s.Spec.Cron(); err != nil {
		return err
	}
	backup, err := toUnstructured(s.Backup("manual-" + uuid.NewString()))
	if err != nil {
		return err
	}
	created, err := a.dyn.Resource(mcBackupsGVR).Namespace(a.Namespace).Create(ctx, backup, metav1.CreateOptions{})
	if err != nil {
		return err
	}
	fmt.Fprintln(a.Out, created.GetName())
	if wait {
		return a.waitRequest(ctx, "Backup", mc.GroupName, created.GetName(), created.GetUID(), timeout)
	}
	return nil
}
