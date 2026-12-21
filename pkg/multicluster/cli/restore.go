package cli

import (
	"context"
	"errors"
	"fmt"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"
	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	mcv1alpha1 "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
	"github.com/velero-io/velero/pkg/multicluster/storage"
)

// restoreView is the API-agnostic view of a restore request.
type restoreView struct {
	Object          *unstructured.Unstructured
	API             string // apiMC or apiVelero
	Name            string
	Namespace       string
	Cluster         string
	StoragePrefix   string // request-level override (spec.storagePrefix or annotation)
	StorageLocation string // request-level annotation override (velero.io/v1 only)
	Spec            velerov1.RestoreSpec
	Status          velerov1.RestoreStatus
	Created         metav1.Time
}

func restoreViewFromUnstructured(u *unstructured.Unstructured, api string) (*restoreView, error) {
	v := &restoreView{
		Object: u, API: api,
		Name:      u.GetName(),
		Namespace: u.GetNamespace(),
		Created:   u.GetCreationTimestamp(),
	}
	if api == apiMC {
		r := &mcv1alpha1.Restore{}
		if err := mcv1alpha1.FromUnstructuredMap(u.Object, r); err != nil {
			return nil, fmt.Errorf("decode mc.velero.io Restore %s/%s: %w", v.Namespace, v.Name, err)
		}
		v.Cluster = mcv1alpha1.ClusterName(u)
		v.StoragePrefix = r.Spec.StoragePrefix
		v.Spec = r.Spec.RestoreSpec
		if ref, e := mcv1alpha1.ArchiveOf(u); e == nil && ref.Name != "" {
			v.Spec.BackupName = ref.Name
		}
		v.Status = r.Status.RestoreStatus
		return v, nil
	}
	r := &velerov1.Restore{}
	if err := mcv1alpha1.FromUnstructuredMap(u.Object, r); err != nil {
		return nil, fmt.Errorf("decode velero.io Restore %s/%s: %w", v.Namespace, v.Name, err)
	}
	v.Cluster = r.Annotations[mcv1alpha1.AnnotationCluster]
	v.StoragePrefix = r.Annotations[mcv1alpha1.AnnotationStoragePrefix]
	v.StorageLocation = r.Annotations[mcv1alpha1.AnnotationStorageLocation]
	v.Spec = r.Spec
	v.Status = r.Status
	return v, nil
}

func (a *App) getRestore(ctx context.Context, name string) (*restoreView, error) {
	u, err := mcv1alpha1.Lookup(ctx, a.dyn, a.Namespace, "restores", name, a.api)
	if err != nil {
		return nil, err
	}
	return restoreViewFromUnstructured(u, u.GroupVersionKind().Group)
}

func (a *App) newRestoreCommand() *cobra.Command {
	cmd := group("restore", "Create and manage multi-cluster restores")
	cmd.PersistentFlags().StringVar(&a.api, "api", "", "Select mc.velero.io or velero.io")
	cmd.PersistentPreRunE = func(cmd *cobra.Command, args []string) error {
		if a.api != "" && a.api != apiMC && a.api != apiVelero {
			return fmt.Errorf("%w: invalid --api", errUsage)
		}
		return nil
	}
	table := func(items []*unstructured.Unstructured) error {
		var rows []*restoreView
		for _, u := range items {
			row, err := restoreViewFromUnstructured(u, u.GroupVersionKind().Group)
			if err != nil {
				return err
			}
			rows = append(rows, row)
		}
		a.printRestoreTable(rows)
		return nil
	}
	logs := a.newRestoreLogsCommand()
	logs.Flags().BoolVar(&a.direct, "direct-s3", false, "Read legacy logs directly from S3")
	cmd.AddCommand(a.newRestoreCreateCommand(), a.queryCommand("restore", false, table), a.queryCommand("restore", true, table), a.updateCommand("restore"), a.newRestoreDescribeCommand(), logs, a.deleteCommand("restore"))
	return cmd
}

type restoreCreateOptions struct {
	name                          string
	cluster                       string
	backupName                    string
	schedule, sourceAPI, location string
	storagePrefix                 string
	namespaceMappings             []string
	existingResourcePolicy        string
	includedNamespaces            []string
	excludedNamespaces            []string
	includedResources             []string
	excludedResources             []string
	selector                      string
	includeClusterResources       bool
	includeClusterResourcesSet    bool
	preserveNodePorts             bool
	preserveNodePortsSet          bool
	veleroAPI                     bool
	wait                          bool
	timeout                       time.Duration
}

func (a *App) newRestoreCreateCommand() *cobra.Command {
	o := &restoreCreateOptions{}
	cmd := &cobra.Command{
		Use:   "create NAME",
		Short: "Restore a backup into a sub cluster",
		Example: `  velero-mcctl restore create prod-a-restore --cluster prod-a --from-backup prod-a-daily --wait
  velero-mcctl restore create prod-b-restore --cluster prod-b --from-schedule daily --wait`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			o.name = args[0]
			o.includeClusterResourcesSet = cmd.Flags().Changed("include-cluster-resources")
			o.preserveNodePortsSet = cmd.Flags().Changed("preserve-nodeports")
			if err := a.ensureClients(); err != nil {
				return err
			}
			return a.runRestoreCreate(cmd.Context(), o)
		},
	}
	f := cmd.Flags()
	f.StringVar(&o.cluster, "cluster", "", "Destination cluster; defaults to the backup source.")
	f.StringVar(&o.schedule, "from-schedule", "", "Restore the most recent successful backup in this schedule")
	f.StringVar(&o.sourceAPI, "source-api", "", "Select the source backup API")
	f.StringVar(&o.location, "storage-location", "", "Source storage location for an unindexed backup")
	f.StringVar(&o.backupName, "from-backup", "", "Backup to restore from.")
	f.StringVar(&o.storagePrefix, "storage-prefix", "", "Source directory for legacy backups without a pinned storage location.")
	f.StringArrayVar(&o.namespaceMappings, "namespace-mappings", nil, "Namespace mappings in the form src1:dst1,src2:dst2.")
	f.StringVar(&o.existingResourcePolicy, "existing-resource-policy", "", "How to handle existing resources: none (skip, default) or update.")
	f.StringSliceVar(&o.includedNamespaces, "include-namespaces", nil, "Namespaces to include in the restore (comma separated, '*' for all).")
	f.StringSliceVar(&o.excludedNamespaces, "exclude-namespaces", nil, "Namespaces to exclude from the restore (comma separated).")
	f.StringSliceVar(&o.includedResources, "include-resources", nil, "Resources to include, formatted as resource.group (comma separated).")
	f.StringSliceVar(&o.excludedResources, "exclude-resources", nil, "Resources to exclude, formatted as resource.group (comma separated).")
	f.StringVarP(&o.selector, "selector", "l", "", "Only restore resources matching this label selector (k1=v1,k2=v2).")
	f.BoolVar(&o.includeClusterResources, "include-cluster-resources", true, "Include cluster-scoped resources (set --include-cluster-resources=false to exclude).")
	f.BoolVar(&o.preserveNodePorts, "preserve-nodeports", false, "Preserve NodePorts from the backup when restoring Services.")
	f.BoolVar(&o.veleroAPI, "velero-api", false, "Create a velero.io/v1 Restore annotated with mc.velero.io/cluster instead of a native mc.velero.io Restore.")
	f.BoolVarP(&o.wait, "wait", "w", false, "Wait for the restore to reach a terminal phase.")
	f.DurationVar(&o.timeout, "timeout", 0, "Timeout for --wait (0 waits until the restore finishes).")
	return cmd
}

func (o *restoreCreateOptions) buildSpec() (velerov1.RestoreSpec, error) {
	spec := velerov1.RestoreSpec{
		BackupName:         o.backupName,
		IncludedNamespaces: o.includedNamespaces,
		ExcludedNamespaces: o.excludedNamespaces,
		IncludedResources:  o.includedResources,
		ExcludedResources:  o.excludedResources,
	}
	if len(o.namespaceMappings) > 0 {
		m, err := parseNamespaceMappings(o.namespaceMappings)
		if err != nil {
			return spec, err
		}
		if len(m) > 0 {
			spec.NamespaceMapping = m
		}
	}
	switch o.existingResourcePolicy {
	case "", "none", "update":
		spec.ExistingResourcePolicy = velerov1.ResourcePolicyType(o.existingResourcePolicy)
	default:
		return spec, fmt.Errorf("invalid --existing-resource-policy %q: must be none or update", o.existingResourcePolicy)
	}
	if o.selector != "" {
		matchLabels, err := parseMatchLabels(o.selector)
		if err != nil {
			return spec, err
		}
		spec.LabelSelector = &metav1.LabelSelector{MatchLabels: matchLabels}
	}
	if o.includeClusterResourcesSet {
		v := o.includeClusterResources
		spec.IncludeClusterResources = &v
	}
	if o.preserveNodePortsSet {
		v := o.preserveNodePorts
		spec.PreserveNodePorts = &v
	}
	return spec, nil
}

func (a *App) runRestoreCreate(ctx context.Context, o *restoreCreateOptions) error {
	if (o.backupName == "") == (o.schedule == "") {
		return fmt.Errorf("%w: specify exactly one of --from-backup and --from-schedule", errUsage)
	}
	if err := storage.ValidateName("restore", o.name); err != nil {
		return err
	}
	var source *unstructured.Unstructured
	var err error
	if o.schedule != "" {
		if o.sourceAPI != "" && o.sourceAPI != apiMC {
			return fmt.Errorf("%w: schedules produce native backups", errUsage)
		}
		source, err = mcv1alpha1.Latest(ctx, a.dyn, a.Namespace, o.schedule, time.Now())
	} else {
		if err = storage.ValidateName("backup", o.backupName); err != nil {
			return err
		}
		source, err = mcv1alpha1.Lookup(ctx, a.dyn, a.Namespace, "backups", o.backupName, o.sourceAPI)
	}
	if err != nil && !(apierrors.IsNotFound(err) && o.cluster != "" && o.schedule == "") {
		return err
	}
	ann := map[string]string{}
	if source != nil {
		if ref, e := mcv1alpha1.ArchiveOf(source); e != nil {
			return e
		} else if ref.UID != "" && (o.storagePrefix != "" || o.location != "") {
			return fmt.Errorf("%w: indexed backups retain their source location, omit --storage-prefix and --storage-location", errUsage)
		}
		o.backupName = source.GetName()
		ann[mcv1alpha1.SourceUIDAnnotation] = string(source.GetUID())
		ann[mcv1alpha1.SourceAPIAnnotation] = source.GroupVersionKind().Group
		if o.cluster == "" {
			o.cluster = mcv1alpha1.ClusterName(source)
			if ref, err := mcv1alpha1.ArchiveOf(source); err != nil {
				return err
			} else if ref.Cluster != "" {
				o.cluster = ref.Cluster
			}
		}
	}
	if o.schedule != "" {
		ann[mcv1alpha1.ScheduleNameAnnotation] = o.schedule
	}
	if o.location != "" {
		ann[mcv1alpha1.AnnotationStorageLocation] = o.location
	}
	if o.cluster == "" {
		return errors.New("cannot resolve source cluster")
	}
	spec, err := o.buildSpec()
	if err != nil {
		return err
	}

	var created *unstructured.Unstructured
	if o.veleroAPI && a.api == apiMC {
		return fmt.Errorf("%w: conflicting API flags", errUsage)
	}
	if o.veleroAPI || a.api == apiVelero {
		for k, v := range compatAnnotations(o.cluster, o.storagePrefix) {
			ann[k] = v
		}
		obj := &velerov1.Restore{
			TypeMeta: metav1.TypeMeta{APIVersion: velerov1.SchemeGroupVersion.String(), Kind: "Restore"},
			ObjectMeta: metav1.ObjectMeta{
				Name:        o.name,
				Namespace:   a.Namespace,
				Annotations: ann,
			},
			Spec: spec,
		}
		u, err := toUnstructured(obj)
		if err != nil {
			return err
		}
		if created, err = a.dyn.Resource(restoresGVR).Namespace(a.Namespace).Create(ctx, u, metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("create velero.io/v1 Restore %q: %w", o.name, err)
		}
		fmt.Fprintf(a.Out, "Restore %q created (api velero.io/v1, cluster %s, backup %s)\n", o.name, o.cluster, o.backupName)
	} else {
		obj := &mcv1alpha1.Restore{
			TypeMeta:   metav1.TypeMeta{APIVersion: mcv1alpha1.SchemeGroupVersion.String(), Kind: mcv1alpha1.KindRestore},
			ObjectMeta: metav1.ObjectMeta{Name: o.name, Namespace: a.Namespace, Annotations: ann},
			Spec: mcv1alpha1.RestoreSpec{
				Cluster:       o.cluster,
				StoragePrefix: o.storagePrefix,
				RestoreSpec:   spec,
			},
		}
		u, err := toUnstructured(obj)
		if err != nil {
			return err
		}
		if created, err = a.dyn.Resource(mcRestoresGVR).Namespace(a.Namespace).Create(ctx, u, metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("create mc.velero.io Restore %q: %w", o.name, err)
		}
		fmt.Fprintf(a.Out, "Restore %q created (api mc.velero.io/v1alpha1, cluster %s, backup %s)\n", o.name, o.cluster, o.backupName)
	}

	if len(spec.IncludedNamespaces)+len(spec.ExcludedNamespaces) > 0 {
		fmt.Fprintf(a.Out, "Include cluster-scoped resources: %t\n", spec.IncludeClusterResources == nil || *spec.IncludeClusterResources)
	}
	if o.wait {
		return a.waitRequest(ctx, "Restore", created.GroupVersionKind().Group, o.name, created.GetUID(), o.timeout)
	}
	return nil
}

func (a *App) printRestoreTable(views []*restoreView) {
	w := tabwriter.NewWriter(a.Out, 0, 0, 3, ' ', 0)
	fmt.Fprintln(w, "NAME\tAPI\tCLUSTER\tBACKUP\tPHASE\tERRORS\tWARNINGS\tSTARTED\tCOMPLETED")
	for _, v := range views {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%d\t%d\t%s\t%s\n",
			v.Name, v.API, v.Cluster, v.Spec.BackupName, phaseOrNew(string(v.Status.Phase)),
			v.Status.Errors, v.Status.Warnings,
			formatTime(v.Status.StartTimestamp), formatTime(v.Status.CompletionTimestamp))
	}
	w.Flush()
}

func (a *App) newRestoreDescribeCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "describe NAME",
		Short: "Show details of a restore",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := a.ensureClients(); err != nil {
				return err
			}
			v, err := a.getRestore(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			a.describeRestore(v)
			return nil
		},
	}
}

func (a *App) describeRestore(v *restoreView) {
	w := tabwriter.NewWriter(a.Out, 0, 0, 3, ' ', 0)
	fmt.Fprintf(w, "Name:\t%s\n", v.Name)
	fmt.Fprintf(w, "Namespace:\t%s\n", v.Namespace)
	fmt.Fprintf(w, "API:\t%s\n", fullAPIVersion(v.API))
	fmt.Fprintf(w, "Cluster:\t%s\n", v.Cluster)
	fmt.Fprintf(w, "Backup:\t%s\n", v.Spec.BackupName)
	include := v.Spec.IncludeClusterResources == nil || *v.Spec.IncludeClusterResources
	fmt.Fprintf(w, "IncludeClusterResources:\t%t\n", include)
	if ref, err := mcv1alpha1.ArchiveOf(v.Object); err == nil && ref.Location != "" {
		fmt.Fprintf(w, "SourceCluster:\t%s\n", ref.Cluster)
		fmt.Fprintf(w, "ArchiveLocation:\t%s\n", ref.Location)
		if ref.ObjectKey != "" {
			fmt.Fprintf(w, "Archive:\ts3://%s/%s\n", ref.Bucket, ref.ObjectKey)
		}
	}
	if v.StoragePrefix != "" {
		fmt.Fprintf(w, "StoragePrefix:\t%s\n", v.StoragePrefix)
	}
	if v.StorageLocation != "" {
		fmt.Fprintf(w, "StorageLocation:\t%s\n", v.StorageLocation)
	}
	if v.Spec.ExistingResourcePolicy != "" {
		fmt.Fprintf(w, "ExistingResourcePolicy:\t%s\n", v.Spec.ExistingResourcePolicy)
	}
	fmt.Fprintf(w, "Phase:\t%s\n", phaseOrNew(string(v.Status.Phase)))
	fmt.Fprintf(w, "Started:\t%s\n", formatTime(v.Status.StartTimestamp))
	fmt.Fprintf(w, "Completed:\t%s\n", formatTime(v.Status.CompletionTimestamp))
	fmt.Fprintf(w, "Warnings:\t%d\n", v.Status.Warnings)
	fmt.Fprintf(w, "Errors:\t%d\n", v.Status.Errors)
	if p := v.Status.Progress; p != nil {
		fmt.Fprintf(w, "Progress:\t%d/%d items restored\n", p.ItemsRestored, p.TotalItems)
	}
	if v.Status.FailureReason != "" {
		fmt.Fprintf(w, "FailureReason:\t%s\n", v.Status.FailureReason)
	}
	for i, e := range v.Status.ValidationErrors {
		label := "ValidationErrors:"
		if i > 0 {
			label = ""
		}
		fmt.Fprintf(w, "%s\t%s\n", label, e)
	}
	w.Flush()
}

func (a *App) newRestoreLogsCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "logs NAME",
		Short: "Print the restore log from the master",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := a.ensureClients(); err != nil {
				return err
			}
			ctx := cmd.Context()
			v, err := a.getRestore(ctx, args[0])
			if err != nil {
				return err
			}
			return a.streamRestoreLogs(ctx, v)
		},
	}
}

func (a *App) streamRestoreLogs(ctx context.Context, v *restoreView) error {
	if !a.direct {
		return a.readMasterLogs(ctx, v.Object)
	}
	if v.Object.GetAnnotations()[mcv1alpha1.ArchiveAnnotation] != "" {
		return errors.New("--direct-s3 only supports legacy logs")
	}
	mc, err := a.getManagedCluster(ctx, v.Cluster)
	if err != nil {
		return err
	}
	bsl, err := a.resolveBSL(ctx, v.StorageLocation, mc)
	if err != nil {
		return err
	}
	prefix, err := effectivePrefix(bsl, v.Cluster, mc.Spec.StoragePrefix, v.StoragePrefix)
	if err != nil {
		return err
	}
	store, err := a.objectStore(ctx, bsl)
	if err != nil {
		return fmt.Errorf("storage location %q is not usable: %w", bsl.Name, err)
	}
	key := storage.RestoreLogsKey(prefix, v.Name)
	return streamGzipObject(ctx, store, key, a.Out)
}
