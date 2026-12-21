package cli

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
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

func isRestoreTerminal(phase velerov1.RestorePhase) bool {
	switch phase {
	case velerov1.RestorePhaseCompleted, velerov1.RestorePhasePartiallyFailed,
		velerov1.RestorePhaseFailed, velerov1.RestorePhaseFailedValidation:
		return true
	}
	return false
}

func restoreViewFromUnstructured(u *unstructured.Unstructured, api string) (*restoreView, error) {
	v := &restoreView{
		API:       api,
		Name:      u.GetName(),
		Namespace: u.GetNamespace(),
		Created:   u.GetCreationTimestamp(),
	}
	if api == apiMC {
		r := &mcv1alpha1.Restore{}
		if err := mcv1alpha1.FromUnstructuredMap(u.Object, r); err != nil {
			return nil, fmt.Errorf("decode mc.velero.io Restore %s/%s: %w", v.Namespace, v.Name, err)
		}
		v.Cluster = r.Spec.Cluster
		v.StoragePrefix = r.Spec.StoragePrefix
		v.Spec = r.Spec.RestoreSpec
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

// getRestore looks a Restore up by name in mc.velero.io first, then velero.io.
func (a *App) getRestore(ctx context.Context, name string) (*restoreView, error) {
	u, err := a.dyn.Resource(mcRestoresGVR).Namespace(a.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err == nil {
		return restoreViewFromUnstructured(u, apiMC)
	}
	if !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("get mc.velero.io Restore %q: %w", name, err)
	}

	u, err = a.dyn.Resource(restoresGVR).Namespace(a.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("Restore %q not found in namespace %q", name, a.Namespace)
		}
		return nil, fmt.Errorf("get velero.io Restore %q: %w", name, err)
	}
	v, err := restoreViewFromUnstructured(u, apiVelero)
	if err != nil {
		return nil, err
	}
	if v.Cluster == "" {
		return nil, fmt.Errorf("Restore %q is a velero.io/v1 object without the %s annotation and is not managed by velero-mc", name, mcv1alpha1.AnnotationCluster)
	}
	return v, nil
}

// listRestores lists both mc.velero.io Restores and velero.io Restores that
// carry the mc.velero.io/cluster annotation.
func (a *App) listRestores(ctx context.Context) ([]*restoreView, error) {
	var views []*restoreView

	mcList, err := a.dyn.Resource(mcRestoresGVR).Namespace(a.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("list mc.velero.io Restores: %w", err)
	}
	if mcList != nil {
		for i := range mcList.Items {
			v, err := restoreViewFromUnstructured(&mcList.Items[i], apiMC)
			if err != nil {
				return nil, err
			}
			views = append(views, v)
		}
	}

	v1List, err := a.dyn.Resource(restoresGVR).Namespace(a.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("list velero.io Restores: %w", err)
	}
	if v1List != nil {
		for i := range v1List.Items {
			v, err := restoreViewFromUnstructured(&v1List.Items[i], apiVelero)
			if err != nil {
				return nil, err
			}
			if v.Cluster == "" {
				// Plain velero.io Restore, not managed by velero-mc.
				continue
			}
			views = append(views, v)
		}
	}

	sort.Slice(views, func(i, j int) bool {
		if views[i].Name != views[j].Name {
			return views[i].Name < views[j].Name
		}
		return views[i].API < views[j].API
	})
	return views, nil
}

func (a *App) newRestoreCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "restore",
		Aliases: []string{"restores"},
		Short:   "Create and manage multi-cluster restores",
	}
	cmd.AddCommand(
		a.newRestoreCreateCommand(),
		a.newRestoreGetCommand(),
		a.newRestoreDescribeCommand(),
		a.newRestoreLogsCommand(),
		a.newRestoreDeleteCommand(),
	)
	return cmd
}

type restoreCreateOptions struct {
	name                       string
	cluster                    string
	backupName                 string
	storagePrefix              string
	namespaceMappings          []string
	existingResourcePolicy     string
	includedNamespaces         []string
	excludedNamespaces         []string
	includedResources          []string
	excludedResources          []string
	selector                   string
	includeClusterResources    bool
	includeClusterResourcesSet bool
	preserveNodePorts          bool
	preserveNodePortsSet       bool
	veleroAPI                  bool
	wait                       bool
	timeout                    time.Duration
}

func (a *App) newRestoreCreateCommand() *cobra.Command {
	o := &restoreCreateOptions{}
	cmd := &cobra.Command{
		Use:   "create NAME",
		Short: "Restore a backup into a sub cluster",
		Example: `  velero-mcctl restore create prod-a-restore --cluster prod-a --from-backup prod-a-daily --wait
  velero-mcctl restore create prod-b-restore --cluster prod-b --from-backup prod-a-daily --storage-prefix clusters/prod-a --wait`,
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
	f.StringVar(&o.cluster, "cluster", "", "Target ManagedCluster name (required).")
	f.StringVar(&o.backupName, "from-backup", "", "Backup to restore from (required).")
	f.StringVar(&o.storagePrefix, "storage-prefix", "", "Override the directory the backup is read from (e.g. clusters/prod-a for cross-cluster restores).")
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
	if o.cluster == "" {
		return errors.New("--cluster is required (target ManagedCluster name)")
	}
	if o.backupName == "" {
		return errors.New("--from-backup is required (backup name)")
	}
	if err := storage.ValidateName("restore", o.name); err != nil {
		return err
	}
	if err := storage.ValidateName("backup", o.backupName); err != nil {
		return err
	}
	spec, err := o.buildSpec()
	if err != nil {
		return err
	}

	if o.veleroAPI {
		obj := &velerov1.Restore{
			TypeMeta: metav1.TypeMeta{APIVersion: velerov1.SchemeGroupVersion.String(), Kind: "Restore"},
			ObjectMeta: metav1.ObjectMeta{
				Name:        o.name,
				Namespace:   a.Namespace,
				Annotations: compatAnnotations(o.cluster, o.storagePrefix),
			},
			Spec: spec,
		}
		u, err := toUnstructured(obj)
		if err != nil {
			return err
		}
		if _, err := a.dyn.Resource(restoresGVR).Namespace(a.Namespace).Create(ctx, u, metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("create velero.io/v1 Restore %q: %w", o.name, err)
		}
		fmt.Fprintf(a.Out, "Restore %q created (api velero.io/v1, cluster %s, backup %s)\n", o.name, o.cluster, o.backupName)
	} else {
		obj := &mcv1alpha1.Restore{
			TypeMeta:   metav1.TypeMeta{APIVersion: mcv1alpha1.SchemeGroupVersion.String(), Kind: mcv1alpha1.KindRestore},
			ObjectMeta: metav1.ObjectMeta{Name: o.name, Namespace: a.Namespace},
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
		if _, err := a.dyn.Resource(mcRestoresGVR).Namespace(a.Namespace).Create(ctx, u, metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("create mc.velero.io Restore %q: %w", o.name, err)
		}
		fmt.Fprintf(a.Out, "Restore %q created (api mc.velero.io/v1alpha1, cluster %s, backup %s)\n", o.name, o.cluster, o.backupName)
	}

	if o.wait {
		return a.waitForRestore(ctx, o.name, o.timeout)
	}
	return nil
}

func (a *App) waitForRestore(ctx context.Context, name string, timeout time.Duration) error {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	last := ""
	for {
		v, err := a.getRestore(ctx, name)
		if err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("timed out waiting for Restore %q", name)
			}
			return err
		}
		phase := phaseOrNew(string(v.Status.Phase))
		if phase != last {
			fmt.Fprintf(a.ErrOut, "Restore %q phase: %s\n", name, phase)
			last = phase
		}
		if isRestoreTerminal(v.Status.Phase) {
			switch v.Status.Phase {
			case velerov1.RestorePhaseCompleted:
				return nil
			case velerov1.RestorePhasePartiallyFailed:
				fmt.Fprintf(a.ErrOut, "warning: Restore %q finished PartiallyFailed (errors=%d, see logs)\n", name, v.Status.Errors)
				return nil
			default:
				reason := v.Status.FailureReason
				if reason == "" && len(v.Status.ValidationErrors) > 0 {
					reason = strings.Join(v.Status.ValidationErrors, "; ")
				}
				if reason == "" {
					reason = "no failure reason recorded"
				}
				return fmt.Errorf("Restore %q %s: %s", name, v.Status.Phase, reason)
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("timed out waiting for Restore %q (last phase %q)", name, phase)
		case <-time.After(a.waitInterval):
		}
	}
}

func (a *App) newRestoreGetCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "get [NAME]",
		Short: "List restores (mc.velero.io and annotated velero.io)",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := a.ensureClients(); err != nil {
				return err
			}
			ctx := cmd.Context()
			var views []*restoreView
			if len(args) == 1 {
				v, err := a.getRestore(ctx, args[0])
				if err != nil {
					return err
				}
				views = []*restoreView{v}
			} else {
				var err error
				views, err = a.listRestores(ctx)
				if err != nil {
					return err
				}
			}
			a.printRestoreTable(views)
			return nil
		},
	}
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
		Short: "Print the restore log from object storage",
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

func (a *App) newRestoreDeleteCommand() *cobra.Command {
	var confirm bool
	cmd := &cobra.Command{
		Use:   "delete NAME",
		Short: "Delete a restore request",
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
			if !confirm {
				return fmt.Errorf("refusing to delete Restore %q without --confirm", v.Name)
			}
			gvr := gvrForAPI(v.API, mcRestoresGVR, restoresGVR)
			if err := a.dyn.Resource(gvr).Namespace(a.Namespace).Delete(ctx, v.Name, metav1.DeleteOptions{}); err != nil {
				return fmt.Errorf("delete Restore %q: %w", v.Name, err)
			}
			fmt.Fprintf(a.Out, "Restore %q deleted (api %s).\n", v.Name, fullAPIVersion(v.API))
			return nil
		},
	}
	cmd.Flags().BoolVar(&confirm, "confirm", false, "Confirm deletion of the restore request.")
	return cmd
}
