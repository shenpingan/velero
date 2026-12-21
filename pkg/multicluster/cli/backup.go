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

// backupView is the API-agnostic view of a backup request used by the read
// commands (get, describe, logs, delete).
type backupView struct {
	API             string // apiMC or apiVelero
	Name            string
	Namespace       string
	Cluster         string
	StoragePrefix   string // request-level override (spec.storagePrefix or annotation)
	StorageLocation string // request-level annotation override (velero.io/v1 only)
	Spec            velerov1.BackupSpec
	Status          velerov1.BackupStatus
	Created         metav1.Time
}

func isBackupTerminal(phase velerov1.BackupPhase) bool {
	switch phase {
	case velerov1.BackupPhaseCompleted, velerov1.BackupPhasePartiallyFailed,
		velerov1.BackupPhaseFailed, velerov1.BackupPhaseFailedValidation:
		return true
	}
	return false
}

func backupViewFromUnstructured(u *unstructured.Unstructured, api string) (*backupView, error) {
	v := &backupView{
		API:       api,
		Name:      u.GetName(),
		Namespace: u.GetNamespace(),
		Created:   u.GetCreationTimestamp(),
	}
	if api == apiMC {
		b := &mcv1alpha1.Backup{}
		if err := mcv1alpha1.FromUnstructuredMap(u.Object, b); err != nil {
			return nil, fmt.Errorf("decode mc.velero.io Backup %s/%s: %w", v.Namespace, v.Name, err)
		}
		v.Cluster = b.Spec.Cluster
		v.StoragePrefix = b.Spec.StoragePrefix
		v.Spec = b.Spec.BackupSpec
		v.Status = b.Status.BackupStatus
		return v, nil
	}
	b := &velerov1.Backup{}
	if err := mcv1alpha1.FromUnstructuredMap(u.Object, b); err != nil {
		return nil, fmt.Errorf("decode velero.io Backup %s/%s: %w", v.Namespace, v.Name, err)
	}
	v.Cluster = b.Annotations[mcv1alpha1.AnnotationCluster]
	v.StoragePrefix = b.Annotations[mcv1alpha1.AnnotationStoragePrefix]
	v.StorageLocation = b.Annotations[mcv1alpha1.AnnotationStorageLocation]
	v.Spec = b.Spec
	v.Status = b.Status
	return v, nil
}

// getBackup looks a Backup up by name in mc.velero.io first, then velero.io.
func (a *App) getBackup(ctx context.Context, name string) (*backupView, error) {
	u, err := a.dyn.Resource(mcBackupsGVR).Namespace(a.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err == nil {
		return backupViewFromUnstructured(u, apiMC)
	}
	if !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("get mc.velero.io Backup %q: %w", name, err)
	}

	u, err = a.dyn.Resource(backupsGVR).Namespace(a.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("Backup %q not found in namespace %q", name, a.Namespace)
		}
		return nil, fmt.Errorf("get velero.io Backup %q: %w", name, err)
	}
	v, err := backupViewFromUnstructured(u, apiVelero)
	if err != nil {
		return nil, err
	}
	if v.Cluster == "" {
		return nil, fmt.Errorf("Backup %q is a velero.io/v1 object without the %s annotation and is not managed by velero-mc", name, mcv1alpha1.AnnotationCluster)
	}
	return v, nil
}

// listBackups lists both mc.velero.io Backups and velero.io Backups that carry
// the mc.velero.io/cluster annotation.
func (a *App) listBackups(ctx context.Context) ([]*backupView, error) {
	var views []*backupView

	mcList, err := a.dyn.Resource(mcBackupsGVR).Namespace(a.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("list mc.velero.io Backups: %w", err)
	}
	if mcList != nil {
		for i := range mcList.Items {
			v, err := backupViewFromUnstructured(&mcList.Items[i], apiMC)
			if err != nil {
				return nil, err
			}
			views = append(views, v)
		}
	}

	v1List, err := a.dyn.Resource(backupsGVR).Namespace(a.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("list velero.io Backups: %w", err)
	}
	if v1List != nil {
		for i := range v1List.Items {
			v, err := backupViewFromUnstructured(&v1List.Items[i], apiVelero)
			if err != nil {
				return nil, err
			}
			if v.Cluster == "" {
				// Plain velero.io Backup, not managed by velero-mc.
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

func (a *App) newBackupCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "backup",
		Aliases: []string{"backups"},
		Short:   "Create and manage multi-cluster backups",
	}
	cmd.AddCommand(
		a.newBackupCreateCommand(),
		a.newBackupGetCommand(),
		a.newBackupDescribeCommand(),
		a.newBackupLogsCommand(),
		a.newBackupDeleteCommand(),
	)
	return cmd
}

type backupCreateOptions struct {
	name                       string
	cluster                    string
	storagePrefix              string
	storageLocation            string
	ttl                        time.Duration
	includedNamespaces         []string
	excludedNamespaces         []string
	includedResources          []string
	excludedResources          []string
	selector                   string
	includeClusterResources    bool
	includeClusterResourcesSet bool
	veleroAPI                  bool
	wait                       bool
	timeout                    time.Duration
}

func (a *App) newBackupCreateCommand() *cobra.Command {
	o := &backupCreateOptions{}
	cmd := &cobra.Command{
		Use:   "create NAME",
		Short: "Create a backup of a sub cluster",
		Example: `  velero-mcctl backup create prod-a-daily --cluster prod-a --include-namespaces app --wait
  velero-mcctl backup create prod-a-daily --cluster prod-a --velero-api --wait`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			o.name = args[0]
			o.includeClusterResourcesSet = cmd.Flags().Changed("include-cluster-resources")
			if err := a.ensureClients(); err != nil {
				return err
			}
			return a.runBackupCreate(cmd.Context(), o)
		},
	}
	f := cmd.Flags()
	f.StringVar(&o.cluster, "cluster", "", "Target ManagedCluster name (required).")
	f.StringVar(&o.storagePrefix, "storage-prefix", "", "Override the cluster directory for this backup (relative to the BackupStorageLocation prefix).")
	f.StringVar(&o.storageLocation, "storage-location", "", "BackupStorageLocation to use for this backup.")
	f.DurationVar(&o.ttl, "ttl", 0, "Retention for this backup (e.g. 168h). Defaults to 720h (30 days) when omitted.")
	f.StringSliceVar(&o.includedNamespaces, "include-namespaces", nil, "Namespaces to include (comma separated, '*' for all).")
	f.StringSliceVar(&o.excludedNamespaces, "exclude-namespaces", nil, "Namespaces to exclude (comma separated).")
	f.StringSliceVar(&o.includedResources, "include-resources", nil, "Resources to include, formatted as resource.group (comma separated, '*' for all).")
	f.StringSliceVar(&o.excludedResources, "exclude-resources", nil, "Resources to exclude, formatted as resource.group (comma separated).")
	f.StringVarP(&o.selector, "selector", "l", "", "Only back up resources matching this label selector (k1=v1,k2=v2).")
	f.BoolVar(&o.includeClusterResources, "include-cluster-resources", true, "Include cluster-scoped resources (set --include-cluster-resources=false to exclude).")
	f.BoolVar(&o.veleroAPI, "velero-api", false, "Create a velero.io/v1 Backup annotated with mc.velero.io/cluster instead of a native mc.velero.io Backup.")
	f.BoolVarP(&o.wait, "wait", "w", false, "Wait for the backup to reach a terminal phase.")
	f.DurationVar(&o.timeout, "timeout", 0, "Timeout for --wait (0 waits until the backup finishes).")
	return cmd
}

func (o *backupCreateOptions) buildSpec() (velerov1.BackupSpec, error) {
	spec := velerov1.BackupSpec{
		IncludedNamespaces: o.includedNamespaces,
		ExcludedNamespaces: o.excludedNamespaces,
		IncludedResources:  o.includedResources,
		ExcludedResources:  o.excludedResources,
		StorageLocation:    o.storageLocation,
	}
	if o.ttl < 0 {
		return spec, fmt.Errorf("--ttl must not be negative")
	}
	if o.ttl > 0 {
		spec.TTL = metav1.Duration{Duration: o.ttl}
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
	return spec, nil
}

func (a *App) runBackupCreate(ctx context.Context, o *backupCreateOptions) error {
	if o.cluster == "" {
		return errors.New("--cluster is required (target ManagedCluster name)")
	}
	if err := storage.ValidateName("backup", o.name); err != nil {
		return err
	}
	spec, err := o.buildSpec()
	if err != nil {
		return err
	}

	if o.veleroAPI {
		obj := &velerov1.Backup{
			TypeMeta: metav1.TypeMeta{APIVersion: velerov1.SchemeGroupVersion.String(), Kind: "Backup"},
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
		if _, err := a.dyn.Resource(backupsGVR).Namespace(a.Namespace).Create(ctx, u, metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("create velero.io/v1 Backup %q: %w", o.name, err)
		}
		fmt.Fprintf(a.Out, "Backup %q created (api velero.io/v1, cluster %s)\n", o.name, o.cluster)
	} else {
		obj := &mcv1alpha1.Backup{
			TypeMeta:   metav1.TypeMeta{APIVersion: mcv1alpha1.SchemeGroupVersion.String(), Kind: mcv1alpha1.KindBackup},
			ObjectMeta: metav1.ObjectMeta{Name: o.name, Namespace: a.Namespace},
			Spec: mcv1alpha1.BackupSpec{
				Cluster:       o.cluster,
				StoragePrefix: o.storagePrefix,
				BackupSpec:    spec,
			},
		}
		u, err := toUnstructured(obj)
		if err != nil {
			return err
		}
		if _, err := a.dyn.Resource(mcBackupsGVR).Namespace(a.Namespace).Create(ctx, u, metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("create mc.velero.io Backup %q: %w", o.name, err)
		}
		fmt.Fprintf(a.Out, "Backup %q created (api mc.velero.io/v1alpha1, cluster %s)\n", o.name, o.cluster)
	}

	if o.wait {
		return a.waitForBackup(ctx, o.name, o.timeout)
	}
	return nil
}

func (a *App) waitForBackup(ctx context.Context, name string, timeout time.Duration) error {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	last := ""
	for {
		v, err := a.getBackup(ctx, name)
		if err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("timed out waiting for Backup %q", name)
			}
			return err
		}
		phase := phaseOrNew(string(v.Status.Phase))
		if phase != last {
			fmt.Fprintf(a.ErrOut, "Backup %q phase: %s\n", name, phase)
			last = phase
		}
		if isBackupTerminal(v.Status.Phase) {
			switch v.Status.Phase {
			case velerov1.BackupPhaseCompleted:
				return nil
			case velerov1.BackupPhasePartiallyFailed:
				fmt.Fprintf(a.ErrOut, "warning: Backup %q finished PartiallyFailed (errors=%d, see logs)\n", name, v.Status.Errors)
				return nil
			default:
				reason := v.Status.FailureReason
				if reason == "" && len(v.Status.ValidationErrors) > 0 {
					reason = strings.Join(v.Status.ValidationErrors, "; ")
				}
				if reason == "" {
					reason = "no failure reason recorded"
				}
				return fmt.Errorf("Backup %q %s: %s", name, v.Status.Phase, reason)
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("timed out waiting for Backup %q (last phase %q)", name, phase)
		case <-time.After(a.waitInterval):
		}
	}
}

func (a *App) newBackupGetCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "get [NAME]",
		Short: "List backups (mc.velero.io and annotated velero.io)",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := a.ensureClients(); err != nil {
				return err
			}
			ctx := cmd.Context()
			var views []*backupView
			if len(args) == 1 {
				v, err := a.getBackup(ctx, args[0])
				if err != nil {
					return err
				}
				views = []*backupView{v}
			} else {
				var err error
				views, err = a.listBackups(ctx)
				if err != nil {
					return err
				}
			}
			a.printBackupTable(views)
			return nil
		},
	}
}

func (a *App) printBackupTable(views []*backupView) {
	w := tabwriter.NewWriter(a.Out, 0, 0, 3, ' ', 0)
	fmt.Fprintln(w, "NAME\tAPI\tCLUSTER\tPHASE\tERRORS\tWARNINGS\tSTARTED\tCOMPLETED")
	for _, v := range views {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d\t%d\t%s\t%s\n",
			v.Name, v.API, v.Cluster, phaseOrNew(string(v.Status.Phase)),
			v.Status.Errors, v.Status.Warnings,
			formatTime(v.Status.StartTimestamp), formatTime(v.Status.CompletionTimestamp))
	}
	w.Flush()
}

func (a *App) newBackupDescribeCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "describe NAME",
		Short: "Show details of a backup",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := a.ensureClients(); err != nil {
				return err
			}
			v, err := a.getBackup(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			a.describeBackup(v)
			return nil
		},
	}
}

func (a *App) describeBackup(v *backupView) {
	w := tabwriter.NewWriter(a.Out, 0, 0, 3, ' ', 0)
	fmt.Fprintf(w, "Name:\t%s\n", v.Name)
	fmt.Fprintf(w, "Namespace:\t%s\n", v.Namespace)
	fmt.Fprintf(w, "API:\t%s\n", fullAPIVersion(v.API))
	fmt.Fprintf(w, "Cluster:\t%s\n", v.Cluster)
	if v.StoragePrefix != "" {
		fmt.Fprintf(w, "StoragePrefix:\t%s\n", v.StoragePrefix)
	}
	if loc := firstNonEmpty(v.StorageLocation, v.Spec.StorageLocation); loc != "" {
		fmt.Fprintf(w, "StorageLocation:\t%s\n", loc)
	}
	fmt.Fprintf(w, "Phase:\t%s\n", phaseOrNew(string(v.Status.Phase)))
	fmt.Fprintf(w, "Started:\t%s\n", formatTime(v.Status.StartTimestamp))
	fmt.Fprintf(w, "Completed:\t%s\n", formatTime(v.Status.CompletionTimestamp))
	fmt.Fprintf(w, "Expiration:\t%s\n", formatTime(v.Status.Expiration))
	if v.Status.FormatVersion != "" {
		fmt.Fprintf(w, "FormatVersion:\t%s\n", v.Status.FormatVersion)
	}
	fmt.Fprintf(w, "Warnings:\t%d\n", v.Status.Warnings)
	fmt.Fprintf(w, "Errors:\t%d\n", v.Status.Errors)
	if p := v.Status.Progress; p != nil {
		fmt.Fprintf(w, "Progress:\t%d/%d items backed up\n", p.ItemsBackedUp, p.TotalItems)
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

func (a *App) newBackupLogsCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "logs NAME",
		Short: "Print the backup log from object storage",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := a.ensureClients(); err != nil {
				return err
			}
			ctx := cmd.Context()
			v, err := a.getBackup(ctx, args[0])
			if err != nil {
				return err
			}
			return a.streamBackupLogs(ctx, v)
		},
	}
}

func (a *App) streamBackupLogs(ctx context.Context, v *backupView) error {
	mc, err := a.getManagedCluster(ctx, v.Cluster)
	if err != nil {
		return err
	}
	explicitLocation := v.StorageLocation
	if explicitLocation == "" {
		explicitLocation = v.Spec.StorageLocation
	}
	bsl, err := a.resolveBSL(ctx, explicitLocation, mc)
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
	key := storage.BackupLogsKey(prefix, v.Name)
	return streamGzipObject(ctx, store, key, a.Out)
}

func (a *App) newBackupDeleteCommand() *cobra.Command {
	var confirm bool
	cmd := &cobra.Command{
		Use:   "delete NAME",
		Short: "Delete a backup request (object storage data is kept)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := a.ensureClients(); err != nil {
				return err
			}
			ctx := cmd.Context()
			v, err := a.getBackup(ctx, args[0])
			if err != nil {
				return err
			}
			if !confirm {
				return fmt.Errorf("refusing to delete Backup %q without --confirm", v.Name)
			}
			gvr := gvrForAPI(v.API, mcBackupsGVR, backupsGVR)
			if err := a.dyn.Resource(gvr).Namespace(a.Namespace).Delete(ctx, v.Name, metav1.DeleteOptions{}); err != nil {
				return fmt.Errorf("delete Backup %q: %w", v.Name, err)
			}
			fmt.Fprintf(a.Out, "Backup %q deleted (api %s). Objects already written to object storage are kept.\n", v.Name, fullAPIVersion(v.API))
			return nil
		},
	}
	cmd.Flags().BoolVar(&confirm, "confirm", false, "Confirm deletion of the backup request.")
	return cmd
}
