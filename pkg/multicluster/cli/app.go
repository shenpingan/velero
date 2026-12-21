// Package cli implements velero-mcctl, the command line client for velero-mc.
//
// It manages both Backup/Restore APIs supported by the velero-mc controller:
//   - native mc.velero.io/v1alpha1 Backup/Restore (spec.cluster / spec.storagePrefix)
//   - velero.io/v1 Backup/Restore annotated with mc.velero.io/cluster
//
// Commands that read or delete (get, describe, logs, delete) look up both APIs
// transparently; create commands default to the native mc.velero.io API and
// accept --velero-api to create the velero.io/v1 annotated form instead.
package cli

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	mcv1alpha1 "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
	"github.com/velero-io/velero/pkg/multicluster/storage"
	"github.com/velero-io/velero/pkg/multicluster/version"
)

var (
	backupsGVR         = velerov1.SchemeGroupVersion.WithResource("backups")
	restoresGVR        = velerov1.SchemeGroupVersion.WithResource("restores")
	bslsGVR            = velerov1.SchemeGroupVersion.WithResource("backupstoragelocations")
	managedClustersGVR = mcv1alpha1.ManagedClusterGVR
	mcBackupsGVR       = mcv1alpha1.BackupGVR
	mcRestoresGVR      = mcv1alpha1.RestoreGVR
)

const (
	apiMC     = "mc.velero.io"
	apiVelero = "velero.io"
)

// App holds the dependencies of the CLI. Clients are created lazily from the
// kubeconfig flags; tests may inject dyn/kube/storeFactory directly.
type App struct {
	api         string
	direct      bool
	Kubeconfig  string
	KubeContext string
	Namespace   string
	Out         io.Writer
	ErrOut      io.Writer

	// Test seams. When nil, clients are built from Kubeconfig/KubeContext and
	// the object store is built from the BackupStorageLocation (S3).
	dyn          dynamic.Interface
	kube         kubernetes.Interface
	storeFactory func(ctx context.Context, bsl *velerov1.BackupStorageLocation) (storage.ObjectStore, error)
	waitInterval time.Duration
}

// NewApp returns an App with default flags and streams.
func NewApp() *App {
	ns := strings.TrimSpace(os.Getenv("VELERO_NAMESPACE"))
	if ns == "" {
		ns = velerov1.DefaultNamespace
	}
	return &App{
		Namespace:    ns,
		Out:          os.Stdout,
		ErrOut:       os.Stderr,
		waitInterval: 2 * time.Second,
	}
}

// Command builds the cobra command tree.
func (a *App) Command() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "velero-mcctl",
		Short: "Command line client for velero-mc multi-cluster backups and restores",
		Long: `velero-mcctl manages multi-cluster backups, restores and schedules on the master.

By default create commands write native mc.velero.io/v1alpha1 resources
(spec.cluster selects the target ManagedCluster). Pass --velero-api to create a
velero.io/v1 resource annotated with mc.velero.io/cluster instead.

Use --api to distinguish requests with the same name. Logs are read from the master.`,
		SilenceUsage: true,
	}
	cmd.SetFlagErrorFunc(func(_ *cobra.Command, err error) error { return fmt.Errorf("%w: %v", errUsage, err) })
	cmd.PersistentFlags().StringVar(&a.Kubeconfig, "kubeconfig", "", "Path to the master cluster kubeconfig. Defaults to in-cluster config, then $KUBECONFIG / ~/.kube/config.")
	cmd.PersistentFlags().StringVar(&a.KubeContext, "context", "", "Kubeconfig context to use.")
	cmd.PersistentFlags().StringVar(&a.Namespace, "namespace", a.Namespace, "Namespace on the master cluster holding ManagedClusters, BackupStorageLocations and Backup/Restore objects.")

	cmd.AddCommand(
		a.newScheduleCommand(),
		a.newClusterCommand(),
		a.newBackupCommand(),
		a.newRestoreCommand(),
		a.newVersionCommand(),
	)
	return cmd
}

func (a *App) newVersionCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the velero-mcctl version",
		Args:  cobra.NoArgs,
		Run: func(cmd *cobra.Command, args []string) {
			fmt.Fprintln(a.Out, version.Version)
		},
	}
}

// Execute runs the CLI and returns the process exit code.
func Execute() int {
	app := NewApp()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cmd := app.Command()
	cmd.SetContext(ctx)
	if err := cmd.Execute(); err != nil {
		switch {
		case errors.Is(err, errPartial):
			return 3
		case errors.Is(err, context.DeadlineExceeded):
			return 4
		case errors.Is(err, errUsage), strings.Contains(err.Error(), "unknown command"), strings.Contains(err.Error(), "arg(s)"):
			return 2
		}
		return 1
	}
	return 0
}

func (a *App) restConfig() (*rest.Config, error) {
	if a.Kubeconfig == "" && a.KubeContext == "" {
		if cfg, err := rest.InClusterConfig(); err == nil {
			return cfg, nil
		}
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = a.Kubeconfig
	overrides := &clientcmd.ConfigOverrides{CurrentContext: a.KubeContext}
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides).ClientConfig()
}

// ensureClients builds the dynamic/kubernetes clients on first use.
func (a *App) ensureClients() error {
	if a.dyn != nil && a.kube != nil {
		return nil
	}
	cfg, err := a.restConfig()
	if err != nil {
		return fmt.Errorf("load master cluster configuration: %w", err)
	}
	cfg = rest.CopyConfig(cfg)
	cfg.UserAgent = "velero-mcctl/" + version.Version
	if a.dyn == nil {
		dyn, err := dynamic.NewForConfig(cfg)
		if err != nil {
			return fmt.Errorf("create dynamic client: %w", err)
		}
		a.dyn = dyn
	}
	if a.kube == nil {
		kube, err := kubernetes.NewForConfig(cfg)
		if err != nil {
			return fmt.Errorf("create kubernetes client: %w", err)
		}
		a.kube = kube
	}
	return nil
}

// toUnstructured converts a typed API object into an unstructured object.
func toUnstructured(obj interface{}) (*unstructured.Unstructured, error) {
	m, err := mcv1alpha1.ToUnstructuredMap(obj)
	if err != nil {
		return nil, err
	}
	return &unstructured.Unstructured{Object: m}, nil
}

// compatAnnotations returns the annotations that make a velero.io/v1 object
// managed by velero-mc.
func compatAnnotations(cluster, storagePrefix string) map[string]string {
	ann := map[string]string{mcv1alpha1.AnnotationCluster: cluster}
	if storagePrefix != "" {
		ann[mcv1alpha1.AnnotationStoragePrefix] = storagePrefix
	}
	return ann
}

// parseMatchLabels parses an equality-based label selector ("k1=v1,k2=v2").
func parseMatchLabels(s string) (map[string]string, error) {
	out := map[string]string{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 || strings.TrimSpace(kv[0]) == "" {
			return nil, fmt.Errorf("invalid selector %q: expected key=value pairs separated by commas", s)
		}
		out[strings.TrimSpace(kv[0])] = strings.TrimSpace(kv[1])
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("invalid selector %q: expected key=value pairs separated by commas", s)
	}
	return out, nil
}

// parseNamespaceMappings parses "src:dst" (or "src=dst") pairs separated by commas.
func parseNamespaceMappings(vals []string) (map[string]string, error) {
	out := map[string]string{}
	for _, v := range vals {
		for _, part := range strings.Split(v, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			idx := strings.IndexAny(part, ":=")
			if idx <= 0 || idx == len(part)-1 {
				return nil, fmt.Errorf("invalid namespace mapping %q: expected src:dst", part)
			}
			out[strings.TrimSpace(part[:idx])] = strings.TrimSpace(part[idx+1:])
		}
	}
	return out, nil
}

// resolveBSL mirrors the controller's BackupStorageLocation resolution:
// explicit name > ManagedCluster.spec.storageLocation > the namespace's default BSL.
func (a *App) resolveBSL(ctx context.Context, explicit string, mc *mcv1alpha1.ManagedCluster) (*velerov1.BackupStorageLocation, error) {
	name := explicit
	if name == "" && mc != nil {
		name = mc.Spec.StorageLocation
	}
	if name != "" {
		u, err := a.dyn.Resource(bslsGVR).Namespace(a.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil, fmt.Errorf("BackupStorageLocation %q not found in namespace %q", name, a.Namespace)
			}
			return nil, err
		}
		bsl := &velerov1.BackupStorageLocation{}
		if err := mcv1alpha1.FromUnstructuredMap(u.Object, bsl); err != nil {
			return nil, fmt.Errorf("decode BackupStorageLocation %q: %w", name, err)
		}
		return bsl, nil
	}

	list, err := a.dyn.Resource(bslsGVR).Namespace(a.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, errors.New("no BackupStorageLocation CRD found on the master cluster")
		}
		return nil, fmt.Errorf("list BackupStorageLocations: %w", err)
	}
	var defaults []*velerov1.BackupStorageLocation
	for i := range list.Items {
		bsl := &velerov1.BackupStorageLocation{}
		if err := mcv1alpha1.FromUnstructuredMap(list.Items[i].Object, bsl); err != nil {
			continue
		}
		if bsl.Spec.Default {
			defaults = append(defaults, bsl)
		}
	}
	if len(defaults) == 0 {
		cluster := ""
		if mc != nil {
			cluster = mc.Name
		}
		return nil, fmt.Errorf("no storageLocation configured for cluster %q and no default BackupStorageLocation (spec.default=true) exists in namespace %q", cluster, a.Namespace)
	}
	sort.Slice(defaults, func(i, j int) bool { return defaults[i].Name < defaults[j].Name })
	return defaults[0], nil
}

func (a *App) getManagedCluster(ctx context.Context, name string) (*mcv1alpha1.ManagedCluster, error) {
	u, err := a.dyn.Resource(managedClustersGVR).Namespace(a.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("ManagedCluster %q not found in namespace %q", name, a.Namespace)
		}
		return nil, err
	}
	return mcv1alpha1.FromUnstructured(u)
}

// effectivePrefix mirrors the controller's directory resolution:
// <bsl.spec.objectStorage.prefix>/<clusterPrefix>.
func effectivePrefix(bsl *velerov1.BackupStorageLocation, clusterName, mcPrefix, override string) (string, error) {
	rel, err := storage.ClusterPrefix(clusterName, mcPrefix, override)
	if err != nil {
		return "", err
	}
	base := ""
	if bsl.Spec.ObjectStorage != nil {
		base = bsl.Spec.ObjectStorage.Prefix
	}
	return storage.EffectivePrefix(base, rel)
}

func (a *App) secretValue(ctx context.Context, name, key string) ([]byte, error) {
	secret, err := a.kube.CoreV1().Secrets(a.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	data, ok := secret.Data[key]
	if !ok {
		return nil, fmt.Errorf("secret %s/%s has no key %q", a.Namespace, name, key)
	}
	return data, nil
}

func (a *App) objectStore(ctx context.Context, bsl *velerov1.BackupStorageLocation) (storage.ObjectStore, error) {
	if a.storeFactory != nil {
		return a.storeFactory(ctx, bsl)
	}
	cfg, err := storage.S3ConfigFromBSL(ctx, bsl, a.secretValue)
	if err != nil {
		return nil, err
	}
	return storage.NewS3Store(*cfg)
}

// phaseOrNew maps an empty phase to "New" for display.
func phaseOrNew(phase string) string {
	if phase == "" {
		return "New"
	}
	return phase
}

// formatTime renders an optional timestamp for table/describe output.
func formatTime(t *metav1.Time) string {
	if t == nil || t.IsZero() {
		return "<none>"
	}
	return t.UTC().Format(time.RFC3339)
}

// fullAPIVersion returns the full apiVersion for an API label.
func fullAPIVersion(api string) string {
	if api == apiMC {
		return mcv1alpha1.SchemeGroupVersion.String()
	}
	return velerov1.SchemeGroupVersion.String()
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// streamGzipObject downloads a gzip-compressed object (backup/restore logs) from
// object storage and writes the decompressed content to out.
func streamGzipObject(ctx context.Context, store storage.ObjectStore, key string, out io.Writer) error {
	rc, err := store.Get(ctx, key)
	if err != nil {
		if errors.Is(err, storage.ErrObjectNotFound) {
			return fmt.Errorf("object %s not found in object storage", key)
		}
		return fmt.Errorf("get %s from object storage: %w", key, err)
	}
	defer rc.Close()
	zr, err := gzip.NewReader(rc)
	if err != nil {
		return fmt.Errorf("open gzip stream %s: %w", key, err)
	}
	defer zr.Close()
	if _, err := io.Copy(out, zr); err != nil {
		return fmt.Errorf("read %s: %w", key, err)
	}
	return nil
}

func (a *App) waitRequest(ctx context.Context, kind, api, name string, id types.UID, timeout time.Duration) error {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	last := ""
	for {
		obj, err := mcv1alpha1.Lookup(ctx, a.dyn, a.Namespace, strings.ToLower(kind)+"s", name, api)
		if ctx.Err() != nil {
			return waitError(ctx, kind, name)
		}
		if err != nil {
			return err
		}
		if obj.GetUID() != id {
			return fmt.Errorf("%s %q was replaced during wait", kind, name)
		}
		phase, _, _ := unstructured.NestedString(obj.Object, "status", "phase")
		phase = phaseOrNew(phase)
		if last != phase {
			fmt.Fprintf(a.ErrOut, "%s %q phase: %s\n", kind, name, phase)
			last = phase
		}
		switch phase {
		case "Completed":
			return nil
		case "PartiallyFailed":
			return errPartial
		case "Failed", "FailedValidation":
			reason, _, _ := unstructured.NestedString(obj.Object, "status", "failureReason")
			if reason == "" {
				msgs, _, _ := unstructured.NestedStringSlice(obj.Object, "status", "validationErrors")
				reason = strings.Join(msgs, "; ")
			}
			return fmt.Errorf("%s %q %s: %s", kind, name, phase, reason)
		}
		select {
		case <-ctx.Done():
			return waitError(ctx, kind, name)
		case <-time.After(a.waitInterval):
		}
	}
}
func waitError(ctx context.Context, kind, name string) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("timed out waiting for %s %q: %w", kind, name, ctx.Err())
	}
	return ctx.Err()
}

func (a *App) readMasterLogs(ctx context.Context, u *unstructured.Unstructured) error {
	for i := 0; ; i++ {
		cm, err := a.kube.CoreV1().ConfigMaps(a.Namespace).Get(ctx, fmt.Sprintf("mc-log-%s-%d", u.GetUID(), i), metav1.GetOptions{})
		if err != nil {
			if u.GetAnnotations()[mcv1alpha1.ArchiveAnnotation] == "" {
				return fmt.Errorf("get master log (for older jobs use --direct-s3): %w", err)
			}
			return fmt.Errorf("get master log for %q: %w", u.GetName(), err)
		}
		zr, err := gzip.NewReader(bytes.NewReader(cm.BinaryData["log.gz"]))
		if err != nil {
			return err
		}
		_, err = io.Copy(a.Out, zr)
		zr.Close()
		if err != nil {
			return err
		}
		if cm.Data["next"] == "" {
			return nil
		}
	}
}
