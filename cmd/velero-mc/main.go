// Command velero-mc is the master controller of velero-mc. It runs on a master
// Kubernetes cluster and manages backups and restores of sub clusters registered
// as ManagedCluster objects, storing backups in S3 through Velero
// BackupStorageLocation objects.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/velero-io/velero/pkg/multicluster/controller"
	"github.com/velero-io/velero/pkg/multicluster/version"
)

func main() {
	var (
		kubeconfig           string
		namespace            string
		workers              int
		clusterCheckInterval time.Duration
		resyncPeriod         time.Duration
		gcInterval           time.Duration
		syncArchives         bool
		logLevel             string
		showVersion          bool
	)
	flag.StringVar(&kubeconfig, "kubeconfig", "", "Path to the master cluster kubeconfig. Defaults to in-cluster config, then $KUBECONFIG / ~/.kube/config.")
	flag.StringVar(&namespace, "namespace", envOr("VELERO_NAMESPACE", "velero"), "Namespace on the master cluster holding ManagedClusters, BackupStorageLocations, Backup/Restore objects (velero.io/v1 and mc.velero.io/v1alpha1) and Secrets.")
	flag.IntVar(&workers, "workers", 2, "Number of concurrent workers for each queue (velero.io backups/restores, mc.velero.io backups/restores, clusters).")
	flag.DurationVar(&clusterCheckInterval, "cluster-check-interval", 60*time.Second, "How often sub cluster connectivity is re-checked.")
	flag.DurationVar(&resyncPeriod, "resync-period", 10*time.Minute, "Informer resync period.")
	flag.StringVar(&logLevel, "log-level", "info", "Log level: debug, info, warn or error.")
	flag.BoolVar(&showVersion, "version", false, "Print version and exit.")
	flag.DurationVar(&gcInterval, "gc-interval", 0, "Collect expired UID-bound backups at this interval (0 disables cleanup)")
	flag.BoolVar(&syncArchives, "sync-on-start", false, "Rebuild missing backup records from S3 on startup")
	flag.Parse()

	if showVersion {
		fmt.Println(version.Version)
		return
	}

	logger, err := newLogger(logLevel)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	cfg, err := buildConfig(kubeconfig)
	if err != nil {
		logger.Error("cannot load master cluster configuration", "error", err)
		os.Exit(1)
	}

	ctrl, err := controller.New(cfg, controller.Options{
		Namespace:            namespace,
		Workers:              workers,
		ClusterCheckInterval: clusterCheckInterval,
		ResyncPeriod:         resyncPeriod, GCInterval: gcInterval, SyncOnStart: syncArchives,
	}, logger)
	if err != nil {
		logger.Error("cannot create controller", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info("starting velero-mc", "version", version.Version, "namespace", namespace, "workers", workers)
	if err := ctrl.Run(ctx); err != nil {
		logger.Error("controller stopped with error", "error", err)
		os.Exit(1)
	}
	logger.Info("velero-mc stopped")
}

func buildConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	if cfg, err := rest.InClusterConfig(); err == nil {
		return cfg, nil
	}
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, &clientcmd.ConfigOverrides{}).ClientConfig()
}

func newLogger(level string) (*slog.Logger, error) {
	var lvl slog.Level
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		lvl = slog.LevelDebug
	case "", "info":
		lvl = slog.LevelInfo
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		return nil, fmt.Errorf("invalid log level %q", level)
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lvl})), nil
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
