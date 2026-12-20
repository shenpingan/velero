// Package cluster builds API clients for sub clusters from kubeconfig data.
package cluster

import (
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/velero-io/velero/pkg/multicluster/version"
)

// Client is the subset of sub cluster access used by the backup and restore
// engines. It is an interface so that tests can provide fake implementations.
type Client interface {
	// ServerVersion returns the Kubernetes git version of the cluster.
	ServerVersion() (string, error)
	// Discovery returns the preferred API resources of the cluster. Partial
	// discovery failures (for example an unavailable aggregated API) are
	// returned as warnings as long as at least one group was discovered.
	Discovery() (lists []*metav1.APIResourceList, warnings []string, err error)
	// Dynamic returns a dynamic client for the cluster.
	Dynamic() dynamic.Interface
}

type remoteClient struct {
	discovery discovery.DiscoveryInterface
	dynamic   dynamic.Interface
}

// RESTConfig turns kubeconfig bytes into a rest.Config suitable for a controller
// talking to many sub clusters. contextName selects a context inside the
// kubeconfig (enabling several clusters to share one multi-context kubeconfig);
// an empty contextName uses the kubeconfig's current-context.
func RESTConfig(kubeconfig []byte, contextName string) (*rest.Config, error) {
	if len(kubeconfig) == 0 {
		return nil, fmt.Errorf("kubeconfig is empty")
	}
	rawConfig, err := clientcmd.Load(kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("parse kubeconfig: %w", err)
	}
	if contextName == "" {
		contextName = rawConfig.CurrentContext
	}
	if contextName == "" {
		return nil, fmt.Errorf("kubeconfig has no current-context and no kubeconfigContext was specified")
	}
	if _, ok := rawConfig.Contexts[contextName]; !ok {
		return nil, fmt.Errorf("context %q not found in kubeconfig", contextName)
	}
	clientConfig := clientcmd.NewDefaultClientConfig(*rawConfig, &clientcmd.ConfigOverrides{CurrentContext: contextName})
	cfg, err := clientConfig.ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig context %q: %w", contextName, err)
	}
	cfg.QPS = 50
	cfg.Burst = 100
	cfg.UserAgent = "velero-mc/" + version.Version
	return cfg, nil
}

// NewClient creates a Client for the cluster described by cfg.
func NewClient(cfg *rest.Config) (Client, error) {
	disc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("create discovery client: %w", err)
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("create dynamic client: %w", err)
	}
	return &remoteClient{discovery: disc, dynamic: dyn}, nil
}

func (c *remoteClient) ServerVersion() (string, error) {
	info, err := c.discovery.ServerVersion()
	if err != nil {
		return "", err
	}
	return info.GitVersion, nil
}

func (c *remoteClient) Discovery() ([]*metav1.APIResourceList, []string, error) {
	lists, err := discovery.ServerPreferredResources(c.discovery)
	if err != nil {
		if len(lists) > 0 && discovery.IsGroupDiscoveryFailedError(err) {
			// Aggregated APIs being unavailable must not fail the whole backup.
			return lists, []string{fmt.Sprintf("partial API discovery: %v", err)}, nil
		}
		return nil, nil, fmt.Errorf("discover API resources: %w", err)
	}
	return lists, nil, nil
}

func (c *remoteClient) Dynamic() dynamic.Interface {
	return c.dynamic
}
