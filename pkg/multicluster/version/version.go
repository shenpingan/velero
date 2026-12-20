// Package version holds build information injected at link time.
package version

// Version is the semantic version of velero-mc. Override with
// -ldflags "-X github.com/velero-io/velero/pkg/multicluster/version.Version=v0.1.0".
var Version = "dev"
