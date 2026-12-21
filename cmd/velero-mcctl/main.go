// Command velero-mcctl is the command line client for velero-mc. It creates
// and inspects Backup/Restore requests on the master cluster: native
// mc.velero.io/v1alpha1 resources by default, or velero.io/v1 resources
// annotated with mc.velero.io/cluster with --velero-api.
package main

import (
	"os"

	"github.com/velero-io/velero/pkg/multicluster/cli"
)

func main() {
	os.Exit(cli.Execute())
}
