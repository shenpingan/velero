package cli

import (
	"fmt"
	"text/tabwriter"

	"github.com/spf13/cobra"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	mc "github.com/velero-io/velero/pkg/multicluster/apis/mc/v1alpha1"
)

func (a *App) newClusterCommand() *cobra.Command {
	cmd := group("cluster", "Inspect registered managed clusters")
	for _, verb := range []string{"get", "list", "describe", "check"} {
		var output string
		sub := &cobra.Command{Use: verb, Args: cobra.MaximumNArgs(1), Short: "Inspect managed cluster status", RunE: func(cmd *cobra.Command, args []string) error {
			if err := a.ensureClients(); err != nil {
				return err
			}
			ri := a.dyn.Resource(managedClustersGVR).Namespace(a.Namespace)
			objects := []*unstructured.Unstructured{}
			if len(args) == 1 {
				u, err := ri.Get(cmd.Context(), args[0], metav1.GetOptions{})
				if err != nil {
					return err
				}
				objects = append(objects, u)
			} else {
				list, err := ri.List(cmd.Context(), metav1.ListOptions{})
				if err != nil {
					return err
				}
				for i := range list.Items {
					objects = append(objects, &list.Items[i])
				}
			}
			if verb == "describe" && output == "" {
				output = "yaml"
			}
			if output != "" {
				return a.output(objects, len(args) == 1, output)
			}
			w := tabwriter.NewWriter(a.Out, 0, 0, 3, ' ', 0)
			fmt.Fprintln(w, "NAME\tSTATUS\tVERSION\tLAST CHECK\tMESSAGE")
			for _, o := range objects {
				c, err := mc.FromUnstructured(o)
				if err != nil {
					return err
				}
				fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", c.Name, c.Status.Phase, c.Status.ServerVersion, formatTime(c.Status.LastCheckedTime), c.Status.Message)
				if verb == "check" && (c.Status.Phase != mc.ClusterPhaseReady || c.Status.ObservedGeneration != c.Generation) {
					w.Flush()
					return fmt.Errorf("%q is not ready", c.Name)
				}
			}
			return w.Flush()
		}}
		switch verb {
		case "list":
			sub.Args = cobra.NoArgs
		case "describe", "check":
			sub.Args = cobra.ExactArgs(1)
			sub.Use += " NAME"
		default:
			sub.Use += " [NAME]"
		}
		if verb != "check" {
			sub.Flags().StringVarP(&output, "output", "o", "", "json or yaml")
		} else {
			sub.Short = "Check the controller's last connectivity result"
		}
		cmd.AddCommand(sub)
	}
	return cmd
}
