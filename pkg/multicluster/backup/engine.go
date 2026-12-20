package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"path"
	"sort"
	"strings"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/velero-io/velero/pkg/multicluster/cluster"
	"github.com/velero-io/velero/pkg/multicluster/logbuf"
)

const excludeFromBackupLabel = "velero.io/exclude-from-backup"

// Options carries controller-side settings for a backup run.
type Options struct {
	// ExcludedResources are additional resource exclusions (for example from
	// ManagedCluster.spec.excludedResources). They are merged with Velero's
	// defaults and Backup.spec.excludedResources.
	ExcludedResources []string
	// ListPageSize is the page size used when listing resources (default 500).
	ListPageSize int64
}

// Result is the outcome of a backup run that produced a local archive.
type Result struct {
	TotalItems    int
	ItemsBackedUp int
	Warnings      []string
	Errors        []string
	// ArchivePath is the path of the temporary tar.gz archive. The caller owns
	// the file and must remove it after uploading.
	ArchivePath string
	ArchiveSize int64
	Log         *logbuf.Buffer
}

// Run lists the resources selected by spec from the sub cluster and writes a
// Velero-format backup archive to a temporary file. Errors affecting individual
// resources are collected in Result.Errors (the backup becomes PartiallyFailed);
// only fatal errors are returned.
func Run(ctx context.Context, logger *slog.Logger, client cluster.Client, spec *velerov1.BackupSpec, opts Options) (*Result, error) {
	if spec == nil {
		spec = &velerov1.BackupSpec{}
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	if opts.ListPageSize <= 0 {
		opts.ListPageSize = 500
	}

	res := &Result{Log: logbuf.New()}
	info := func(format string, args ...interface{}) {
		msg := fmt.Sprintf(format, args...)
		res.Log.Infof("%s", msg)
		logger.Info(msg)
	}
	warn := func(format string, args ...interface{}) {
		msg := fmt.Sprintf(format, args...)
		res.Log.Warnf("%s", msg)
		res.Warnings = append(res.Warnings, msg)
		logger.Warn(msg)
	}
	fail := func(format string, args ...interface{}) {
		msg := fmt.Sprintf(format, args...)
		res.Log.Errorf("%s", msg)
		res.Errors = append(res.Errors, msg)
		logger.Error(msg)
	}

	labelFilter, err := NewLabelFilter(spec.LabelSelector, spec.OrLabelSelectors)
	if err != nil {
		return nil, fmt.Errorf("invalid backup label selector: %w", err)
	}

	lists, discWarnings, err := client.Discovery()
	for _, w := range discWarnings {
		warn("%s", w)
	}
	if err != nil {
		return nil, err
	}
	resourceTypes := resourceTypesFromDiscovery(lists)
	info("Discovered %d backupable API resource types in the sub cluster", len(resourceTypes))

	dyn := client.Dynamic()

	// Resolve the namespace scope.
	nsGVR := schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}
	allNamespaces, err := listObjects(ctx, dyn, nsGVR, "", "", opts.ListPageSize)
	if err != nil {
		return nil, fmt.Errorf("list namespaces in sub cluster: %w", err)
	}
	nsByName := make(map[string]*unstructured.Unstructured, len(allNamespaces))
	for i := range allNamespaces {
		nsByName[allNamespaces[i].GetName()] = &allNamespaces[i]
	}

	excludedNS := toSet(spec.ExcludedNamespaces)
	allNamespacesMode := len(spec.IncludedNamespaces) == 0 || containsString(spec.IncludedNamespaces, "*")

	scoped := map[string]bool{}
	var scopedNames []string
	if allNamespacesMode {
		for name := range nsByName {
			if excludedNS[name] {
				continue
			}
			scoped[name] = true
		}
	} else {
		for _, name := range dedupeStrings(spec.IncludedNamespaces) {
			if name == "*" {
				continue
			}
			if excludedNS[name] {
				continue
			}
			if _, ok := nsByName[name]; !ok {
				warn("namespace %q in includedNamespaces does not exist in the sub cluster", name)
				continue
			}
			scoped[name] = true
		}
	}
	for name := range scoped {
		scopedNames = append(scopedNames, name)
	}
	sort.Strings(scopedNames)

	// Namespace objects themselves are only backed up when they also match the
	// label selector; namespaced items are filtered individually below.
	var namespaceObjects []*unstructured.Unstructured
	for _, name := range scopedNames {
		ns := nsByName[name]
		if !labelFilter.Matches(ns.GetLabels()) {
			continue
		}
		namespaceObjects = append(namespaceObjects, ns)
	}

	includeClusterScoped := false
	if spec.IncludeClusterResources != nil {
		includeClusterScoped = *spec.IncludeClusterResources
	} else if allNamespacesMode && len(spec.ExcludedNamespaces) == 0 && labelFilter.Empty() {
		// Velero semantics: cluster-scoped resources are included by default
		// only when the backup is not restricted by namespace or label filters.
		includeClusterScoped = true
	}

	excludedResources := make([]string, 0, len(DefaultExcludedResources)+len(spec.ExcludedResources)+len(opts.ExcludedResources))
	excludedResources = append(excludedResources, DefaultExcludedResources...)
	excludedResources = append(excludedResources, spec.ExcludedResources...)
	excludedResources = append(excludedResources, opts.ExcludedResources...)
	matcher := NewResourceMatcher(spec.IncludedResources, excludedResources)

	aw, err := newArchiveWriter()
	if err != nil {
		return nil, err
	}
	aborted := false
	defer func() {
		if !aborted {
			aw.Abort()
		}
	}()
	if err := aw.writeFile(path.Join(velerov1.MetadataDir, "version"), []byte(BackupFormatVersion+"\n")); err != nil {
		return nil, fmt.Errorf("write archive version file: %w", err)
	}

	// writeObject serializes one object into the archive. A returned error is
	// fatal (archive I/O); per-object problems are recorded as item errors.
	writeObject := func(rt ResourceType, namespace string, obj *unstructured.Unstructured) error {
		copyObj := obj.DeepCopy()
		// managedFields can be very large and is meaningless across clusters.
		unstructured.RemoveNestedField(copyObj.Object, "metadata", "managedFields")
		data, err := json.Marshal(copyObj.Object)
		if err != nil {
			fail("error marshaling %s %s: %v", rt.GroupResource(), qualifiedName(namespace, copyObj.GetName()), err)
			return nil
		}
		entry, err := itemPath(rt, namespace, copyObj.GetName())
		if err != nil {
			fail("skip %s %s: %v", rt.GroupResource(), qualifiedName(namespace, copyObj.GetName()), err)
			return nil
		}
		if err := aw.writeFile(entry, data); err != nil {
			return fmt.Errorf("write archive entry %s: %w", entry, err)
		}
		res.TotalItems++
		res.ItemsBackedUp++
		return nil
	}

	for _, rt := range resourceTypes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if IsForcedExcluded(rt) {
			info("Resource %s is always excluded (PVC/PV are never backed up), skipping", rt.GroupResource())
			continue
		}
		if !matcher.Allows(rt) {
			continue
		}

		// Namespace objects are handled separately because they are filtered by
		// namespace scope rather than listed like other cluster-scoped resources.
		if rt.GVR.Group == "" && rt.GVR.Resource == "namespaces" {
			sort.SliceStable(namespaceObjects, func(i, j int) bool {
				return namespaceObjects[i].GetName() < namespaceObjects[j].GetName()
			})
			for _, ns := range namespaceObjects {
				if err := writeObject(rt, "", ns); err != nil {
					return nil, err
				}
			}
			continue
		}

		selector := labelFilter.ServerSelector()
		if !rt.Namespaced {
			if !includeClusterScoped {
				continue
			}
			items, err := listObjects(ctx, dyn, rt.GVR, "", selector, opts.ListPageSize)
			if err != nil {
				fail("error listing %s: %v", rt.GroupResource(), err)
				continue
			}
			filtered := filterItems(items, "", nil, labelFilter)
			sort.SliceStable(filtered, func(i, j int) bool {
				return filtered[i].GetName() < filtered[j].GetName()
			})
			for i := range filtered {
				if err := writeObject(rt, "", &filtered[i]); err != nil {
					return nil, err
				}
			}
			continue
		}

		if allNamespacesMode {
			items, err := listObjects(ctx, dyn, rt.GVR, "", selector, opts.ListPageSize)
			if err != nil {
				fail("error listing %s: %v", rt.GroupResource(), err)
				continue
			}
			filtered := filterItems(items, "", scoped, labelFilter)
			sort.SliceStable(filtered, func(i, j int) bool {
				if filtered[i].GetNamespace() != filtered[j].GetNamespace() {
					return filtered[i].GetNamespace() < filtered[j].GetNamespace()
				}
				return filtered[i].GetName() < filtered[j].GetName()
			})
			for i := range filtered {
				if err := writeObject(rt, filtered[i].GetNamespace(), &filtered[i]); err != nil {
					return nil, err
				}
			}
			continue
		}

		for _, ns := range scopedNames {
			items, err := listObjects(ctx, dyn, rt.GVR, ns, selector, opts.ListPageSize)
			if err != nil {
				fail("error listing %s in namespace %s: %v", rt.GroupResource(), ns, err)
				continue
			}
			filtered := filterItems(items, ns, nil, labelFilter)
			sort.SliceStable(filtered, func(i, j int) bool {
				return filtered[i].GetName() < filtered[j].GetName()
			})
			for i := range filtered {
				if err := writeObject(rt, ns, &filtered[i]); err != nil {
					return nil, err
				}
			}
		}
	}

	size, err := aw.Close()
	if err != nil {
		return nil, fmt.Errorf("finalize backup archive: %w", err)
	}
	aborted = true

	res.ArchivePath = aw.path
	res.ArchiveSize = size
	info("Backup archive created: %d items, %d bytes (warnings=%d, errors=%d)", res.ItemsBackedUp, size, len(res.Warnings), len(res.Errors))
	return res, nil
}

// resourceTypesFromDiscovery turns preferred API resource lists into backupable
// resource types (no subresources, must support list, no metrics APIs).
func resourceTypesFromDiscovery(lists []*metav1.APIResourceList) []ResourceType {
	seen := map[schema.GroupVersionResource]bool{}
	var out []ResourceType
	for _, list := range lists {
		if list == nil {
			continue
		}
		gv, err := schema.ParseGroupVersion(list.GroupVersion)
		if err != nil {
			continue
		}
		if skipAPIGroup(gv.Group) {
			continue
		}
		for _, r := range list.APIResources {
			if strings.Contains(r.Name, "/") {
				continue
			}
			if !containsString(r.Verbs, "list") {
				continue
			}
			gvr := schema.GroupVersionResource{Group: gv.Group, Version: gv.Version, Resource: r.Name}
			if seen[gvr] {
				continue
			}
			seen[gvr] = true
			out = append(out, ResourceType{
				GVR:          gvr,
				Kind:         r.Kind,
				SingularName: r.SingularName,
				Namespaced:   r.Namespaced,
				ShortNames:   append([]string(nil), r.ShortNames...),
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].GVR.Group != out[j].GVR.Group {
			return out[i].GVR.Group < out[j].GVR.Group
		}
		if out[i].GVR.Resource != out[j].GVR.Resource {
			return out[i].GVR.Resource < out[j].GVR.Resource
		}
		return out[i].GVR.Version < out[j].GVR.Version
	})
	return out
}

// skipAPIGroup reports whether an API group only exposes transient aggregated
// metrics that should never be part of a backup.
func skipAPIGroup(group string) bool {
	switch group {
	case "metrics.k8s.io", "custom.metrics.k8s.io", "external.metrics.k8s.io":
		return true
	}
	return false
}

func filterItems(items []unstructured.Unstructured, defaultNamespace string, nsAllowed map[string]bool, lf *LabelFilter) []unstructured.Unstructured {
	out := make([]unstructured.Unstructured, 0, len(items))
	for i := range items {
		item := items[i]
		ns := item.GetNamespace()
		if ns == "" {
			ns = defaultNamespace
		}
		if ns != "" && nsAllowed != nil && !nsAllowed[ns] {
			continue
		}
		if strings.EqualFold(item.GetLabels()[excludeFromBackupLabel], "true") {
			continue
		}
		if !lf.Matches(item.GetLabels()) {
			continue
		}
		if item.GetNamespace() == "" && ns != "" {
			item.SetNamespace(ns)
		}
		out = append(out, item)
	}
	return out
}

// listObjects lists objects with pagination.
func listObjects(ctx context.Context, dyn dynamic.Interface, gvr schema.GroupVersionResource, namespace, selector string, pageSize int64) ([]unstructured.Unstructured, error) {
	var ri dynamic.ResourceInterface
	if namespace == "" {
		ri = dyn.Resource(gvr)
	} else {
		ri = dyn.Resource(gvr).Namespace(namespace)
	}
	var out []unstructured.Unstructured
	opts := metav1.ListOptions{LabelSelector: selector, Limit: pageSize}
	for {
		list, err := ri.List(ctx, opts)
		if err != nil {
			return out, err
		}
		for i := range list.Items {
			out = append(out, list.Items[i])
		}
		cont := list.GetContinue()
		if cont == "" {
			break
		}
		opts.Continue = cont
	}
	return out, nil
}

func qualifiedName(namespace, name string) string {
	if namespace == "" {
		return name
	}
	return namespace + "/" + name
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

func dedupeStrings(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, v := range in {
		if seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out
}

func toSet(in []string) map[string]bool {
	out := make(map[string]bool, len(in))
	for _, v := range in {
		out[v] = true
	}
	return out
}
