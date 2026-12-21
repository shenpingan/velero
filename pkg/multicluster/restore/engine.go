package restore

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strings"
	"time"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/velero-io/velero/pkg/multicluster/backup"
	"github.com/velero-io/velero/pkg/multicluster/cluster"
	"github.com/velero-io/velero/pkg/multicluster/logbuf"
)

// Existing resource policies supported by velero-mc restore.
const (
	ExistingResourcePolicyNone   = "none"
	ExistingResourcePolicyUpdate = "update"
)

// NonRestorableResources are never restored. The list mirrors Velero's
// non-restorable resources and the backup defaults (so a backup produced by
// upstream Velero cannot accidentally restore PVC/PV or Velero internals).
var NonRestorableResources = []string{
	"nodes",
	"events",
	"events.events.k8s.io",
	"backups.velero.io",
	"restores.velero.io",
	"schedules.velero.io",
	"backupstoragelocations.velero.io",
	"volumesnapshotlocations.velero.io",
	"deletebackuprequests.velero.io",
	"downloadrequests.velero.io",
	"podvolumebackups.velero.io",
	"podvolumerestores.velero.io",
	"backuprepositories.velero.io",
	"resticrepositories.velero.io",
	"serverstatusrequests.velero.io",
	"tokenrequests.velero.io",
	"csinodes.storage.k8s.io",
	"volumeattachments.storage.k8s.io",
	"volumesnapshots.snapshot.storage.k8s.io",
	"volumesnapshotcontents.snapshot.storage.k8s.io",
	"volumesnapshotclasses.snapshot.storage.k8s.io",
	"persistentvolumeclaims",
	"persistentvolumes",
}

// Options carries controller-side settings for a restore run.
type Options struct {
	// ExcludedResources are additional resource exclusions (from ManagedCluster).
	ExcludedResources []string
	// CRDEstablishTimeout is how long to wait for a restored CRD to become
	// Established before restoring custom resources that depend on it.
	CRDEstablishTimeout time.Duration
}

// Result is the outcome of a restore run.
type Result struct {
	TotalItems    int
	ItemsRestored int
	ItemsSkipped  int
	Warnings      []string
	Errors        []string
	Log           *logbuf.Buffer
}

type outcome string

const (
	outcomeCreated outcome = "created"
	outcomeUpdated outcome = "updated"
	outcomeSkipped outcome = "skipped"
)

// restorePriorities orders resources so dependencies are created first.
var restorePriorities = map[string]int{
	"customresourcedefinitions.apiextensions.k8s.io": 10,
	"namespaces":                                                   20,
	"storageclasses.storage.k8s.io":                                30,
	"priorityclasses.scheduling.k8s.io":                            31,
	"ingressclasses.networking.k8s.io":                             32,
	"clusterroles.rbac.authorization.k8s.io":                       33,
	"clusterrolebindings.rbac.authorization.k8s.io":                34,
	"validatingwebhookconfigurations.admissionregistration.k8s.io": 35,
	"mutatingwebhookconfigurations.admissionregistration.k8s.io":   36,
	"serviceaccounts":                                              40,
	"secrets":                                                      41,
	"configmaps":                                                   42,
	"resourcequotas":                                               43,
	"limitranges":                                                  44,
	"poddisruptionbudgets.policy":                                  45,
	"roles.rbac.authorization.k8s.io":                              46,
	"rolebindings.rbac.authorization.k8s.io":                       47,
	"services":                                                     48,
	"networkpolicies.networking.k8s.io":                            49,
	"deployments.apps":                                             60,
	"statefulsets.apps":                                            61,
	"daemonsets.apps":                                              62,
	"replicasets.apps":                                             63,
	"replicationcontrollers":                                       64,
	"jobs.batch":                                                   65,
	"cronjobs.batch":                                               66,
	"pods":                                                         80,
	"horizontalpodautoscalers.autoscaling":                         81,
	"ingresses.networking.k8s.io":                                  82,
	"podtemplates":                                                 83,
}

// Run restores a Velero format backup archive into the sub cluster described
// by client. Fatal errors (unreadable archive, invalid spec) are returned;
// per-object failures are collected in Result.Errors and make the restore
// PartiallyFailed.
func Run(ctx context.Context, logger *slog.Logger, client cluster.Client, spec *velerov1.RestoreSpec, archive io.Reader, opts Options) (*Result, error) {
	if spec == nil {
		spec = &velerov1.RestoreSpec{}
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	if opts.CRDEstablishTimeout <= 0 {
		opts.CRDEstablishTimeout = 10 * time.Second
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

	items, archiveWarnings, err := ReadArchive(archive)
	if err != nil {
		return nil, err
	}
	for _, w := range archiveWarnings {
		warn("%s", w)
	}

	policy, err := normalizeExistingResourcePolicy(spec.ExistingResourcePolicy)
	if err != nil {
		return nil, err
	}
	labelFilter, err := backup.NewLabelFilter(spec.LabelSelector, spec.OrLabelSelectors)
	if err != nil {
		return nil, fmt.Errorf("invalid restore label selector: %w", err)
	}

	plan := buildPlan(items, spec, labelFilter, opts)
	res.TotalItems = len(plan)
	info("Restore plan: %d of %d items in backup archive selected (existingResourcePolicy=%s)", len(plan), len(items), policy)
	if len(plan) == 0 {
		return res, nil
	}

	e := &executor{
		ctx:               ctx,
		dyn:               client.Dynamic(),
		spec:              spec,
		policy:            policy,
		opts:              opts,
		res:               res,
		info:              info,
		warn:              warn,
		fail:              fail,
		ensuredNamespaces: map[string]bool{},
	}

	for _, item := range plan {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if item.Namespaced && item.Namespace != "" && !e.ensuredNamespaces[item.Namespace] {
			if err := e.ensureNamespace(item.Namespace); err != nil {
				fail("error ensuring target namespace %q for %s %s: %v", item.Namespace, item.GroupResource, item.Name, err)
				continue
			}
		}
		result, err := e.apply(item)
		if err != nil {
			fail("error restoring %s %s: %v", item.GroupResource, qualifiedName(item.Namespace, item.Name), err)
			continue
		}
		switch result {
		case outcomeCreated:
			res.ItemsRestored++
			info("Restored %s %s", item.GroupResource, qualifiedName(item.Namespace, item.Name))
		case outcomeUpdated:
			res.ItemsRestored++
			info("Updated %s %s", item.GroupResource, qualifiedName(item.Namespace, item.Name))
		case outcomeSkipped:
			res.ItemsSkipped++
			info("Skipped existing %s %s (existingResourcePolicy=%s)", item.GroupResource, qualifiedName(item.Namespace, item.Name), policy)
		}

		if isNamespaceObject(item) {
			e.ensuredNamespaces[item.Name] = true
		}
		if isCRD(item) {
			if err := e.waitForCRDEstablished(item.Name); err != nil {
				fail("CRD %q was created but is not established: %v", item.Name, err)
			}
		}
	}

	info("Restore finished: total=%d restored=%d skipped=%d errors=%d warnings=%d", res.TotalItems, res.ItemsRestored, res.ItemsSkipped, len(res.Errors), len(res.Warnings))
	return res, nil
}

func normalizeExistingResourcePolicy(p velerov1.ResourcePolicyType) (string, error) {
	switch strings.ToLower(strings.TrimSpace(string(p))) {
	case "", ExistingResourcePolicyNone:
		return ExistingResourcePolicyNone, nil
	case ExistingResourcePolicyUpdate:
		return ExistingResourcePolicyUpdate, nil
	default:
		return "", fmt.Errorf("unsupported restore existingResourcePolicy %q (supported: none, update)", p)
	}
}

func buildPlan(items []Item, spec *velerov1.RestoreSpec, labelFilter *backup.LabelFilter, opts Options) []Item {
	excludes := make([]string, 0, len(NonRestorableResources)+len(spec.ExcludedResources)+len(opts.ExcludedResources))
	excludes = append(excludes, NonRestorableResources...)
	excludes = append(excludes, spec.ExcludedResources...)
	excludes = append(excludes, opts.ExcludedResources...)
	matcher := backup.NewResourceMatcher(spec.IncludedResources, excludes)
	includeAllResources := len(spec.IncludedResources) == 0 || containsString(spec.IncludedResources, "*")

	restoreClusterScoped := true
	if spec.IncludeClusterResources != nil {
		restoreClusterScoped = *spec.IncludeClusterResources
	}

	excludedNS := toStringSet(spec.ExcludedNamespaces)
	allNamespaces := len(spec.IncludedNamespaces) == 0 || containsString(spec.IncludedNamespaces, "*")
	nsInScope := func(ns string) bool {
		if excludedNS[ns] {
			return false
		}
		if allNamespaces {
			return true
		}
		for _, inc := range spec.IncludedNamespaces {
			if inc == ns || inc == "*" {
				return true
			}
		}
		return false
	}

	plan := make([]Item, 0, len(items))
	for _, item := range items {
		rt := backup.ResourceType{GVR: item.GVR, Kind: item.Kind, Namespaced: item.Namespaced}
		if backup.IsForcedExcluded(rt) || derivedWorkload(item) {
			continue
		}
		if matcher.Excluded(rt) {
			continue
		}
		if !includeAllResources && !matcher.IncludedExplicitly(rt) {
			continue
		}
		if !labelFilter.Matches(item.Object.GetLabels()) {
			continue
		}

		itemCopy := item
		itemCopy.Namespace = ""
		itemCopy.Name = item.OrigName

		isNamespaceObject := !item.Namespaced && item.GVR.Group == "" && item.GVR.Resource == "namespaces"
		switch {
		case isNamespaceObject:
			if !nsInScope(item.OrigName) {
				continue
			}
			target := item.OrigName
			if mapped, ok := spec.NamespaceMapping[item.OrigName]; ok && mapped != "" {
				target = mapped
			}
			itemCopy.Name = target
		case item.Namespaced:
			if !nsInScope(item.OrigNamespace) {
				continue
			}
			targetNS := item.OrigNamespace
			if mapped, ok := spec.NamespaceMapping[item.OrigNamespace]; ok && mapped != "" {
				targetNS = mapped
			}
			itemCopy.Namespace = targetNS
		default:
			if !restoreClusterScoped {
				continue
			}
		}
		plan = append(plan, itemCopy)
	}

	sort.SliceStable(plan, func(i, j int) bool {
		pi, pj := priorityOf(plan[i].GVR), priorityOf(plan[j].GVR)
		if pi != pj {
			return pi < pj
		}
		if plan[i].GroupResource != plan[j].GroupResource {
			return plan[i].GroupResource < plan[j].GroupResource
		}
		if plan[i].Namespace != plan[j].Namespace {
			return plan[i].Namespace < plan[j].Namespace
		}
		return plan[i].Name < plan[j].Name
	})
	return plan
}

func priorityOf(gvr schema.GroupVersionResource) int {
	key := gvr.Resource
	if gvr.Group != "" {
		key += "." + gvr.Group
	}
	if p, ok := restorePriorities[key]; ok {
		return p
	}
	return 100
}

type executor struct {
	ctx               context.Context
	dyn               dynamic.Interface
	spec              *velerov1.RestoreSpec
	policy            string
	opts              Options
	res               *Result
	info              func(string, ...interface{})
	warn              func(string, ...interface{})
	fail              func(string, ...interface{})
	ensuredNamespaces map[string]bool
}

// apply retries transient failures (for example a CRD that has just been
// created but is not served yet).
func (e *executor) apply(item Item) (outcome, error) {
	const maxAttempts = 4
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		obj, err := prepareObject(&item, e.spec)
		if err != nil {
			return "", err
		}
		result, err := e.tryApply(item, obj)
		if err == nil {
			return result, nil
		}
		lastErr = err
		if !isRetryable(err) || attempt == maxAttempts {
			break
		}
		select {
		case <-e.ctx.Done():
			return "", e.ctx.Err()
		case <-time.After(time.Duration(attempt) * 200 * time.Millisecond):
		}
	}
	return "", lastErr
}

func (e *executor) tryApply(item Item, obj *unstructured.Unstructured) (outcome, error) {
	resourceClient := e.dyn.Resource(item.GVR)
	var ri dynamic.ResourceInterface = resourceClient
	if item.Namespace != "" {
		ri = resourceClient.Namespace(item.Namespace)
	}

	existing, getErr := ri.Get(e.ctx, item.Name, metav1.GetOptions{})
	if getErr != nil && !apierrors.IsNotFound(getErr) {
		return "", fmt.Errorf("get existing object: %w", getErr)
	}
	if getErr == nil {
		if e.policy == ExistingResourcePolicyNone {
			return outcomeSkipped, nil
		}
		// ExistingResourcePolicyUpdate
		obj.SetResourceVersion(existing.GetResourceVersion())
		preserveImmutableForUpdate(item.GVR, existing, obj)
		if _, err := ri.Update(e.ctx, obj, metav1.UpdateOptions{}); err != nil {
			return "", fmt.Errorf("update: %w", err)
		}
		return outcomeUpdated, nil
	}

	if _, err := ri.Create(e.ctx, obj, metav1.CreateOptions{}); err != nil {
		if apierrors.IsAlreadyExists(err) {
			if e.policy == ExistingResourcePolicyNone {
				return outcomeSkipped, nil
			}
			// Race between get and create under the update policy: retry so the
			// next attempt performs get + update.
			return "", err
		}
		return "", fmt.Errorf("create: %w", err)
	}
	return outcomeCreated, nil
}

// ensureNamespace makes sure a target namespace exists (needed when namespace
// mapping renames namespaces or when the namespace object is not in the backup).
func (e *executor) ensureNamespace(name string) error {
	if e.ensuredNamespaces[name] {
		return nil
	}
	nsGVR := schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}
	ns := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1",
		"kind":       "Namespace",
		"metadata":   map[string]interface{}{"name": name},
	}}
	if _, err := e.dyn.Resource(nsGVR).Create(e.ctx, ns, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	e.ensuredNamespaces[name] = true
	return nil
}

func (e *executor) waitForCRDEstablished(name string) error {
	crdGVR := schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}
	deadline := time.Now().Add(e.opts.CRDEstablishTimeout)
	for {
		crd, err := e.dyn.Resource(crdGVR).Get(e.ctx, name, metav1.GetOptions{})
		if err == nil {
			conditions, _, _ := unstructured.NestedSlice(crd.Object, "status", "conditions")
			for _, raw := range conditions {
				cond, ok := raw.(map[string]interface{})
				if !ok {
					continue
				}
				typ, _, _ := unstructured.NestedString(cond, "type")
				status, _, _ := unstructured.NestedString(cond, "status")
				if typ == "Established" && status == "True" {
					return nil
				}
			}
		} else if !apierrors.IsNotFound(err) {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out after %s", e.opts.CRDEstablishTimeout)
		}
		select {
		case <-e.ctx.Done():
			return e.ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func preserveImmutableForUpdate(gvr schema.GroupVersionResource, existing, obj *unstructured.Unstructured) {
	if gvr.Group != "" || gvr.Resource != "services" {
		return
	}
	for _, field := range []string{"clusterIP", "clusterIPs", "ipFamilies", "ipFamilyPolicy", "healthCheckNodePort"} {
		if v, found, err := unstructured.NestedFieldCopy(existing.Object, "spec", field); err == nil && found {
			_ = unstructured.SetNestedField(obj.Object, v, "spec", field)
		}
	}
}

func isRetryable(err error) bool {
	if err == nil {
		return false
	}
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) ||
		apierrors.IsServerTimeout(err) || apierrors.IsTimeout(err) || apierrors.IsTooManyRequests(err) ||
		apierrors.IsServiceUnavailable(err) || apierrors.IsInternalError(err) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "no matches for kind") ||
		strings.Contains(msg, "not yet established") ||
		strings.Contains(msg, "the server could not find the requested resource")
}

func isNamespaceObject(item Item) bool {
	return !item.Namespaced && item.GVR.Group == "" && item.GVR.Resource == "namespaces"
}

func isCRD(item Item) bool {
	return !item.Namespaced && item.GVR.Group == "apiextensions.k8s.io" && item.GVR.Resource == "customresourcedefinitions"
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

func toStringSet(list []string) map[string]bool {
	out := make(map[string]bool, len(list))
	for _, v := range list {
		out[v] = true
	}
	return out
}

// A workload controller recreates its own children. Replaying completed Jobs can
// repeat externally visible work, even when their parent no longer exists.
func derivedWorkload(item Item) bool {
	switch item.GroupResource {
	case "jobs.batch":
		if done, _, _ := unstructured.NestedString(item.Object.Object, "status", "completionTime"); done != "" {
			return true
		}
		conditions, _, _ := unstructured.NestedSlice(item.Object.Object, "status", "conditions")
		for _, raw := range conditions {
			cond, _ := raw.(map[string]any)
			if cond["status"] == "True" && (cond["type"] == "Complete" || cond["type"] == "Failed") {
				return true
			}
		}
	case "pods", "replicasets.apps":
	default:
		return false
	}
	return metav1.GetControllerOf(item.Object) != nil
}
