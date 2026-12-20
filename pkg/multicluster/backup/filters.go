package backup

import (
	"errors"
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// ForcedExcludedResources are never backed up and never restored, regardless of
// what a Backup/Restore or ManagedCluster specifies. This is the core
// requirement of velero-mc: sub cluster PVC/PV resources are not handled.
var ForcedExcludedResources = []string{
	"persistentvolumeclaims",
	"persistentvolumes",
}

// DefaultExcludedResources mirrors Velero's defaults (events, Velero internal
// resources, non-portable cluster state) plus volume snapshot objects, which
// are meaningless without PVC/PV.
var DefaultExcludedResources = []string{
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
}

// IsForcedExcluded reports whether rt is a PVC or PV resource type. It is
// checked before any user supplied include/exclude filter.
func IsForcedExcluded(rt ResourceType) bool {
	switch strings.ToLower(rt.GVR.Resource) {
	case "persistentvolumeclaims", "persistentvolumes":
		return true
	}
	switch strings.ToLower(rt.Kind) {
	case "persistentvolumeclaim", "persistentvolume":
		return true
	}
	return false
}

// ResourceType describes one backupable API resource discovered on a sub cluster.
type ResourceType struct {
	GVR          schema.GroupVersionResource
	Kind         string
	SingularName string
	Namespaced   bool
	ShortNames   []string
}

// GroupResource returns "resource" for the core group and "resource.group"
// otherwise, matching Velero's archive directory naming.
func (rt ResourceType) GroupResource() string {
	if rt.GVR.Group == "" {
		return rt.GVR.Resource
	}
	return rt.GVR.Resource + "." + rt.GVR.Group
}

// ResourceMatcher implements include/exclude filtering with Velero-like tokens:
// "pods", "po", "deployments.apps", or "*". A token without a group matches the
// resource in any API group; a token with a group must match that group.
type ResourceMatcher struct {
	include        []string
	exclude        []string
	includeAll     bool
	hasIncludeList bool
}

// NewResourceMatcher builds a matcher from include and exclude token lists.
func NewResourceMatcher(included, excluded []string) *ResourceMatcher {
	m := &ResourceMatcher{}
	for _, t := range included {
		t = normalizeToken(t)
		if t == "" {
			continue
		}
		m.hasIncludeList = true
		if t == "*" {
			m.includeAll = true
			continue
		}
		m.include = append(m.include, t)
	}
	for _, t := range excluded {
		t = normalizeToken(t)
		if t == "" {
			continue
		}
		m.exclude = append(m.exclude, t)
	}
	return m
}

func normalizeToken(t string) string {
	return strings.ToLower(strings.TrimSpace(t))
}

func (m *ResourceMatcher) matchesAny(tokens []string, rt ResourceType) bool {
	for _, tok := range tokens {
		if tokenMatches(tok, rt) {
			return true
		}
	}
	return false
}

func tokenMatches(tok string, rt ResourceType) bool {
	if tok == "*" {
		return true
	}
	name, group, hasGroup := strings.Cut(tok, ".")
	if !resourceNameMatches(name, rt) {
		return false
	}
	if !hasGroup {
		return true
	}
	return strings.EqualFold(rt.GVR.Group, group)
}

func resourceNameMatches(name string, rt ResourceType) bool {
	if strings.EqualFold(rt.GVR.Resource, name) || strings.EqualFold(rt.SingularName, name) || strings.EqualFold(rt.Kind, name) {
		return true
	}
	for _, sn := range rt.ShortNames {
		if strings.EqualFold(sn, name) {
			return true
		}
	}
	return false
}

// Allows reports whether rt should be processed. Forced exclusions and
// exclusions always win over inclusions.
func (m *ResourceMatcher) Allows(rt ResourceType) bool {
	if IsForcedExcluded(rt) {
		return false
	}
	if m.matchesAny(m.exclude, rt) {
		return false
	}
	if !m.hasIncludeList || m.includeAll {
		return true
	}
	return m.matchesAny(m.include, rt)
}

// Excluded reports whether rt is explicitly excluded (used by the restore side,
// where the default is to include everything not excluded).
func (m *ResourceMatcher) Excluded(rt ResourceType) bool {
	return IsForcedExcluded(rt) || m.matchesAny(m.exclude, rt)
}

// IncludedExplicitly reports whether rt matches a non-wildcard include token.
func (m *ResourceMatcher) IncludedExplicitly(rt ResourceType) bool {
	return m.matchesAny(m.include, rt)
}

// LabelFilter evaluates a Velero-style label selector (LabelSelector OR a list
// of OrLabelSelectors) against an object's labels.
type LabelFilter struct {
	selectors []labels.Selector
	// serverSelector is non-empty when the filter can be sent to the API server
	// as a single label selector string.
	serverSelector string
}

// NewLabelFilter compiles labelSelector / orLabelSelectors.
func NewLabelFilter(labelSelector *metav1.LabelSelector, orSelectors []*metav1.LabelSelector) (*LabelFilter, error) {
	if labelSelector != nil && len(orSelectors) > 0 {
		return nil, errors.New("labelSelector and orLabelSelectors cannot both be set")
	}
	f := &LabelFilter{}
	if labelSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(labelSelector)
		if err != nil {
			return nil, err
		}
		f.selectors = append(f.selectors, sel)
		f.serverSelector = sel.String()
	}
	for i, ls := range orSelectors {
		if ls == nil {
			return nil, fmt.Errorf("orLabelSelectors[%d] is null", i)
		}
		sel, err := metav1.LabelSelectorAsSelector(ls)
		if err != nil {
			return nil, err
		}
		f.selectors = append(f.selectors, sel)
	}
	return f, nil
}

// Empty reports whether no selector is configured (everything matches).
func (f *LabelFilter) Empty() bool {
	return f == nil || len(f.selectors) == 0
}

// Matches reports whether labels satisfy the filter. A nil filter matches all.
func (f *LabelFilter) Matches(objLabels map[string]string) bool {
	if f.Empty() {
		return true
	}
	set := labels.Set(objLabels)
	for _, sel := range f.selectors {
		if sel.Matches(set) {
			return true
		}
	}
	return false
}

// ServerSelector returns a label selector string for list calls, or "" when the
// filter must be evaluated client-side (multiple OR selectors or no filter).
func (f *LabelFilter) ServerSelector() string {
	if f == nil {
		return ""
	}
	return f.serverSelector
}
