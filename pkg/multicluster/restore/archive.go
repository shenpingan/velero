package restore

import (
	"archive/tar"
	"compress/gzip"
	"fmt"
	"io"
	"path"
	"strings"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sjson "k8s.io/apimachinery/pkg/util/json"
)

// maxItemSize bounds the size of a single JSON item read from an archive.
const maxItemSize = 256 << 20 // 256 MiB

// Item is one Kubernetes object extracted from a Velero backup archive.
type Item struct {
	GVR           schema.GroupVersionResource
	Kind          string
	Namespaced    bool
	GroupResource string // e.g. "deployments.apps" or "configmaps"
	// Original coordinates as stored in the backup.
	OrigNamespace string
	OrigName      string
	// Effective coordinates after namespace mapping. Namespace is empty for
	// cluster-scoped objects.
	Namespace  string
	Name       string
	Object     *unstructured.Unstructured
	SourcePath string
}

// ReadArchive reads a Velero format backup archive (tar.gz) and returns the
// items it contains. It understands both the unversioned preferred layout
// written by velero-mc ("resources/<resource.group>/namespaces/<ns>/<name>.json")
// and the versioned layout written by upstream Velero (".../<version>/..." and
// ".../<version>-preferredversion/..."), deduplicating versioned copies.
func ReadArchive(r io.Reader) (items []Item, warnings []string, err error) {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return nil, nil, fmt.Errorf("open backup archive: %w", err)
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	index := map[string]int{}
	preferred := map[string]bool{}

	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, nil, fmt.Errorf("read backup archive: %w", err)
		}
		if hdr.Typeflag == tar.TypeDir {
			continue
		}
		name := strings.TrimPrefix(hdr.Name, "./")
		name = strings.TrimPrefix(name, "/")

		if name == path.Join(velerov1.MetadataDir, "version") {
			data, err := readEntry(tr, hdr.Size)
			if err != nil {
				return nil, nil, fmt.Errorf("read %s: %w", name, err)
			}
			ver := strings.TrimSpace(string(data))
			if !strings.HasPrefix(ver, "1.") {
				return nil, nil, fmt.Errorf("unsupported backup format version %q", ver)
			}
			continue
		}
		if !strings.HasPrefix(name, velerov1.ResourcesDir+"/") {
			// Unknown auxiliary files (for example metadata/revision) are ignored.
			continue
		}

		parts := strings.Split(name, "/")
		if len(parts) < 4 {
			warnings = append(warnings, fmt.Sprintf("ignoring malformed archive entry %q", name))
			continue
		}
		groupResource := parts[1]
		// parts[2] is either the scope directory ("cluster"/"namespaces") or a
		// version directory followed by the scope directory.
		scopeIdx := 2
		if parts[scopeIdx] != velerov1.ClusterScopedDir && parts[scopeIdx] != velerov1.NamespaceScopedDir {
			scopeIdx = 3
		}
		if scopeIdx >= len(parts) || (parts[scopeIdx] != velerov1.ClusterScopedDir && parts[scopeIdx] != velerov1.NamespaceScopedDir) {
			warnings = append(warnings, fmt.Sprintf("ignoring archive entry with unknown scope %q", name))
			continue
		}
		isPreferred := scopeIdx == 2

		var nsPart, fileName string
		if parts[scopeIdx] == velerov1.ClusterScopedDir {
			if len(parts) != scopeIdx+2 {
				warnings = append(warnings, fmt.Sprintf("ignoring malformed cluster-scoped archive entry %q", name))
				continue
			}
			fileName = parts[scopeIdx+1]
		} else {
			if len(parts) != scopeIdx+3 {
				warnings = append(warnings, fmt.Sprintf("ignoring malformed namespaced archive entry %q", name))
				continue
			}
			nsPart = parts[scopeIdx+1]
			fileName = parts[scopeIdx+2]
		}
		if !strings.HasSuffix(fileName, ".json") {
			warnings = append(warnings, fmt.Sprintf("ignoring non-JSON archive entry %q", name))
			continue
		}

		data, err := readEntry(tr, hdr.Size)
		if err != nil {
			return nil, nil, fmt.Errorf("read %s: %w", name, err)
		}
		var objMap map[string]interface{}
		if err := k8sjson.Unmarshal(data, &objMap); err != nil {
			return nil, nil, fmt.Errorf("decode %s: %w", name, err)
		}
		obj := &unstructured.Unstructured{Object: objMap}

		apiVersion := obj.GetAPIVersion()
		if apiVersion == "" {
			warnings = append(warnings, fmt.Sprintf("ignoring archive entry %q without apiVersion", name))
			continue
		}
		gv, err := schema.ParseGroupVersion(apiVersion)
		if err != nil {
			warnings = append(warnings, fmt.Sprintf("ignoring archive entry %q with invalid apiVersion %q", name, apiVersion))
			continue
		}
		resourceName, pathGroup := splitGroupResource(groupResource)
		group := gv.Group
		if group == "" {
			group = pathGroup
		}
		kind := obj.GetKind()
		objName := obj.GetName()
		if objName == "" {
			// Fall back to the file name (without .json) if metadata.name is missing.
			objName = strings.TrimSuffix(fileName, ".json")
		}
		namespaced := parts[scopeIdx] == velerov1.NamespaceScopedDir
		if namespaced && nsPart == "" {
			nsPart = obj.GetNamespace()
		}

		item := Item{
			GVR:           schema.GroupVersionResource{Group: group, Version: gv.Version, Resource: resourceName},
			Kind:          kind,
			Namespaced:    namespaced,
			GroupResource: groupResource,
			OrigNamespace: nsPart,
			OrigName:      objName,
			Namespace:     nsPart,
			Name:          objName,
			Object:        obj,
			SourcePath:    name,
		}
		key := fmt.Sprintf("%s/%s/%s/%s", groupResource, parts[scopeIdx], nsPart, objName)
		if existingIdx, ok := index[key]; ok {
			if isPreferred && !preferred[key] {
				items[existingIdx] = item
				preferred[key] = true
			}
			continue
		}
		index[key] = len(items)
		preferred[key] = isPreferred
		items = append(items, item)
	}

	return items, warnings, nil
}

func readEntry(r io.Reader, size int64) ([]byte, error) {
	if size > maxItemSize {
		return nil, fmt.Errorf("entry size %d exceeds limit %d", size, maxItemSize)
	}
	return io.ReadAll(io.LimitReader(r, maxItemSize+1))
}

func splitGroupResource(gr string) (resource, group string) {
	if idx := strings.Index(gr, "."); idx >= 0 {
		return gr[:idx], gr[idx+1:]
	}
	return gr, ""
}
