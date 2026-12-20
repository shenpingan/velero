package backup

import (
	"archive/tar"
	"compress/gzip"
	"fmt"
	"os"
	"path"
	"strings"
	"time"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
)

// BackupFormatVersion is written to metadata/version inside the archive and to
// status.formatVersion, matching Velero's current backup format version.
const BackupFormatVersion = "1.1.0"

// archiveWriter streams a gzip-compressed tar archive to a temporary file.
type archiveWriter struct {
	path string
	file *os.File
	gz   *gzip.Writer
	tw   *tar.Writer
}

func newArchiveWriter() (*archiveWriter, error) {
	f, err := os.CreateTemp("", "velero-mc-backup-*.tar.gz")
	if err != nil {
		return nil, fmt.Errorf("create temporary backup archive: %w", err)
	}
	gz := gzip.NewWriter(f)
	return &archiveWriter{path: f.Name(), file: f, gz: gz, tw: tar.NewWriter(gz)}, nil
}

func (a *archiveWriter) writeFile(name string, data []byte) error {
	hdr := &tar.Header{
		Name:     name,
		Size:     int64(len(data)),
		Typeflag: tar.TypeReg,
		Mode:     0o644,
		ModTime:  time.Now().UTC(),
	}
	if err := a.tw.WriteHeader(hdr); err != nil {
		return err
	}
	_, err := a.tw.Write(data)
	return err
}

// Close flushes tar/gzip buffers and returns the final archive size.
func (a *archiveWriter) Close() (int64, error) {
	if err := a.tw.Close(); err != nil {
		return 0, err
	}
	if err := a.gz.Close(); err != nil {
		return 0, err
	}
	if err := a.file.Close(); err != nil {
		return 0, err
	}
	st, err := os.Stat(a.path)
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

// Abort closes and removes the temporary archive. It is safe to call after Close.
func (a *archiveWriter) Abort() {
	_ = a.tw.Close()
	_ = a.gz.Close()
	_ = a.file.Close()
	_ = os.Remove(a.path)
}

// validPathComponent rejects values that could escape the resources/ directory.
func validPathComponent(s string) bool {
	return s != "" && s != "." && s != ".." && !strings.ContainsAny(s, `/\`) && !strings.Contains(s, "..")
}

// itemPath builds the Velero backup archive path for an item using the
// preferred (unversioned) layout:
//
//	resources/<resource[.group]>/namespaces/<namespace>/<name>.json
//	resources/<resource[.group]>/cluster/<name>.json
func itemPath(rt ResourceType, namespace, name string) (string, error) {
	if !validPathComponent(name) {
		return "", fmt.Errorf("invalid object name %q", name)
	}
	var rel string
	if namespace == "" {
		rel = path.Join(velerov1.ResourcesDir, rt.GroupResource(), velerov1.ClusterScopedDir, name+".json")
	} else {
		if !validPathComponent(namespace) {
			return "", fmt.Errorf("invalid namespace %q", namespace)
		}
		rel = path.Join(velerov1.ResourcesDir, rt.GroupResource(), velerov1.NamespaceScopedDir, namespace, name+".json")
	}
	if !strings.HasPrefix(rel, velerov1.ResourcesDir+"/") {
		return "", fmt.Errorf("item path %q escapes the resources directory", rel)
	}
	return rel, nil
}
