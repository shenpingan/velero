// Package storage implements the Velero-compatible object storage layout used
// by velero-mc (S3 via a Velero BackupStorageLocation) and an in-memory store
// used by tests.
package storage

import (
	"context"
	"errors"
	"io"
	"path"
	"regexp"
	"strings"
)

// ErrObjectNotFound is returned by ObjectStore implementations when a key does
// not exist.
var ErrObjectNotFound = errors.New("object not found")

// ObjectStore is the minimal object storage abstraction needed by velero-mc.
// Keys are always slash-separated paths relative to the bucket root.
type ObjectStore interface {
	Put(ctx context.Context, key string, r io.Reader, size int64, contentType string) error
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	Stat(ctx context.Context, key string) (int64, error)
	Create(ctx context.Context, key string, data []byte) error
	List(ctx context.Context, prefix string) ([]string, error)
	Delete(ctx context.Context, key string) error
}

var dnsSubdomain = regexp.MustCompile(`^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$`)

// ValidateName validates a backup/restore name that becomes part of an object key.
func ValidateName(kind, name string) error {
	if name == "" {
		return errors.New(kind + " name is empty")
	}
	if len(name) > 253 || !dnsSubdomain.MatchString(name) || strings.Contains(name, "..") {
		return errors.New(kind + " name " + name + " is not a valid DNS subdomain name")
	}
	return nil
}

// NormalizePrefix cleans a storage prefix. The empty prefix is valid and means
// the bucket root. Absolute paths, backslashes and "."/".." segments are rejected
// so that a prefix can never escape the configured BSL prefix.
func NormalizePrefix(prefix string) (string, error) {
	prefix = strings.TrimSpace(prefix)
	if prefix == "" {
		return "", nil
	}
	if strings.Contains(prefix, "\\") {
		return "", errors.New("storage prefix must not contain backslashes")
	}
	if strings.HasPrefix(prefix, "/") {
		return "", errors.New("storage prefix must be relative to the bucket/BSL prefix")
	}
	prefix = strings.TrimRight(prefix, "/")
	for _, seg := range strings.Split(prefix, "/") {
		switch seg {
		case "", ".", "..":
			return "", errors.New("storage prefix must not contain empty, '.' or '..' segments")
		}
	}
	return prefix, nil
}

// JoinPrefix joins prefix parts into a clean, relative object key prefix.
func JoinPrefix(parts ...string) string {
	clean := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.Trim(strings.TrimSpace(p), "/")
		if p != "" {
			clean = append(clean, p)
		}
	}
	if len(clean) == 0 {
		return ""
	}
	return strings.Trim(path.Join(clean...), "/")
}

// ClusterPrefix resolves the cluster-relative directory (under a BSL prefix)
// for a sub cluster. Precedence: request annotation override, then
// ManagedCluster.spec.storagePrefix, then the default "clusters/<clusterName>".
func ClusterPrefix(clusterName, clusterStoragePrefix, override string) (string, error) {
	raw := override
	if raw == "" {
		raw = clusterStoragePrefix
	}
	if raw == "" {
		raw = path.Join("clusters", clusterName)
	}
	return NormalizePrefix(raw)
}

// EffectivePrefix combines the BackupStorageLocation prefix with the
// cluster-relative directory. Every cluster therefore gets its own directory
// even when clusters share a single BSL. If the BSL prefix already points at
// the cluster directory (for example a dedicated per-cluster BSL with prefix
// "clusters/prod-a"), the directory is not duplicated.
func EffectivePrefix(bslPrefix, clusterPrefix string) (string, error) {
	base, err := NormalizePrefix(bslPrefix)
	if err != nil {
		return "", err
	}
	rel, err := NormalizePrefix(clusterPrefix)
	if err != nil {
		return "", err
	}
	if rel == "" || base == "" {
		return JoinPrefix(base, rel), nil
	}
	if base == rel || strings.HasSuffix(base, "/"+rel) {
		return base, nil
	}
	return JoinPrefix(base, rel), nil
}

// BackupDir is "<prefix>/backups/<backupName>".
func BackupDir(prefix, backupName string) string {
	return JoinPrefix(prefix, "backups", backupName)
}

// BackupMetadataKey is "<prefix>/backups/<backupName>/velero-backup.json".
func BackupMetadataKey(prefix, backupName string) string {
	return JoinPrefix(prefix, "backups", backupName, "velero-backup.json")
}

// BackupTarballKey is "<prefix>/backups/<backupName>/<backupName>.tar.gz".
func BackupTarballKey(prefix, backupName string) string {
	return JoinPrefix(prefix, "backups", backupName, backupName+".tar.gz")
}

// BackupLogsKey is "<prefix>/backups/<backupName>/<backupName>-logs.gz".
func BackupLogsKey(prefix, backupName string) string {
	return JoinPrefix(prefix, "backups", backupName, backupName+"-logs.gz")
}

// RestoreDir is "<prefix>/restores/<restoreName>".
func RestoreDir(prefix, restoreName string) string {
	return JoinPrefix(prefix, "restores", restoreName)
}

// RestoreLogsKey is "<prefix>/restores/<restoreName>/restore-<restoreName>-logs.gz".
func RestoreLogsKey(prefix, restoreName string) string {
	return JoinPrefix(prefix, "restores", restoreName, "restore-"+restoreName+"-logs.gz")
}
