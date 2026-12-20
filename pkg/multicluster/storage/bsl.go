package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
)

// SecretGetter reads a single key from a Secret in the controller namespace.
type SecretGetter func(ctx context.Context, name, key string) ([]byte, error)

// S3Config is the fully resolved S3 connection configuration for a BackupStorageLocation.
type S3Config struct {
	Endpoint       string // host[:port], without scheme
	Region         string
	Bucket         string
	AccessKey      string
	SecretKey      string
	SessionToken   string
	UseSSL         bool
	ForcePathStyle bool
	CACert         []byte
}

// S3ConfigFromBSL resolves a Velero BackupStorageLocation into an S3Config.
//
// Supported BSL fields:
//   - spec.provider: "aws" (or "s3"), S3-compatible storage
//   - spec.objectStorage.bucket / prefix / caCert / caCertRef
//   - spec.credential: Secret (in the BSL namespace) with an AWS INI style key
//     ("[default]\naws_access_key_id=...\naws_secret_access_key=...")
//   - spec.config: region, s3Url, s3ForcePathStyle
//
// If spec.credential is not set, AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY /
// AWS_SESSION_TOKEN from the controller environment are used.
func S3ConfigFromBSL(ctx context.Context, bsl *velerov1.BackupStorageLocation, getSecret SecretGetter) (*S3Config, error) {
	if bsl == nil {
		return nil, errors.New("backup storage location is nil")
	}
	provider := strings.ToLower(strings.TrimSpace(bsl.Spec.Provider))
	if provider != "" && provider != "aws" && provider != "s3" {
		return nil, fmt.Errorf("backup storage location %q: unsupported provider %q (velero-mc supports S3 compatible storage with provider aws/s3)", bsl.Name, bsl.Spec.Provider)
	}
	if bsl.Spec.ObjectStorage == nil || strings.TrimSpace(bsl.Spec.ObjectStorage.Bucket) == "" {
		return nil, fmt.Errorf("backup storage location %q: spec.objectStorage.bucket is required", bsl.Name)
	}

	cfg := &S3Config{
		Bucket:         strings.TrimSpace(bsl.Spec.ObjectStorage.Bucket),
		Region:         strings.TrimSpace(bsl.Spec.Config["region"]),
		ForcePathStyle: false,
		UseSSL:         true,
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}

	rawURL := strings.TrimSpace(bsl.Spec.Config["s3Url"])
	if rawURL == "" {
		cfg.Endpoint = fmt.Sprintf("s3.%s.amazonaws.com", cfg.Region)
	} else {
		endpoint, secure, err := parseS3URL(rawURL)
		if err != nil {
			return nil, fmt.Errorf("backup storage location %q: invalid spec.config.s3Url: %w", bsl.Name, err)
		}
		cfg.Endpoint = endpoint
		cfg.UseSSL = secure
		// Custom endpoints (MinIO, Ceph RGW, ...) generally require path style access.
		cfg.ForcePathStyle = true
	}
	if v, ok := bsl.Spec.Config["s3ForcePathStyle"]; ok && strings.TrimSpace(v) != "" {
		parsed, err := strconv.ParseBool(strings.TrimSpace(v))
		if err != nil {
			return nil, fmt.Errorf("backup storage location %q: invalid spec.config.s3ForcePathStyle %q: %w", bsl.Name, v, err)
		}
		cfg.ForcePathStyle = parsed
	}

	// Credentials.
	if bsl.Spec.Credential != nil {
		if getSecret == nil {
			return nil, fmt.Errorf("backup storage location %q: credential secret %q referenced but no secret access is configured", bsl.Name, bsl.Spec.Credential.Name)
		}
		key := bsl.Spec.Credential.Key
		if key == "" {
			key = "cloud"
		}
		data, err := getSecret(ctx, bsl.Spec.Credential.Name, key)
		if err != nil {
			return nil, fmt.Errorf("backup storage location %q: read credential secret %s/%s: %w", bsl.Name, bsl.Spec.Credential.Name, key, err)
		}
		ak, sk, token, err := ParseAWSCredentials(data)
		if err != nil {
			return nil, fmt.Errorf("backup storage location %q: parse credential secret %s/%s: %w", bsl.Name, bsl.Spec.Credential.Name, key, err)
		}
		cfg.AccessKey, cfg.SecretKey, cfg.SessionToken = ak, sk, token
	} else {
		cfg.AccessKey = os.Getenv("AWS_ACCESS_KEY_ID")
		cfg.SecretKey = os.Getenv("AWS_SECRET_ACCESS_KEY")
		cfg.SessionToken = os.Getenv("AWS_SESSION_TOKEN")
	}
	if cfg.AccessKey == "" || cfg.SecretKey == "" {
		return nil, fmt.Errorf("backup storage location %q: no S3 credentials found (set spec.credential or AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY)", bsl.Name)
	}

	// Optional custom CA bundle.
	if bsl.Spec.ObjectStorage.CACertRef != nil {
		if getSecret == nil {
			return nil, fmt.Errorf("backup storage location %q: caCertRef referenced but no secret access is configured", bsl.Name)
		}
		ca, err := getSecret(ctx, bsl.Spec.ObjectStorage.CACertRef.Name, bsl.Spec.ObjectStorage.CACertRef.Key)
		if err != nil {
			return nil, fmt.Errorf("backup storage location %q: read caCertRef secret %s/%s: %w", bsl.Name, bsl.Spec.ObjectStorage.CACertRef.Name, bsl.Spec.ObjectStorage.CACertRef.Key, err)
		}
		cfg.CACert = ca
	} else if len(bsl.Spec.ObjectStorage.CACert) > 0 {
		cfg.CACert = bsl.Spec.ObjectStorage.CACert
	}

	return cfg, nil
}

func parseS3URL(raw string) (endpoint string, secure bool, err error) {
	if !strings.Contains(raw, "://") {
		return strings.TrimRight(raw, "/"), true, nil
	}
	idx := strings.Index(raw, "://")
	scheme := strings.ToLower(raw[:idx])
	rest := raw[idx+3:]
	if scheme != "http" && scheme != "https" {
		return "", false, fmt.Errorf("unsupported scheme %q", scheme)
	}
	host := rest
	if slash := strings.Index(host, "/"); slash >= 0 {
		host = host[:slash]
	}
	if host == "" {
		return "", false, errors.New("missing host")
	}
	return host, scheme == "https", nil
}

// ParseAWSCredentials parses a Velero/AWS INI style credentials file, e.g.
//
//	[default]
//	aws_access_key_id = AKIA...
//	aws_secret_access_key = ...
//	aws_session_token = ...   # optional
//
// Keys are matched case-insensitively; surrounding quotes are removed.
func ParseAWSCredentials(data []byte) (accessKey, secretKey, sessionToken string, err error) {
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") || strings.HasPrefix(line, "[") {
			continue
		}
		eq := strings.Index(line, "=")
		if eq < 0 {
			continue
		}
		k := strings.ToLower(strings.TrimSpace(line[:eq]))
		v := strings.Trim(strings.TrimSpace(line[eq+1:]), `"'`)
		switch k {
		case "aws_access_key_id", "accesskeyid", "access_key_id":
			accessKey = v
		case "aws_secret_access_key", "secretaccesskey", "secret_access_key":
			secretKey = v
		case "aws_session_token", "sessiontoken", "session_token":
			sessionToken = v
		}
	}
	if accessKey == "" || secretKey == "" {
		return "", "", "", errors.New("aws_access_key_id and aws_secret_access_key are required")
	}
	return accessKey, secretKey, sessionToken, nil
}
