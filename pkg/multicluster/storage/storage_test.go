package storage

import (
	"context"
	"errors"
	"strings"
	"testing"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	corev1 "k8s.io/api/core/v1"
)

func TestNormalizePrefix(t *testing.T) {
	valid := map[string]string{
		"":                 "",
		"  ":               "",
		"clusters/prod-a":  "clusters/prod-a",
		"clusters/prod-a/": "clusters/prod-a",
	}
	for in, want := range valid {
		got, err := NormalizePrefix(in)
		if err != nil {
			t.Fatalf("NormalizePrefix(%q) unexpected error: %v", in, err)
		}
		if got != want {
			t.Errorf("NormalizePrefix(%q) = %q, want %q", in, got, want)
		}
	}
	invalid := []string{"/abs", "../escape", "a/../b", "a/./b", `a\b`, "a//b"}
	for _, in := range invalid {
		if _, err := NormalizePrefix(in); err == nil {
			t.Errorf("NormalizePrefix(%q) expected error, got nil", in)
		}
	}
}

func TestClusterPrefix(t *testing.T) {
	got, err := ClusterPrefix("prod-a", "", "")
	if err != nil || got != "clusters/prod-a" {
		t.Fatalf("default cluster prefix = %q, %v; want clusters/prod-a", got, err)
	}
	got, err = ClusterPrefix("prod-a", "teams/payments", "")
	if err != nil || got != "teams/payments" {
		t.Fatalf("managed cluster prefix = %q, %v", got, err)
	}
	got, err = ClusterPrefix("prod-a", "teams/payments", "override/a")
	if err != nil || got != "override/a" {
		t.Fatalf("override cluster prefix = %q, %v", got, err)
	}
	if _, err := ClusterPrefix("prod-a", "../bad", ""); err == nil {
		t.Fatal("expected error for invalid cluster prefix")
	}
}

func TestEffectivePrefixAndKeys(t *testing.T) {
	prefix, err := EffectivePrefix("velero/", "clusters/prod-a")
	if err != nil || prefix != "velero/clusters/prod-a" {
		t.Fatalf("EffectivePrefix = %q, %v", prefix, err)
	}
	prefix, err = EffectivePrefix("", "clusters/prod-a")
	if err != nil || prefix != "clusters/prod-a" {
		t.Fatalf("EffectivePrefix empty bsl = %q, %v", prefix, err)
	}
	if _, err := EffectivePrefix("../x", "clusters/prod-a"); err == nil {
		t.Fatal("expected error for invalid BSL prefix")
	}
	// Dedicated per-cluster BSL whose prefix already equals the cluster directory.
	deduped, err := EffectivePrefix("clusters/prod-a", "clusters/prod-a")
	if err != nil || deduped != "clusters/prod-a" {
		t.Fatalf("EffectivePrefix dedupe = %q, %v; want clusters/prod-a", deduped, err)
	}
	deduped, err = EffectivePrefix("velero/clusters/prod-a", "clusters/prod-a")
	if err != nil || deduped != "velero/clusters/prod-a" {
		t.Fatalf("EffectivePrefix suffix dedupe = %q, %v; want velero/clusters/prod-a", deduped, err)
	}

	cases := map[string]string{
		BackupDir(prefix, "b1"):         "clusters/prod-a/backups/b1",
		BackupMetadataKey(prefix, "b1"): "clusters/prod-a/backups/b1/velero-backup.json",
		BackupTarballKey(prefix, "b1"):  "clusters/prod-a/backups/b1/b1.tar.gz",
		BackupLogsKey(prefix, "b1"):     "clusters/prod-a/backups/b1/b1-logs.gz",
		RestoreDir(prefix, "r1"):        "clusters/prod-a/restores/r1",
		RestoreLogsKey(prefix, "r1"):    "clusters/prod-a/restores/r1/restore-r1-logs.gz",
	}
	for got, want := range cases {
		if got != want {
			t.Errorf("key = %q, want %q", got, want)
		}
	}
}

func TestValidateName(t *testing.T) {
	for _, ok := range []string{"b1", "backup-2026.12.20", "a"} {
		if err := ValidateName("backup", ok); err != nil {
			t.Errorf("ValidateName(%q) unexpected error: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "B1", "a/b", "../x", "a..b", "-a", "a-", "a b"} {
		if err := ValidateName("backup", bad); err == nil {
			t.Errorf("ValidateName(%q) expected error", bad)
		}
	}
}

func TestParseAWSCredentials(t *testing.T) {
	ini := `
# comment
[default]
aws_access_key_id = AKIAEXAMPLE
aws_secret_access_key = "secret/key+value"
aws_session_token = 'token'
`
	ak, sk, token, err := ParseAWSCredentials([]byte(ini))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ak != "AKIAEXAMPLE" || sk != "secret/key+value" || token != "token" {
		t.Fatalf("parsed credentials = %q %q %q", ak, sk, token)
	}
	if _, _, _, err := ParseAWSCredentials([]byte("[default]\naws_access_key_id = x\n")); err == nil {
		t.Fatal("expected error when secret key is missing")
	}
}

func secretGetter(secrets map[string]map[string][]byte) SecretGetter {
	return func(_ context.Context, name, key string) ([]byte, error) {
		if s, ok := secrets[name]; ok {
			if v, ok := s[key]; ok {
				return v, nil
			}
		}
		return nil, errors.New("secret not found")
	}
}

func baseBSL() *velerov1.BackupStorageLocation {
	return &velerov1.BackupStorageLocation{
		Spec: velerov1.BackupStorageLocationSpec{
			Provider: "aws",
			Config:   map[string]string{"region": "us-west-2"},
			StorageType: velerov1.StorageType{ObjectStorage: &velerov1.ObjectStorageLocation{
				Bucket: "k8s-backups",
				Prefix: "velero",
			}},
			Credential: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "s3-creds"},
				Key:                  "cloud",
			},
		},
	}
}

func TestS3ConfigFromBSL(t *testing.T) {
	creds := map[string]map[string][]byte{
		"s3-creds": {"cloud": []byte("[default]\naws_access_key_id=AK\naws_secret_access_key=SK\n")},
		"ca":       {"ca.crt": []byte("PEM")},
	}
	getter := secretGetter(creds)
	ctx := context.Background()

	bsl := baseBSL()
	cfg, err := S3ConfigFromBSL(ctx, bsl, getter)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Endpoint != "s3.us-west-2.amazonaws.com" || !cfg.UseSSL || cfg.ForcePathStyle {
		t.Errorf("AWS defaults wrong: %+v", cfg)
	}
	if cfg.AccessKey != "AK" || cfg.SecretKey != "SK" || cfg.Bucket != "k8s-backups" {
		t.Errorf("credentials/bucket wrong: %+v", cfg)
	}

	// MinIO / custom endpoint with http.
	bsl = baseBSL()
	bsl.Spec.Config["s3Url"] = "http://minio.velero.svc:9000"
	cfg, err = S3ConfigFromBSL(ctx, bsl, getter)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Endpoint != "minio.velero.svc:9000" || cfg.UseSSL || !cfg.ForcePathStyle {
		t.Errorf("custom endpoint config wrong: %+v", cfg)
	}

	// Explicit s3ForcePathStyle=false wins over the custom endpoint default.
	bsl.Spec.Config["s3ForcePathStyle"] = "false"
	cfg, _ = S3ConfigFromBSL(ctx, bsl, getter)
	if cfg.ForcePathStyle {
		t.Errorf("s3ForcePathStyle=false was ignored")
	}

	// CA bundle from secret reference.
	bsl = baseBSL()
	bsl.Spec.ObjectStorage.CACertRef = &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: "ca"}, Key: "ca.crt",
	}
	cfg, err = S3ConfigFromBSL(ctx, bsl, getter)
	if err != nil || string(cfg.CACert) != "PEM" {
		t.Errorf("caCertRef not resolved: %v, %q", err, cfg.CACert)
	}

	// Unsupported provider.
	bsl = baseBSL()
	bsl.Spec.Provider = "gcp"
	if _, err := S3ConfigFromBSL(ctx, bsl, getter); err == nil || !strings.Contains(err.Error(), "unsupported provider") {
		t.Errorf("expected unsupported provider error, got %v", err)
	}

	// Missing bucket.
	bsl = baseBSL()
	bsl.Spec.ObjectStorage.Bucket = ""
	if _, err := S3ConfigFromBSL(ctx, bsl, getter); err == nil {
		t.Error("expected error for missing bucket")
	}

	// Missing credential secret.
	bsl = baseBSL()
	bsl.Spec.Credential.Name = "missing"
	if _, err := S3ConfigFromBSL(ctx, bsl, getter); err == nil {
		t.Error("expected error for missing credential secret")
	}

	// Bad force path style value.
	bsl = baseBSL()
	bsl.Spec.Config["s3ForcePathStyle"] = "not-bool"
	if _, err := S3ConfigFromBSL(ctx, bsl, getter); err == nil {
		t.Error("expected error for invalid s3ForcePathStyle")
	}
}

func TestS3ConfigFromBSLEnvCredentials(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "ENV_AK")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "ENV_SK")
	bsl := baseBSL()
	bsl.Spec.Credential = nil
	cfg, err := S3ConfigFromBSL(context.Background(), bsl, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.AccessKey != "ENV_AK" || cfg.SecretKey != "ENV_SK" {
		t.Fatalf("env credentials not used: %+v", cfg)
	}

	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	if _, err := S3ConfigFromBSL(context.Background(), bsl, nil); err == nil {
		t.Fatal("expected error when no credentials are configured")
	}
}
