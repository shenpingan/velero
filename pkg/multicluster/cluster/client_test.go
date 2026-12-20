package cluster

import (
	"strings"
	"testing"
)

const multiContextKubeconfig = `apiVersion: v1
kind: Config
current-context: ctx-a
clusters:
- name: cluster-a
  cluster:
    server: https://a.example.com:6443
    insecure-skip-tls-verify: true
- name: cluster-b
  cluster:
    server: https://b.example.com:6443
    insecure-skip-tls-verify: true
users:
- name: user-a
  user:
    token: token-a
- name: user-b
  user:
    token: token-b
contexts:
- name: ctx-a
  context:
    cluster: cluster-a
    user: user-a
- name: ctx-b
  context:
    cluster: cluster-b
    user: user-b
`

func TestRESTConfigContextSelection(t *testing.T) {
	// Empty context falls back to the kubeconfig's current-context (ctx-a).
	cfg, err := RESTConfig([]byte(multiContextKubeconfig), "")
	if err != nil {
		t.Fatalf("RESTConfig(current-context): %v", err)
	}
	if cfg.Host != "https://a.example.com:6443" || cfg.BearerToken != "token-a" {
		t.Errorf("current-context config = host %q token %q, want cluster-a", cfg.Host, cfg.BearerToken)
	}
	if cfg.QPS != 50 || cfg.Burst != 100 || !strings.HasPrefix(cfg.UserAgent, "velero-mc/") {
		t.Errorf("client settings not applied: QPS=%v Burst=%d UA=%q", cfg.QPS, cfg.Burst, cfg.UserAgent)
	}

	// Explicit context selects another cluster from the same kubeconfig.
	cfg, err = RESTConfig([]byte(multiContextKubeconfig), "ctx-b")
	if err != nil {
		t.Fatalf("RESTConfig(ctx-b): %v", err)
	}
	if cfg.Host != "https://b.example.com:6443" || cfg.BearerToken != "token-b" {
		t.Errorf("ctx-b config = host %q token %q, want cluster-b", cfg.Host, cfg.BearerToken)
	}
}

func TestRESTConfigErrors(t *testing.T) {
	if _, err := RESTConfig(nil, ""); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Errorf("empty kubeconfig error = %v", err)
	}
	if _, err := RESTConfig([]byte("not: [valid"), ""); err == nil {
		t.Error("expected parse error for invalid kubeconfig")
	}
	if _, err := RESTConfig([]byte(multiContextKubeconfig), "missing-context"); err == nil || !strings.Contains(err.Error(), `context "missing-context" not found`) {
		t.Errorf("missing context error = %v", err)
	}

	// A kubeconfig without current-context requires an explicit context.
	noCurrent := strings.Replace(multiContextKubeconfig, "current-context: ctx-a\n", "", 1)
	if _, err := RESTConfig([]byte(noCurrent), ""); err == nil || !strings.Contains(err.Error(), "current-context") {
		t.Errorf("no current-context error = %v", err)
	}
	cfg, err := RESTConfig([]byte(noCurrent), "ctx-b")
	if err != nil || cfg.Host != "https://b.example.com:6443" {
		t.Errorf("explicit context without current-context = %v, host %v", err, cfg)
	}
}
