# Source in Lima. Do not use or change the current kubectl context.
master() { kubectl --context=kind-local-sandbox-1 "$@"; }
member() { kubectl --context=kind-local-sandbox-2 "$@"; }
check_targets() {
  test "$(master get nodes -o name)" = node/local-sandbox-1-control-plane
  test "$(member get nodes -o name)" = node/local-sandbox-2-control-plane
  test "$(master get namespace kube-system -o jsonpath='{.metadata.uid}')" != "$(member get namespace kube-system -o jsonpath='{.metadata.uid}')"
}
check_targets
