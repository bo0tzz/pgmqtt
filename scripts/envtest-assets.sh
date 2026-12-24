#!/usr/bin/env bash
# Prints the directory holding kube-apiserver, etcd and kubectl for the
# operator's envtest tests (TestAPIServer_*) and for helm-check.sh,
# downloading them on first use:
#
#   KUBEBUILDER_ASSETS="$(scripts/envtest-assets.sh)" go test ./internal/operator/

set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

K8S_VERSION=1.38.0

# setup-envtest is tagged with controller-runtime's own versions.
SETUP_ENVTEST_VERSION="$(go list -m -f '{{.Version}}' sigs.k8s.io/controller-runtime)"

go run "sigs.k8s.io/controller-runtime/tools/setup-envtest@$SETUP_ENVTEST_VERSION" \
    use "$K8S_VERSION" -p path
