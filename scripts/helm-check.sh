#!/usr/bin/env bash
# Lint + render the chart under several value sets, then strict-parse every
# render the way Flux / kustomize / `kubectl apply` do.
#
# `helm template` happily emits YAML that Kubernetes tooling rejects —
# notably duplicate mapping keys (issue #38: `pgmqtt.labels` hardcoded
# `app.kubernetes.io/component: broker` and the UI templates added
# `component: ui` on top; helm rendered both, Flux's post-renderer refused
# the release). Feeding each render through `kustomize build` catches that
# class because kustomize uses the same strict yaml.v3 decoder.
#
# Parsing is not enough for value combinations that render valid YAML with
# the wrong content, so those renders also assert on their output, and
# combinations the chart must reject are checked to fail for that reason.
#
# Neither catches an object the API server would refuse (a field with the
# wrong type, two fields that exclude each other, a list with a repeated
# key), so with KUBEBUILDER_ASSETS set every render is also applied, as a
# server-side dry run, to envtest's kube-apiserver. Without it that step
# is skipped, or fails where a skip must not pass for green (CI,
# scripts/validate.sh):
#
#   KUBEBUILDER_ASSETS="$(scripts/envtest-assets.sh)" scripts/helm-check.sh
#
# Used by scripts/validate.sh (tier1) and the CI helm-lint job, so the set
# of value combinations exercised is the same in both places.
#
# Usage:
#   scripts/helm-check.sh lint
#   scripts/helm-check.sh render
#   scripts/helm-check.sh          # both

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CHART="$ROOT/deploy/helm/pgmqtt"
OUT="${HELM_CHECK_OUT:-/tmp/pgmqtt-helm-check}"
# Render against the chart's kubeVersion floor rather than whatever default
# the installed helm was built with.
KUBE_VERSION=1.30.0

lint() {
    helm lint "$CHART" --kube-version "$KUBE_VERSION" --set database.url='postgres://x/y'
}

# render <name> <helm args...>
render() {
    local name="$1"; shift
    local dir="$OUT/$name"
    mkdir -p "$dir"
    helm template "${helm_release:-pgmqtt}" "$CHART" --kube-version "$KUBE_VERSION" "$@" > "$dir/rendered.yaml"
    test -s "$dir/rendered.yaml"
    printf 'resources:\n  - rendered.yaml\n' > "$dir/kustomization.yaml"
    if ! kustomize build "$dir" > /dev/null; then
        echo "helm-check: render '$name' failed strict parse (see $dir/rendered.yaml)" >&2
        return 1
    fi
    # A named port that nothing declares only fails at runtime: the kubelet
    # cannot resolve it and the probe never passes.
    local port
    for port in $(grep -oE '^ +(port|targetPort): [a-z][a-z0-9-]*$' "$dir/rendered.yaml" | awk '{print $2}' | sort -u); do
        if ! grep -qE "^ +- name: $port\$" "$dir/rendered.yaml"; then
            echo "helm-check: render '$name' references undeclared port '$port'" >&2
            return 1
        fi
    done
    local applied=""
    if [ -n "$APISERVER_DIR" ]; then
        api_apply "$name" "$dir/rendered.yaml"
        applied=", applied"
    fi
    echo "helm-check: $name OK ($(grep -c '^kind:' "$dir/rendered.yaml") objects$applied)"
}

APISERVER_DIR=""
APISERVER_PIDS=()

kc() {
    "$KUBEBUILDER_ASSETS/kubectl" --kubeconfig "$APISERVER_DIR/kubeconfig" "$@"
}

stop_apiserver() {
    [ -n "$APISERVER_DIR" ] || return 0
    # kube-apiserver takes most of a minute to stop on SIGTERM, and there
    # is no state here worth a clean shutdown.
    [ "${#APISERVER_PIDS[@]}" -eq 0 ] || kill -KILL "${APISERVER_PIDS[@]}" 2>/dev/null || true
    wait 2>/dev/null || true
    rm -rf "$APISERVER_DIR"
    APISERVER_DIR=""
}

# A CRD of another project that the chart renders objects for. The API
# server only has to know the kind; the object's own fields go unchecked.
stub_crd() {
    local group="$1" version="$2" kind="$3" plural="$4"
    cat <<EOF
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: $plural.$group
spec:
  group: $group
  names:
    kind: $kind
    plural: $plural
  scope: Namespaced
  versions:
    - name: $version
      served: true
      storage: true
      schema:
        openAPIV3Schema:
          type: object
          x-kubernetes-preserve-unknown-fields: true
EOF
}

start_apiserver() {
    local dir port
    dir="$(mktemp -d "${TMPDIR:-/tmp}/pgmqtt-helm-check-api.XXXXXX")"
    APISERVER_DIR="$dir"
    trap stop_apiserver EXIT

    "$KUBEBUILDER_ASSETS/etcd" \
        --data-dir "$dir/etcd" \
        --listen-client-urls "unix://$dir/etcd.sock" \
        --advertise-client-urls "unix://$dir/etcd.sock" \
        --listen-peer-urls "unix://$dir/etcd-peer.sock" \
        --unsafe-no-fsync \
        > "$dir/etcd.log" 2>&1 &
    APISERVER_PIDS+=($!)

    openssl genrsa -out "$dir/sa.key" 2048 2>/dev/null
    echo 'helm-check,helm-check,helm-check,system:masters' > "$dir/tokens.csv"

    # Nothing hands out a free port, so a taken one costs another try.
    local try pid waited
    for try in 1 2 3 4 5; do
        port=$((20000 + RANDOM % 20000))
        "$KUBEBUILDER_ASSETS/kube-apiserver" \
            --etcd-servers "unix://$dir/etcd.sock" \
            --cert-dir "$dir/certs" \
            --bind-address 127.0.0.1 \
            --secure-port "$port" \
            --service-account-key-file "$dir/sa.key" \
            --service-account-signing-key-file "$dir/sa.key" \
            --service-account-issuer https://kubernetes.default.svc \
            --token-auth-file "$dir/tokens.csv" \
            --authorization-mode RBAC \
            --service-cluster-ip-range 10.0.0.0/24 \
            --disable-admission-plugins ServiceAccount \
            > "$dir/apiserver.log" 2>&1 &
        pid=$!
        cat > "$dir/kubeconfig" <<EOF
apiVersion: v1
kind: Config
clusters:
  - name: envtest
    cluster:
      server: https://127.0.0.1:$port
      insecure-skip-tls-verify: true
users:
  - name: helm-check
    user:
      token: helm-check
contexts:
  - name: envtest
    context:
      cluster: envtest
      user: helm-check
current-context: envtest
EOF
        waited=0
        while kill -0 "$pid" 2>/dev/null && [ "$waited" -lt 600 ]; do
            if kc get --raw /readyz > /dev/null 2>&1 && kc get namespace default > /dev/null 2>&1; then
                APISERVER_PIDS+=("$pid")
                break 2
            fi
            sleep 0.1
            waited=$((waited + 1))
        done
        kill -KILL "$pid" 2>/dev/null || true
        if [ "$try" -eq 5 ]; then
            echo "helm-check: kube-apiserver did not become ready:" >&2
            tail -n 20 "$dir/apiserver.log" >&2
            return 1
        fi
    done

    # A dry run stores nothing, so a custom resource in a render needs its
    # CRD to be there already.
    {
        helm template pgmqtt "$CHART" --kube-version "$KUBE_VERSION" \
            --set database.url='postgres://x/y' --show-only templates/crd-users.yaml
        stub_crd monitoring.coreos.com v1 ServiceMonitor servicemonitors
        stub_crd grafana.integreatly.org v1beta1 GrafanaDashboard grafanadashboards
    } > "$dir/crds.yaml"
    kc apply --server-side -f "$dir/crds.yaml" > /dev/null
    kc wait --for condition=Established --timeout 30s -f "$dir/crds.yaml" > /dev/null
    echo "helm-check: applying every render to a kube-apiserver ($(basename "$KUBEBUILDER_ASSETS"))"
}

# api_apply <name> <file>: what the API server says to the render's
# objects. Only server-side apply refuses a repeated list key (two env
# vars or container ports of one name); client-side apply warns and sends
# the object on.
api_apply() {
    local name="$1" file="$2" ns out
    for ns in $(grep -oE '^ +namespace: .+$' "$file" | awk '{print $2}' | tr -d '"' | sort -u); do
        kc get namespace "$ns" > /dev/null 2>&1 || kc create namespace "$ns" > /dev/null
    done
    if ! out="$(kc apply --dry-run=server --server-side --force-conflicts -f "$file" 2>&1)"; then
        echo "helm-check: the API server refused render '$name' (see $file):" >&2
        grep -vE ' serverside-applied \(server dry run\)$' <<< "$out" >&2
        return 1
    fi
    if grep -q '^Warning:' <<< "$out"; then
        echo "helm-check: the API server warned about render '$name' (see $file):" >&2
        grep '^Warning:' <<< "$out" >&2
        return 1
    fi
}

# has / lacks <name> <fixed string>: assert on the output of an earlier render.
has() {
    grep -qF -- "$2" "$OUT/$1/rendered.yaml" || {
        echo "helm-check: render '$1' is missing: $2" >&2
        return 1
    }
}

lacks() {
    if grep -qF -- "$2" "$OUT/$1/rendered.yaml"; then
        echo "helm-check: render '$1' must not contain: $2" >&2
        return 1
    fi
}

# object <name> <kind> <object name>: one object of an earlier render.
object() {
    awk -v kind="kind: $2" -v want="  name: $3" -v quoted="  name: \"$3\"" '
        function flush() { if (index("\n" doc, "\n" kind "\n") && (index(doc, want "\n") || index(doc, quoted "\n"))) printf "%s", doc; doc = "" }
        /^---/ { flush(); next }
        { doc = doc $0 "\n" }
        END { flush() }
    ' "$OUT/$1/rendered.yaml"
}

service() {
    object "$1" Service "$2"
}

# pdb_has / pdb_lacks <name> <fixed string>: the Deployment's strategy has
# a maxUnavailable too, so these look at the budget alone.
pdb_has() {
    object "$1" PodDisruptionBudget pgmqtt | grep -qF -- "$2" || {
        echo "helm-check: render '$1': the PodDisruptionBudget is missing: $2" >&2
        return 1
    }
}

pdb_lacks() {
    pdb_has "$1" 'kind: PodDisruptionBudget' || return 1
    if object "$1" PodDisruptionBudget pgmqtt | grep -qF -- "$2"; then
        echo "helm-check: render '$1': the PodDisruptionBudget must not contain: $2" >&2
        return 1
    fi
}

# service_has / service_lacks <name> <service name> <fixed string>
service_has() {
    service "$1" "$2" | grep -qF -- "$3" || {
        echo "helm-check: render '$1': Service '$2' is missing: $3" >&2
        return 1
    }
}

service_lacks() {
    service_has "$1" "$2" 'kind: Service' || return 1
    if service "$1" "$2" | grep -qF -- "$3"; then
        echo "helm-check: render '$1': Service '$2' must not contain: $3" >&2
        return 1
    fi
}

# refuses <name> <message fragment> <helm args...>: values the chart must
# reject at render time, with an error that names the actual problem.
refuses() {
    local name="$1" want="$2" err; shift 2
    if err="$(helm template pgmqtt "$CHART" --kube-version "$KUBE_VERSION" "$@" 2>&1 > /dev/null)"; then
        echo "helm-check: '$name' rendered but the chart should refuse it" >&2
        return 1
    fi
    if ! grep -qF -- "$want" <<< "$err"; then
        echo "helm-check: '$name' was refused for another reason than '$want':" >&2
        echo "$err" >&2
        return 1
    fi
    echo "helm-check: $name OK (refused)"
}

# A budget gets exactly one of its two fields: the API server refuses
# both, and `with` used to drop a maxUnavailable of 0.
pdb_cases() {
    render pdb-max-unavailable \
        --set database.url='postgres://x/y' \
        --set podDisruptionBudget.maxUnavailable=1
    pdb_has pdb-max-unavailable 'maxUnavailable: 1'
    pdb_lacks pdb-max-unavailable 'minAvailable:'

    # --set hands helm an integer and a values file a float, and the two
    # zeros do not test alike in a template.
    render pdb-max-unavailable-zero-set \
        --set database.url='postgres://x/y' \
        --set podDisruptionBudget.maxUnavailable=0
    pdb_has pdb-max-unavailable-zero-set 'maxUnavailable: 0'
    pdb_lacks pdb-max-unavailable-zero-set 'minAvailable:'
    render pdb-max-unavailable-zero-file \
        --set database.url='postgres://x/y' \
        -f "$CHART/ci/pdb-max-unavailable-zero-values.yaml"
    pdb_has pdb-max-unavailable-zero-file 'maxUnavailable: 0'
    pdb_lacks pdb-max-unavailable-zero-file 'minAvailable:'

    render pdb-min-available-zero \
        --set database.url='postgres://x/y' \
        -f "$CHART/ci/pdb-min-available-zero-values.yaml"
    pdb_has pdb-min-available-zero 'minAvailable: 0'

    render pdb-percent \
        --set database.url='postgres://x/y' \
        --set replicaCount=4 \
        --set-string podDisruptionBudget.minAvailable=050%
    pdb_has pdb-percent 'minAvailable: "050%"'

    # The API server takes a string only as a percentage.
    render pdb-digit-string \
        --set database.url='postgres://x/y' \
        --set replicaCount=20 \
        --set-string podDisruptionBudget.maxUnavailable=010
    pdb_has pdb-digit-string 'maxUnavailable: 10'

    # A budget with neither field is valid. It blocks every eviction.
    render pdb-neither \
        --set database.url='postgres://x/y' \
        --set-string podDisruptionBudget.minAvailable=
    pdb_lacks pdb-neither 'minAvailable:'
    pdb_lacks pdb-neither 'maxUnavailable:'
    render pdb-null \
        --set database.url='postgres://x/y' \
        --set podDisruptionBudget.minAvailable=null \
        --set podDisruptionBudget.maxUnavailable=null
    pdb_lacks pdb-null 'minAvailable:'

    refuses pdb-percent-over-100 'podDisruptionBudget' \
        --set database.url='postgres://x/y' \
        --set-string podDisruptionBudget.maxUnavailable=101%
    refuses pdb-count-over-int32 'podDisruptionBudget' \
        --set database.url='postgres://x/y' \
        --set podDisruptionBudget.maxUnavailable=2147483648
    refuses pdb-not-a-count 'podDisruptionBudget' \
        --set database.url='postgres://x/y' \
        --set-string podDisruptionBudget.minAvailable=half
}

# Strings that YAML reads as a number or a boolean when they are printed
# bare, in fields the API server wants a string in.
quoting_cases() {
    render yaml-typed-strings \
        --namespace 1234 \
        -f "$CHART/ci/yaml-typed-strings-values.yaml" \
        --set service.type=LoadBalancer \
        --set autoscaling.enabled=true \
        --set networkPolicy.enabled=true \
        --set serviceMonitor.enabled=true \
        --set grafana.dashboard.enabled=true
    has yaml-typed-strings 'name: "5678"'
    has yaml-typed-strings 'namespace: "1234"'
    has yaml-typed-strings 'priorityClassName: "1234"'
    has yaml-typed-strings 'runtimeClassName: "007"'
    has yaml-typed-strings 'key: "yes"'
    has yaml-typed-strings 'loadBalancerIP: "1234"'
    has yaml-typed-strings 'image: "1234"'
    has yaml-typed-strings 'secretKeyRef: { name: "007", key: host }'

    # A release may be named like a number too.
    helm_release=4321 render numeric-release \
        --set database.url='postgres://x/y' \
        --set-string nameOverride=8765
    has numeric-release 'app.kubernetes.io/instance: "4321"'
    has numeric-release 'app.kubernetes.io/name: "8765"'
}

service_cases() {
    # Fields of an external Service are left off a ClusterIP one, where
    # the API server refuses externalTrafficPolicy.
    render service-clusterip-external-fields \
        --set database.url='postgres://x/y' \
        --set service.externalTrafficPolicy=Local \
        --set service.loadBalancerIP=192.0.2.10
    service_lacks service-clusterip-external-fields pgmqtt 'externalTrafficPolicy'
    service_lacks service-clusterip-external-fields pgmqtt 'loadBalancerIP'

    render service-nodeport \
        --set database.url='postgres://x/y' \
        --set service.type=NodePort \
        --set service.externalTrafficPolicy=Local \
        --set service.loadBalancerIP=192.0.2.10
    service_has service-nodeport pgmqtt 'externalTrafficPolicy: Local'
    service_lacks service-nodeport pgmqtt 'loadBalancerIP'

    render service-loadbalancer-fields \
        --set database.url='postgres://x/y' \
        --set service.type=LoadBalancer \
        --set service.externalTrafficPolicy=Local \
        --set service.loadBalancerIP=192.0.2.10 \
        --set 'service.loadBalancerSourceRanges={10.0.0.0/8}'
    service_has service-loadbalancer-fields pgmqtt 'externalTrafficPolicy: Local'
    service_has service-loadbalancer-fields pgmqtt 'loadBalancerIP: "192.0.2.10"'
    service_has service-loadbalancer-fields pgmqtt '- 10.0.0.0/8'

    # A restriction that does not apply must not render as if it did.
    refuses source-ranges-clusterip 'service.loadBalancerSourceRanges only restricts a LoadBalancer' \
        --set database.url='postgres://x/y' \
        --set 'service.loadBalancerSourceRanges={10.0.0.0/8}'
    refuses source-ranges-nodeport 'service.loadBalancerSourceRanges only restricts a LoadBalancer' \
        --set database.url='postgres://x/y' \
        --set service.type=NodePort \
        --set 'service.loadBalancerSourceRanges={10.0.0.0/8}'

    # The chart sets no spec.externalName, which that type requires.
    refuses service-externalname 'service' \
        --set database.url='postgres://x/y' \
        --set service.type=ExternalName
}

hpa_cases() {
    refuses hpa-min-over-max 'autoscaling.minReplicas (5) is greater than autoscaling.maxReplicas (3)' \
        --set database.url='postgres://x/y' \
        --set autoscaling.enabled=true \
        --set autoscaling.minReplicas=5 \
        --set autoscaling.maxReplicas=3

    # Without metrics the API server defaults the HPA to 80% CPU; an empty
    # `metrics:` key would be a null it has to drop.
    render hpa-no-metrics \
        --set database.url='postgres://x/y' \
        --set autoscaling.enabled=true \
        --set-string autoscaling.targetCPUUtilizationPercentage=
    has hpa-no-metrics 'kind: HorizontalPodAutoscaler'
    lacks hpa-no-metrics 'metrics:'

    render hpa-targets \
        --set database.url='postgres://x/y' \
        --set autoscaling.enabled=true \
        --set autoscaling.targetCPUUtilizationPercentage=150 \
        --set-string autoscaling.targetMemoryUtilizationPercentage=080
    has hpa-targets 'averageUtilization: 150'
    has hpa-targets 'averageUtilization: 80'

    refuses hpa-target-not-a-number 'targetCPUUtilizationPercentage' \
        --set database.url='postgres://x/y' \
        --set autoscaling.enabled=true \
        --set-string autoscaling.targetCPUUtilizationPercentage=70%
    refuses hpa-target-zero 'targetMemoryUtilizationPercentage' \
        --set database.url='postgres://x/y' \
        --set autoscaling.enabled=true \
        --set autoscaling.targetMemoryUtilizationPercentage=0
}

# env_count <name> <variable>: how often the render sets it.
env_count() {
    grep -cE -- "^ +- name: $2\$" "$OUT/$1/rendered.yaml" || true
}

# Server-side apply refuses a container that lists one env name twice, so
# an extraEnv entry replaces the chart's entry of that name.
extra_env_cases() {
    # No database.url: extraEnv builds the URL from a variable of its own
    # and one of the chart's, which works only for variables listed earlier.
    render extra-env -f "$CHART/ci/extra-env-values.yaml"
    local var
    for var in PGMQTT_DATABASE_URL PGMQTT_MAX_CONNECTIONS PGUSER PGMQTT_LOG_LEVEL POD_NAMESPACE; do
        if [ "$(env_count extra-env "$var")" != 1 ]; then
            echo "helm-check: render 'extra-env' sets $var $(env_count extra-env "$var") times, want 1" >&2
            return 1
        fi
    done
    has extra-env 'value: "7"'
    lacks extra-env 'value: "5000"'
    local order
    order="$(grep -oE -- '- name: (POD_NAMESPACE|PGUSER|PGMQTT_DATABASE_URL)$' "$OUT/extra-env/rendered.yaml" | awk '{print $3}' | tr '\n' ' ')"
    if [ "$order" != "POD_NAMESPACE PGUSER PGMQTT_DATABASE_URL " ]; then
        echo "helm-check: render 'extra-env' lists the variables as '$order': PGMQTT_DATABASE_URL must come after the two it refers to" >&2
        return 1
    fi

    refuses extra-env-tcp-addr 'extraEnv cannot set PGMQTT_TCP_ADDR' \
        --set database.url='postgres://x/y' \
        --set 'extraEnv[0].name=PGMQTT_TCP_ADDR' --set-string 'extraEnv[0].value=:1884'
    refuses extra-env-ws-addr 'use listeners.ws.enabled and listeners.ws.port' \
        --set database.url='postgres://x/y' \
        --set 'extraEnv[0].name=PGMQTT_WS_ADDR' --set-string 'extraEnv[0].value='
    refuses extra-env-metrics-addr 'extraEnv cannot set PGMQTT_METRICS_ADDR' \
        --set database.url='postgres://x/y' \
        --set 'extraEnv[0].name=PGMQTT_METRICS_ADDR' --set-string 'extraEnv[0].value=:9091'
    refuses extra-env-pod-name 'extraEnv cannot set POD_NAME' \
        --set database.url='postgres://x/y' \
        --set 'extraEnv[0].name=POD_NAME' --set 'extraEnv[0].value=x'
    refuses extra-env-pod-namespace 'extraEnv cannot set POD_NAMESPACE' \
        --set database.url='postgres://x/y' \
        --set 'extraEnv[0].name=POD_NAMESPACE' --set 'extraEnv[0].value=x'
    refuses extra-env-twice 'extraEnv lists PGMQTT_LOG_LEVEL twice' \
        --set database.url='postgres://x/y' \
        --set 'extraEnv[0].name=PGMQTT_LOG_LEVEL' --set 'extraEnv[0].value=debug' \
        --set 'extraEnv[1].name=PGMQTT_LOG_LEVEL' --set 'extraEnv[1].value=info'

    # The chart no longer has a UI; the schema says so instead of an
    # upgrade silently dropping it.
    refuses ui-removed 'ui' \
        --set database.url='postgres://x/y' \
        --set ui.enabled=true
}

# Two container ports of one number make server-side apply refuse the
# Deployment, and the second server cannot bind anyway.
port_cases() {
    refuses listeners-share-port 'listeners.tcp.port and listeners.ws.port are both 1883' \
        --set database.url='postgres://x/y' \
        --set listeners.ws.port=1883
    refuses metrics-on-tcp-port 'metrics.port and listeners.tcp.port are both 1883' \
        --set database.url='postgres://x/y' \
        --set metrics.port=1883
    refuses metrics-on-ws-port 'metrics.port and listeners.ws.port are both 9090' \
        --set database.url='postgres://x/y' \
        --set listeners.ws.port=9090
    refuses metrics-on-ws-port-probes-only 'metrics.port and listeners.ws.port are both 9090' \
        --set database.url='postgres://x/y' \
        --set metrics.enabled=false \
        --set listeners.ws.port=9090

    # A disabled listener or a stopped HTTP server holds no port.
    render port-of-disabled-listener \
        --set database.url='postgres://x/y' \
        --set listeners.ws.enabled=false \
        --set listeners.ws.port=1883
    render port-of-stopped-http-server \
        --set database.url='postgres://x/y' \
        --set metrics.enabled=false \
        --set probes.useHTTP=false \
        --set metrics.port=1883

    refuses queue-cap-over-int32 'maxQueuedDeliveriesPerClient' \
        --set database.url='postgres://x/y' \
        --set limits.maxQueuedDeliveriesPerClient=2147483648
}

# netpol_egress <name>: the policy's egress rules, without comment lines.
netpol_egress() {
    object "$1" NetworkPolicy pgmqtt | sed -n '/^  egress:$/,$p' | grep -v '^ *#'
}

# The DNS rule is the first egress rule, so it ends where the Postgres
# rule's `- ports:` starts.
netpol_dns_rule() {
    netpol_egress "$1" | awk '/^    - /{n++} n==1'
}

netpol_cases() {
    render netpol-pinned \
        --set database.url='postgres://x/y' \
        --set networkPolicy.enabled=true \
        --set networkPolicy.egress.postgresPort=6432 \
        --set 'networkPolicy.egress.postgres[0].podSelector.matchLabels.cnpg\.io/cluster=pg' \
        --set 'networkPolicy.egress.kubernetesAPI[0].ipBlock.cidr=10.0.0.1/32'
    has netpol-pinned 'cnpg.io/cluster: pg'
    has netpol-pinned 'port: 6432'
    has netpol-pinned 'cidr: 10.0.0.1/32'
    lacks netpol-pinned 'component: apiserver'

    # An upgrade with untouched values keeps the DNS rule it had.
    render netpol-default \
        --set database.url='postgres://x/y' \
        --set networkPolicy.enabled=true
    local want got
    want='    - ports:
        - protocol: UDP
          port: 53
        - protocol: TCP
          port: 53
      to:
        - namespaceSelector: {}
          podSelector:
            matchLabels:
              k8s-app: kube-dns'
    got="$(netpol_dns_rule netpol-default)"
    if [ "$got" != "$want" ]; then
        echo "helm-check: render 'netpol-default': the default DNS rule changed:" >&2
        echo "$got" >&2
        return 1
    fi

    # What --reuse-values gives an upgrade from a chart without the key.
    render netpol-dns-key-missing \
        --set database.url='postgres://x/y' \
        --set networkPolicy.enabled=true \
        --set networkPolicy.egress.dns=null
    got="$(netpol_dns_rule netpol-dns-key-missing)"
    if [ "$got" != "$want" ]; then
        echo "helm-check: render 'netpol-dns-key-missing': without the key the DNS rule must be the default one:" >&2
        echo "$got" >&2
        return 1
    fi
    [ "$(netpol_egress netpol-default | grep -c '^    - ')" -eq 3 ] || {
        echo "helm-check: render 'netpol-default' must have exactly the chart's three egress rules" >&2
        return 1
    }

    render netpol-dns-peers \
        --set database.url='postgres://x/y' \
        -f "$CHART/ci/netpol-dns-peers-values.yaml"
    got="$(netpol_dns_rule netpol-dns-peers)"
    for want in 'port: 53' 'cidr: 169.254.20.10/32' 'cidr: 10.96.0.10/32'; do
        grep -qF -- "$want" <<< "$got" || {
            echo "helm-check: render 'netpol-dns-peers': the DNS rule is missing: $want" >&2
            return 1
        }
    done
    lacks netpol-dns-peers 'k8s-app: kube-dns'

    # No peers: the rule stays, without `to`, and allows any destination.
    render netpol-dns-any \
        --set database.url='postgres://x/y' \
        --set networkPolicy.enabled=true \
        --set-json 'networkPolicy.egress.dns=[]'
    got="$(netpol_dns_rule netpol-dns-any)"
    grep -qF 'port: 53' <<< "$got" || {
        echo "helm-check: render 'netpol-dns-any' lost its DNS rule" >&2
        return 1
    }
    if grep -qF 'to:' <<< "$got"; then
        echo "helm-check: render 'netpol-dns-any': the DNS rule must have no 'to'" >&2
        return 1
    fi

    render netpol-extra-egress \
        --set database.url='postgres://x/y' \
        -f "$CHART/ci/netpol-extra-egress-values.yaml"
    has netpol-extra-egress 'kubernetes.io/metadata.name: openshift-dns'
    has netpol-extra-egress 'port: 5353'
    has netpol-extra-egress 'cidr: 192.0.2.7/32'
    has netpol-extra-egress 'k8s-app: kube-dns'
    [ "$(netpol_egress netpol-extra-egress | grep -c '^    - ')" -eq 5 ] || {
        echo "helm-check: render 'netpol-extra-egress' must have the chart's three egress rules and the two extra ones" >&2
        return 1
    }

    # A guessed key used to pass the schema and do nothing.
    refuses netpol-unknown-egress-key "'dnsPeers'" \
        --set database.url='postgres://x/y' \
        --set networkPolicy.enabled=true \
        --set 'networkPolicy.egress.dnsPeers[0].ipBlock.cidr=169.254.20.10/32'
    refuses netpol-unknown-ingress-key "'to'" \
        --set database.url='postgres://x/y' \
        --set networkPolicy.enabled=true \
        --set 'networkPolicy.ingress.to[0].ipBlock.cidr=10.0.0.0/8'
}

# What internal/db/dbtest takes for "set", so both read CI the same way.
on() {
    [ -n "$1" ] && [ "$1" != 0 ] && [ "$1" != false ]
}

renders() {
    command -v kustomize >/dev/null 2>&1 || {
        echo "helm-check: kustomize not found on PATH (needed for strict YAML parse)" >&2
        return 2
    }

    if [ -n "${KUBEBUILDER_ASSETS:-}" ]; then
        start_apiserver
    elif on "${CI:-}" || on "${PGMQTT_TEST_REQUIRE_DB:-}"; then
        echo "helm-check: KUBEBUILDER_ASSETS is not set, so the renders cannot be applied to an API server (scripts/envtest-assets.sh prints the path)" >&2
        return 2
    else
        echo "helm-check: KUBEBUILDER_ASSETS is not set; not applying the renders to an API server (scripts/envtest-assets.sh prints the path)" >&2
    fi

    render default \
        --set database.url='postgres://x/y'
    has default 'sleep:'

    # The metrics port is off the broker's Service, which may be external,
    # and on a ClusterIP Service of its own.
    service_lacks default pgmqtt 'name: metrics'
    service_has default pgmqtt-metrics 'type: ClusterIP'
    service_has default pgmqtt-metrics 'name: metrics'
    service_lacks default pgmqtt-metrics 'name: mqtt'

    render loadbalancer \
        --set database.url='postgres://x/y' \
        --set service.type=LoadBalancer \
        --set serviceMonitor.enabled=true
    service_has loadbalancer pgmqtt 'type: LoadBalancer'
    service_lacks loadbalancer pgmqtt 'name: metrics'
    service_has loadbalancer pgmqtt-metrics 'type: ClusterIP'
    service_has loadbalancer pgmqtt-metrics 'name: metrics'
    service_lacks loadbalancer pgmqtt-metrics 'name: mqtt'
    # prometheus-operator would otherwise name the job after the metrics
    # Service; the label keeps it the release's fullname.
    has loadbalancer 'jobLabel: pgmqtt.io/scrape-job'
    service_has loadbalancer pgmqtt-metrics 'pgmqtt.io/scrape-job: "pgmqtt"'

    # The preStop delay is independent of the probes.
    render probes-off \
        --set database.url='postgres://x/y' \
        --set probes.enabled=false
    has probes-off 'sleep:'
    lacks probes-off 'Probe:'

    # The sleep handler is off by default before Kubernetes 1.30.
    refuses old-kubernetes 'kubeVersion' \
        --set database.url='postgres://x/y' \
        --kube-version 1.29.0

    refuses prestop-outlasts-grace 'lifecycle.preStopSleepSeconds must be less than' \
        --set database.url='postgres://x/y' \
        --set lifecycle.preStopSleepSeconds=30 \
        --set terminationGracePeriodSeconds=30

    # The health endpoints live on the metrics HTTP server, so it stays up
    # for the probes; only its exposure goes away.
    render metrics-off \
        --set database.url='postgres://x/y' \
        --set metrics.enabled=false \
        --set serviceMonitor.enabled=true \
        --set networkPolicy.enabled=true
    has metrics-off 'path: /healthz/ready'
    lacks metrics-off 'targetPort: metrics'
    lacks metrics-off 'kind: ServiceMonitor'
    lacks metrics-off 'name: pgmqtt-metrics'
    lacks metrics-off 'port: 9090'

    # No HTTP server at all: TCP probes on the MQTT port.
    render metrics-off-tcp-probes \
        --set database.url='postgres://x/y' \
        --set metrics.enabled=false \
        --set probes.useHTTP=false
    lacks metrics-off-tcp-probes 'containerPort: 9090'
    lacks metrics-off-tcp-probes 'path: /healthz'

    # Under autoscaling the HPA owns the replica count, and its floor (not
    # replicaCount) decides whether a PDB of 1 would block node drains.
    render hpa \
        --set database.url='postgres://x/y' \
        --set autoscaling.enabled=true \
        --set replicaCount=1
    lacks hpa '  replicas:'
    has hpa 'minAvailable: 1'

    render hpa-floor-1 \
        --set database.url='postgres://x/y' \
        --set autoscaling.enabled=true \
        --set autoscaling.minReplicas=1 \
        --set replicaCount=3
    lacks hpa-floor-1 '  replicas:'
    has hpa-floor-1 'minAvailable: 0'

    # Values the binary refuses at startup must not get past the chart.
    refuses keepalive-zero 'keepaliveMaxSec' \
        --set database.url='postgres://x/y' \
        --set v5.keepaliveMaxSec=0
    refuses packet-size-over-max 'maxPacketSize' \
        --set database.url='postgres://x/y' \
        --set limits.maxPacketSize=268435456
    refuses filter-levels-negative 'maxFilterLevels' \
        --set database.url='postgres://x/y' \
        --set limits.maxFilterLevels=-1
    refuses no-listeners 'are both false' \
        --set database.url='postgres://x/y' \
        --set listeners.tcp.enabled=false \
        --set listeners.ws.enabled=false

    # Keys the helpers read (and `global`, which Helm hands to subcharts)
    # must pass the schema; an explicit 0 must not turn into the default.
    render overrides \
        --set database.url='postgres://x/y' \
        --set nameOverride=broker \
        --set fullnameOverride=mqtt \
        --set global.anything=x \
        --set probes.liveness.initialDelaySeconds=0 \
        --set probes.readiness.initialDelaySeconds=0
    has overrides 'app.kubernetes.io/name: "broker"'
    has overrides 'name: mqtt-leader-election'
    # Cluster-scoped names carry the namespace; the Lease name follows the
    # release.
    has overrides 'name: "mqtt:default"'
    has overrides 'value: mqtt-operator'

    # The Lease name has to stay a DNS label of at most 63 characters.
    local x53; x53="$(printf 'x%.0s' {1..53})"
    render long-name \
        --set database.url='postgres://x/y' \
        --set fullnameOverride="$x53-yyyyyyyyy"
    has long-name "value: $x53-operator"
    # So does the metrics Service name: 63 characters with its suffix.
    service_has long-name "$x53-y-metrics" 'name: metrics'
    # And the helm test Pod's name, which is its hostname.
    has long-name "name: $(printf 'x%.0s' {1..48})-test-roundtrip"
    refuses metrics-name-collision "would get the broker Service's name" \
        --set database.url='postgres://x/y' \
        --set fullnameOverride="$x53-y-metrics"
    lacks overrides 'initialDelaySeconds: 5'
    lacks overrides 'initialDelaySeconds: 2'

    # A disabled listener is advertised to the operator as port 0, and the
    # TCP probes move to the listener that is left.
    render ws-only \
        --set database.url='postgres://x/y' \
        --set listeners.tcp.enabled=false \
        --set probes.useHTTP=false
    lacks ws-only '"1883"'
    has ws-only '"8083"'
    # The helm test client cannot reach a WebSocket-only broker.
    lacks ws-only 'helm.sh/hook'

    render tcp-only \
        --set database.url='postgres://x/y' \
        --set listeners.ws.enabled=false
    lacks tcp-only '"8083"'
    has tcp-only '"1883"'

    # Keys the chart sets itself, repeated in podLabels or
    # serviceMonitor.labels, used to render as duplicate mapping keys.
    render label-collisions \
        --set database.url='postgres://x/y' \
        --set-string 'podLabels.app\.kubernetes\.io/name=other' \
        --set-string 'podLabels.app\.kubernetes\.io/component=other' \
        --set-string 'podLabels.team=home' \
        --set serviceMonitor.enabled=true \
        --set-string 'serviceMonitor.labels.app\.kubernetes\.io/name=other' \
        --set-string 'serviceMonitor.labels.release=prometheus'
    has label-collisions 'team: home'
    has label-collisions '"release": "prometheus"'
    lacks label-collisions ': other'
    lacks label-collisions '"other"'

    # The convenience anti-affinity plus other affinity kinds is fine; plus
    # a hand-written podAntiAffinity it would be a duplicate key.
    render anti-affinity \
        --set database.url='postgres://x/y' \
        --set podAntiAffinity.enabled=true \
        --set 'affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms[0].matchExpressions[0].key=zone' \
        --set 'affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms[0].matchExpressions[0].operator=Exists'
    has anti-affinity 'nodeAffinity:'
    has anti-affinity 'podAntiAffinity:'
    refuses anti-affinity-twice 'cannot be combined with affinity.podAntiAffinity' \
        --set database.url='postgres://x/y' \
        --set podAntiAffinity.enabled=true \
        --set 'affinity.podAntiAffinity.requiredDuringSchedulingIgnoredDuringExecution[0].topologyKey=zone'

    refuses test-without-secret 'tests.credentialsSecret is required' \
        --set database.url='postgres://x/y' \
        --set tests.credentialsSecret=

    # 3 replicas + tests off (operator-style install).
    render multi \
        --set database.url='postgres://x/y' \
        --set replicaCount=3 \
        --set tests.enabled=false

    # External secret + bcrypt cost override (homelab-style install).
    render secret \
        --set database.existingSecret=pgmqtt-db \
        --set operator.bcryptCost=4

    # Every optional resource on, so each template's labels get parsed.
    render everything \
        --set database.url='postgres://x/y' \
        --set metrics.enabled=true \
        --set serviceMonitor.enabled=true \
        --set grafana.dashboard.enabled=true \
        --set grafana.dashboard.instanceSelector.matchLabels.foo=bar \
        --set networkPolicy.enabled=true \
        --set autoscaling.enabled=true \
        --set podDisruptionBudget.enabled=true \
        --set operator.tls.host=mqtt.example.com \
        --set operator.tls.wssPort=8443 \
        --set 'operator.watchNamespaces={apps,home}'
    has everything 'value: mqtt.example.com'
    has everything 'value: "8443"'
    has everything 'value: apps,home'
    # The policy must let the broker reach its database with no peers set.
    has everything 'port: 5432'
    # The helm test Pod must not match the broker selectors (Service, PDB,
    # NetworkPolicy).
    has everything 'app.kubernetes.io/component: test'
    # Prometheus renames a metric's own `job` label to `exported_job`, so
    # a dashboard query grouping by it sees one series.
    lacks everything 'by (job)'
    # `job` is the chart's fullname, which follows the release name.
    lacks everything 'job=\"'

    pdb_cases
    quoting_cases
    service_cases
    hpa_cases
    port_cases
    extra_env_cases
    netpol_cases
}

case "${1:-all}" in
    lint)   lint ;;
    render) renders ;;
    all)    lint; renders ;;
    *) echo "usage: $0 [lint|render]" >&2; exit 2 ;;
esac
