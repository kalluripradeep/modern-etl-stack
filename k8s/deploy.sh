#!/usr/bin/env bash
# deploy.sh — Deploy the full ETL stack to Kubernetes
# Run from the repo root: bash k8s/deploy.sh
#
# Prerequisites:
#   - kubectl configured and pointing at your cluster
#   - helm 3.x installed
#   - docker installed (for building Airflow image)
#
# Tested on: minikube, GKE, EKS, AKS

set -euo pipefail

NAMESPACE="etl"
REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# Pinned so an upstream release cannot change the API our manifests target.
# k8s/kafka/kafka-cluster.yaml is written against this version's v1 API.
STRIMZI_VERSION="${STRIMZI_VERSION:-1.1.0}"

# Read a value from the secret that was actually applied, so every step works
# with generate-secrets.sh as well as the checked-in defaults. Anything that
# hardcodes a credential silently breaks for anyone who generated their own.
secret_val() {
  kubectl get secret etl-secrets -n "$NAMESPACE" -o "jsonpath={.data.$1}" | base64 -d
}

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; BLUE='\033[0;34m'; NC='\033[0m'
info()  { echo -e "${BLUE}[INFO]${NC}  $*"; }
ok()    { echo -e "${GREEN}[OK]${NC}    $*"; }
warn()  { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error() { echo -e "${RED}[ERROR]${NC} $*"; exit 1; }

# ─── Generated resources ──────────────────────────────────────────────────────
# Resources that are generated at deploy time rather than checked in as
# manifests. The full deploy creates these inline just before applying the
# component that mounts them; `deploy.sh <component>` applies the directory and
# nothing else, so without this it hands the cluster a StatefulSet whose
# ConfigMaps do not exist and the pod sits in CreateContainerConfigError.
clickhouse_configmaps() {
  # Reuse the compose init SQL, rewriting the broker address for in-cluster DNS.
  #
  # CH_INIT_DIR is deliberately not local: the full deploy applies this same
  # rewritten file to the running server further down ("Applying the mirror
  # schema"). Scoping it to this function empties it there, the redirect
  # becomes < /01_mirror_schema.sql, and the step fails into its own warn --
  # so the mirror comes up with no tables and the deploy carries on.
  CH_INIT_DIR=$(mktemp -d)
  sed 's|kafka:9092|etl-kafka-kafka-bootstrap.etl.svc.cluster.local:9092|g' \
    "$REPO_ROOT/docker/clickhouse/initdb/01_mirror_schema.sql" > "$CH_INIT_DIR/01_mirror_schema.sql"
  kubectl create configmap clickhouse-init -n $NAMESPACE \
    --from-file="$CH_INIT_DIR" --dry-run=client -o yaml | kubectl apply -f -
  # Server settings, notably auto_offset_reset=earliest so consumers read topics
  # from the beginning rather than skipping everything produced before they
  # attached. Same file compose mounts, so both environments behave identically.
  kubectl create configmap clickhouse-config -n $NAMESPACE \
    --from-file="$REPO_ROOT/docker/clickhouse/config.d" --dry-run=client -o yaml | kubectl apply -f -
  # Lets chuser manage SQL grants, which is how the column grants generated
  # into 01_mirror_schema.sql reach the mirror (#231 phase 4). An XML-defined
  # user cannot be given column-level grants, so without this the mirror
  # cannot withhold a classified column at all.
  kubectl create configmap clickhouse-users -n $NAMESPACE \
    --from-file="$REPO_ROOT/docker/clickhouse/users.d" --dry-run=client -o yaml | kubectl apply -f -
}

grafana_dashboards() {
  # Provision the same Grafana dashboards compose uses (Data Platform Health
  # and Governance and Trust).
  kubectl create configmap grafana-dashboards -n $NAMESPACE \
    --from-file="$REPO_ROOT/monitoring/grafana/dashboards/data_platform.json" \
    --from-file="$REPO_ROOT/monitoring/grafana/dashboards/governance.json" \
    --dry-run=client -o yaml | kubectl apply -f -
}

component_prereqs() {
  case "$1" in
    clickhouse) clickhouse_configmaps ;;
    monitoring) grafana_dashboards ;;
  esac
}

# ─── Rendering the manifests ──────────────────────────────────────────────────
# The committed manifests are templates, not the thing that gets applied: this
# rewrites storageClassName, the registry, and the Airflow secret key into a
# temp copy first. Both the full deploy and the single-component path below go
# through here, so one component gets exactly the substitutions the full deploy
# made. Add a rewrite here and both paths get it by construction --
# scripts/ci/test_single_component_deploy.py fails the build if one appears
# outside this function, because a rewrite only the full deploy knows about is
# how the two silently diverge.
#
# Reads STORAGE_CLASS and REGISTRY_FOR_REPLACE; sets TMP_K8S.
render_manifests() {
  TMP_K8S=$(mktemp -d)
  cp -r "$REPO_ROOT/k8s"/* "$TMP_K8S/"

  if [ -n "${REGISTRY_FOR_REPLACE:-}" ]; then
    # Apply the registry change to the temporary file
    sed -i "s|YOUR_REGISTRY/airflow-etl|${REGISTRY_FOR_REPLACE}/airflow-etl|g" "$TMP_K8S/airflow/helm-values.yaml" 2>/dev/null || perl -pi -e "s|YOUR_REGISTRY/airflow-etl|${REGISTRY_FOR_REPLACE}/airflow-etl|g" "$TMP_K8S/airflow/helm-values.yaml"
    sed -i "s|image: data-dashboard:latest|image: ${REGISTRY_FOR_REPLACE}/data-dashboard:latest|g" "$TMP_K8S/ui/deployment.yaml" 2>/dev/null || perl -pi -e "s|image: data-dashboard:latest|image: ${REGISTRY_FOR_REPLACE}/data-dashboard:latest|g" "$TMP_K8S/ui/deployment.yaml"
  fi

  # Replace any hardcoded storageClassName values with the chosen one
  find "$TMP_K8S" -type f -name "*.yaml" -exec perl -pi -e "s/storageClassName: .*/storageClassName: ${STORAGE_CLASS}/g" {} +
  # Strimzi persistent-claim storage uses `class:` instead of storageClassName
  perl -pi -e "s/^(\s*)class: .*/\${1}class: ${STORAGE_CLASS}/" "$TMP_K8S/kafka/kafka-cluster.yaml"

  # Use the randomized Airflow webserver secret key when generated secrets exist
  # (falls back to the placeholder in helm-values.yaml otherwise)
  if [ -f "$REPO_ROOT/k8s/01-secrets.generated.yaml" ]; then
    WSK=$(awk '/AIRFLOW_WEBSERVER_SECRET_KEY:/ {print $2}' "$REPO_ROOT/k8s/01-secrets.generated.yaml")
    if [ -n "$WSK" ]; then
      perl -pi -e "s|webserverSecretKey: .*|webserverSecretKey: \"$WSK\"|" "$TMP_K8S/airflow/helm-values.yaml"
    fi
  fi
}

# ─── Redeploying one component ────────────────────────────────────────────────
#   bash k8s/deploy.sh postgres-source
#
# Because of the rewriting above, the committed manifests cannot be applied
# directly to a cluster this script built. Doing so fails with
#
#   The StatefulSet "postgres-source" is invalid: spec: Forbidden: updates to
#   statefulset spec for fields other than 'replicas', ... are forbidden
#
# -- the file says storageClassName: standard, the live object has whatever
# this script wrote, and volumeClaimTemplates is immutable. The error names
# every field you may change and not the one that differs, so it reads like a
# bug in the manifest rather than a rendering step you skipped.
#
# Without this path the only way to push one component's change was a
# hand-written kubectl patch. That is how a max_connections fix sat unapplied
# on a cluster for four days while the benchmark needing it failed the same
# way every run, and how two of the patches written to work around it were
# wrong (#188).
COMPONENT="${1:-}"
if [ -n "$COMPONENT" ]; then
  command -v kubectl >/dev/null || error "kubectl not found"
  [ -d "$REPO_ROOT/k8s/$COMPONENT" ] || error "no such component: k8s/$COMPONENT
          try one of: $(cd "$REPO_ROOT/k8s" && ls -d */ | tr -d / | tr '
' ' ')"

  # Some components are Helm releases, and their directory holds values rather
  # than manifests. Applying one fails with "apiVersion not set, kind not set",
  # which reads as a broken manifest rather than the wrong tool for the job.
  #
  # Detected rather than listed by name: airflow and trino are both like this
  # today, and a hardcoded name only ever covers the one somebody hit.
  if ! grep -q "^kind:" "$REPO_ROOT/k8s/$COMPONENT"/*.yaml 2>/dev/null; then
    error "k8s/$COMPONENT holds Helm values, not manifests, so it cannot be applied.
          Re-run the full deploy to pick it up:
            REGISTRY=\$REGISTRY bash k8s/deploy.sh
          Or upgrade just that release -- see its 'helm upgrade --install' line
          in this script."
  fi

  # The class has to match what the cluster already uses, or the apply fails
  # the same way for the same reason. Prefer what is live over re-detecting:
  # the operator may have typed a class the default-detection would not pick.
  # This script writes one class across every manifest, so any PVC answers it.
  if [ -z "${STORAGE_CLASS:-}" ]; then
    STORAGE_CLASS=$(kubectl get pvc -n "$NAMESPACE" -o jsonpath='{.items[*].spec.storageClassName}' 2>/dev/null       | tr ' ' '
' | grep -v '^$' | sort -u | head -1 || true)
    [ -n "${STORAGE_CLASS:-}" ] && info "Using the StorageClass already in the cluster: $STORAGE_CLASS"
  fi
  if [ -z "${STORAGE_CLASS:-}" ]; then
    STORAGE_CLASS=$(kubectl get sc -o jsonpath='{.items[?(@.metadata.annotations.storageclass\.kubernetes\.io/is-default-class=="true")].metadata.name}' 2>/dev/null || true)
    STORAGE_CLASS=${STORAGE_CLASS:-standard}
    warn "No PVCs found to read the StorageClass from; using '$STORAGE_CLASS'."
  fi

  # Redeploying ui or airflow needs the registry too, since their manifests
  # carry an image reference the full deploy rewrites.
  export REGISTRY_FOR_REPLACE="${REGISTRY:-}"
  case "$COMPONENT" in
    ui|airflow)
      [ -n "${REGISTRY:-}" ] || warn "REGISTRY is not set, so the image reference is left as-is.
          Re-run as: REGISTRY=docker.io/you bash k8s/deploy.sh $COMPONENT" ;;
  esac

  render_manifests
  # The shared ConfigMaps every component mounts from. They are committed
  # manifests, not generated, and the full deploy applies them once at the
  # start -- so a component redeploy picked up changes to its own files and
  # silently ignored changes to these. Applying is idempotent.
  #
  # 01-secrets.yaml is deliberately NOT applied: it is a template of
  # placeholders, and a cluster running generated secrets would have them
  # overwritten by a redeploy of any component.
  kubectl apply -f "$TMP_K8S/02-configmaps.yaml"

  # Whatever this component mounts but does not carry (see component_prereqs).
  component_prereqs "$COMPONENT"

  info "Applying k8s/$COMPONENT to namespace $NAMESPACE..."
  kubectl apply -f "$TMP_K8S/$COMPONENT/"

  # Wait for the roll, rather than printing a command and returning.
  #
  # `kubectl apply` returns once the API server has stored the spec, not once
  # a pod is running it. #258 was diagnosed three times against a
  # postgres-dest still serving the old configuration: the setting was
  # applied, the benchmark ran seconds later, and the failure it was meant to
  # fix came back byte-for-byte identical. Nothing was wrong except the
  # order of events, and nothing said so.
  #
  # The full deploy has always waited. Only this path returned early -- and
  # it is the path people are told to use, because `rollout restart` does not
  # apply a manifest you have just pulled.
  if ! applied=$(kubectl get -f "$TMP_K8S/$COMPONENT/" -n "$NAMESPACE" -o name 2>/dev/null); then
    # Not the same as "nothing to wait for", and it must not read like it.
    warn "Applied k8s/$COMPONENT, but could not list what that created, so
          nothing was waited for. Check before relying on it:
          kubectl -n $NAMESPACE rollout status statefulset,deployment --all"
    exit 0
  fi
  workloads=$(printf '%s\n' "$applied" | grep -E '^(statefulset|deployment)' || true)
  # Custom resources an operator reconciles into pods. `rollout status` does
  # not understand them and they are not statefulsets, so k8s/kafka matched
  # nothing and the component path reported "nothing in it rolls" -- which is
  # not true: Strimzi rolls the whole cluster for a config change, and the
  # caller was told there was nothing to wait for. Same failure as #258, with
  # a sentence asserting the opposite.
  readyables=$(printf '%s\n' "$applied" | grep -E '^kafka\.kafka\.strimzi\.io/' || true)

  if [ -z "$workloads" ] && [ -z "$readyables" ]; then
    # Say which, rather than implying the component is inert: it may simply
    # hold kinds this script does not know how to wait on.
    ok "Applied k8s/$COMPONENT. Nothing in it reports readiness, so nothing was
          waited for. What it applied:
$(printf '%s\n' "$applied" | sed 's/^/            /')"
    exit 0
  fi

  for workload in $workloads; do
    info "Waiting for $workload to roll..."
    kubectl -n "$NAMESPACE" rollout status "$workload" --timeout="${ROLLOUT_TIMEOUT:-300s}"
  done
  for cr in $readyables; do
    info "Waiting for $cr to be ready..."
    kubectl -n "$NAMESPACE" wait "$cr" --for=condition=Ready --timeout="${ROLLOUT_TIMEOUT:-300s}"
  done
  ok "Applied k8s/$COMPONENT; everything in it that reports readiness is ready."
  exit 0
fi

# ─── Step 0: Check prerequisites ─────────────────────────────────────────────
info "Checking prerequisites..."
command -v kubectl >/dev/null || error "kubectl not found"
command -v helm    >/dev/null || error "helm not found"
command -v docker  >/dev/null || error "docker not found"
# Not fatal: the legacy builder still produces the same images -- neither
# Dockerfile uses BuildKit-only syntax -- but Docker prints a deprecation
# notice mid-build and will remove it (#251). Said here rather than left to
# surface halfway through a 5GB build. Snap's docker ships no buildx plugin,
# which is the usual reason to see this.
docker buildx version >/dev/null 2>&1 || warn \
  "docker buildx not installed — falling back to the legacy builder, which Docker will remove. Install the buildx plugin into ~/.docker/cli-plugins/ before then."
ok "All prerequisites found"

# ─── Step 1: Build and push Airflow image ─────────────────────────────────────
echo ""
warn "You need a container registry to push the Airflow image."
warn "Options: DockerHub (docker.io/USERNAME), GCR (gcr.io/PROJECT), ECR, etc."
warn "IMPORTANT: Ensure you have run 'docker login' for your registry first."
# Presetting REGISTRY (even to empty, meaning "skip the build") suppresses the
# prompt, so the script can run unattended in CI or any automation.
if [ -z "${REGISTRY+x}" ]; then
  read -rp "Enter your registry (e.g. docker.io/myuser): " REGISTRY
else
  info "Using REGISTRY from the environment: ${REGISTRY:-(none — skipping image build)}"
fi

if [ -z "$REGISTRY" ]; then
  warn "Skipping image build — using default apache/airflow:3.3.0-python3.11"
  warn "DAGs and deps may be missing. Re-run after building your image."
  AIRFLOW_IMAGE="apache/airflow:3.3.0-python3.11"

  info "Building local Data Dashboard image (data-dashboard:latest)"
  docker build -t "data-dashboard:latest" -f "$REPO_ROOT/ui/Dockerfile" "$REPO_ROOT/ui" || warn "Dashboard build failed"
else
  AIRFLOW_IMAGE="${REGISTRY}/airflow-etl:latest"
  DASHBOARD_IMAGE="${REGISTRY}/data-dashboard:latest"

  info "Building Airflow image: $AIRFLOW_IMAGE"
  docker build -t "$AIRFLOW_IMAGE" -f "$REPO_ROOT/docker/airflow/Dockerfile" "$REPO_ROOT"
  info "Pushing $AIRFLOW_IMAGE..."
  docker push "$AIRFLOW_IMAGE" || error "Push failed! Are you logged in? Run 'docker login' and try again."
  ok "Image pushed: $AIRFLOW_IMAGE"

  info "Building Data Dashboard image: $DASHBOARD_IMAGE"
  docker build -t "$DASHBOARD_IMAGE" -f "$REPO_ROOT/ui/Dockerfile" "$REPO_ROOT/ui"
  info "Pushing $DASHBOARD_IMAGE..."
  if docker push "$DASHBOARD_IMAGE"; then
    ok "Image pushed: $DASHBOARD_IMAGE"
  else
    warn "Push failed for $DASHBOARD_IMAGE. Deploying anyway, but the dashboard
          pod cannot pull an image that is not in the registry, so it will sit
          in ImagePullBackOff until the push succeeds."
  fi

  # Reclaim what this build just orphaned.
  #
  # Both images are rebuilt and re-tagged :latest on every run, so the
  # previous build's layers become dangling and the BuildKit cache keeps
  # growing. The Airflow image alone is over 5GB. Nobody thinks to clean up
  # after a deploy script, so it accumulates silently -- one cluster reached
  # 20GB in /var/snap/docker over a fortnight of redeploys and hit
  # DiskPressure, which evicted the Airflow control plane.
  #
  # Note this is Docker's store, which is separate from the containerd store
  # Kubernetes actually runs pods from -- `crictl rmi --prune` does not touch
  # it, and pruning here cannot disturb anything running on the cluster.
  #
  # Only dangling images and stale cache: nothing tagged, nothing in use.
  info "Reclaiming dangling build layers..."
  PRUNED=$(docker image prune -f 2>/dev/null | tail -1)
  docker builder prune -f --filter "until=168h" >/dev/null 2>&1 || true
  ok "Build cleanup done${PRUNED:+ — $PRUNED}"

  # Patch the helm values with actual image in the temporary directory (created later)
  # We'll defer this until TMP_K8S is created.
  export REGISTRY_FOR_REPLACE="$REGISTRY"
fi

# ─── Step 1.5: Detect StorageClass ─────────────────────────────────────────────
echo ""
info "Detecting default StorageClass in your cluster..."
DEFAULT_SC=$(kubectl get sc -o jsonpath='{.items[?(@.metadata.annotations.storageclass\.kubernetes\.io/is-default-class=="true")].metadata.name}' 2>/dev/null || true)
if [ -z "$DEFAULT_SC" ]; then
  DEFAULT_SC="standard"
  warn "No default StorageClass found. Defaulting to '$DEFAULT_SC'."
else
  ok "Found default StorageClass: $DEFAULT_SC"
fi

if [ -z "${STORAGE_CLASS+x}" ]; then
  read -rp "Enter StorageClass to use [$DEFAULT_SC]: " STORAGE_CLASS
fi
STORAGE_CLASS=${STORAGE_CLASS:-$DEFAULT_SC}
info "Using StorageClass: $STORAGE_CLASS"

info "Preparing temporary manifests with chosen StorageClass..."
render_manifests

# ─── Step 2: Namespace + Secrets + ConfigMaps ─────────────────────────────────
echo ""
info "Creating namespace, secrets, and configmaps..."
kubectl apply -f "$TMP_K8S/00-namespace.yaml"
if [ -f "$REPO_ROOT/k8s/01-secrets.generated.yaml" ]; then
  info "Using generated secrets (k8s/01-secrets.generated.yaml)"
  kubectl apply -f "$REPO_ROOT/k8s/01-secrets.generated.yaml"
else
  warn "Using DEFAULT credentials from k8s/01-secrets.yaml."
  warn "For anything beyond a throwaway cluster, run: bash k8s/generate-secrets.sh"
  kubectl apply -f "$TMP_K8S/01-secrets.yaml"
fi
kubectl apply -f "$TMP_K8S/02-configmaps.yaml"
ok "Namespace, secrets, configmaps applied"

# ─── Step 3: Databases ────────────────────────────────────────────────────────
echo ""
info "Deploying PostgreSQL source and destination..."
kubectl apply -f "$TMP_K8S/postgres-source/"
kubectl apply -f "$TMP_K8S/postgres-dest/"

info "Waiting for postgres-source to be ready..."
kubectl rollout status statefulset/postgres-source -n $NAMESPACE --timeout=300s
info "Waiting for postgres-dest to be ready..."
kubectl rollout status statefulset/postgres-dest -n $NAMESPACE --timeout=300s
ok "PostgreSQL pods are ready"

# The Iceberg JDBC catalog stores its metadata tables in this schema, and the
# catalog cannot create them itself -- Spark fails with
#   Cannot initialize JDBC catalog ... no schema has been selected to create in
# The init-configmap creates it, but Postgres only runs those scripts on a
# fresh volume, so any cluster deployed before that script existed would never
# get it. Ensure it here too: CREATE SCHEMA IF NOT EXISTS is idempotent, so
# this is a no-op on healthy clusters and a repair on older ones.
info "Ensuring iceberg_catalog schema exists in postgres-dest..."
kubectl exec -n $NAMESPACE postgres-dest-0 -- bash -c \
  'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
     -c "CREATE SCHEMA IF NOT EXISTS iceberg_catalog AUTHORIZATION \"$POSTGRES_USER\";"' \
  >/dev/null 2>&1 && ok "iceberg_catalog schema is ready" \
  || warn "Could not ensure iceberg_catalog schema — Spark writes to Iceberg will fail until it exists"

# ─── Step 4: SeaweedFS ────────────────────────────────────────────────────────────
echo ""
info "Deploying SeaweedFS..."
kubectl apply -f "$TMP_K8S/seaweedfs/"
kubectl rollout status statefulset/seaweedfs -n $NAMESPACE --timeout=300s
ok "SeaweedFS is ready"

# Create bronze and silver buckets
info "Creating object storage buckets (bronze, silver, airflow-logs)..."
SEAWEEDFS_POD="seaweedfs-0"
# `weed shell` talks to the master over localhost and needs no credentials,
# unlike the mc invocation this replaces, which had to read them out of the
# pod's environment.
#
# Creating and checking are separate steps on purpose. `s3.bucket.create` on an
# existing bucket prints "error: bucket X already exists" and still exits 0, so
# branching on its status would report success for any failure at all.
#
# Listing is NOT a sufficient check, though this once claimed it was. A bucket
# is only a directory in the filer and costs no volume, so `s3.bucket.list`
# reports it whether or not anything can be written to it. A cluster spent a
# week with all three buckets listed at size:0 and every PutObject returning
# HTTP 500, while this step said "Object storage buckets ready" (#192).
#
# So the buckets are probed by writing to them. The filer takes an ordinary
# PUT over localhost and needs no credentials, the same way `weed shell` does,
# and a write is what actually requires the master to assign a volume -- which
# is the thing that fails. On the same broken node, listing passes and this
# returns 500.
kubectl exec -n $NAMESPACE "$SEAWEEDFS_POD" -- sh -c '
  for b in bronze silver airflow-logs; do
    echo "s3.bucket.create -name $b" | weed shell -master=localhost:9333
  done
' >/dev/null 2>&1 || true

BUCKETS=$(kubectl exec -n $NAMESPACE "$SEAWEEDFS_POD" -- sh -c   'echo "s3.bucket.list" | weed shell -master=localhost:9333' 2>/dev/null)
MISSING=""
for b in bronze silver airflow-logs; do
  echo "$BUCKETS" | grep -q "[[:space:]]${b}[[:space:]]" || MISSING="$MISSING $b"
done
if [ -n "$MISSING" ]; then
  error "Buckets missing:$MISSING — the pipeline cannot run without them"
fi

# Prove each bucket accepts a write, then leave nothing behind. No backslash
# continuations in here: the probe runs through `kubectl exec -- sh -c`, and a
# wrapped line is one more thing to get wrong in a check whose whole job is to
# be trustworthy.
UNWRITABLE=$(kubectl exec -n $NAMESPACE "$SEAWEEDFS_POD" -- sh -c '
  echo deploy-probe > /tmp/.deploy-probe
  bad=""
  for b in bronze silver airflow-logs; do
    url="http://localhost:8888/buckets/$b/.deploy-probe"
    code=$(curl -s -o /dev/null -w "%{http_code}" -F file=@/tmp/.deploy-probe "$url")
    curl -s -o /dev/null -X DELETE "$url"
    case "$code" in 2*) ;; *) bad="$bad $b($code)" ;; esac
  done
  rm -f /tmp/.deploy-probe
  printf "%s" "$bad"
' 2>/dev/null)

if [ -n "$UNWRITABLE" ]; then
  error "Object storage rejected writes:$UNWRITABLE
        The buckets exist but will not accept data, so every pipeline writing
        to them fails while the deploy appears clean. HTTP 500 here is usually
        SeaweedFS out of volume slots. Check -volume.max in
        k8s/seaweedfs/statefulset.yaml, then run volume.list in the pod:
        'free:0' in that output means no slots are left (#192)."
fi
ok "Object storage buckets ready and accepting writes"

# ─── Step 5: Strimzi Kafka Operator & Kafka Cluster ───────────────────────────
echo ""

info "Deploying Strimzi Kafka Operator (${STRIMZI_VERSION})..."
kubectl create namespace $NAMESPACE --dry-run=client -o yaml | kubectl apply -f -
# Pinned, not 'latest': Strimzi 1.x dropped the v1beta2 API and ZooKeeper, so a
# floating install silently stops matching k8s/kafka/kafka-cluster.yaml. The
# release asset defaults to namespace "myproject", hence the rewrite.
curl -fsSL "https://github.com/strimzi/strimzi-kafka-operator/releases/download/${STRIMZI_VERSION}/strimzi-cluster-operator-${STRIMZI_VERSION}.yaml" \
  | sed "s/namespace: myproject/namespace: ${NAMESPACE}/g" \
  | kubectl apply -n $NAMESPACE -f -
kubectl rollout status deployment/strimzi-cluster-operator -n $NAMESPACE --timeout=300s
# The operator being up does not mean its CRDs are servable yet. Applying the
# Kafka resource too early fails with: no matches for kind "Kafka" in version
# "kafka.strimzi.io/v1beta2".
info "Waiting for Strimzi CRDs to be established..."
kubectl wait --for=condition=Established --timeout=120s \
  crd/kafkas.kafka.strimzi.io \
  crd/kafkanodepools.kafka.strimzi.io
ok "Strimzi Kafka Operator is ready"

info "Deploying Kafka cluster via Strimzi..."
kubectl apply -f "$TMP_K8S/kafka/kafka-cluster.yaml"
info "Waiting for Kafka cluster to be ready (this takes ~3-4 mins)..."
kubectl wait kafka/etl-kafka --for=condition=Ready --timeout=300s -n $NAMESPACE
ok "Kafka cluster is ready"

info "Deploying Kafka UI..."
kubectl apply -f "$TMP_K8S/kafka-ui/"
kubectl rollout status deployment/kafka-ui -n $NAMESPACE --timeout=300s
ok "Kafka UI is ready"

# ─── Step 6: Kafka Connect (Debezium) ─────────────────────────────────────────
echo ""
info "Deploying Kafka Connect with Debezium..."
kubectl apply -f "$TMP_K8S/kafka-connect/"
info "Waiting for Kafka Connect to be ready (this takes ~60s)..."
kubectl rollout status statefulset/kafka-connect -n $NAMESPACE --timeout=300s
ok "Kafka Connect is ready"

info "Deploying ClickHouse columnar mirror..."
clickhouse_configmaps
kubectl apply -f "$TMP_K8S/clickhouse/"
kubectl rollout status statefulset/clickhouse -n $NAMESPACE --timeout=300s

ok "ClickHouse is ready"

info "Registering Debezium CDC connector (via in-cluster exec)..."
# The connector script defaults to sourceuser/sourcepass when these are unset,
# so without them Debezium is registered with the wrong password on any cluster
# using generated secrets — it then fails to read the WAL and the whole
# real-time pipeline is silently dead.
if (
  echo "export KAFKA_CONNECT_URL=http://localhost:8083"
  echo "export SOURCE_DB_HOST=postgres-source-0.postgres-source.${NAMESPACE}.svc.cluster.local"
  echo "export DEST_DB_HOST=postgres-dest-0.postgres-dest.${NAMESPACE}.svc.cluster.local"
  echo "export SOURCE_DB_USER=$(secret_val SOURCE_DB_USER)"
  echo "export SOURCE_DB_PASSWORD=$(secret_val SOURCE_DB_PASSWORD)"
  echo "export SOURCE_DB_NAME=$(secret_val SOURCE_DB_NAME)"
  cat "$REPO_ROOT/scripts/register_debezium_connector.sh"
) | kubectl exec -i kafka-connect-0 -n $NAMESPACE -- bash; then
  ok "Debezium connector registered"
else
  warn "Could not register connector automatically — the real-time pipeline will not receive changes"
  warn "Retry with: bash scripts/register_debezium_connector.sh (see DEPLOY_GUIDE)"
fi

# Deliberately after the connector: Debezium creates the CDC topics when it
# registers, and a ClickHouse Kafka table built against a topic that does not
# exist yet does not reliably start consuming once it appears. Creating the
# consumers first left Kafka holding tens of thousands of messages while the
# mirror stayed empty, with nothing reporting an error.
#
# The ConfigMap is mounted at /docker-entrypoint-initdb.d, which ClickHouse only
# executes on first boot of an empty volume, so applying it explicitly is also
# what carries schema changes to clusters whose volume already exists. Safe to
# re-run: data tables use IF NOT EXISTS and only the stateless consumers and
# their views are rebuilt.
info "Waiting for the CDC topics to appear before building the consumers..."
for _ in $(seq 1 30); do
  if kubectl exec -n $NAMESPACE etl-kafka-dual-role-0 -- \
       /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>/dev/null \
       | grep -q '^cdc\.'; then
    ok "CDC topics present"
    break
  fi
  sleep 5
done

# The role has to exist before the grants in the schema file name it. Its
# password comes from the secret rather than the generated SQL, because a
# credential does not belong in a committed file (#231 phase 4).
info "Creating the restricted dashboard role on the mirror..."
DASH_CH_USER="$(secret_val DASHBOARD_CH_USER)"
DASH_CH_PASS="$(secret_val DASHBOARD_CH_PASSWORD)"
if [ -z "$DASH_CH_USER" ]; then
  # k8s/01-secrets.generated.yaml is written once and gitignored, so a
  # cluster set up before this key existed will not have it. Falling back
  # keeps the deploy working; without this the grants below name a role
  # that was never created and the whole schema apply aborts.
  DASH_CH_USER=dashboard_ro
  DASH_CH_PASS="${DASH_CH_PASS:-dashboard_ro}"
  warn "DASHBOARD_CH_USER is not in etl-secrets; using the default role and password."
  warn "Re-run k8s/generate-secrets.sh to get a generated one."
fi
# The dashboard reads these two by secretKeyRef with no `optional`, so a
# cluster whose secret predates them would leave the pod stuck in
# CreateContainerConfigError. Writing them back is also why the fallback
# above is not simply marking the reference optional: an unset
# CLICKHOUSE_USER makes the dashboard fall back to the admin account in
# datastores.ts, which would defeat the whole policy silently.
kubectl patch secret etl-secrets -n $NAMESPACE --type=merge \
  -p "{\"stringData\":{\"DASHBOARD_CH_USER\":\"$DASH_CH_USER\",\"DASHBOARD_CH_PASSWORD\":\"$DASH_CH_PASS\"}}" >/dev/null
kubectl exec -i clickhouse-0 -n $NAMESPACE -- clickhouse-client \
  --user "$(secret_val CLICKHOUSE_USER)" \
  --password "$(secret_val CLICKHOUSE_PASSWORD)" \
  -q "CREATE USER IF NOT EXISTS $DASH_CH_USER IDENTIFIED WITH plaintext_password BY '$DASH_CH_PASS'" \
  || warn "Could not create the dashboard role; the mirror grants below will fail"

info "Applying the mirror schema (idempotent, so existing volumes converge)..."
if kubectl exec -i clickhouse-0 -n $NAMESPACE -- clickhouse-client \
     --user "$(secret_val CLICKHOUSE_USER)" \
     --password "$(secret_val CLICKHOUSE_PASSWORD)" \
     --multiquery < "$CH_INIT_DIR/01_mirror_schema.sql"; then
  ok "Mirror schema applied"
else
  warn "Could not apply the mirror schema — the real-time mirror may not receive changes"
  warn "Retry with: kubectl exec -i clickhouse-0 -n $NAMESPACE -- clickhouse-client --user <u> --password <p> --multiquery < docker/clickhouse/initdb/01_mirror_schema.sql"
fi

# Everything above is the real-time path: databases, object storage, Kafka,
# Debezium and the ClickHouse mirror. DEPLOY_PROFILE=core stops here, which is
# what CI exercises — it covers the parts that have actually broken on fresh
# installs without pulling the multi-gigabyte Airflow image.
if [ "${DEPLOY_PROFILE:-full}" = "core" ]; then
  echo ""
  ok "Core profile complete (databases, SeaweedFS, Kafka, Debezium, ClickHouse)"
  info "Set DEPLOY_PROFILE=full for Spark, Trino, monitoring, Airflow and the dashboard."
  exit 0
fi

# ─── Step 7: Spark ────────────────────────────────────────────────────────────
echo ""
info "Deploying Spark master and workers..."
kubectl apply -f "$TMP_K8S/spark/"
kubectl rollout status statefulset/spark-master -n $NAMESPACE --timeout=300s
kubectl rollout status deployment/spark-worker -n $NAMESPACE --timeout=300s
ok "Spark cluster is ready"

# One-time migration: the CDC sync daemon was retired when ClickHouse became
# the sole Pipe 3 consumer. Remove it if an older deployment left it running.
kubectl delete deployment/cdc-sync-daemon -n $NAMESPACE --ignore-not-found

info "Deploying Trino (lakehouse query engine) via the official Helm chart..."
# One-time migration: remove the previous raw-manifest deployment if present
kubectl delete deployment/trino service/trino configmap/trino-catalog \
  -n $NAMESPACE --ignore-not-found
helm repo add trino https://trinodb.github.io/charts --force-update
helm upgrade --install trino trino/trino \
  --namespace $NAMESPACE \
  --values "$TMP_K8S/trino/helm-values.yaml" \
  --timeout 10m
kubectl rollout status deployment/trino-coordinator -n $NAMESPACE --timeout=300s
kubectl rollout status deployment/trino-worker -n $NAMESPACE --timeout=300s
ok "Trino is ready (coordinator + workers; scale with server.workers in k8s/trino/helm-values.yaml)"

# ─── Step 8: Monitoring ───────────────────────────────────────────────────────
echo ""
info "Deploying Prometheus and Grafana..."
grafana_dashboards
kubectl apply -f "$TMP_K8S/monitoring/"
kubectl rollout status deployment/prometheus -n $NAMESPACE --timeout=300s
kubectl rollout status deployment/grafana    -n $NAMESPACE --timeout=300s
ok "Monitoring stack is ready"

# ─── Step 9: Airflow ──────────────────────────────────────────────────────────
echo ""
# The DAGs resolve their hooks by connection id — source_postgres,
# dest_postgres and seaweedfs_s3 (the Cosmos dbt profile uses dest_postgres too).
# docker-compose supplies all of these as AIRFLOW_CONN_* env vars; Kubernetes
# only ever set AIRFLOW_CONN_SPARK_DEFAULT, so every ingest task failed within
# seconds looking up a connection that did not exist. Built here rather than in
# the values file because the URIs embed credentials that live in the secret.
info "Building Airflow connection URIs from the deployed credentials..."
kubectl create secret generic airflow-connections -n $NAMESPACE \
  --from-literal=AIRFLOW_CONN_SOURCE_POSTGRES="postgresql://$(secret_val SOURCE_DB_USER):$(secret_val SOURCE_DB_PASSWORD)@postgres-source-0.postgres-source.${NAMESPACE}.svc.cluster.local:5432/$(secret_val SOURCE_DB_NAME)" \
  --from-literal=AIRFLOW_CONN_DEST_POSTGRES="postgresql://$(secret_val DEST_DB_USER):$(secret_val DEST_DB_PASSWORD)@postgres-dest-0.postgres-dest.${NAMESPACE}.svc.cluster.local:5432/$(secret_val DEST_DB_NAME)" \
  --from-literal=AIRFLOW_CONN_SEAWEEDFS_S3="aws://$(secret_val SEAWEEDFS_ROOT_USER):$(secret_val SEAWEEDFS_ROOT_PASSWORD)@?endpoint_url=http%3A%2F%2Fseaweedfs-0.seaweedfs.${NAMESPACE}.svc.cluster.local%3A9000" \
  --dry-run=client -o yaml | kubectl apply -f -
ok "Airflow connections published"

info "Adding Airflow Helm repo..."
helm repo add apache-airflow https://airflow.apache.org --force-update
helm repo update

info "Deploying Airflow via Helm (this takes 2-3 minutes)..."
helm upgrade --install airflow apache-airflow/airflow \
  --namespace $NAMESPACE \
  --values "$TMP_K8S/airflow/helm-values.yaml" \
  --set "defaultAirflowRepository=${AIRFLOW_IMAGE%:*}" \
  --set "defaultAirflowTag=${AIRFLOW_IMAGE##*:}" \
  --set "images.airflow.repository=${AIRFLOW_IMAGE%:*}" \
  --set "images.airflow.tag=${AIRFLOW_IMAGE##*:}" \
  --set "postgresql.primary.persistence.storageClass=${STORAGE_CLASS}" \
  --timeout 10m

info "Waiting for Airflow API Server to be ready (this may take a few minutes)..."
if kubectl rollout status deployment/airflow-api-server -n $NAMESPACE --timeout=600s; then
  ok "Airflow is ready"
else
  warn "Airflow API Server is NOT ready. The rest of the deploy continued, but
        Airflow cannot serve its UI or trigger a DAG until this resolves. Why:
          kubectl -n $NAMESPACE describe pod -l component=api-server"
fi

# ─── Step 10: Seed sample data ────────────────────────────────────────────────
echo ""
if [ -z "${SEED+x}" ]; then
  read -rp "Seed sample orders data into postgres-source? (y/N): " SEED
fi
if [[ "${SEED:-n}" =~ ^[Yy]$ ]]; then
  info "Running data generator (this may take a minute)..."
  SEED_DB_USER=$(secret_val SOURCE_DB_USER)
  SEED_DB_PASSWORD=$(secret_val SOURCE_DB_PASSWORD)
  SEED_DB_NAME=$(secret_val SOURCE_DB_NAME)
  # Pipe the local script into a temporary pod
  # "if" rather than "|| warn": the old form warned and then printed
  # "Sample data seeded" regardless, so a failed seed reported success twice.
  # The generator now exits non-zero too; before, it printed an error and
  # returned 0, so even this check would have believed it.
  if cat "$REPO_ROOT/sample-data/generate_ecommerce.py" | kubectl run seed-data \
    --image=python:3.11-slim \
    --restart=Never \
    -i --rm \
    --namespace=$NAMESPACE \
    --env="SOURCE_DB_HOST=postgres-source-0.postgres-source.${NAMESPACE}.svc.cluster.local" \
    --env="SOURCE_DB_USER=${SEED_DB_USER}" \
    --env="SOURCE_DB_PASSWORD=${SEED_DB_PASSWORD}" \
    --env="SOURCE_DB_NAME=${SEED_DB_NAME}" \
    --command -- sh -c "
      pip install psycopg2-binary faker pandas pyarrow -q &&
      python3 -
    "; then
    ok "Sample data seeded"
  else
    warn "SEED FAILED - the source tables were NOT created or refreshed."
    warn "Everything else is deployed, but ingest_source_to_bronze will fail"
    warn "with \"Source table ... is missing <columns>\" until this succeeds."
    warn "Usually no internet in the cluster to pip install, or postgres-source"
    warn "not ready yet. Re-run the deploy with SEED=y."
  fi
fi

# ─── Step 11: AI Data Assistant Dashboard ──────────────────────────────────────
echo ""
info "Deploying AI Data Assistant Dashboard..."
kubectl apply -f "$TMP_K8S/ui/"
kubectl rollout status deployment/data-dashboard -n $NAMESPACE --timeout=300s
ok "AI Dashboard is ready"

# ─── Done ─────────────────────────────────────────────────────────────────────
echo ""
echo -e "${GREEN}============================================================${NC}"
echo -e "${GREEN}  ETL Stack deployed successfully!${NC}"
echo -e "${GREEN}============================================================${NC}"
echo ""
NODE_IP=$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="ExternalIP")].address}' 2>/dev/null \
  || kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')
echo "  Service            URL"
echo "  ─────────────────────────────────────────────────────"
echo "  Airflow UI         http://${NODE_IP}:30880  (admin / admin)"
echo "  Kafka UI           http://${NODE_IP}:30801  (KAFKA_UI_USER / KAFKA_UI_PASSWORD)"
echo "  Grafana            http://${NODE_IP}:30300  (AIRFLOW_ADMIN_USER / AIRFLOW_ADMIN_PASSWORD)"
echo "  AI Dashboard       http://${NODE_IP}:30333  (DASHBOARD_AUTH_USER / DASHBOARD_AUTH_PASSWORD)"
echo "  SeaweedFS Console      http://${NODE_IP}:30901  (SEAWEEDFS_ROOT_USER / SEAWEEDFS_ROOT_PASSWORD)"
echo "  Spark UI           http://${NODE_IP}:30808"
echo ""
echo "  Names in brackets are keys in the etl-secrets secret — read one with:"
echo "    kubectl get secret etl-secrets -n etl -o jsonpath='{.data.SEAWEEDFS_ROOT_PASSWORD}' | base64 -d"
echo ""
echo "  To scale for 50GB+ datasets, update k8s/02-configmaps.yaml:"
echo "    ETL_CHUNK_SIZE:      500000"
echo "    SPARK_EXECUTOR_MEMORY: 8g"
echo ""
echo "  Then: kubectl apply -f k8s/02-configmaps.yaml"
echo "        kubectl rollout restart deployment -n etl"
echo ""
