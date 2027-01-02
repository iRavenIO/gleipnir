#!/usr/bin/env bash
# The test bed: a cluster of kind with the programs of Aviary, the base of Gleipnir, built from its public source at the
# commit in base.commit. It needs an arm64 machine with Docker, Go, git, kubectl, helm and jq, and kind 0.24 or newer. It touches no cluster but the
# one that it makes. KEEP=yes leaves that one.
set -euo pipefail
cd "$(dirname "$0")"

cluster=gleipnir-proof
small=gleipnir-proof-small
registry=gleipnir-proof-registry
address=localhost:5001
team=team
# A public address where somebody listens. A run proves that its box does not reach it; nothing is sent there.
outside="${OUTSIDE:-1.1.1.1:443}"
commit="$(cat base.commit)"
work="$(mktemp -d)"
export KUBECONFIG="$work/kubeconfig"
watcher=

say() { printf '\n== %s (%s s)\n' "$*" "$SECONDS"; }
fail() { echo "FAILED: $*" >&2; exit 1; }

look() {
  kubectl get nodes,pods,runs.aviary.iraven.io -A -o wide || true
  kubectl get runs.aviary.iraven.io -A -o json | jq -c '.items[] | {name: .metadata.name, status}' || true
  kubectl get events -A --sort-by=.lastTimestamp | tail -40 || true
  kubectl -n aviary-system logs -l aviary.iraven.io/part=operator --tail 40 || true
  kubectl -n aviary-system logs -l aviary.iraven.io/part=netcheck --tail 20 || true
  kubectl -n aviary-system logs -l aviary.iraven.io/part=core --tail 20 || true
}

end() {
  status=$?
  [ -z "$watcher" ] || kill "$watcher" 2>/dev/null || true
  [ "$status" -eq 0 ] || look
  if [ "${KEEP:-}" != yes ]; then
    kind delete cluster --name "$cluster" || true
    kind delete cluster --name "$small" || true
    docker rm -f "$registry" >/dev/null || true
  fi
  rm -rf "$work"
  exit "$status"
}
trap end EXIT

say "The source of the base at $commit"
git init -q "$work/base"
git -C "$work/base" fetch -q --depth 1 https://github.com/iRavenIO/aviary "$commit"
git -C "$work/base" checkout -q FETCH_HEAD

say "The cluster"
kind create cluster --name "$cluster" --config kind.yaml --wait 180s
docker run -d --name "$registry" --network kind -p 127.0.0.1:5001:5000 registry:3 >/dev/null
reaches() { # the nodes of a cluster get the images from our registry
  local node
  for node in $(kind get nodes --name "$1"); do
    docker exec -i "$node" sh -c "mkdir -p /etc/containerd/certs.d/$address && cat > /etc/containerd/certs.d/$address/hosts.toml" \
      <<<"[host.\"http://$registry:5000\"]"
  done
}
reaches "$cluster"
# Each of the three nodes takes a pod: the core stands on one, the keeper on another, and the box on the third.
kubectl taint nodes --all node-role.kubernetes.io/control-plane- >/dev/null 2>&1 || true

say "The images"
declare -A image
build() { # name, file, target, then more arguments
  local name=$1 file=$2 target=$3
  shift 3
  docker buildx build -q --load --provenance=false --platform linux/arm64 -f "$work/base/images/$file" --target "$target" \
    --build-arg VERSION=0.0.0 "$@" -t "$address/aviary/$name:proof" "$work/base" >/dev/null
  docker push -q "$address/aviary/$name:proof" >/dev/null
  image[$name]="$(docker image inspect "$address/aviary/$name:proof" --format '{{json .RepoDigests}}' |
    jq -r --arg of "$address/aviary/$name@" '.[] | select(startswith($of))')"
  echo "${image[$name]}"
}
(cd "$work/base" && python3 -I images/prepare.py --arch arm64 --out "$work/prep")
build system services.Dockerfile system
build keeper services.Dockerfile keeper
build base base.Dockerfile base --build-context "prep=$work/prep" --build-arg IMAGE_ID=proof

say "The check of a place, on one node whose network keeps no rules, without a chart"
go build -o "$work/gleipnir" ../../cmd/gleipnir
kind create cluster --name "$small" --config small.yaml --kubeconfig "$work/small"
reaches "$small"
# The plugin that kind itself has, without the part that keeps the rules.
docker exec -i "$small-control-plane" sh -c 'cat > /etc/cni/net.d/10-plain.conflist' < plain.conflist
kubectl --kubeconfig "$work/small" wait --for=condition=Ready nodes --all --timeout=180s
# The marks of a node that is not ready go a moment after that.
for _ in $(seq 1 60); do
  [ -n "$(kubectl --kubeconfig "$work/small" get nodes -o jsonpath='{.items[*].spec.taints}')" ] || break
  sleep 2
done
if "$work/gleipnir" check-place --kubeconfig "$work/small" --image "${image[system]}" --json > "$work/small.json"; then
  fail "the check lets this cluster pass"
fi
jq -r '.lines[] | [.state, .name, .say] | @tsv' "$work/small.json"
found() { # name, state, what it says
  jq -e --arg name "$1" --arg state "$2" --arg says "$3" 'any(.lines[]; .name == $name and .state == $state and (.say | contains($says)))' \
    "$work/small.json" >/dev/null || fail "the check does not say of $1: $3"
}
found "network rules" missing "does not keep rules"
found nodes missing "Set sharedNode"
found nodes missing "a run at the level normal has no keys"
found kinds missing "runs.aviary.iraven.io"
found kinds missing "owners.gleipnir.iraven.io"
found levels missing "policy of Aviary is not there"
found images missing "policy of Aviary is not there"
found "rules of Aviary" missing "aviary-namespaces is not there"
found "rule of Gleipnir" missing "gleipnir-namespaces"
found "rights of the controller" missing "lacks"
left="$(kubectl --kubeconfig "$work/small" get namespaces -o name | grep -v -x -e namespace/default -e 'namespace/kube-.*' -e namespace/local-path-storage || true)"
[ -z "$left" ] || fail "the check left $left"
kind delete cluster --name "$small" --kubeconfig "$work/small"

say "The chart, which first proves that the cluster enforces network policies"
mkdir -m 700 "$work/core-keys"
docker run --rm --user "$(id -u):$(id -g)" -v "$work/core-keys:/keys" --entrypoint /usr/local/bin/aviary-core \
  "${image[system]}" make-keys /keys >/dev/null
docker run --rm --user "$(id -u):$(id -g)" -v "$work/core-keys:/keys:ro" --entrypoint /usr/local/bin/aviary-core \
  "${image[system]}" identity /keys > "$work/identity"
kubectl create namespace aviary-system
kubectl -n aviary-system create secret generic aviary-core-keys --from-file="$work/core-keys"
control="$(docker inspect "$cluster-control-plane" --format '{{.NetworkSettings.Networks.kind.IPAddress}}')"
nodes="$(docker network inspect kind | jq -c '[.[0].IPAM.Config[].Subnet]')"
jq -n --arg system "${image[system]}" --arg keeper "${image[keeper]}" --arg base "${image[base]}" \
  --arg control "$control/32" --argjson nodes "$nodes" --arg outside "$outside" '{
    image: $system, keeperImage: $keeper, maxRuns: 6,
    network: {
      clusterRanges: (["10.244.0.0/16", "10.96.0.0/16"] + $nodes),
      apiServer: {ranges: [$control, "10.96.0.1/32"], ports: [443, 6443]}},
    clusterPolicy: {
      outsideTarget: $outside,
      levels: [{name: "container"}],
      secrets: "sealed",
      images: [{name: "standard", reference: $base, for: ["command"], architectures: ["arm64"]},
        {name: "second", reference: $base, for: ["command"], architectures: ["arm64"]}],
      machine: {cpu: "500m", memory: "512Mi", disk: "1Gi"}},
    relay: {clientRanges: [$control]},
    core: {volume: {size: "5Gi"}}}' > "$work/values.json"
helm install aviary "$work/base/chart" -n aviary-system -f "$work/values.json" --wait --timeout 10m
kubectl -n aviary-system get pods -o wide
# What was created in the first minute of the rules is refused by the base.
sleep 65

# Every box that is ever made, by its uid. The pod that tries the walls first has the same label and another name.
kubectl get pods -A -w -l aviary.iraven.io/wall=machine --no-headers \
  -o custom-columns=NS:.metadata.namespace,UID:.metadata.uid,NAME:.metadata.name > "$work/boxes" 2>/dev/null &
watcher=$!

create() { # name, command
  jq -n --arg name "$1" --arg ns "$team" --arg command "$2" '{
    apiVersion: "aviary.iraven.io/v1alpha1", kind: "Run", metadata: {name: $name, namespace: $ns},
    spec: {createdBy: "kubernetes-admin", program: {kind: "command", argv: ["sh", "-c", $command]},
      interaction: "none", life: "task", level: "container"}}' | kubectl create -f -
}
run() { kubectl -n "$team" get runs.aviary.iraven.io "$1" -o json; }
state() { run "$1" | jq -r '.status.state // "none"'; }
space() { run "$1" | jq -r '"aviary-run-" + (.metadata.uid | gsub("-"; ""))'; }
boxes() { # how many boxes the run had
  sort -u "$work/boxes" | awk -v ns="$(space "$1")" '$1 == ns && $3 == "agent" {print $2}' | sort -u | wc -l | tr -d ' '
}
over() { # waits until the run is over and nothing of it is left
  local name=$1 ns
  ns="$(space "$name")"
  for _ in $(seq 240); do
    case "$(state "$name")" in
      completed | failed | interrupted)
        if ! kubectl get namespace "$ns" >/dev/null 2>&1; then
          [ -z "$(kubectl get pods -A --no-headers 2>/dev/null | awk -v ns="$ns" '$1 == ns')" ] || fail "a pod of $name is left"
          run "$name" | jq -c '{state: .status.state, id: .status.id, end: .status.end, failure: .status.failure}'
          return
        fi ;;
    esac
    sleep 5
  done
  fail "$name is not over after 20 minutes"
}

say "A run that ends well"
kubectl create namespace "$team"
create true 'true'
over true
[ "$(state true)" = completed ] || fail "the run did not end well"
[ "$(boxes true)" = 1 ] || fail "the run had $(boxes true) boxes"

# The cluster's database itself is read and written, as a loss or a return of a backup does: no rule of the API server sees it.
etcd() {
  kubectl -n kube-system exec -i "etcd-$cluster-control-plane" -- etcdctl --cacert /etc/kubernetes/pki/etcd/ca.crt \
    --cert /etc/kubernetes/pki/etcd/server.crt --key /etc/kubernetes/pki/etcd/server.key "$@"
}
key() { echo "/registry/aviary.iraven.io/runs/$team/$1"; }

back() { # name, a filter for the saved object, how many boxes the run has had in the end
  local name=$1 filter=$2 want=$3 first
  create "$name" 'sleep 15'
  for _ in $(seq 150); do
    [ "$(state "$name")" != running ] || break
    sleep 2
  done
  [ "$(state "$name")" = running ] || fail "$name did not begin"
  etcd get --print-value-only "$(key "$name")" </dev/null | jq -c "$filter" > "$work/$name.json"
  first="$(run "$name" | jq -r .status.id)"
  over "$name"
  [ "$(boxes "$name")" = 1 ] || fail "$name had $(boxes "$name") boxes before its state went back"
  etcd put "$(key "$name")" < "$work/$name.json" >/dev/null
  echo "put back: $(jq -c '{state: .status.state, id: .status.id}' "$work/$name.json")"
  sleep 10
  over "$name"
  echo "ANSWER $name: $(boxes "$name") boxes in all; the id was $first and is $(run "$name" | jq -r .status.id)"
  [ "$(boxes "$name")" = "$want" ] || fail "the README says $want boxes: the base does something else now, and later parts of Gleipnir rest on it"
}

say "The state goes back to the middle of the work"
back running . 1

say "The state goes back to the moment after the create"
back created 'del(.status, .metadata.finalizers)' 2

say "The work of the controller, from an assignment to a run"
kubectl create namespace gleipnir
kubectl -n gleipnir create configmap core-identity --from-file=identity="$work/identity"
kubectl create namespace measure
kubectl -n measure create serviceaccount measure
kubectl -n measure create rolebinding measure --clusterrole=edit --serviceaccount=measure:measure
helm install gleipnir ../../chart -n gleipnir --wait
docker buildx build -q --load --provenance=false --platform linux/arm64 -t "$address/gleipnir:proof" ../.. >/dev/null
docker push -q "$address/gleipnir:proof" >/dev/null
kubectl -n gleipnir create token gleipnir-controller --duration=2h > "$work/token"
kubectl config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' | base64 -d > "$work/ca.crt"
# The pods reach the machine of the test under this address.
HOST_ADDRESS="$(docker network inspect kind | jq -r '.[0].IPAM.Config[].Gateway | select(. != null and contains("."))')" CONTROLLER_IMAGE="$address/gleipnir:proof" \
  CLUSTER_SERVER="$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}')" CLUSTER_CA="$work/ca.crt" \
  GLEIPNIR="$work/gleipnir" CLUSTER_TOKEN="$work/token" CORE_IDENTITY="$work/identity" go test -v -count=1 -timeout 75m -tags=proof -run "${ONLY:-.}" ./controller
kubectl -n gleipnir get members.gleipnir.iraven.io,pods
for _ in $(seq 60); do
  left="$(kubectl get pods -A -l aviary.iraven.io/wall=machine --no-headers 2>/dev/null)"
  [ -n "$left" ] || break
  sleep 5
done
[ -z "$left" ] || fail "a box is left: $left"

say "Done"
