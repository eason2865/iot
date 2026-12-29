#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Include new domain, application and persistence subpackages automatically.
domains=(./internal/{command,iam,contracts,device,telemetry,alarm,energy,readmodel,productmodel})
applications=()
stores=()
packages=$(go list ./internal/...)
while IFS= read -r pkg; do
  case "$pkg/" in
    */domain/*) domains+=("$pkg") ;;
    */application/*) applications+=("$pkg") ;;
    iot/internal/platform/*) echo "Place code in its owning module instead of internal/platform." >&2; exit 1 ;;
    */postgres/*|*/tdengine/*) stores+=("$pkg") ;;
  esac
done <<<"$packages"

check_deps() {
  local reason=$1 pattern=$2 deps
  shift 2
  deps=$(go list -deps "$@")
  if grep -E "$pattern" <<<"$deps"; then
    echo "$reason" >&2
    exit 1
  fi
}

check_deps 'Domain and application code must not depend on transport or persistence adapters.' \
  '^(database/sql|github[.]com/(go-kratos|jackc/pgx|segmentio/kafka-go|eclipse/paho[.]mqtt[.]golang)|google[.]golang[.]org/(grpc|protobuf)|iot/(proto|internal/(instrument|httpkit|pgstore|pipeline|managementroute|infrastructure|bootstrap|.*/tdengine|.*/postgres)))(/|$)' \
  "${domains[@]}" "${applications[@]}"

check_deps 'Domain rules must not call application services.' \
  '^iot/internal/.*/application(/|$)' "${domains[@]}"

check_deps 'Storage must not depend on generated API contracts, handlers or runtime wiring.' \
  '^iot/(proto|internal/(bootstrap|adminapi|core|console|pipeline|managementwire))(/|$)' \
  ./internal/pgstore "${stores[@]}"

check_deps 'Domain storage adapters must not import the cross-domain store.' \
  '^iot/internal/pgstore(/|$)' "${stores[@]}"

check_deps 'The message pipeline must access storage through injected ports.' \
  '^iot/internal/(pgstore|.*/(postgres|tdengine))(/|$)' ./internal/pipeline

# Shared instrumentation uses database/sql and gRPC internally. Keep direct
# imports of these drivers out of the pipeline and storage request handlers.
imports=$(go list -f '{{range .Imports}}{{println .}}{{end}}' ./internal/pipeline)
if grep -E '^(database/sql|github[.]com/jackc/pgx)(/|$)' <<<"$imports"; then
  echo "Pipeline must not use SQL drivers directly." >&2
  exit 1
fi
imports=$(go list -f '{{range .Imports}}{{println .}}{{end}}' ./internal/pgstore "${stores[@]}")
if grep -E '^(google[.]golang[.]org/(grpc|protobuf)|github[.]com/go-kratos)(/|$)' <<<"$imports"; then
  echo "Storage must not encode RPCs or return transport errors." >&2
  exit 1
fi
