#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Check the transitive production graph, including shared model contracts.
deps=$(go list -deps ./internal/{command,device,telemetry,alarm,energy,readmodel,productmodel,ota/domain,insights/domain})
blocked='^(database/sql|github[.]com/(go-kratos|jackc/pgx|segmentio/kafka-go|eclipse/paho[.]mqtt[.]golang)|google[.]golang[.]org/grpc|iot/(proto|internal/(instrument|httpkit|pgstore|pipeline|managementroute|infrastructure|bootstrap|.*/tdengine|.*/postgres)))(/|$)'
if echo "$deps" | grep -E "$blocked"; then
  echo "Domain rules must be independent of transport and persistence adapters." >&2
  exit 1
fi

# Runtime message handlers consume ports. Database drivers belong to adapters.
if go list -f '{{range .Imports}}{{println .}}{{end}}' ./internal/pipeline | grep -E '^(database/sql|iot/internal/(pgstore|.*/(postgres|tdengine)))$'; then
  echo "Pipeline must use injected persistence ports." >&2
  exit 1
fi
