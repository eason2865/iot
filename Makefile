.PHONY: image image-name web-build all test fmt fmt-check build clean helm-local proto ota-local ota-local-stop

BINS := ota-tool ops-agent management-api iot-core demo telemetry-ingestor device-worker dlq-replay telemetry-archive telemetry-partitions modbus-edge
GOOS ?= linux
GOARCH ?= $(shell go env GOHOSTARCH)
BIN_DIR = bin/$(GOOS)/$(GOARCH)
CHART ?= charts/iot
APP_VERSION := $(shell awk '/^appVersion:/ {gsub(/"/, "", $$2); print $$2}' "$(CHART)/Chart.yaml")
APP_IMAGE ?= iot-app:$(APP_VERSION)
CGO_ENABLED ?= 0

# Pinned to the versions recorded in proto/core/v1/*.pb.go headers; bumping
# either regenerates the header comment and fails the CI drift check.
PROTOC_GEN_GO_VERSION ?= v1.36.12
PROTOC_GEN_GO_GRPC_VERSION ?= v1.6.2

all: fmt-check test build

.PHONY: test-integration test-e2e test-race test-all test-frontend test-report

test:
	python3 -B scripts/tests/run.py unit

test-integration test-e2e test-race test-all test-frontend test-report:
	python3 -B scripts/tests/run.py $(@:test-%=%)

fmt:
	gofmt -w $$(find . -path ./.git -prune -o -path ./outputs -prune -o -name node_modules -prune -o -name '*.go' -print)

fmt-check:
	@test -z "$$(gofmt -l $$(find . -path ./.git -prune -o -path ./outputs -prune -o -name node_modules -prune -o -name '*.go' -print))"

web-build:
	cd web && pnpm install --frozen-lockfile && pnpm run build

build: web-build
	@mkdir -p "$(BIN_DIR)"
	@set -eu; \
	stage=$$(mktemp -d "$(BIN_DIR)/.stage.XXXXXXXX"); \
	trap 'rm -rf "$$stage"' EXIT; \
	for bin in $(BINS); do \
	    echo "building $$bin"; \
	    GOOS=$(GOOS) GOARCH=$(GOARCH) CGO_ENABLED=$(CGO_ENABLED) go build -o "$$stage/$$bin" "./cmd/$$bin"; \
	done; \
	for bin in $(BINS); do mv -f "$$stage/$$bin" "$(BIN_DIR)/$$bin"; done

image-name:
	@echo "$(APP_IMAGE)"

image: override GOOS := linux
image: build
	docker build --platform "linux/$(GOARCH)" -t "$(APP_IMAGE)" -t iot-app:local .

.PHONY: verify-image
verify-image:
	@set -eu; \
	tmp=$$(mktemp -d); cid=; \
	trap 'if [ -n "$$cid" ]; then docker rm "$$cid" >/dev/null; fi; rm -rf "$$tmp"' EXIT; \
	cid=$$(docker create --platform "linux/$(GOARCH)" "$(APP_IMAGE)" /usr/local/bin/iot-core); \
	docker cp "$$cid:/usr/local/bin/." "$$tmp/bin"; \
	printf '%s\n' $(BINS) | LC_ALL=C sort > "$$tmp/expected"; \
	ls -1A "$$tmp/bin" | LC_ALL=C sort > "$$tmp/actual"; \
	diff -u "$$tmp/expected" "$$tmp/actual"; \
	for bin in $(BINS); do test -x "$$tmp/bin/$$bin"; done

clean:
	rm -rf bin coverage.out coverage.html

OTA_COMPOSE = docker compose -p iot-objects --env-file monitoring/ota/local/s3.env -f monitoring/ota/compose.yml

ota-local:
	scripts/prepare-local-ota.sh
	GOOS=linux CGO_ENABLED=0 go build -o monitoring/ota/local/ota-tool ./cmd/ota-tool
	$(OTA_COMPOSE) up -d --wait

ota-local-stop:
	$(OTA_COMPOSE) stop

helm-local:
	scripts/helm-deploy-local.sh

proto:
	protoc --go_out=. --go_opt=module=iot --go-grpc_out=. --go-grpc_opt=module=iot proto/core/v1/*.proto

proto-tools:
	go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)
