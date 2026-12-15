.PHONY: image image-name web-build all test fmt fmt-check build clean helm-local proto ota-local ota-local-stop

BINS := ota-tool ops-agent management-api iot-core demo telemetry-ingestor device-worker dlq-replay telemetry-archive migrate modbus-edge
GOOS ?= linux
GOARCH ?= $(shell go env GOHOSTARCH)
BIN_DIR = bin/$(GOOS)/$(GOARCH)
CHART ?= charts/iot
APP_VERSION := $(shell awk '/^appVersion:/ {gsub(/"/, "", $$2); print $$2}' "$(CHART)/Chart.yaml")
APP_IMAGE ?= iot-app:$(APP_VERSION)
CGO_ENABLED ?= 0

# Pinned to the versions recorded in proto/core/v1/*.pb.go headers; bumping
# either regenerates the header comment and fails the CI drift check.
PROTOC_GEN_GO_VERSION ?= v1.36.8
PROTOC_GEN_GO_GRPC_VERSION ?= v1.5.1

all: fmt-check test build

test:
	go test ./...

fmt:
	gofmt -w $$(find . -path ./.git -prune -o -path ./outputs -prune -o -name node_modules -prune -o -name '*.go' -print)

fmt-check:
	@test -z "$$(gofmt -l $$(find . -path ./.git -prune -o -path ./outputs -prune -o -name node_modules -prune -o -name '*.go' -print))"

web-build:
	cd web && pnpm install --frozen-lockfile && pnpm run build

build: web-build
	@mkdir -p "$(BIN_DIR)"
	@set -e; for bin in $(BINS); do \
		echo "building $$bin"; \
		GOOS=$(GOOS) GOARCH=$(GOARCH) CGO_ENABLED=$(CGO_ENABLED) go build -o "$(BIN_DIR)/$$bin" "./cmd/$$bin"; \
	done

image-name:
	@echo "$(APP_IMAGE)"

image: override GOOS := linux
image: build
	docker build --platform "linux/$(GOARCH)" -t "$(APP_IMAGE)" -t iot-app:local .

clean:
	rm -rf bin coverage.out coverage.html

OTA_COMPOSE = docker compose --env-file monitoring/ota/local/compose.env -f monitoring/docker-compose.yml -f monitoring/ota/compose.yml --profile ota

ota-local:
	scripts/prepare-local-ota.sh
	$(OTA_COMPOSE) up -d --wait ota-download
	python3 scripts/configure-local-ota-repository.py

ota-local-stop:
	$(OTA_COMPOSE) stop ota-download artifactory

helm-local:
	scripts/helm-deploy-local.sh

proto:
	protoc --go_out=. --go_opt=module=iot --go-grpc_out=. --go-grpc_opt=module=iot proto/core/v1/*.proto

proto-tools:
	go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)
