# raftkv developer tasks. Run from Linux, macOS or WSL (not cmd.exe).
#
#   make tools   download pinned protoc + golangci-lint into ./bin
#   make test    fast unit tests
#   make race    go test -race -count=$(RACE_COUNT) (the phase gate)
#   make lint    golangci-lint
#   make proto   regenerate Go code from proto/**/*.proto
#   make build   build raftkv and raftctl into ./bin
#   make docker  build the raftkv:dev image
#   make up3     start a 3-node cluster in Docker (make up5: 5 nodes; make down)
#   make chaos   Jepsen-style scenarios, checked with Porcupine (SCENARIOS=1000)
#   make chaos-bugs   inject each known bug and show the checker catches it
#   make ci      what GitHub Actions runs

GO            ?= go
RACE_COUNT    ?= 50
PKG           ?= ./...
BIN           := $(CURDIR)/bin

PROTOC_VERSION        := 37.0
GOLANGCI_LINT_VERSION := v2.16.0

PROTOC        := $(BIN)/protoc/bin/protoc
GOLANGCI_LINT := $(BIN)/golangci-lint
PROTO_FILES   := $(wildcard proto/*/*.proto)

UNAME_S := $(shell uname -s)
UNAME_M := $(shell uname -m)
ifeq ($(UNAME_S),Darwin)
  PROTOC_OS := osx
else
  PROTOC_OS := linux
endif
ifeq ($(UNAME_M),arm64)
  PROTOC_ARCH := aarch_64
else ifeq ($(UNAME_M),aarch64)
  PROTOC_ARCH := aarch_64
else
  PROTOC_ARCH := x86_64
endif

.PHONY: all test race lint fmt vet proto proto-check tools ci clean build docker up3 up5 down chaos chaos-membership chaos-bugs chaos-docker bench bench-profile

all: lint test

test:
	$(GO) test $(PKG)

build:
	$(GO) build -o $(BIN)/ ./cmd/raftkv ./cmd/raftctl

docker:
	docker build -t raftkv:dev .

up3: docker
	docker compose -f deploy/docker-compose.yml up -d --no-build

up5: docker
	docker compose -f deploy/docker-compose.5.yml up -d --no-build

# ---- chaos (package chaos, cmd/chaos) ----
SCENARIOS       ?= 100
CHAOS_FLAGS     ?=
BUG_SCENARIOS   ?= 200
COMPOSE_FILE    ?= deploy/docker-compose.yml
DOCKER_SCENARIOS ?= 5

# Before/after every optimization, 3 and 5 nodes (~35 min, quiet machine;
# the charts need python with matplotlib). Writes bench/results/.
bench:
	$(GO) build -o $(BIN)/ ./cmd/raftkv
	$(GO) run ./cmd/bench suite -raftkv $(BIN)/raftkv$(shell $(GO) env GOEXE)
	python3 bench/plot.py bench/results

# Leader CPU profiles under write and read load.
bench-profile:
	$(GO) build -o $(BIN)/ ./cmd/raftkv
	$(GO) run ./cmd/bench profile -raftkv $(BIN)/raftkv$(shell $(GO) env GOEXE)

# In-memory: every fault, seeded scenarios, all CPUs. Exit 1 on a violation.
chaos:
	$(GO) run ./cmd/chaos -scenarios $(SCENARIOS) -q $(CHAOS_FLAGS)

# The same while servers are being added and removed.
chaos-membership:
	$(GO) run ./cmd/chaos -scenarios $(SCENARIOS) -membership -q $(CHAOS_FLAGS)

# Each injected bug against the fault that exposes it. Exit 1 if one is
# not caught. (Raft bugs only exist in -tags raftbugs builds.) A lost vote
# is only exploitable with PreVote off: a pre-vote moves the stale
# candidate past the term in which the vote was forgotten.
chaos-bugs:
	$(GO) run -tags raftbugs ./cmd/chaos -q -scenarios $(BUG_SCENARIOS) -bug follower-reads $(CHAOS_FLAGS)
	$(GO) run -tags raftbugs ./cmd/chaos -q -scenarios $(BUG_SCENARIOS) -bug forget-vote -faults vote-crash -nodes 3 -prevote off $(CHAOS_FLAGS)
	$(GO) run -tags raftbugs ./cmd/chaos -q -scenarios $(BUG_SCENARIOS) -bug commit-old-term -faults figure-8 $(CHAOS_FLAGS)

# Against real containers: needs Docker; starts the cluster with a
# skewable clock and pulls nicolaka/netshoot (iptables, tc) on first use.
chaos-docker: docker
	RAFTKV_DEBUG_CLOCK=true docker compose -f $(COMPOSE_FILE) up -d --no-build --force-recreate
	$(GO) run ./cmd/chaos -backend docker -compose $(COMPOSE_FILE) -scenarios $(DOCKER_SCENARIOS) $(CHAOS_FLAGS)

# Stops either cluster and deletes its data volumes.
down:
	-docker compose -f deploy/docker-compose.yml down -v
	-docker compose -f deploy/docker-compose.5.yml down -v

race:
	CGO_ENABLED=1 $(GO) test -race -count=$(RACE_COUNT) $(PKG)

vet:
	$(GO) vet $(PKG)

fmt:
	$(GO) fmt $(PKG)

lint: $(GOLANGCI_LINT)
	$(GOLANGCI_LINT) run $(PKG)

# protoc-gen-go and protoc-gen-go-grpc are pinned as `tool` deps in go.mod.
proto: $(PROTOC)
	$(GO) build -o $(BIN)/ google.golang.org/protobuf/cmd/protoc-gen-go google.golang.org/grpc/cmd/protoc-gen-go-grpc
	PATH="$(BIN):$$PATH" $(PROTOC) -I . \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		$(PROTO_FILES)

# Fails if the committed generated code is stale.
proto-check: proto
	git diff --exit-code -- proto/

tools: $(PROTOC) $(GOLANGCI_LINT)

$(PROTOC):
	mkdir -p $(BIN)/protoc
	curl -fsSL -o $(BIN)/protoc.zip \
		https://github.com/protocolbuffers/protobuf/releases/download/v$(PROTOC_VERSION)/protoc-$(PROTOC_VERSION)-$(PROTOC_OS)-$(PROTOC_ARCH).zip
	unzip -oq $(BIN)/protoc.zip -d $(BIN)/protoc
	rm $(BIN)/protoc.zip

$(GOLANGCI_LINT):
	curl -fsSL https://raw.githubusercontent.com/golangci/golangci-lint/$(GOLANGCI_LINT_VERSION)/install.sh \
		| sh -s -- -b $(BIN) $(GOLANGCI_LINT_VERSION)

ci: proto-check lint vet race

clean:
	rm -rf $(BIN)

# ---- visualizer (cmd/viz) ----

# A local cluster of processes with a web UI on http://localhost:8080.
# Ctrl+C stops every node and removes their data.
demo: build
	$(GO) build -o $(BIN)/ ./cmd/viz
	$(BIN)/viz --demo $(VIZ_FLAGS)

# The same UI on the 5-node compose cluster. Ctrl+C stops the containers
# and keeps their volumes (make down deletes them).
demo-docker: up5
	$(GO) build -o $(BIN)/ ./cmd/viz
	trap true INT; $(BIN)/viz --demo --compose deploy/docker-compose.5.yml $(VIZ_FLAGS); \
		docker compose -f deploy/docker-compose.5.yml down

.PHONY: demo demo-docker
