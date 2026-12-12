# raftkv developer tasks. Run from Linux, macOS or WSL (not cmd.exe).
#
#   make tools   download pinned protoc + golangci-lint into ./bin
#   make test    fast unit tests
#   make race    go test -race -count=$(RACE_COUNT) (the phase gate)
#   make lint    golangci-lint
#   make proto   regenerate Go code from proto/**/*.proto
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

.PHONY: all test race lint fmt vet proto proto-check tools ci clean

all: lint test

test:
	$(GO) test $(PKG)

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
