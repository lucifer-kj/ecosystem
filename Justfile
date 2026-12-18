set dotenv-load := true

default:
    @just --list

# Start local NATS server with JetStream enabled
dev-nats:
    mkdir -p data/nats
    nats-server -js -sd ./data/nats -a "$NATS_TOKEN"

# Build llm-gateway
build-gateway:
    cd services/spine/llm-gateway && go build -o ../../../bin/llm-gateway .

# Run llm-gateway
run-gateway:
    cd services/spine/llm-gateway && go run .

# Sync workflows.json into ops CLI
sync-workflows:
    cp skills/workflows.json services/cli/ops/workflows.json

# Build ops CLI
build-cli: sync-workflows
    cd services/cli/ops && go build -o ../../../bin/ops .

# Build Go binaries (syncing workflows.json first)
build-go: sync-workflows
    cd services/spine/llm-gateway && go build -o ../../../bin/llm-gateway .
    cd services/cli/ops && go build -o ../../../bin/ops .

# Run ops CLI
ops *ARGS:
    cd services/cli/ops && go run . {{ARGS}}

# Build all Phase 1 binaries
build-all: build-go

# Generate Protobuf stubs for Go, Rust, and Python
proto:
    cd contracts && buf generate

# Generate lockfiles for Rust and Python services
lock:
    cargo generate-lockfile
    for dir in services/brains/*/ workers/*/; do if [ -f "$dir/pyproject.toml" ]; then (cd "$dir" && uv lock); fi; done

# Generate a compressed monorepo snapshot for new AI sessions
context:
    npx repomix@latest --compress
