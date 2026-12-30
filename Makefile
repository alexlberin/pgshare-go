.PHONY: build clean fmt fmt-check vet lint vuln deadcode test race cover fuzz bench escape check up down pgbench pgbench-ro

ifeq ($(OS),Windows_NT)
GIT_SH := $(firstword $(wildcard C:/Progra~1/Git/bin/sh.exe C:/Progra~2/Git/bin/sh.exe))
ifneq ($(GIT_SH),)
SHELL := $(GIT_SH)
endif
BIN_EXT := .exe
else
SHELL := /bin/sh
BIN_EXT :=
endif

GOPATH_BIN := $(subst \,/,$(shell go env GOPATH))/bin
BINARY := bin/pgshare$(BIN_EXT)

build:
	go build -o $(BINARY) ./cmd/pgshare

clean:
	rm -rf bin coverage.out *.prof

fmt:
	@tool=$$(command -v golangci-lint 2>/dev/null || true); \
	if [ -z "$$tool" ] && [ -x "$(GOPATH_BIN)/golangci-lint$(BIN_EXT)" ]; then \
		tool="$(GOPATH_BIN)/golangci-lint$(BIN_EXT)"; \
	fi; \
	if [ -n "$$tool" ]; then \
		"$$tool" fmt; \
	else \
		echo "golangci-lint not found; falling back to gofmt -s -w ."; \
		gofmt -s -w .; \
	fi

fmt-check:
	@tool=$$(command -v golangci-lint 2>/dev/null || true); \
	if [ -z "$$tool" ] && [ -x "$(GOPATH_BIN)/golangci-lint$(BIN_EXT)" ]; then \
		tool="$(GOPATH_BIN)/golangci-lint$(BIN_EXT)"; \
	fi; \
	if [ -n "$$tool" ]; then \
		diff_out=$$("$$tool" fmt --diff); \
		if [ -n "$$diff_out" ]; then \
			echo "$$diff_out"; \
			echo "Formatting differences found. Run 'make fmt'."; \
			exit 1; \
		fi; \
	else \
		echo "golangci-lint not found; falling back to gofmt -s -l ."; \
		unformatted=$$(gofmt -s -l .); \
		if [ -n "$$unformatted" ]; then \
			echo "$$unformatted"; \
			echo "Unformatted files found. Run 'make fmt'."; \
			exit 1; \
		fi; \
	fi

vet:
	go vet ./...

lint:
	@tool=$$(command -v golangci-lint 2>/dev/null || true); \
	if [ -z "$$tool" ] && [ -x "$(GOPATH_BIN)/golangci-lint$(BIN_EXT)" ]; then \
		tool="$(GOPATH_BIN)/golangci-lint$(BIN_EXT)"; \
	fi; \
	if [ -n "$$tool" ]; then \
		"$$tool" run; \
	else \
		echo "golangci-lint not installed; install from https://golangci-lint.run/docs/welcome/install/"; \
	fi

vuln:
	@tool=$$(command -v govulncheck 2>/dev/null || true); \
	if [ -z "$$tool" ] && [ -x "$(GOPATH_BIN)/govulncheck$(BIN_EXT)" ]; then \
		tool="$(GOPATH_BIN)/govulncheck$(BIN_EXT)"; \
	fi; \
	if [ -n "$$tool" ]; then \
		"$$tool" ./...; \
	else \
		echo "govulncheck not installed; install with: go install golang.org/x/vuln/cmd/govulncheck@latest"; \
	fi

deadcode:
	@tool=$$(command -v deadcode 2>/dev/null || true); \
	if [ -z "$$tool" ] && [ -x "$(GOPATH_BIN)/deadcode$(BIN_EXT)" ]; then \
		tool="$(GOPATH_BIN)/deadcode$(BIN_EXT)"; \
	fi; \
	if [ -n "$$tool" ]; then \
		out=$$("$$tool" ./...); \
		if [ -n "$$out" ]; then \
			echo "$$out"; \
			echo "Unreachable functions detected."; \
			exit 1; \
		fi; \
	else \
		echo "deadcode not installed; install with: go install golang.org/x/tools/cmd/deadcode@latest"; \
	fi

test:
	go test -count=1 ./...

race:
	go test -race -count=1 ./...

cover:
	go test -race -count=1 -covermode=atomic -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out

fuzz:
	@if [ -d internal/pgwire ]; then \
		go test -fuzz=FuzzReadStartup -fuzztime=10s ./internal/pgwire; \
		go test -fuzz=FuzzReadPacket -fuzztime=10s ./internal/pgwire; \
	else \
		echo "internal/pgwire is not added yet (Phase 2)."; \
	fi

bench:
	go test -run='^$$' -bench=. -benchmem ./internal/...

escape:
	@pkgs=""; \
	for d in ./internal/pgwire ./internal/pool ./internal/server; do \
		if [ -d "$$d" ]; then pkgs="$$pkgs $$d"; fi; \
	done; \
	if [ -n "$$pkgs" ]; then \
		go build -gcflags="-m" $$pkgs; \
	else \
		echo "No target packages found for escape analysis."; \
	fi

check: fmt-check vet lint vuln deadcode cover build

up:
	@if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then \
		docker compose up -d; \
	elif command -v podman >/dev/null 2>&1; then \
		if podman container exists pgshare-postgres; then \
			podman start pgshare-postgres; \
		else \
			podman run -d --name pgshare-postgres --memory=256m --cpus=1 \
				-e POSTGRES_USER=postgres -e POSTGRES_DB=postgres -e POSTGRES_HOST_AUTH_METHOD=trust \
				-p 127.0.0.1:5432:5432 docker.io/library/postgres:16-alpine \
				-c shared_buffers=32MB -c max_connections=20; \
		fi; \
	else \
		echo "Neither docker compose nor podman found. Install Podman Desktop or Docker."; \
		exit 1; \
	fi

down:
	@if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then \
		docker compose down -v; \
	elif command -v podman >/dev/null 2>&1; then \
		podman rm -f -v pgshare-postgres >/dev/null 2>&1 || true; \
	else \
		echo "Neither docker compose nor podman found."; \
		exit 1; \
	fi

pgbench:
	@if command -v pgbench >/dev/null 2>&1; then \
		pgbench -h 127.0.0.1 -p 5432 -U postgres -i -s 1 postgres && \
		pgbench -h 127.0.0.1 -p 6432 -U postgres -M simple -c 50 -j 4 -T 15 postgres; \
	elif command -v podman >/dev/null 2>&1; then \
		podman exec -i pgshare-postgres pgbench -U postgres -i -s 1 postgres && \
		podman exec -i pgshare-postgres pgbench -h host.containers.internal -p 6432 -U postgres -M simple -c 50 -j 4 -T 15 postgres; \
	elif command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then \
		docker compose exec -T postgres pgbench -U postgres -i -s 1 postgres && \
		docker compose exec -T postgres pgbench -h host.docker.internal -p 6432 -U postgres -M simple -c 50 -j 4 -T 15 postgres; \
	else \
		echo "pgbench, podman, or docker compose required."; \
		exit 1; \
	fi

pgbench-ro:
	@if command -v pgbench >/dev/null 2>&1; then \
		pgbench -h 127.0.0.1 -p 6432 -U postgres -S -M simple -c 50 -j 4 -T 15 postgres; \
	elif command -v podman >/dev/null 2>&1; then \
		podman exec -i pgshare-postgres pgbench -h host.containers.internal -p 6432 -U postgres -S -M simple -c 50 -j 4 -T 15 postgres; \
	elif command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then \
		docker compose exec -T postgres pgbench -h host.docker.internal -p 6432 -U postgres -S -M simple -c 50 -j 4 -T 15 postgres; \
	else \
		echo "pgbench, podman, or docker compose required."; \
		exit 1; \
	fi
