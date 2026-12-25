# Convenience targets. Python 3.10+ stdlib only, no pip dependencies.

PYTHON ?= python3
SERVICE_URL ?= http://localhost:8080
DATA_DIR ?= ./data
PORT ?= 8080

.PHONY: help example smoke baseline burst offline adversarial \
	run build feedprobe chaos-bin test test-race bench fuzz lint loadgen chaos

help:
	@echo "Targets:"
	@echo "  example        run the example stub service on :8080 (replace with yours)"
	@echo "  smoke          30s baseline run against \$$SERVICE_URL + scorecard"
	@echo "  baseline       60s baseline"
	@echo "  burst          3min run with two 10x bursts"
	@echo "  offline        2min run with 20% of devices going offline + replaying"
	@echo "  adversarial    4min run combining burst + offline + clock skew"
	@echo
	@echo "Override SERVICE_URL=... or DEVICES=... as needed."
	@echo
	@echo "Service targets:"
	@echo "  run            start streamd on PORT (default 8080) with DATA_DIR=./data"
	@echo "  build          build bin/streamd"
	@echo "  feedprobe      build bin/feedprobe"
	@echo "  test           go test ./..."
	@echo "  test-race      go test -race ./..."
	@echo "  bench          go test -bench=. ./..."
	@echo "  fuzz           fuzz for 30s, once fuzz targets exist"
	@echo "  lint           golangci-lint run"
	@echo "  loadgen        build the planned-rate generator and verifier"
	@echo "  chaos          run the kill -9 test (20 kills by default)"

DEVICES ?= 50
CHAOS_KILLS ?= 20
CHAOS_DURATION ?= 45s
CHAOS_RATE ?= 500
CHAOS_SEED ?= 1

example:
	$(PYTHON) example_solution/service.py

smoke:
	$(PYTHON) eval/check.py smoke --target $(SERVICE_URL) --devices $(DEVICES)

baseline:
	$(PYTHON) eval/check.py baseline --target $(SERVICE_URL) --devices $(DEVICES)

burst:
	$(PYTHON) eval/check.py burst --target $(SERVICE_URL) --devices $(DEVICES)

offline:
	$(PYTHON) eval/check.py offline --target $(SERVICE_URL) --devices $(DEVICES)

adversarial:
	$(PYTHON) eval/check.py adversarial --target $(SERVICE_URL) --devices $(DEVICES)

run: build
	mkdir -p $(DATA_DIR)
	PORT=$(PORT) DATA_DIR=$(DATA_DIR) ./bin/streamd

build:
	mkdir -p bin
	go build -o bin/streamd ./cmd/streamd

feedprobe:
	mkdir -p bin
	go build -o bin/feedprobe ./cmd/feedprobe

test:
	go test ./...

test-race:
	go test -race ./...

bench:
	go test -bench=. -benchmem ./...

fuzz:
	go test -fuzz=. -fuzztime=30s ./...

lint:
	golangci-lint run

loadgen:
	mkdir -p bin
	go build -o bin/loadgen ./cmd/loadgen

chaos-bin:
	mkdir -p bin
	go build -o bin/chaos ./cmd/chaos

chaos: build feedprobe loadgen chaos-bin
	./bin/chaos -streamd ./bin/streamd -loadgen ./bin/loadgen -feedprobe ./bin/feedprobe \
		-kills $(CHAOS_KILLS) -duration $(CHAOS_DURATION) -rate $(CHAOS_RATE) -seed $(CHAOS_SEED)
