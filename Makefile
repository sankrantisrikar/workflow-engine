# Needs Go 1.27 or newer. The browser test and the recording also need Python 3.
PYTHON ?= python3
VENV = .venv/bin/python
SEEDS ?= 10000

.PHONY: demo build test test-go test-browser sim mutation bench report lint record clean

demo: build
	./bin/workflow demo $(DEMO_FLAGS)

build:
	go build -o bin/workflow ./cmd/workflow

test: test-go test-browser

test-go:
	go test -count=1 -race -p 3 ./...

test-browser: .venv/ready
	$(VENV) -m pytest -q tests

# 10,000 random runs, and one crash at every write of 20 scenarios: a few minutes.
sim: build
	./bin/workflow sim -seeds $(SEEDS) -workers 3 -out results/sim.json

mutation:
	go run ./mutation

bench: build
	./bin/workflow bench

# Copy the numbers in results/ into the documents.
report:
	go run ./report

lint: .venv/ready
	@test -z "$$(gofmt -l .)" || (gofmt -l . && echo "run gofmt" && exit 1)
	go vet ./...
	go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./...
	$(VENV) -m ruff check .
	go run ./report -check

record: .venv/ready
	$(VENV) -m scripts.record_demo

.venv/ready: requirements-dev.txt
	$(PYTHON) -m venv .venv
	$(VENV) -m pip install -q -r requirements-dev.txt
	$(VENV) -m playwright install chromium
	touch $@

clean:
	rm -rf bin .venv
