BIN      := llama-proxy
GO       ?= go

.PHONY: build test lint fmt fmt-check batteries clean

build:
	$(GO) build -o $(BIN) .

test:
	$(GO) test ./...

fmt:
	gofmt -w .

## fmt-check fails on unformatted files (used by CI)
fmt-check:
	@out=$$(gofmt -l .); if [ -n "$$out" ]; then echo "unformatted:"; echo "$$out"; exit 1; fi

lint: fmt-check vet
	@echo "lint ok"

vet:
	$(GO) vet ./...

## Self-contained, GPU-free behaviour suites (each spins up fake upstreams)
batteries: build
	@for t in swap-local-test activity-test ttl-test inflight-test keys-test wedge-test playground-test single-gpu-test; do \
	  echo "== $$t =="; bash tests/$$t.sh | tail -1; done

clean:
	rm -f $(BIN)
