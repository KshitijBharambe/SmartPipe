SHELL := /bin/bash

-include .env
export

UV := uv run
PRODUCE_RATE ?= $(BENCH_TARGET_RATE)
PRODUCE_DURATION ?= $(BENCH_STREAMING_DURATION_SECONDS)
ARCHIVE_STARTING ?= earliest
STREAM_STARTING ?= latest

.PHONY: bootstrap feast-apply produce archive stream batch refresh train score benchmark benchmark-report test lint typecheck clean clean-volumes

bootstrap:
	./scripts/bootstrap.sh

feast-apply:
	$(UV) smartpipe-feast-apply

produce:
	$(UV) smartpipe-produce --rate "$(PRODUCE_RATE)" --duration "$(PRODUCE_DURATION)"

archive:
	$(UV) smartpipe-archive --starting "$(ARCHIVE_STARTING)"

stream:
	$(UV) smartpipe-stream --starting "$(STREAM_STARTING)"

batch:
	$(UV) smartpipe-batch

refresh:
	$(UV) smartpipe-feast-refresh

train:
	$(UV) smartpipe-train

score:
	@if [[ -z "$${USER_ID:-}" ]]; then echo "USER_ID is required: make score USER_ID=u_00000001"; exit 2; fi
	$(UV) smartpipe-score --user-id "$${USER_ID}"

benchmark:
	$(UV) smartpipe-bench

benchmark-report:
	$(UV) python -m smartpipe.benchmark.compare

test:
	$(UV) pytest

lint:
	$(UV) ruff check .

typecheck:
	$(UV) mypy smartpipe tests

clean:
	./scripts/teardown.sh

clean-volumes:
	./scripts/teardown.sh --volumes
