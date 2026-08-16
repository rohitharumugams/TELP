.PHONY: install install-dev test lint smoke smoke-groups smoke-process smoke-checkpoint smoke-replica smoke-schema smoke-backpressure smoke-metrics smoke-autoscale bench docker-up docker-down docker-logs clean

install:
	pip install -e .

install-dev:
	pip install -e ".[dev]"

test:
	pytest -q

lint:
	ruff check src tests

smoke:
	bash scripts/smoke.sh

smoke-groups:
	bash scripts/smoke_groups.sh

smoke-process:
	bash scripts/smoke_process.sh

smoke-checkpoint:
	bash scripts/smoke_checkpoint.sh

smoke-replica:
	bash scripts/smoke_replica.sh

smoke-schema:
	bash scripts/smoke_schema.sh

smoke-backpressure:
	bash scripts/smoke_backpressure.sh

smoke-metrics:
	bash scripts/smoke_metrics.sh

smoke-autoscale:
	bash scripts/smoke_autoscale.sh

bench:
	telp bench --events 1000 --out results

docker-up:
	docker compose up --build -d

docker-down:
	docker compose down

docker-logs:
	docker compose logs -f --tail=80

clean:
	rm -rf data/*
	mkdir -p data
	touch data/.gitkeep
