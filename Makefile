.PHONY: install test lint fmt tf-fmt tf-validate image

install:
	pip install -r requirements-dev.txt

test:
	python -m pytest

lint:
	ruff check .
	ruff format --check .

fmt:
	ruff format .
	terraform fmt -recursive infra

tf-validate:
	cd infra/main && terraform init -backend=false -input=false && terraform validate

image:
	docker buildx build --platform linux/arm64 -f ingestor/Dockerfile -t rail-data-ingestor:local .
