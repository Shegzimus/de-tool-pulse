.DEFAULT_GOAL := help
.PHONY: help install hooks fmt lint typecheck test check

help:  ## Show this help
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

install:  ## Create .venv and install all dependencies from the lockfile
	uv sync --frozen

hooks:  ## Install the git pre-commit hooks
	uv run pre-commit install

fmt:  ## Format and auto-fix with ruff
	uv run ruff format .
	uv run ruff check --fix .

lint:  ## Check formatting and lint rules (no changes)
	uv run ruff format --check .
	uv run ruff check .

typecheck:  ## Strict type check (same engine and config as Pylance)
	uv run pyright

test:  ## Run tests with coverage
	uv run pytest

check: lint typecheck test  ## Everything CI runs
