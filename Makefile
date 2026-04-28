.PHONY: install dev-install lint typecheck test test-cov clean run format help

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

install: ## Install production dependencies
	pip install .

dev-install: ## Install development dependencies
	pip install -e ".[dev]"

format: ## Format code with ruff
	ruff format src/ tests/
	ruff check --fix src/ tests/

lint: ## Run linting
	ruff check src/ tests/

typecheck: ## Run type checking
	mypy src/etl/

test: ## Run tests
	pytest tests/

test-cov: ## Run tests with coverage report
	pytest tests/ --cov=etl --cov-report=term-missing --cov-report=html

clean: ## Clean build artifacts
	rm -rf build/ dist/ *.egg-info .pytest_cache .mypy_cache .ruff_cache htmlcov .coverage
	find . -type d -name __pycache__ -exec rm -rf {} +

run: ## Run the ETL pipeline
	python -m etl.main

docker-up: ## Start Kafka and Zookeeper containers
	docker-compose up -d

docker-down: ## Stop containers
	docker-compose down
