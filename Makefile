.PHONY: lint format typecheck security openapi-validate test test-chaos

lint:
	ruff format --check .
	ruff check .

format:
	ruff format .
	ruff check --fix .

typecheck:
	mypy --strict $(shell for d in cmd internal api; do [ -d $$d ] && echo $$d; done)

security:
	bandit -r $(shell for d in cmd internal api; do [ -d $$d ] && echo $$d; done) -ll

openapi-validate:
	python -c "from openapi_spec_validator import validate; import yaml; validate(yaml.safe_load(open('api/openapi/openapi.yaml')))"

test:
	pytest test/unit test/security -v

test-chaos:
	pytest test/chaos -v
