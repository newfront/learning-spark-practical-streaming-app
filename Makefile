dev:
	@uv sync

version:
	@uv version --short

bump:
	@uv version --bump patch

build:
	@uv sync
	@uv run ruff check
	@uv run pytest
	@uv build

test:
	@uv run pytest

test-install:
	@uv run --with practical-app --no-project -- python -c "from practical_app.main import main"
