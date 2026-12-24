default:
    @just --list

test:
    uv run --locked pytest --cov=discord_python_common --cov-report=term-missing

unit:
    uv run --locked pytest tests/unit

contract:
    uv run --locked pytest tests/contract

integration:
    uv run --locked pytest tests/integration

build:
    uv build --no-sources
