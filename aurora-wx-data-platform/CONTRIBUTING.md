# Contributing to AURORA-WX

## Development Setup

```bash
make install
make infra-up
```

## Code Standards

- **Python**: Black, Ruff, type hints
- **Tests**: pytest, >80% coverage
- **Commits**: Conventional commits (feat:, fix:, docs:)

## Branch Strategy

- `main` — production
- `develop` — integration
- `feature/*` — new features

## PR Process

1. Open PR against `develop`
2. CI must pass (lint, test, integration)
3. One approval required
4. Squash merge

## Adding a New Data Source

1. Add producer in `ingestion/kafka/producers/`
2. Define schema in `ingestion/kafka/schemas/`
3. Add validation rules in `data_quality/expectations/`
4. Update `ARCHITECTURE.md`
