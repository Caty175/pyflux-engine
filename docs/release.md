# PyFlux Engine 0.1.0 release procedure

## Build and verify

Use Python 3.12, uv, Docker Compose, a local checkout and disposable test services.
Run the following commands in PowerShell from the checkout. The test suite
creates temporary schemas and queue prefixes. Use a separate database and
broker from production.

```powershell
uv sync --locked
docker compose up -d --wait
$env:PYFLUX_TEST_LOCUST = "1"
$env:PYFLUX_TEST_DATABASE = "1"
$env:PYFLUX_TEST_REDIS = "1"
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy src
uv run --locked python -m pytest -q --cov=pyflux
uv run --locked python benchmarks/check_reports.py
uv run --locked python -m benchmarks.run_all
uv run --locked python benchmarks/profiling.py --save reports/release/profile.json
uv build
uv run --locked python scripts/check_dist.py
uv venv --python 3.12 .venv-wheel
uv pip install --python .venv-wheel/Scripts/python.exe dist/pyflux_engine-0.1.0-py3-none-any.whl
.\.venv-wheel\Scripts\pyflux.exe worker start --help
.\.venv-wheel\Scripts\python.exe -I -c "from pyflux.demo import app; app.submit('square', 12); assert app.run_next().result == 144"
```

The test workflow builds both distributions, installs the wheel outside
the source environment and uploads artifacts with SHA-256 checksums.
The manual benchmark workflow reruns the measurements. The audit workflow
checks locked runtime dependencies against public vulnerability data.
None of these workflows publishes to a package index or makes a release.

## Distribution checklist

- Review the release notes, benchmark conditions and API limitations.
- Verify that both distributions include the Apache-2.0 license and that
  the GitHub destination is Caty175/pyflux-engine.
- Review the staged files. Exclude local credentials, environments and the
  source brief. Confirm CI, dependency audit and installation checks pass.
- Use the reviewed version and matching tag v0.1.0. Attach the wheel,
  source distribution and SHA256SUMS to the approved release destination.
- Keep API and worker versions aligned. Back up PostgreSQL and Redis before
  service upgrades. Restore a tested backup if a schema change cannot be
  reversed. Run `uv run pyflux migrate` before deployment. API and durable worker startup also upgrade to head. The baseline does not support downgrade.
