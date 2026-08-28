# Contributing

Create short-lived branches from `main` using `feature/<topic>` or `fix/<topic>`.
Keep each commit focused and open a pull request back to `main`.

Before requesting review, run:

```bash
python -m pip install -r requirements.txt
make test
DBT_PROFILES_DIR=transformation dbt parse --project-dir transformation
docker compose --env-file .env.example config --quiet
```

A pull request should explain the behavior change, note schema or migration effects,
include tests, and update operational documentation. Do not commit `.env`, downloaded
trip files, dbt artifacts, or credentials. At least one approving review and passing CI
are expected before merge; use squash merge to keep `main` readable.
