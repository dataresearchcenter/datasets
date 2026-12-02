# datasets

https://dataresearchcenter.org/library

Current version: 2025.6.4.0

Dataset definitions for the DARC Data Library: `datasets/<CC>/<name>/config.yml`, run by investigraph (structured data to FtM entities) or memorious (documents to files, when the config has a `pipeline`). Shared code in `common/`.

## Pipeline

1. **Release** (`build-docker.yml`, every push): build the image, then `contrib/crawl.py check` in it (every scheduled dataset's config loads and its handlers import, nothing is fetched). On `main`: [commitizen](https://commitizen-tools.github.io/commitizen/) bumps the version, writes `CHANGELOG.md`, commits and tags; the checked image is tagged with the version and `latest`.
2. **Plan** (`crawl.yml`, hourly): resolve `latest` to its digest, select the datasets whose `coverage.schedule` fires in this hour (`contrib/crawl.py plan`).
3. **Crawl** (`run-dataset.yml`, per dataset, one run at a time): `make investigraph|memorious` in that image. Files and entities go to the lakehouse (`LAKEHOUSE_URI`), then `ftm-lakehouse make` writes its exports, diffs and `index.json`.
4. **Catalog** (`catalog.yml`, every 12h): `build_catalog.py` builds `catalogs/*.json`; an entry that fails to load is logged and skipped. Publishing is not ported to putfs yet (`make publish` is commented out).

Nothing here notifies downstream services: they pull from the lakehouse. Failing workflow runs notify; errors go to Sentry (`SENTRY_DSN`).

## Schedule and freeze

```yaml
coverage:
  schedule: "30 14 * * *"  # cron, UTC; without it a dataset only runs on demand
deploy:
  image: ghcr.io/dataresearchcenter/datasets:2026.12.3  # optional: freeze to a release
  runs_on: self-hosted                                   # optional: runner label
```

On demand: the `crawl` workflow's `datasets` input (names or patterns, e.g. `de_bgh *_ocds_*`). Locally: `make investigraph dataset=<name> DATASETS_DIR=datasets/<CC>`.

## Versioning

`YYYY.MM.N`, the `N`th release in that month. Every push to `main` is a release, so never bump by hand; commit messages are [conventional commits](https://www.conventionalcommits.org/) (they become the changelog). Every version is an image: `ghcr.io/dataresearchcenter/datasets:<version>`.

## State

The crawl schedule is stateless; GitHub keeps the run history and the image each run used. Per dataset in the lakehouse:

- `tags/memorious/`: run starts (`runs/<run_id>/started`) and the keys of stored items (incremental crawling)
- `tags/investigraph/`: fetched files, incremental extraction keys
- `tags/lakehouse/`: `statements/last_updated`, `operations/<name>/last_run`, export freshness
- `jobs/runs/<job>/<timestamp>.json`: lakehouse job runs (`make`, `optimize`, ...)

## Secrets

`LAKEHOUSE_URI`, `PUTFS_API_KEY` / `PUTFS_API_SECRET` (also the lakehouse api credentials), `GB_OCOD_KEY`, `SENTRY_DSN`.
