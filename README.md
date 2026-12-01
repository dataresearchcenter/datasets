# datasets

https://dataresearchcenter.org/library


Current version: 2025.6.4.0


## Versioning

Calendar versioning: `YYYY.MM.N`, the `N`th release in that month (starting at 0). Every push to `main` is a release: the `build-docker` workflow checks the image built from it, then [commitizen](https://commitizen-tools.github.io/commitizen/) bumps the version, adds the commits since the last release to `CHANGELOG.md` (from [conventional commit](https://www.conventionalcommits.org/) messages), commits and tags, and the checked image is tagged with the version and `latest`.

Every version is a frozen image: `ghcr.io/dataresearchcenter/datasets:<version>`.

## Crawling

Datasets are crawled on the schedule in their `config.yml`, a cron expression (UTC), as in [OpenSanctions](https://github.com/opensanctions/opensanctions):

```yaml
coverage:
  schedule: "30 14 * * *"
```

The hourly `crawl` workflow resolves `latest` to its digest, plans the datasets due in that hour (`python contrib/crawl.py plan`) and runs each with `make investigraph|memorious` in that image. Run datasets on demand with the workflow's `datasets` input (names or patterns, e.g. `de_bgh *_ocds_*`).

Optional per dataset:

```yaml
deploy:
  image: ghcr.io/dataresearchcenter/datasets:2026.12.3  # freeze to a released image
  runs_on: self-hosted                                   # GitHub runner label
```

Before a release, `python contrib/crawl.py check` loads the config and imports the handlers of every scheduled dataset (not frozen) in the new image, without fetching anything.
