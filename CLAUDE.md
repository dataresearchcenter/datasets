# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Behaviour rules for code agents

1. Don’t assume. Don’t hide confusion. Surface tradeoffs.

2. Minimum code that solves the problem. Nothing speculative.

3. Touch only what you must. Clean up only your own mess.

4. Define success criteria. Loop until verified.


## Git

Never create commits. The user handles all git operations (staging, committing, pushing) themselves.

## Environment

Always activate the virtualenv before running commands:

```bash
source .venv/bin/activate
```

## Repository overview

This repository contains dataset scrapers for the DARC Data Library (https://dataresearchcenter.org/library). It uses two ETL frameworks:

- **investigraph** - For structured data (CSV, JSON, APIs) → FollowTheMoney entities
- **memorious** - For document crawling (web pages, PDFs) → stored files

Datasets are organized by country code under `datasets/` (e.g., `datasets/DE/`, `datasets/EU/`, `datasets/US/`).

Python 3.13–3.14. License: AGPLv3+.

### Shared utilities (`common/`)

Reusable extraction/transform logic shared across datasets:

- `common/ocds/` - Open Contracting Data Standard: streams gzip JSON lines, transforms to FTM entities. Used by 100+ procurement datasets.
- `common/cordis/` - EU Horizon/H2020 research program utilities.
- `common/worldbank/` - World Bank data extraction.
- `common/landmatrix/` - Land Matrix code to label lookups.

A dataset's own modules can't import each other: investigraph loads handler files outside any package, and the image flattens `datasets/<CC>/<name>/` to `/datasets/<name>/`, so `from datasets.<CC>.<name>.x import ...` (what the absolufy-imports hook makes of `from .x import ...`) only works in a checkout. Put such code in `common/`.

### Catalogs (`catalogs/`)

Dataset metadata catalogs, one `catalogs/<name>.yml` definition each (`index.yml` includes the others). `build_catalog.py` (`make catalogs`) loads every `datasets` / `include_catalogs` entry from its `from_uri`, filters (`include_datasets` / `exclude_datasets`), patches prefixes/maintainers/tags, adds the Aleph collection url and dedupes. An entry that fails to load is logged as an error and skipped; the build still succeeds.

## Linting and formatting

Pre-commit hooks enforce: **black** (formatting), **isort** (imports, profile=black), **flake8** with bugbear (extends ignore E203, E501, W503), **absolufy-imports**. Max line length enforced by B950 (bugbear's line length rule, ~88 chars). The **commitizen** hook (`commit-msg` stage) enforces [conventional commit](https://www.conventionalcommits.org/) messages, which become `CHANGELOG.md`.

Run manually:

```bash
pre-commit run --all-files
```

## Conventions

- Keep docstrings, comments and docs short, only the essentials; the audience is developers. No reasoning essays. Inline comments only where the code would surprise otherwise.
- No section banners (`# --- ... ---`) in code or tests: a comment explains surprising code, it doesn't divide a file.
- Never use em-dashes (`—`) in prose (docstrings, comments, docs, commit messages, PR text). Use a normal hyphen (`-`) or restructure the sentence.
- Import at module top level. Use a function-local import only to break a genuine circular dependency; a type-only import belongs under `if TYPE_CHECKING:`.
- `__init__.py` files only re-export (imports, `__all__`), never logic: put the code in a module and import it from there.

## Commands

```bash
# Run investigraph dataset (structured data)
investigraph run -c datasets/EU/eu_fts/config.yml

# Test with limited records (note: 2>/dev/null discards extract logs)
investigraph extract -c config.yml -l 10 2>/dev/null | investigraph transform -c config.yml

# Enable incremental mode (caches extracted data between runs)
INVESTIGRAPH_INCREMENTAL=1 investigraph extract -c config.yml -l 10

# Run memorious crawler (document crawling)
memorious run -c datasets/DE/de_sehrgutachten/config.yml

# Full run (all records)
FULL_RUN=1 memorious run -c config.yml

# Makefile targets: crawl, then `ftm-lakehouse make` against the lakehouse
# (LAKEHOUSE_URI). `dataset` is the directory name below DATASETS_DIR and
# becomes the lakehouse dataset name, so keep it flat
make investigraph dataset=eu_fts DATASETS_DIR=datasets/EU
make memorious dataset=de_sehrgutachten DATASETS_DIR=datasets/DE
make catalogs        # Build all catalog JSON files
# `make publish` is commented out (was an S3 upload, not ported to putfs yet)

# Load configs and import handlers, without fetching (the release check)
python contrib/crawl.py check                # scheduled datasets, not frozen
python contrib/crawl.py check de_bgh '*_ocds_*'
python contrib/crawl.py check --all          # every dataset (a few legacy ones fail)

# Which datasets the hourly crawl runs at a given time
python contrib/crawl.py plan --image IMAGE --at 2026-12-02T12:10
```

## Scheduling, images and releases

Following [OpenSanctions](https://github.com/opensanctions/opensanctions), a dataset's schedule lives in its `config.yml` (a cron expression, UTC; FtM's `coverage.schedule`). Without one, a dataset only runs on demand. Optional `deploy` keys (ignored by investigraph / memorious):

```yaml
coverage:
  schedule: "30 14 * * *"
deploy:
  image: ghcr.io/dataresearchcenter/datasets:2026.12.3  # freeze to a released image
  runs_on: self-hosted                                   # GitHub runner label
```

GitHub workflows (`.github/workflows/`):

- `build-docker.yml` - every push builds the image (tags: branch, sha) and runs `contrib/crawl.py check` in it, on a branch also for the changed datasets. On `main` it then releases: commitizen (`[tool.commitizen]` in `pyproject.toml`) bumps the CalVer version `YYYY.MM.N` (`N`th release that month), writes `CHANGELOG.md`, commits and tags, and the checked image gets the version and `latest` tags. Never bump the version by hand.
- `crawl.yml` - hourly: resolves `latest` to its digest, plans the datasets due in that hour and runs each via `run-dataset.yml`. Manual runs take dataset names or patterns (`de_bgh *_ocds_*`).
- `run-dataset.yml` - one dataset in one image: `make investigraph|memorious`, never two runs of a dataset at once.
- `catalog.yml` - `make publish` every 12h (fails until `publish` is ported).

Runs get the secrets `LAKEHOUSE_URI`, `PUTFS_API_KEY` / `PUTFS_API_SECRET` (also used as `LAKEHOUSE_API_KEY` / `LAKEHOUSE_API_SECRET`), `GB_OCOD_KEY` and `SENTRY_DSN`. There are no heartbeats: failing runs notify. The image's base is pinned by digest in the `Dockerfile` (Dependabot bumps it). See `README.md` for the details.

To schedule a new dataset: add `coverage.schedule` and make sure `python contrib/crawl.py check <name>` passes, otherwise the next release fails.

## Two frameworks: investigraph vs memorious

**Use investigraph when:**
- Source is structured data (CSV, Excel, JSON, APIs)
- Goal is to produce FollowTheMoney entities (Person, Company, Membership, etc.)
- Config has `extract:` and `transform:` sections

**Use memorious when:**
- Source is documents/web pages to crawl and store
- Goal is to download and archive files (PDFs, HTML)
- Config has `pipeline:` section with stages
- Config has `content_type: documents`

---

# Building Dataset Scrapers with investigraph

This guide helps build dataset scrapers using the investigraph framework for **structured data**.

## What is investigraph?

investigraph is an ETL framework for building FollowTheMoney (FTM) datasets. It extracts data from sources, transforms it into structured entities, and exports it in standardized formats.

**Core principles:**

- **YAML-first approach** - Most datasets built with config.yml, minimal Python
- **pandas integration** - Extract data using runpandarun
- **FollowTheMoney entities** - Structured format for people, companies, relationships
- **Deterministic IDs** - Stable entity identifiers across runs
- **Incremental patterns** - Start simple, add complexity as needed

## Quick start

Every dataset needs:

1. `config.yml` - Dataset configuration
2. Optional `extract.py` - Custom extraction logic (if needed)
3. Optional `transform.py` - Custom transformation logic (if needed)

Most datasets only need `config.yml`.

## Step 1: Create config.yml

Basic structure:

```yaml
name: my_dataset
title: My Dataset Title
prefix: my-prefix

summary: |
  Brief one-sentence description of what this dataset contains.

publisher:
  name: Source Organization
  url: https://example.com

extract:
  sources:
    - uri: https://example.com/data.csv

transform:
  queries:
    - entities:
        person:
          schema: Person
          keys:
            - person_id
          properties:
            name:
              column: person_name
```

## Step 2: Extract configuration

### Simple CSV/Excel extraction

```yaml
extract:
  sources:
    - uri: https://example.com/data.csv
      pandas:
        read:
          options:
            encoding: utf-8
```

### Multiple sources

```yaml
extract:
  sources:
    - uri: https://example.com/2023.csv
    - uri: https://example.com/2024.csv
```

### Custom extraction (when needed)

Create `extract.py` for APIs or complex formats:

```python
def handle(ctx):
    # Simple extraction
    with ctx.open() as fh:
        for line in fh:
            yield {"id": line.strip()}
```

Handler signature:
- `ctx`: SourceContext with helper methods
- Yields: dictionaries (records)

## Step 3: Transform configuration

### YAML-only transforms (recommended)

```yaml
transform:
  queries:
    - entities:
        person:
          schema: Person
          keys: [person_id]
          properties:
            name:
              column: person_name
            birthDate:
              column: birth_date
            country:
              column: nationality
```

### Python transforms (for complex logic)

Create `transform.py`:

```python
from followthemoney import EntityProxy
from ftmq.types import Entities
from investigraph.model import SourceContext
from investigraph.types import Record


def handle(ctx: SourceContext, record: Record, ix: int) -> Entities:
    # Create entity
    entity = ctx.make_entity("Person")
    entity.id = ctx.make_slug(record["id"])
    entity.add("name", record["name"])

    yield entity
```

Handler signature:
- `ctx`: `SourceContext` - context with helper methods (`make_entity`, `make_slug`, `make_id`, `log`)
- `record`: `Record` (alias for `dict[str, Any]`) - data from extract stage
- `ix`: `int` - record index (0-based)
- Returns: `Entities` (generator of `EntityProxy`) - yields FollowTheMoney entities

## Entity ID generation

Three methods for generating IDs:

### make_slug() - For dataset-native IDs

```python
# Simple ID
entity.id = ctx.make_slug(record["id"])
# Result: "prefix-12345"

# With type prefix
entity.id = ctx.make_slug("person", record["id"])
# Result: "prefix-person-12345"

# Multiple components
entity.id = ctx.make_slug("company", record["country"], record["reg_number"])
# Result: "prefix-company-gb-12345"
```

Use when source has stable unique identifiers.

### make_id() - For hashed IDs

```python
# Hash multiple attributes
entity.id = ctx.make_id(
    record["name"],
    record["birth_date"],
    record["country"]
)
# Result: "prefix-abc123def456..." (SHA1)
```

Use when:
- No stable source identifier exists
- Need to combine multiple attributes
- Should hide sensitive information

### make_fingerprint_id() - For normalized IDs

```python
# Handles variations automatically
entity.id = ctx.make_fingerprint_id(record["name"])
# "John Smith" and "JOHN SMITH" produce same ID
```

Use when data has inconsistent formatting.

## Common transform patterns

### Single entity per record

```python
def handle(ctx, record, ix):
    entity = ctx.make_entity("Organization")
    entity.id = ctx.make_slug(record["id"])
    entity.add("name", record["name"])
    entity.add("country", record["country"])

    yield entity
```

### Multiple entities per record

```python
def handle(ctx, record, ix):
    # Create company
    company = ctx.make_entity("Company")
    company.id = ctx.make_slug("company", record["company_id"])
    company.add("name", record["company_name"])
    yield company

    # Create director
    director = ctx.make_entity("Person")
    director.id = ctx.make_slug("person", record["director_id"])
    director.add("name", record["director_name"])
    yield director

    # Create relationship
    directorship = ctx.make_entity("Directorship")
    directorship.id = ctx.make_id(director.id, "director", company.id)
    directorship.add("director", director)
    directorship.add("organization", company)
    yield directorship
```

### Field tracking

```python
def handle(ctx, record, ix):
    # Copy record to track fields
    data = dict(record)

    entity = ctx.make_entity("Organization")
    entity.id = ctx.make_slug(data.pop("id"))
    entity.add("name", data.pop("name"))
    entity.add("country", data.pop("country", None))

    # Log unhandled fields
    if data:
        ctx.log.warning("Unhandled fields", fields=list(data.keys()), record=ix)

    yield entity
```

### Conditional entity creation

```python
def handle(ctx, record, ix):
    # Skip test records
    if record.get("status") == "TEST":
        return

    # Choose schema based on type
    entity_type = record.get("type", "").lower()

    if entity_type == "person":
        entity = ctx.make_entity("Person")
        entity.add("birthDate", record.get("birth_date"))
    elif entity_type == "company":
        entity = ctx.make_entity("Company")
        entity.add("incorporationDate", record.get("founded_date"))
    else:
        ctx.log.warning("Unknown entity type", type=entity_type, row=ix)
        return

    entity.id = ctx.make_slug(entity_type, record["id"])
    entity.add("name", record["name"])

    yield entity
```

## Type annotations

When writing typed Python transforms, use these imports:

```python
from followthemoney import EntityProxy      # Entity type returned by make_entity()
from ftmq.types import Entities             # Generator[EntityProxy, None, None]
from investigraph.model import SourceContext  # Transform context
from investigraph.types import Record       # dict[str, Any] - input record type
```

Key types:
- `EntityProxy`: FollowTheMoney entity with `id`, `add()`, `get()`, `has()` methods
- `Entities`: Generator that yields `EntityProxy` objects
- `SourceContext`: Context with `make_entity()`, `make_slug()`, `make_id()`, `log`
- `Record`: Type alias for `dict[str, Any]`

## Migrating legacy transforms (investigraph < 0.8)

Older `transform.py`/`extract.py` handlers use names that no longer exist in
investigraph ≥ 0.8 and fail with `ImportError` at runtime. When touching a
legacy dataset, modernize:

| Legacy (< 0.8) | Current (≥ 0.8) |
|---|---|
| `from investigraph.model import Context` | `from investigraph.model import SourceContext, TaskContext` |
| `from investigraph.model import Resolver` | removed - use `ctx.open()` |
| `from investigraph.types import CE` | `from followthemoney import EntityProxy` |
| `from investigraph.types import CEGenerator` (`CEGenerator[CE]`) | `from ftmq.types import Entities` |
| `ctx.make("Person")` | `ctx.make_entity("Person")` |

Behavioral changes:

- `ctx.make_slug()` and `ctx.make_id()` now **raise** `ValueError` on empty
  input instead of returning `None`. Legacy `if proxy.id is None:` guards are
  dead code - catch the error instead:

  ```python
  try:
      proxy.id = ctx.make_slug(*parts, prefix="de-addr")
  except ValueError:  # empty slug
      return None
  ```

- Extract handlers no longer receive a `Resolver`. Old signature
  `def handle(ctx: Context, res: Resolver, **kwargs)` with `res.get_content()`
  becomes:

  ```python
  def handle(ctx: SourceContext, *args, **kwargs) -> RecordGenerator:
      with ctx.open() as fh:
          ...
  ```

- Annotate transform handlers with `SourceContext`. Helper functions that
  receive the result of `ctx.task()` take a `TaskContext` - it provides
  `.emit(*proxies)` and is iterable, so `yield from tx` yields all emitted
  entities. `make_entity()` returns a `StatementEntity` (subclass of
  `EntityProxy`); keep using `EntityProxy` in annotations.

Reference migration: `datasets/DE/de_lobbypedia_parteispenden/transform.py`.

## Utility functions

### From ftmq.util

```python
from ftmq.util import (
    make_fingerprint,      # Normalize text for matching
    clean_name,            # Clean person/org names
    get_country_code,      # "United Kingdom" -> "gb"
    join_text,             # Join with cleaning
)

# Examples
fingerprint = make_fingerprint("  John  Smith  ")  # "john smith"
clean = clean_name("Mr. John Smith, Jr.")  # "John Smith"
code = get_country_code("United Kingdom")  # "gb"
text = join_text("Hello", "", "World")  # "Hello World"
```

### From investigraph.util

```python
from investigraph.util import (
    join_text,        # Join text with cleaning
    str_or_none,      # Safe string conversion
)

# Examples
text = join_text("First", None, "Last")  # "First Last"
safe = str_or_none(None)  # None instead of "None"
```

### Address composition

```python
entity.add("country", record.get("country"))
entity.add("city", record.get("city"))
entity.add("street", record.get("street"))
entity.add("postalCode", record.get("postal_code"))
```

## Dataset metadata

Essential fields:

```yaml
name: dataset_slug          # Lowercase with underscores
title: Human Readable Title # Official source name
prefix: short-id           # 2-10 characters for entity IDs

summary: |
  One to two sentences explaining what the dataset contains.
  Focus on who/what is included.

description: |
  Paragraph 1: What the dataset contains and why it exists.
  Paragraph 2: What data fields are included and their quality.
  Paragraph 3: Update frequency, source authority, limitations.

publisher:
  name: Organization Name
  description: |
    Who they are and their role. Explain for international users
    unfamiliar with the organization.
  url: https://official-site.org
  country: us
  official: true

frequency: daily  # daily, weekly, monthly, annually, never
category: sanctions  # sanctions, crime, corp, role.pep, gov
license: CC-BY-4.0

coverage:
  schedule: "30 14 * * *"  # cron (UTC) for the hourly crawl workflow, see above
```

## Entity schemas

FollowTheMoney defines entity schemas that represent people, organizations, and relationships. Each schema has specific properties it can contain.

**Explore all schemas and properties:**

https://followthemoney.tech/explorer/schemata/

Use the schema explorer to:
- Browse all available entity schemas
- See which properties each schema supports
- Understand property types (name, date, country, etc.)
- Check required vs optional properties
- View schema inheritance relationships

Common schemas:

**People:**
- `Person` - Individual
- `LegalEntity` - Generic person or organization

**Organizations:**
- `Organization` - Generic organization
- `Company` - Business entity
- `PublicBody` - Government institution

**Relationships:**
- `Membership` - Person ↔ Organization
- `Directorship` - Director ↔ Company
- `Ownership` - Owner ↔ Asset
- `Family` - Person ↔ Relative
- `Occupancy` - Person ↔ Position

**Other:**
- `Event` - Meeting, transaction
- `Passport` - Travel document
- `Address` - Physical location

## Testing and validation

### Test with limited data

```bash
# Extract and transform first 10 records (discard extract logs)
investigraph extract -c config.yml -l 10 2>/dev/null | \
  investigraph transform -c config.yml
```

### Run complete pipeline

```bash
investigraph run -c config.yml
```

### Check output

```bash
# View entities
cat data/entities.ftm.json | head

# Count entities
cat data/entities.ftm.json | wc -l
```

## Debugging datasets

### Proper stderr handling when piping

**IMPORTANT:** When piping `extract` to `transform`, always redirect stderr correctly. The extract stage outputs log messages to stderr. If you mix stderr with stdout using `2>&1`, the log messages will be parsed as JSON and cause errors:

```bash
# WRONG - mixes logs with JSON, causes JSONDecodeError
investigraph extract -c config.yml -l 10 2>&1 | investigraph transform -c config.yml

# CORRECT - discard extract logs, keep only JSON on stdout
investigraph extract -c config.yml -l 10 2>/dev/null | investigraph transform -c config.yml

# CORRECT - save extract logs separately
investigraph extract -c config.yml -l 10 2>extract.log | investigraph transform -c config.yml

# CORRECT - show transform logs only (most common for debugging)
investigraph extract -c config.yml -l 10 2>/dev/null | investigraph transform -c config.yml 2>&1
```

If you see `JSONDecodeError: unexpected character: line 1 column 1`, it's likely because log messages from extract are being piped to transform.

### Incremental mode

By default, investigraph does **not** cache extracted data. To enable caching between runs (incremental mode):

```bash
# Enable incremental mode (caches extracted data between runs)
INVESTIGRAPH_INCREMENTAL=1 investigraph extract -c config.yml -l 10

# Or for the entire session
export INVESTIGRAPH_INCREMENTAL=1
investigraph extract -c config.yml -l 10
```

### Extract from specific source

When a dataset has multiple sources, extract from a specific one:

```bash
# List sources defined in config.yml
# sources:
#   - name: meps
#   - name: dossiers

# Extract only from 'meps' source
investigraph extract -c config.yml -s meps -l 10

# Extract only from 'dossiers' source
investigraph extract -c config.yml -s dossiers -l 10
```

### Limit records for testing

The `-l` flag limits total records across all sources:

```bash
# Extract first 10 records total (across all sources)
investigraph extract -c config.yml -l 10

# Extract first 100 records from specific source
investigraph extract -c config.yml -s meps -l 100

# Common testing limits:
# -l 1    : Single record, fastest test
# -l 10   : Quick smoke test
# -l 100  : Find edge cases and data variations
# -l 1000 : Performance and coverage test
```

### Debug transform issues

Test the full pipeline with different record counts:

```bash
# Test single record through entire pipeline
investigraph extract -c config.yml -l 1 | \
  investigraph transform -c config.yml

# Count output entities by schema
investigraph extract -c config.yml -l 100 | \
  investigraph transform -c config.yml 2>&1 | \
  grep -o '"schema":"[^"]*"' | sort | uniq -c

# Check for errors
investigraph extract -c config.yml -l 100 | \
  investigraph transform -c config.yml 2>&1 | \
  grep -i "error\|invalid\|exception"
```

### Inspect extracted data

Examine raw extracted records before transformation:

```bash
# View first extracted record
investigraph extract -c config.yml -l 1 | python3 -m json.tool

# Check specific fields
investigraph extract -c config.yml -s meps -l 1 | \
  python3 -c "import json, sys; r=json.loads(sys.stdin.read()); print(r.get('Name'))"

# Count records by type (when mixing sources)
investigraph extract -c config.yml -l 1000 | \
  python3 -c "
import sys, json
types = {}
for line in sys.stdin:
    try:
        record = json.loads(line)
        # Identify record type by characteristic fields
        if 'UserID' in record:
            types['meps'] = types.get('meps', 0) + 1
        elif 'procedure' in record:
            types['dossiers'] = types.get('dossiers', 0) + 1
    except: pass
print(types)
"
```

### Common debugging patterns

```bash
# Find records that cause errors
investigraph extract -c config.yml -l 1000 | \
  investigraph transform -c config.yml 2>&1 | \
  grep -B 5 "Error"

# Test specific source after fixes
investigraph extract -c config.yml -s meps -l 10 | \
  investigraph transform -c config.yml

# Verify property names are valid
investigraph extract -c config.yml -l 1 | \
  investigraph transform -c config.yml 2>&1 | \
  grep "Unknown property"

# Check data type issues
investigraph extract -c config.yml -l 100 | \
  investigraph transform -c config.yml 2>&1 | \
  grep "AttributeError"
```

### Debug multi-source datasets

When a dataset has multiple sources (e.g., MEPs and dossiers):

```bash
# Test each source independently
investigraph extract -c config.yml -s meps -l 5 | \
  investigraph transform -c config.yml 2>&1 | \
  grep -o '"schema":"[^"]*"' | sort | uniq -c

investigraph extract -c config.yml -s dossiers -l 5 | \
  investigraph transform -c config.yml 2>&1 | \
  grep -o '"schema":"[^"]*"' | sort | uniq -c

# Test both sources together
investigraph extract -c config.yml -l 10 | \
  investigraph transform -c config.yml 2>&1 | \
  grep -o '"schema":"[^"]*"' | sort | uniq -c
```

### Performance testing

```bash
# Time extraction
time investigraph extract -c config.yml -l 1000 > /dev/null

# Time transformation
investigraph extract -c config.yml -l 1000 | \
  time investigraph transform -c config.yml > /dev/null

# Monitor memory usage
/usr/bin/time -v investigraph run -c config.yml
```

## Review checklist

Before considering dataset complete:

- [ ] All source fields are mapped or explicitly ignored
- [ ] Entity IDs are stable and deterministic
- [ ] Required properties present (name, identifiers)
- [ ] Relationships properly linked
- [ ] Dates in ISO format (YYYY-MM-DD)
- [ ] Countries use ISO 2-letter codes
- [ ] No personally-identifying information in IDs
- [ ] Logging covers important events
- [ ] Configuration documented (summary, publisher)
- [ ] Test run produces expected entity counts
- [ ] No errors or warnings in logs

## Common entity types and properties

### Person

```python
person = ctx.make_entity("Person")
person.id = ctx.make_slug("person", record["id"])
person.add("name", record["name"])
person.add("birthDate", record["birth_date"])  # YYYY-MM-DD
person.add("nationality", record["country"])    # ISO 2-letter
person.add("idNumber", record["passport"])
```

### Company

```python
company = ctx.make_entity("Company")
company.id = ctx.make_slug("company", record["id"])
company.add("name", record["name"])
company.add("country", record["jurisdiction"])
company.add("incorporationDate", record["founded"])
company.add("idNumber", record["registration_number"])
```

### Organization

```python
org = ctx.make_entity("Organization")
org.id = ctx.make_slug("org", record["id"])
org.add("name", record["name"])
org.add("country", record["country"])
```

### Membership

```python
membership = ctx.make_entity("Membership")
membership.id = ctx.make_id(person.id, "member", org.id)
membership.add("member", person)
membership.add("organization", org)
membership.add("role", record["position"])
membership.add("startDate", record["start_date"])
```

### Ownership

```python
ownership = ctx.make_entity("Ownership")
ownership.id = ctx.make_id(owner.id, "owns", company.id)
ownership.add("owner", owner)
ownership.add("asset", company)
ownership.add("percentage", record["stake"])
ownership.add("startDate", record["acquired_date"])
```

## Logging

Use appropriate log levels:

```python
# Debug - Detailed development info
ctx.log.debug("Processing record", id=record["id"])

# Info - Progress tracking
if ix % 1000 == 0:
    ctx.log.info("Progress", records_processed=ix)

# Warning - Issues needing attention
if not record.get("name"):
    ctx.log.warning("Missing name", record_id=record["id"], row=ix)

# Error - Serious problems
try:
    date = parse_date(record["date"])
except ValueError as e:
    ctx.log.error("Date parsing failed", value=record["date"], error=str(e))
```

## Best practices

### Code organization

Organize transforms with helper functions:

```python
def handle(ctx, record, ix):
    # Extract data
    org = make_organization(ctx, record)
    person = make_person(ctx, record)

    # Create relationships
    membership = make_membership(ctx, person, org, record)

    # Emit all
    yield org
    yield person
    yield membership


def make_organization(ctx, record):
    org = ctx.make_entity("Organization")
    org.id = ctx.make_slug(record.pop("org_id"))
    org.add("name", record.pop("org_name"))
    return org
```

### Data priorities

When extracting data, prioritize:

**Essential (minimum):**
- Names

**Essential (when available):**
- Identifiers (registration numbers, IDs)
- Dates (birth dates, incorporation dates)
- Jurisdictions (countries)

**Should include:**
- Relationships (ownership, membership)
- Temporal data (start/end dates)

**Could include:**
- Source URLs
- Notes, additional context

### Avoid ID collisions

```python
# Wrong - may collide between persons and companies
person.id = ctx.make_slug(record["id"])
company.id = ctx.make_slug(record["id"])

# Correct - distinct ID spaces
person.id = ctx.make_slug("person", record["id"])
company.id = ctx.make_slug("company", record["id"])
```

### Privacy considerations

```python
# Wrong - exposes sensitive data
entity.id = ctx.make_slug(record["social_security_number"])

# Correct - hash sensitive data
entity.id = ctx.make_id(record["social_security_number"])
```

## Common pitfalls

### Empty entity checks

```python
def handle(ctx, record, ix):
    entity = ctx.make_entity("Organization")
    entity.id = ctx.make_slug(record.get("id"))
    entity.add("name", record.get("name"))

    # Check before yielding
    if not entity.id or not entity.has("name"):
        ctx.log.warning("Skipping invalid entity", record=ix)
        return

    yield entity
```

### Mutable default arguments

```python
# Wrong
def make_entity(ctx, data, aliases=[]):
    aliases.append(data["name"])  # Modifies shared list!
    return entity

# Correct
def make_entity(ctx, data, aliases=None):
    if aliases is None:
        aliases = []
    aliases.append(data["name"])
    return entity
```

## Configuration reference

### Extract options

```yaml
extract:
  handler: ./extract.py:handle  # Optional custom handler
  archive: true                 # Store sources locally
  sources:
    - uri: https://example.com/data.csv
      name: custom_name          # Optional source name
      pandas:
        read:
          options:
            encoding: utf-8
            sep: ","
```

### Transform options

```yaml
transform:
  handler: ./transform.py:handle  # Optional custom handler
  queries:
    - entities:
        person:
          schema: Person
          key_literal: custom-prefix  # Add static prefix
          keys: [person_id]           # ID columns
          properties:
            name:
              column: person_name
            birthDate:
              column: birth_date
```

### Export options

```yaml
export:
  handler: ./export.py:handle           # Optional custom handler
  index_uri: ./data/index.json          # Index file path
  entities_uri: ./data/entities.ftm.json  # Entities file path
```

## FollowTheMoney schema reference

All entity types and properties are defined by the FollowTheMoney specification.

**Schema Explorer**: https://followthemoney.tech/explorer/schemata/

The schema explorer shows:
- Complete list of all entity schemas
- Properties available for each schema
- Property types and validation rules
- Schema inheritance hierarchy
- Required vs optional properties

**Property Types Explorer**: https://followthemoney.tech/explorer/types/

The types explorer shows:
- Available property types (topic, country, date, etc.)
- Valid enumerated values for each type
- Type-specific validation rules
- Examples of proper usage

When building transforms, always check the schema explorer to ensure you're using the correct property names and types for your entities. For properties with restricted values (like `topics`), consult the types explorer to see valid options.

## Documentation references

- **Tutorial**: docs/tutorial.md
- **Configuration**: docs/build/config.md
- **Transform patterns**: docs/how-to/transform.md
- **Entity IDs**: docs/how-to/keys.md
- **Utilities**: docs/how-to/utils.md
- **Metadata**: docs/how-to/metadata.md

## Example workflow

1. **Start simple** - Use YAML-only config
2. **Test early** - Run with limited data (`-l 10`)
3. **Add complexity** - Write Python handlers if needed
4. **Track fields** - Ensure all source data is handled
5. **Validate output** - Check entity counts and properties
6. **Document** - Write clear metadata
7. **Review** - Use checklist before completion

## Getting help

When asking for help, provide:

1. Your config.yml
2. Sample input data (2-3 records)
3. Expected output entities
4. Error messages or logs
5. What you've tried

This helps Claude understand your specific dataset needs and provide targeted assistance.

---

# Building Document Crawlers with memorious

Use memorious for crawling and archiving documents (PDFs, web pages) as opposed to structured data transformation.

**Documentation**: https://docs.investigraph.dev/lib/memorious/

## What is memorious?

Memorious is a light-weight web scraping toolkit for crawling documents. Unlike investigraph (which transforms structured data into entities), memorious crawls web pages and downloads files for archival.

## Config structure

Memorious uses a `pipeline:` section instead of `extract:`/`transform:`:

```yaml
name: my_crawler
title: My Document Crawler
prefix: my-prefix
content_type: documents  # Indicates this is a document crawler

publisher:
  name: Source Organization
  url: https://example.com

pipeline:
  init:
    method: ./operations.py:seed
    params:
      url: https://example.com/documents
      timedelta:
        days: 7  # Only crawl last 7 days by default
    handle:
      pass: fetch

  fetch:
    method: fetch
    handle:
      pass: parse

  parse:
    method: ./operations.py:parse
    handle:
      fetch: fetch      # Loop back for pagination
      download: download  # Pass files to download

  download:
    method: fetch
    handle:
      pass: store

  store:
    method: lakehouse  # Or 'directory' for local storage
```

## Pipeline stages

Each stage has:
- `method`: Built-in operation or custom `./file.py:function`
- `params`: Configuration passed to the method
- `handle`: Maps results to next stages (`pass`, `fetch`, `download`, custom names)

**Built-in methods** (memorious upstream, `memorious/operations/`):
- `init` - merges its `params` into the data and emits it
- `seed` - emits `url` / `urls` (or a `from_list` file, one url per line)
- `fetch` - HTTP GET with caching. Its `rules` filter the response, e.g. `not: {mime_type: text/html}` skips login or error pages a server answers with status 200 instead of the file
- `parse` - follows links (rule `fetch`) and emits responses matching its `store` rules (rule `store`)
- `lakehouse` - stores the file in the ftm-lakehouse archive and creates its `Folder` and file entities
- `directory` - stores to a local directory (local tests only)

**Custom methods** reference Python functions: `./operations.py:parse`

There is no `utils` package any more: everything it had is memorious upstream (`init`, the incremental skipping below, `store`, `extract_xpath`).

### Generic site crawl

Most crawlers (e.g. the German ministries, `datasets/DE/de_bmas/config.yml`) need no Python:

```yaml
pipeline:
  init:
    method: init
    handle:
      pass: seed
  seed:
    method: seed
    params:
      url: https://www.example.org
    handle:
      pass: fetch
  fetch:
    method: fetch
    params:
      rules:
        and:
          - pattern: https://www.example.org.*
          - not:
              or:
                - mime_group: assets
                - mime_group: images
    handle:
      pass: parse
  parse:
    method: parse
    params:
      store:
        or:
          - mime_group: archives
          - mime_group: documents
    handle:
      fetch: fetch
      store: store
  store:
    method: lakehouse
```

### Archive paths

`lakehouse` stores a file under its url path by default (`https://example.org/files/a.pdf` -> `files/a.pdf`); its folders become `Folder` entities. A jinja template over the data sets another path:

```yaml
  store:
    method: lakehouse
    params:
      compute_path:
        method: template
        params:
          template: "{{ title }}/{{ url.split('/')[-1] }}"
```

Data keys that are FtM properties of the file entity (`title`, `publishedAt`, `sourceUrl`, ...) are added to it, and an `id` key becomes its entity id - mind that when emitting a whole api payload.

## Incremental crawling

Built into `context.emit`: every emitted item gets a cache key (`emit_cache_key`, else `foreign_id`, else its url) and is skipped if that key was marked complete. The store operations mark it after storing, so pages are crawled again on every run while stored files are not downloaded again. Set `foreign_id` to a stable source id where there is one.

## Writing custom operations

Operations receive a context and data dict:

```python
from datetime import datetime, timedelta

from anystore.types import SDict
from banal import ensure_dict
from memorious.helpers.xpath import extract_xpath as x
from memorious.logic.context import Context


def seed(context: Context, data: SDict):
    """Initialize crawl with starting URL, limited to a recent date range"""
    data["url"] = context.params["url"]
    if not context.env.full_run:
        data["start_date"] = str(
            context.env.start_date
            or (
                datetime.now() - timedelta(**ensure_dict(context.params.get("timedelta")))
            ).date()
        )
    context.emit(data=data)


def parse(context: Context, data: SDict):
    """Parse HTML and extract document links"""
    res = context.http.rehash(data)  # the cached HTTP response

    for row in res.html.xpath("//table/tbody/tr"):
        link = x(row, ".//a/@href")
        if link:
            context.emit(
                "download",
                data={
                    **data,
                    "url": link,
                    "foreign_id": x(row, ".//td[3]"),  # stable id, see above
                    "title": x(row, ".//td[1]"),
                    "publishedAt": x(row, ".//td[2]"),
                },
            )

    # Handle pagination
    next_page = x(res.html, '//a[@class="next"]/@href')
    if next_page:
        context.emit("fetch", data={"url": next_page})
```

## Environment variables

```bash
# Run incrementally (default - uses timedelta from config)
memorious run -c config.yml

# Full crawl (ignore date limits): `context.env.full_run`
FULL_RUN=1 memorious run -c config.yml

# Custom start date: `context.env.start_date`
START_DATE=2024-01-01 memorious run -c config.yml

# Proxies, one or a list (picked at random per request)
MEMORIOUS_HTTP_PROXIES=http://proxy:3128 memorious run -c config.yml
```

## Example: de_sehrgutachten

Reference implementation at `datasets/DE/de_sehrgutachten/`:

```
datasets/DE/de_sehrgutachten/
├── config.yml       # Pipeline configuration
└── operations.py    # Custom seed and parse functions
```

Key patterns used:
- `seed()` builds paginated URL with date filters (`context.env`, `timedelta` param)
- `parse()` extracts document metadata from HTML table with `extract_xpath`
- emitted documents carry a `foreign_id`, so stored ones are skipped on the next run
- Pagination handled by emitting back to `fetch` stage
