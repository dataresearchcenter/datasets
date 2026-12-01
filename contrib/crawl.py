"""
Crawl orchestration helpers for the GitHub workflows, run inside the datasets
image (`/datasets/<name>/config.yml`) or a checkout (`datasets/<CC>/<name>/`).

    python contrib/crawl.py check [--all] [NAME|PATTERN ...]
        Load dataset configs and import their handlers, without fetching
        anything: catches what a dependency update breaks before an image is
        released. Also validates `coverage.schedule` and `deploy`. Without
        names: the scheduled datasets that run in the default image (not
        frozen by `deploy.image`).

    python contrib/crawl.py plan --image IMAGE [NAME|PATTERN ...]
        Print `matrix=<json>` for `$GITHUB_OUTPUT`: the datasets named (fnmatch
        patterns), or without names the ones whose `coverage.schedule` (cron,
        UTC) fires in the current hour slot.

Per dataset (as OpenSanctions does), in its `config.yml`:

    coverage:
      schedule: "30 14 * * *"
    deploy:
      image: ghcr.io/dataresearchcenter/datasets@sha256:...  # freeze to an image
      runs_on: self-hosted                                   # GitHub runner label
"""

import argparse
import fnmatch
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml
from croniter import croniter
from investigraph.model.config import get_config
from memorious.logic.crawler import get_crawler

ROOTS = (Path("/datasets"), Path(__file__).parent.parent / "datasets")
MAX_JOBS = 256  # GitHub's limit per matrix
# the hourly plan workflow starts a few minutes past the hour, a delay up to an
# hour still plans the slot it was scheduled for
SLOT_OFFSET = timedelta(minutes=5)


def find_configs(root: Path) -> dict[str, Path]:
    """Dataset name (its directory) -> config path, for the flattened image
    layout and the `datasets/<CC>/<name>` checkout layout"""
    paths = [*root.glob("*/config.yml"), *root.glob("*/*/config.yml")]
    return {p.parent.name: p for p in sorted(paths)}


def load(path: Path) -> dict[str, Any]:
    with open(path) as fh:
        return yaml.safe_load(fh) or {}


def get_runner(config: dict[str, Any]) -> str:
    return "memorious" if "pipeline" in config else "investigraph"


def get_schedule(config: dict[str, Any]) -> str | None:
    return (config.get("coverage") or {}).get("schedule")


def get_deploy(config: dict[str, Any]) -> dict[str, Any]:
    return config.get("deploy") or {}


def is_released(config: dict[str, Any]) -> bool:
    """Whether a new image runs this dataset: scheduled and not frozen"""
    return bool(get_schedule(config)) and not get_deploy(config).get("image")


def select(configs: dict[str, Path], patterns: list[str]) -> list[str]:
    names: list[str] = []
    for pattern in patterns:
        matched = fnmatch.filter(configs, pattern)
        if not matched:
            raise SystemExit(f"No dataset matches `{pattern}`")
        names.extend(n for n in matched if n not in names)
    return names


def is_due(schedule: str, slot: datetime) -> bool:
    """Whether `schedule` fires within the hour starting at `slot`"""
    fire = croniter(schedule, slot - timedelta(seconds=1)).get_next(datetime)
    return fire < slot + timedelta(hours=1)


def check_investigraph(path: Path) -> None:
    config = get_config(str(path))
    for name in ("seed", "extract", "transform", "load", "export"):
        stage = getattr(config, name, None)
        if stage is not None and not callable(stage.get_handler()):
            raise ValueError(f"`{name}` handler not callable: `{stage.handler}`")


def check_memorious(path: Path) -> None:
    crawler = get_crawler(str(path))
    for stage in crawler.stages.values():
        if not callable(stage.method):
            raise ValueError(
                f"stage `{stage.name}` not callable: `{stage.method_name}`"
            )
    if crawler.config.aggregator and not callable(crawler.aggregator_method):
        raise ValueError("aggregator not callable")


def check(configs: dict[str, Path], names: list[str]) -> int:
    errors = 0
    for name in names:
        path = configs[name]
        try:
            config = load(path)
            schedule = get_schedule(config)
            if schedule is not None and not croniter.is_valid(schedule):
                raise ValueError(f"invalid `coverage.schedule`: `{schedule}`")
            deploy = get_deploy(config)
            unknown = set(deploy) - {"image", "runs_on"}
            if unknown:
                raise ValueError(f"unknown `deploy` keys: {sorted(unknown)}")
            if get_runner(config) == "memorious":
                check_memorious(path)
            else:
                check_investigraph(path)
        except Exception as e:
            errors += 1
            print(f"FAIL {name}: {type(e).__name__}: {e}", file=sys.stderr)
        else:
            print(f"ok   {name}", file=sys.stderr)
    print(f"{len(names) - errors}/{len(names)} datasets ok", file=sys.stderr)
    return 1 if errors else 0


def plan(
    configs: dict[str, Path], names: list[str], image: str, now: datetime
) -> list[dict[str, str]]:
    slot = (now - SLOT_OFFSET).replace(minute=0, second=0, microsecond=0)
    jobs: list[dict[str, str]] = []
    for name, path in configs.items():
        config = load(path)
        schedule = get_schedule(config)
        if names:
            if name not in names:
                continue
        elif not schedule or not is_due(schedule, slot):
            continue
        deploy = get_deploy(config)
        jobs.append(
            {
                "dataset": name,
                "runner": get_runner(config),
                "image": deploy.get("image") or image,
                "runs_on": deploy.get("runs_on") or "ubuntu-latest",
            }
        )
    if len(jobs) > MAX_JOBS:
        raise SystemExit(f"{len(jobs)} datasets, GitHub runs at most {MAX_JOBS}")
    print(f"slot {slot.isoformat()}: {len(jobs)} datasets", file=sys.stderr)
    for job in jobs:
        print(f"  {job['dataset']} ({job['runner']}, {job['image']})", file=sys.stderr)
    return jobs


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--root", type=Path, help="Datasets directory")
    sub = parser.add_subparsers(dest="command", required=True)
    cmd_check = sub.add_parser("check", help="Validate configs and handlers")
    cmd_check.add_argument("--all", action="store_true", help="Every dataset")
    cmd_check.add_argument("names", nargs="*", help="Dataset names or patterns")
    cmd_plan = sub.add_parser("plan", help="Print the crawl matrix")
    cmd_plan.add_argument("--image", required=True, help="Default image (digest)")
    cmd_plan.add_argument("--at", help="ISO time to plan for (default: now)")
    cmd_plan.add_argument("names", nargs="*", help="Dataset names or patterns")
    args = parser.parse_args()

    root = args.root or next(r for r in ROOTS if r.is_dir())
    configs = find_configs(root)
    names = select(configs, args.names) if args.names else []
    if args.command == "check":
        if args.all:
            names = list(configs)
        elif not names:
            names = [n for n in configs if is_released(load(configs[n]))]
        return check(configs, names)
    now = datetime.fromisoformat(args.at) if args.at else datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    jobs = plan(configs, names, args.image, now)
    print(f"matrix={json.dumps(jobs, separators=(',', ':'))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
