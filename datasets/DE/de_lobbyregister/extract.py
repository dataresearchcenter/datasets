import time

import httpx
from investigraph.model import SourceContext
from investigraph.types import RecordGenerator

# The official api (see R2.27-de.yaml): 50 entries per page, follow-up pages
# repeat the request with the `cursor` of the previous one until it no longer
# changes. Be polite to the Bundestag, its website rate limits aggressively.
DELAY = 1


def handle(ctx: SourceContext, *args, **kwargs) -> RecordGenerator:
    params: dict[str, str] = {"format": "json"}
    with httpx.Client(timeout=120) as client:
        while True:
            # merge, as `params=` would drop the api key from the uri
            url = httpx.URL(ctx.source.uri).copy_merge_params(params)
            res = client.get(url)
            res.raise_for_status()
            data = res.json()
            yield from data["results"]
            cursor = data.get("cursor")
            if not cursor or cursor == params.get("cursor"):
                return
            # pin the snapshot, so that the pages are consistent
            params["pointInTime"] = data["searchParameters"]["pointInTime"]
            params["cursor"] = cursor
            time.sleep(DELAY)
