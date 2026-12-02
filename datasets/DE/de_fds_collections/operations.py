from pathlib import PurePosixPath
from urllib.parse import urlparse

from anystore.types import SDict
from memorious.logic.context import Context

DEFAULT_URL = "https://fragdenstaat.de/api/v1/documentcollection"


def make_archive_name(document: SDict) -> str:
    """The document title as a file name: no path separators, and the file's
    extension unless the title ends with it already."""
    name = document.get("title") or document["file_url"].rsplit("/", 1)[-1]
    name = name.replace("/", "-").strip()
    suffix = PurePosixPath(urlparse(document["file_url"]).path).suffix
    if suffix and not name.lower().endswith(suffix.lower()):
        name = f"{name}{suffix}"
    return name


def seed(context: Context, data: SDict):
    url = data.get("url") or context.get("url", DEFAULT_URL)
    res = context.http.get(url)

    for collection in res.json["objects"]:
        for document in collection["documents"]:
            if not document["file_url"]:
                continue
            context.emit(
                data={
                    **document,
                    "collection": collection["title"],
                    "collection_id": collection["id"],
                    "collection_date": collection["created_at"],
                    "url": document["file_url"],
                    "source_url": document["site_url"],
                    "foreign_id": document["id"],
                    "archive_name": make_archive_name(document),
                }
            )

    if res.json["meta"]["next"] is not None:
        context.recurse(data={"url": res.json["meta"]["next"]})
