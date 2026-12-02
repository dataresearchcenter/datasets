import re
from collections.abc import Iterator
from pathlib import Path
from typing import IO
from zipfile import ZipFile

import pandas as pd
from investigraph.model import SourceContext
from investigraph.types import RecordGenerator

# CORDIS quotes every field but escapes quotes inside them inconsistently, which
# breaks csv parsers, so split on the quoted field and row boundaries instead
BOUNDARY = re.compile(r'";"|"\r?\n"')
# placeholders, as pandas reads them by default, but "NA" as a country is Namibia
MISSING = {"N/A", "n/a", "NA", "None", "NULL"}


def split_rows(text: str) -> Iterator[list[str]]:
    width = 0
    row: list[str] = []
    start = 1
    for match in BOUNDARY.finditer(text):
        end_of_row = match.group() != '";"'
        if end_of_row and len(row) < width - 1:
            continue  # a line inside the text ends with a quote
        row.append(text[start : match.start()].replace('""', '"'))
        start = match.end()
        if end_of_row:
            width = width or len(row)
            yield row
            row = []
    row.append(text[start:-1].replace('""', '"'))
    yield row


def read_csv(fh: IO[bytes]) -> tuple[pd.DataFrame, int]:
    """Returns the rows and the number of malformed rows left out."""
    header, *rows = split_rows(fh.read().decode("utf-8-sig").strip())
    valid = [row for row in rows if len(row) == len(header)]
    df = pd.DataFrame(valid, columns=header, dtype=str)
    cols = df.columns.drop("country", errors="ignore")
    df[cols] = df[cols].mask(df[cols].isin(MISSING), "")
    return df, len(rows) - len(valid)


def handle(ctx: SourceContext, *args, **kwargs) -> RecordGenerator:
    with ctx.open() as fh, ZipFile(fh) as z:
        names = [n for n in z.namelist() if n.endswith(".csv")]
        # project.csv first, so that organization rows get the project's date
        names.sort(key=lambda n: n != "project.csv")
        dates: dict[str, str] = {}
        for name in names:
            df, skipped = read_csv(z.open(name))
            if skipped:
                ctx.log.warning("Skipping malformed rows", file=name, rows=skipped)
            df["_type"] = Path(name).stem
            if name == "project.csv":
                # a few projects have no signature date, use their start date
                signed = df["ecSignatureDate"]
                df["ecSignatureDate"] = signed.where(signed != "", df["startDate"])
                dates = dict(zip(df["id"], df["ecSignatureDate"]))
            elif name == "organization.csv":
                df["ecSignatureDate"] = df["projectID"].map(dates).fillna("")
            for _, row in df.iterrows():
                yield dict(row)
