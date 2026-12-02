from pathlib import Path
from zipfile import ZipFile

import pandas as pd
from investigraph.model import SourceContext
from investigraph.types import RecordGenerator


def handle(ctx: SourceContext, *args, **kwargs) -> RecordGenerator:
    with ctx.open() as fh, ZipFile(fh) as z:
        names = [n for n in z.namelist() if n.endswith(".csv")]
        # project.csv first, so that organization rows get the project's date
        names.sort(key=lambda n: n != "project.csv")
        dates: dict[str, str] = {}
        for name in names:
            df = pd.read_csv(
                z.open(name), delimiter=";", dtype=str, on_bad_lines="warn"
            )
            df = df.fillna("")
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
