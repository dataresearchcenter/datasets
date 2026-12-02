import re

# FTS and CORDIS join several names of a beneficiary with "*": the name in the
# national language and its translations ("REINO DE ESPANA*ROYAUME D ESPAGNE"),
# a short name ("EUROPEAN DYNAMICS LUXEMBOURG SA*ED LUXEMBOURG") or an acronym
# ("FRAUNHOFER GESELLSCHAFT ZUR FORDERUNG DER ANGEWANDTEN FORSCHUNG EV*FHG").
# Many names just end with one ("INTRASOFT INTERNATIONAL SA*").
SEPARATOR = re.compile(r"\*+")

# A part with at most this many letters and digits is an acronym, not a name
# ("CNRS", "FCH JU", "C.R.A.C.A.").
WEAK_ALIAS_LENGTH = 5

# Parts that say what kind of body the beneficiary is rather than naming it,
# mostly regions ("BERLIN*LAND", "VENETO*REGIONE"). As names they would be
# shared by many unrelated entities, so they are dropped.
QUALIFIERS = {
    "ASSOCIATION",
    "COMUNIDAD AUTONOMA",
    "COMUNIDADAUTONOMA",
    "COUNTY",
    "GEWEST",
    "KRAJ",
    "LAN",
    "LAND",
    "MAIRIE",
    "MUNICIPALITY",
    "NATION",
    "PERIFEREIA",
    "POST BREXIT",
    "PRE BREXIT",
    "PROVINCE",
    "PROVINCIE",
    "REGIAO AUTONOMA",
    "REGION",
    "REGION/GEWEST",
    "REGIONE",
    "UNIVERSITY OF APPLIED SCIENCES",
    "UNIVERSITY OFAPPLIED SCIENCES",
    "WOJEWODZTWO",
}


def parse_name(value: str) -> tuple[list[str], list[str]]:
    """Split a beneficiary name at "*" into its names and weak aliases (acronyms)"""
    names: list[str] = []
    weak_aliases: list[str] = []
    for part in SEPARATOR.split(value):
        part = " ".join(part.split())
        size = sum(c.isalnum() for c in part)
        # skip empty parts, single letters and "."
        if size < 2 or part in QUALIFIERS:
            continue
        if size <= WEAK_ALIAS_LENGTH:
            weak_aliases.append(part)
        else:
            names.append(part)
    if not names:
        # keep a short name if there is no other one: "KRITI*PERIFEREIA", "DHL"
        names = weak_aliases[:1] or [value]
        weak_aliases = weak_aliases[1:]
    return names, weak_aliases
