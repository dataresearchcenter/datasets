from followthemoney import EntityProxy
from ftmq.util import make_fingerprint_id
from investigraph.model import SourceContext
from investigraph.types import Record, RecordGenerator
from investigraph.util import clean_name as n
from investigraph.util import join_text, make_data_checksum
from investigraph.util import make_fingerprint as fp
from investigraph.util import make_string_id

from common.names import parse_name

# "Public Bodies" and "Third States" until 2024, split up since 2025
PUBLIC_BODIES = {
    "public bodies",
    "third states",
    "other public bodies",
    "member states",
    "ministries - member states",
    "ministries - third states",
    "regions-provinces member states",
    "regions-provinces third states",
}


def make_address(ctx: SourceContext, record: Record) -> EntityProxy:
    proxy = ctx.make_entity("Address")
    street = n(record.pop("beneficiary_street"))
    city = n(record.pop("beneficiary_city"))
    postalCode = n(record.pop("beneficiary_postcode"))
    country = n(record.pop("beneficiary_country"))
    full = join_text(street, postalCode, city, country, sep=", ")
    proxy.id = f"addr-{make_fingerprint_id(full)}"
    proxy.add("full", full)
    proxy.add("street", street)
    proxy.add("postalCode", postalCode)
    proxy.add("city", city)
    proxy.add("country", country)
    return proxy


def make_project(ctx: SourceContext, record: Record) -> EntityProxy | None:
    proxy = ctx.make_entity("Project")
    ident = record.pop("project_identifier")
    name = record.pop("project_name")
    project_id = record.pop("project_id", "")  # since 2025
    acronym = record.pop("project_acronym", "")
    if "Information is not available" in (name, ident):
        return
    if project_id and not project_id.startswith("N/A"):
        # subjects like "ACTION GRANT" are shared by many projects
        proxy.id = ctx.make_slug("project", project_id)
        proxy.add("projectId", project_id)
        proxy.add("name", join_text(acronym, ident, sep=" - "))
        proxy.add("weakAlias", acronym)
    elif n(ident):
        proxy.id = ctx.make_slug("project", make_string_id(ident))
        proxy.add("name", ident)
    elif n(name):
        proxy.id = ctx.make_slug("project", make_string_id(name))
        proxy.add("name", name)
    else:
        return

    proxy.add("sourceUrl", ctx.source.uri)
    proxy.add("startDate", record["project_startDate"])
    proxy.add("endDate", record["project_endDate"])
    proxy.add("date", record["date"])
    proxy.add("program", record.pop("program"))
    return proxy


def make_payer(ctx: SourceContext, record: Record) -> EntityProxy | None:
    name = record.pop("payer")
    if fp(name):
        id_ = ctx.make_id(fp(name))
        proxy = ctx.make_entity("PublicBody", id_)
        proxy.add("name", name)
        proxy.add("country", "eu")
        return proxy


def make_payment(
    ctx: SourceContext, record: Record, beneficiary: EntityProxy
) -> EntityProxy:
    proxy = ctx.make_entity("Payment")
    proxy.id = ctx.make_id("payment", beneficiary.id, make_data_checksum(record))
    amount = record.pop("payment_amount")
    proxy.add("amountEur", amount)
    proxy.add("amount", amount)
    proxy.add("currency", "EUR")
    proxy.add("sourceUrl", ctx.source.uri)
    proxy.add("startDate", record["project_startDate"])
    proxy.add("endDate", record["project_endDate"])
    proxy.add("date", record["date"])
    proxy.add("recordId", record.pop("payment_recordId"))
    return proxy


def make_project_participation(
    ctx: SourceContext,
    participant: EntityProxy,
    project: EntityProxy,
    record: Record,
    role: str | None = None,
) -> EntityProxy:
    proxy = ctx.make_entity("ProjectParticipant")
    proxy.id = ctx.make_id(project.id, participant.id)
    proxy.add("participant", participant)
    proxy.add("project", project)
    proxy.add("sourceUrl", ctx.source.uri)
    proxy.add("startDate", project.first("startDate"))
    proxy.add("endDate", project.first("endDate"))
    if role is None:
        role = "coordinator" if record["beneficiary_role"] == "Yes" else None
    proxy.add("role", role)
    return proxy


def make_beneficiary(ctx: SourceContext, record: Record) -> EntityProxy:
    beneficiary_type = record.pop("beneficiary_type")
    name = record.pop("beneficiary_name")
    ident = make_fingerprint_id(name)
    assert ident is not None

    if "NATURAL PERSON" in name:
        proxy = ctx.make_entity("Person")
        proxy.id = ctx.make_slug("person", make_data_checksum(record))
    elif beneficiary_type.lower() == "private persons":
        proxy = ctx.make_entity("Person")
        proxy.id = ctx.make_slug("person", make_data_checksum(record))
    elif beneficiary_type.lower() == "private companies":
        proxy = ctx.make_entity("Company")
    elif beneficiary_type.lower() in PUBLIC_BODIES:
        proxy = ctx.make_entity("PublicBody")
    elif (
        "agencies" in beneficiary_type.lower()
        or "organisations" in beneficiary_type.lower()
    ):
        proxy = ctx.make_entity("Organization")
    else:
        proxy = ctx.make_entity("LegalEntity")

    if proxy.id is None:
        proxy.id = ctx.make_slug(ident)

    if fp(record["beneficiary_vatCode"]):
        ident = record.pop("beneficiary_vatCode")
        proxy.id = ctx.make_slug(ident.upper())
        proxy.add("vatCode", ident)

    # the ids above use the original name, so they stay stable
    names, weak_aliases = parse_name(name)
    proxy.add("legalForm", beneficiary_type)
    proxy.add("name", names)
    proxy.add("weakAlias", weak_aliases)
    return proxy


def handle(ctx: SourceContext, record: Record, ix: int) -> RecordGenerator:
    # keep the payments to redacted beneficiaries
    if record["beneficiary_name"] == "*****":
        checksum = make_data_checksum(record)
        record["beneficiary_name"] = f"REDACTED_{checksum[:12]}"
    # exclude empty beneficiary names
    if fp(record["beneficiary_name"]):
        beneficiary = make_beneficiary(ctx, record)
        address = make_address(ctx, record)
        project = make_project(ctx, record)
        payer = make_payer(ctx, record)
        payment = make_payment(ctx, record, beneficiary)

        beneficiary.add("country", address.first("country"))
        beneficiary.add("address", address.caption)
        beneficiary.add("addressEntity", address)

        yield beneficiary
        yield address

        payment.add("beneficiary", beneficiary)

        if project is not None:
            yield make_project_participation(ctx, beneficiary, project, record)

            payment.add("project", project)
            payment.add("purpose", project.caption)
            yield project

        if payer is not None:
            payment.add("payer", payer)
            yield payer

            if project is not None:
                yield make_project_participation(
                    ctx, payer, project, record, role="Responsible department"
                )
        yield payment
