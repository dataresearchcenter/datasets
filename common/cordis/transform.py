from followthemoney import EntityProxy
from followthemoney.types import registry
from ftmq.types import Entities
from ftmq.util import get_country_code, make_fingerprint, make_fingerprint_id
from investigraph.model import SourceContext, TaskContext
from investigraph.types import Record
from investigraph.util import clean_name, join_text

from common.names import parse_name

EU_ID = "eu"


def make_eu(ctx: TaskContext) -> EntityProxy:
    eu = ctx.make_entity("PublicBody", EU_ID)
    eu.add("name", "European Union")
    eu.add("weakAlias", "EU")
    return eu


def to_number(value: str) -> float | None:
    # project.csv has decimal commas ("2326186,25"), organization.csv points
    return registry.number.to_number(value.replace(",", "."))


def ensure_publisher(ctx: TaskContext, proxy: EntityProxy) -> EntityProxy:
    proxy.add("publisher", ctx.config.dataset.publisher.name)
    proxy.add("publisherUrl", ctx.config.dataset.publisher.url)
    return proxy


def make_project(
    ctx: TaskContext, record: Record, ident: str = "projectID"
) -> EntityProxy:
    project = ctx.make_entity("Project")
    ident = record.pop(ident)
    project.id = ctx.make_slug(ident)
    project.add("projectId", ident)
    return project


def parse_euroscivoc(ctx: TaskContext, record: Record):
    project = make_project(ctx, record)
    project.add("keywords", record.pop("euroSciVocPath").split("/"))

    ctx.emit(project)


def parse_legalbasis(ctx: TaskContext, record: Record):
    project = make_project(ctx, record)
    program, name = record.pop("legalBasis"), record.pop("title")
    project.add("program", f"{program} - {name}")

    ctx.emit(project)


def parse_urls(ctx: TaskContext, record: Record):
    project = make_project(ctx, record)
    project.add("sourceUrl", record.pop("physUrl"))

    ctx.emit(project)


def parse_project(ctx: TaskContext, record: Record):
    project = make_project(ctx, record, "id")
    acronym, name = record.pop("acronym"), record.pop("title")
    project.add("name", f"{acronym} - {name}")
    project.add("weakAlias", acronym)
    project.add("status", record.pop("status"))
    project.add("startDate", record.pop("startDate"))
    project.add("endDate", record.pop("endDate"))
    project.add("date", record.pop("ecSignatureDate"))
    amount = to_number(record.pop("totalCost"))
    project.add("amount", amount)
    project.add("amountEur", amount)
    project.add("currency", "EUR")
    project.add("program", record.pop("frameworkProgramme"))
    project.add("program", record.pop("legalBasis"))
    project.add("recordId", record.pop("rcn"))
    project.add("summary", record.pop("objective"))
    project.add("modifiedAt", record.pop("contentUpdateDate"))
    project = ensure_publisher(ctx, project)

    ctx.emit(project)

    amount = to_number(record.pop("ecMaxContribution"))
    if amount and amount > 0:
        eu = make_eu(ctx)
        payment = ctx.make_entity("Payment")
        payment.id = ctx.make_id("payment", eu.id, project.id)
        payment.add("amount", amount)
        payment.add("amountEur", amount)
        payment.add("currency", "EUR")
        payment.add("date", project.get("date"))
        payment.add("startDate", project.get("startDate"))
        payment.add("endDate", project.get("endDate"))
        payment.add("programme", project.get("program"))
        payment.add("purpose", f'Max. EC project contribution for "{project.caption}"')
        payment.add("project", project)
        payment.add("payer", eu)
        payment = ensure_publisher(ctx, payment)

        ctx.emit(eu)
        ctx.emit(payment)


SCHEMAS = {
    "PRC": ("Company", None),
    "HES": ("Organization", "higher education institute"),
    "PUB": ("PublicBody", None),
    "REC": ("Organization", "research institute"),
}


def make_address(
    ctx: TaskContext, record: Record, country: str | None
) -> EntityProxy | None:
    street = clean_name(record.pop("street"))
    city = clean_name(record.pop("city"))
    if not street and not city:
        return None
    postal_code = clean_name(record.pop("postCode"))
    full = join_text(street, postal_code, city, country, sep=", ")
    address = ctx.make_entity("Address")
    address.id = f"addr-{make_fingerprint_id(full)}"
    address.add("full", full)
    address.add("street", street)
    address.add("postalCode", postal_code)
    address.add("city", city)
    address.add("country", country)
    latitude, _, longitude = record.pop("geolocation").partition(",")
    address.add("latitude", latitude)
    address.add("longitude", longitude)
    ctx.emit(address)
    return address


def parse_organization(ctx: TaskContext, record: Record):
    schema, legal_form = SCHEMAS.get(record.pop("activityType"), ("LegalEntity", None))
    proxy = ctx.make_entity(schema)
    country = record.pop("country").lower()
    if country == "el":
        country = "gr"
    if country == "uk":
        country = "gb"
    country = get_country_code(country)
    name = record.pop("name")
    vat_id, org_id = record.pop("vatNumber"), record.pop("organisationID")
    if not any(c.isdigit() for c in vat_id):  # "NOTAPPLICABLE"
        vat_id = ""
    if vat_id:
        # Greek VAT numbers start with "EL"
        prefix = "el" if country == "gr" else country
        if prefix and not vat_id.lower().startswith(prefix):
            vat_id = f"{prefix.upper()}{vat_id}"
        proxy.id = ctx.make_slug(vat_id)
        proxy.add("taxNumber", vat_id)
        proxy.add("vatCode", vat_id)
    elif org_id:
        proxy.id = ctx.make_slug("organization", org_id)
    else:
        proxy.id = ctx.make_id(country or "xx", make_fingerprint(name))

    names, weak_aliases = parse_name(name)
    proxy.add("country", country)
    proxy.add("legalForm", legal_form)
    proxy.add("name", names)
    proxy.add("weakAlias", weak_aliases)
    proxy.add("weakAlias", record.pop("shortName"))
    proxy.add("website", record.pop("organizationURL"))
    address = make_address(ctx, record, country)
    if address is not None:
        proxy.add("address", address.caption)
        proxy.add("addressEntity", address)

    project = make_project(ctx, record)

    participation = ctx.make_entity("ProjectParticipant")
    participation.id = ctx.make_id(project.id, proxy.id)
    participation.add("project", project)
    participation.add("participant", proxy)
    participation.add("role", record.pop("role"))
    participation.add("modifiedAt", record.pop("contentUpdateDate"))

    amount = to_number(record.pop("ecContribution"))
    payment = ctx.make_entity("Payment")
    payment.id = ctx.make_id("payment", participation.id)
    payment.add("payer", EU_ID)
    payment.add("beneficiary", proxy)
    payment.add("project", project)
    payment.add("amount", amount)
    payment.add("amountEur", amount)
    payment.add("currency", "EUR")
    payment.add("date", record.pop("ecSignatureDate"))

    ctx.emit(proxy)
    ctx.emit(payment)
    ctx.emit(project)
    ctx.emit(participation)


HANDLERS = {
    "euroSciVoc": parse_euroscivoc,
    "webLink": parse_urls,
    "legalBasis": parse_legalbasis,
    "project": parse_project,
    "organization": parse_organization,
}


def handle(ctx: SourceContext, record: Record, ix: int) -> Entities:
    tx = ctx.task()
    handler = HANDLERS.get(record.pop("_type"))
    if handler:
        handler(tx, record)
    yield from tx
