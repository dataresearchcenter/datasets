"""TED eForms notices (UBL, since 2023) to OCDS releases."""

import re
import uuid
from datetime import datetime
from typing import Callable, Generator, Iterable, Optional

import pycountry
from investigraph.util import make_fingerprint
from lxml import etree

from common.ocds.eu_ted import model
from common.ocds.eu_ted.utils import clean

NS = {
    "cac": "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2",
    "cbc": "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2",
    "efac": "http://data.europa.eu/p27/eforms-ubl-extension-aggregate-components/1",
    "efbc": "http://data.europa.eu/p27/eforms-ubl-extension-basic-components/1",
    "efext": "http://data.europa.eu/p27/eforms-ubl-extensions/1",
    "ext": "urn:oasis:names:specification:ubl:schema:xsd:CommonExtensionComponents-2",
}
EXTENSION = (
    "ext:UBLExtensions/ext:UBLExtension/ext:ExtensionContent/efext:EformsExtension"
)
OCID_PREFIX = "ocds-jyvdv7-"
NOTICE_URL = "https://ted.europa.eu/en/notice/-/detail/{}"
UUID = re.compile(r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$", re.I)
IMPLEMENTED = {
    "planning",
    "competition",
    "change",
    "result",
    "dir-awa-pre",
    "cont-modif",
}
DOCUMENT_TYPES = {"planning": "plannedProcurementNotice", "result": "awardNotice"}
AWARD_STATUS = {
    "selec-w": model.AwardStatus.active,
    "clos-nw": model.AwardStatus.unsuccessful,
    "open-nw": model.AwardStatus.pending,
}


def _text(elem: Optional[etree._Element], path: str) -> Optional[str]:
    if elem is None:
        return None
    return clean(elem.findtext(path, namespaces=NS)) or None


def _date(value: Optional[str]) -> Optional[datetime]:
    # eForms dates carry a time zone: 2023-06-28+03:00, 2023-07-03Z
    try:
        return datetime.strptime(value[:10], "%Y-%m-%d") if value else None
    except ValueError:
        return None


def _value(elem: Optional[etree._Element]) -> Optional[model.Value]:
    if elem is None or not elem.text:
        return None
    try:
        return model.Value(amount=float(elem.text), currency=elem.get("currencyID"))
    except ValueError:
        return None


def _cpv_items(projects: Iterable[Optional[etree._Element]]) -> list[dict]:
    codes: dict[str, None] = {}
    for project in projects:
        if project is not None:
            for path in (
                "cac:MainCommodityClassification",
                "cac:AdditionalCommodityClassification",
            ):
                for elem in project.iterfind(f"{path}/cbc:ItemClassificationCode", NS):
                    if elem.text:
                        codes[elem.text.strip()] = None
    return [{"id": c, "classification": {"scheme": "CPV", "id": c}} for c in codes]


def _party_id(name: str, identifier: model.Identifier) -> str:
    # the same as for the old format, so that parties match across both
    fingerprint = make_fingerprint(name)
    if not fingerprint:
        key = f"{identifier.scheme}:{identifier.id}" if identifier.id else name
        fingerprint = str(uuid.uuid5(uuid.NAMESPACE_URL, key))
    return str(uuid.uuid5(uuid.NAMESPACE_URL, fingerprint))


def _address(elem: Optional[etree._Element]) -> Optional[model.Address]:
    if elem is None:
        return None
    alpha3 = _text(elem, "cac:Country/cbc:IdentificationCode")
    country = pycountry.countries.get(alpha_3=alpha3) if alpha3 else None
    return model.Address(
        streetAddress=_text(elem, "cbc:StreetName"),
        locality=_text(elem, "cbc:CityName"),
        region=_text(elem, "cbc:CountrySubentityCode"),
        postalCode=_text(elem, "cbc:PostalZone"),
        countryCode=country.alpha_2 if country else None,
        countryCode3=alpha3,
    )


def _organizations(ext: etree._Element) -> dict[str, model.Organization]:
    """All organizations of a notice by their notice-local id (ORG-0001)"""
    orgs = {}
    for company in ext.iterfind(
        "efac:Organizations/efac:Organization/efac:Company", NS
    ):
        ref = _text(company, "cac:PartyIdentification/cbc:ID")
        name = _text(company, "cac:PartyName/cbc:Name")
        if not ref or not name:
            continue
        identifier = model.Identifier(
            scheme="National-ID",
            id=_text(company, "cac:PartyLegalEntity/cbc:CompanyID"),
            legalName=name,
        )
        contact = company.find("cac:Contact", NS)
        orgs[ref] = model.Organization(
            id=_party_id(name, identifier),
            name=name,
            identifier=identifier,
            address=_address(company.find("cac:PostalAddress", NS)),
            contactPoint=model.ContactPoint(
                name=_text(contact, "cbc:Name"),
                email=_text(contact, "cbc:ElectronicMail"),
                telephone=_text(contact, "cbc:Telephone"),
                faxNumber=_text(contact, "cbc:Telefax"),
            ),
            details={"url": _text(company, "cbc:WebsiteURI")},
        )
    return orgs


def _tags(
    notice_type: str, subtype: str
) -> tuple[list[model.Tag], Optional[model.Status]]:
    if notice_type == "planning":
        return [model.Tag.planning], model.Status.planned
    if notice_type == "competition":
        if subtype.startswith("pin-cfc"):  # prior information as call for competition
            return [model.Tag.planning, model.Tag.tender], model.Status.active
        return [model.Tag.tender], model.Status.active
    if notice_type == "result":
        return [model.Tag.award, model.Tag.contract], model.Status.complete
    return [], None


def _results(
    release: model.Release,
    ext: etree._Element,
    lots: dict[str, etree._Element],
    doc_id: str,
    add_party: Callable[[Optional[str], str], Optional[model.Organization]],
) -> None:
    """An award per lot result without a winner, else per winning tender (several
    for a framework agreement), with its contracts"""
    result = ext.find("efac:NoticeResult", NS)
    if result is None:
        return
    tenders = {_text(t, "cbc:ID"): t for t in result.iterfind("efac:LotTender", NS)}
    parties = {
        _text(p, "cbc:ID"): p for p in result.iterfind("efac:TenderingParty", NS)
    }
    contracts = result.findall("efac:SettledContract", NS)
    # the notice total is the value of its tender only if there is just one
    total = _value(result.find("cbc:TotalAmount", NS)) if len(tenders) == 1 else None
    release.awards, release.contracts = [], []
    for lot_result in result.iterfind("efac:LotResult", NS):
        result_id = _text(lot_result, "cbc:ID")
        if not result_id:
            continue
        lot_id = _text(lot_result, "efac:TenderLot/cbc:ID")
        project = (
            lots[lot_id].find("cac:ProcurementProject", NS) if lot_id in lots else None
        )
        lot = {
            "title": _text(project, "cbc:Name"),
            "relatedLots": [lot_id] if lot_id else None,
            "items": _cpv_items([project]) or None,
            "contractPeriod": {
                "startDate": _date(_text(project, "cac:PlannedPeriod/cbc:StartDate")),
                "endDate": _date(_text(project, "cac:PlannedPeriod/cbc:EndDate")),
            },
        }
        status = AWARD_STATUS.get(_text(lot_result, "cbc:TenderResultCode") or "")
        tender_ids = [
            e.text for e in lot_result.iterfind("efac:LotTender/cbc:ID", NS) if e.text
        ]
        if status != model.AwardStatus.active or not tender_ids:
            reason = _text(lot_result, "efac:DecisionReason/efbc:DecisionReasonCode")
            release.awards.append(
                model.Award(
                    id=f"{doc_id}-{result_id}",
                    status=status,
                    decisionReason=reason,
                    **lot,
                )
            )
            continue
        for tender_id in tender_ids:
            tender = tenders.get(tender_id)
            value = (
                _value(_find(tender, "cac:LegalMonetaryTotal/cbc:PayableAmount"))
                or total
            )
            party = parties.get(_text(tender, "efac:TenderingParty/cbc:ID"))
            refs = [e.text for e in _iter(party, "efac:Tenderer/cbc:ID")]
            suppliers = [s for s in (add_party(r, "supplier") for r in refs) if s]
            award = model.Award(
                id=f"{doc_id}-{result_id}-{tender_id}",
                status=model.AwardStatus.active,
                value=value,
                suppliers=suppliers,
                **lot,
            )
            for contract in contracts:
                if tender_id not in [
                    e.text for e in _iter(contract, "efac:LotTender/cbc:ID")
                ]:
                    continue
                award.date = award.date or _date(_text(contract, "cbc:AwardDate"))
                release.contracts.append(
                    model.Contract(
                        id=f"{doc_id}-{_text(contract, 'cbc:ID')}",
                        awardID=award.id,
                        title=_text(contract, "cbc:Title") or lot["title"],
                        status=model.ContractStatus.active,
                        value=value,
                        dateSigned=_date(_text(contract, "cbc:IssueDate")),
                    )
                )
            release.awards.append(award)


def _find(elem: Optional[etree._Element], path: str) -> Optional[etree._Element]:
    return elem.find(path, NS) if elem is not None else None


def _iter(elem: Optional[etree._Element], path: str) -> list[etree._Element]:
    return elem.findall(path, NS) if elem is not None else []


def parse_eform_notice(root: etree._Element) -> Generator[model.Release, None, None]:
    """Parse an eForms notice into an OCDS release"""
    type_code = root.find("cbc:NoticeTypeCode", NS)
    if type_code is None or type_code.get("listName") not in IMPLEMENTED:
        return
    notice_type, subtype = type_code.get("listName"), (type_code.text or "")
    ext = root.find(EXTENSION, NS)
    doc_id = _text(ext, "efac:Publication/efbc:NoticePublicationID")
    date = _date(
        _text(ext, "efac:Publication/efbc:PublicationDate")
        or _text(root, "cbc:IssueDate")
    )
    if ext is None or not doc_id or date is None:
        return

    # the procedure id, shared by all its notices
    procedure = _text(root, "cbc:ContractFolderID")
    if not procedure or not UUID.match(procedure):
        procedure = doc_id
    ocid = OCID_PREFIX + str(uuid.uuid5(uuid.NAMESPACE_URL, procedure))

    orgs = _organizations(ext)
    parties: dict[str, model.Organization] = {}

    def add_party(ref: Optional[str], role: str) -> Optional[model.Organization]:
        org = orgs.get(ref or "")
        if org is None:
            return None
        party = parties.setdefault(org.id, org.model_copy(update={"roles": []}))
        if role not in party.roles:
            party.roles.append(role)
        return party

    # joint procurement has several buyers, OCDS only one
    buyers = [
        add_party(_text(party, "cac:Party/cac:PartyIdentification/cbc:ID"), "buyer")
        for party in root.iterfind("cac:ContractingParty", NS)
    ]
    project = root.find("cac:ProcurementProject", NS)
    lots = {
        lot_id: lot
        for lot in root.iterfind("cac:ProcurementProjectLot", NS)
        if (lot_id := _text(lot, "cbc:ID"))
    }
    tags, status = _tags(notice_type, subtype)
    release = model.Release(
        ocid=ocid,
        id=doc_id,
        date=date,
        tag=tags,
        initiationType=model.InitiationType.tender,
        buyer=next((b for b in buyers if b), None),
        tender=model.Tender(
            id=ocid,
            title=_text(project, "cbc:Name"),
            description=_text(project, "cbc:Description"),
            status=status,
            items=_cpv_items(
                [
                    project,
                    *(_find(lot, "cac:ProcurementProject") for lot in lots.values()),
                ]
            ),
            documents=[
                {
                    "id": doc_id,
                    "documentType": DOCUMENT_TYPES.get(notice_type, "tenderNotice"),
                    "url": NOTICE_URL.format(doc_id),
                }
            ],
        ),
    )
    if notice_type == "result":
        _results(release, ext, lots, doc_id, add_party)
    release.parties = list(parties.values())
    yield release
