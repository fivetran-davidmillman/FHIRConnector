# =============================================================================
# Fivetran Connector SDK — FHIR R4 Full Connector
# =============================================================================
# Syncs ALL major FHIR R4 clinical, administrative, and financial resources
# from any FHIR R4-compliant server.
#
# Default test server: HAPI FHIR R4 (https://hapi.fhir.org/baseR4)
#   — No credentials required for public test data.
#
# Authentication: Optional HTTP Basic Auth (username + password).
#
# Sync strategy:
#   - First run  → full historical import (no date filter)
#   - Subsequent → incremental via ?_lastUpdated=ge<last_synced_at>
#
# Pagination: FHIR Bundle link[rel=next] cursor pattern.
# Checkpointing: after every page, per resource type.
# =============================================================================

import base64
import json
import time
from datetime import datetime, timezone

import requests
from fivetran_connector_sdk import Connector, Logging as log, Operations as op

# ---------------------------------------------------------------------------
# FHIR R4 resource catalogue
# Each tuple: (resource_type, table_name, [primary_key_fields])
# Grouped by domain for clarity. All use "id" as PK.
# ---------------------------------------------------------------------------
FHIR_RESOURCES = [
    # ── Administrative ──────────────────────────────────────────────────────
    ("Patient",             "patients",              ["id"]),
    ("Practitioner",        "practitioners",         ["id"]),
    ("PractitionerRole",    "practitioner_roles",    ["id"]),
    ("Organization",        "organizations",         ["id"]),
    ("Location",            "locations",             ["id"]),
    ("HealthcareService",   "healthcare_services",   ["id"]),
    ("Endpoint",            "endpoints",             ["id"]),
    ("RelatedPerson",       "related_persons",       ["id"]),
    ("Person",              "persons",               ["id"]),
    ("Group",               "groups",                ["id"]),
    # ── Encounters & Scheduling ─────────────────────────────────────────────
    ("Encounter",           "encounters",            ["id"]),
    ("EpisodeOfCare",       "episodes_of_care",      ["id"]),
    ("Appointment",         "appointments",          ["id"]),
    ("AppointmentResponse", "appointment_responses", ["id"]),
    ("Schedule",            "schedules",             ["id"]),
    ("Slot",                "slots",                 ["id"]),
    # ── Clinical — Observations & Diagnostics ───────────────────────────────
    ("Observation",         "observations",          ["id"]),
    ("DiagnosticReport",    "diagnostic_reports",    ["id"]),
    ("ImagingStudy",        "imaging_studies",       ["id"]),
    ("Specimen",            "specimens",             ["id"]),
    ("BodyStructure",       "body_structures",       ["id"]),
    # ── Clinical — Conditions & Problems ────────────────────────────────────
    ("Condition",           "conditions",            ["id"]),
    ("AllergyIntolerance",  "allergy_intolerances",  ["id"]),
    ("FamilyMemberHistory", "family_member_histories", ["id"]),
    ("ClinicalImpression",  "clinical_impressions",  ["id"]),
    ("DetectedIssue",       "detected_issues",       ["id"]),
    # ── Clinical — Medications ───────────────────────────────────────────────
    ("Medication",          "medications",           ["id"]),
    ("MedicationRequest",   "medication_requests",   ["id"]),
    ("MedicationDispense",  "medication_dispenses",  ["id"]),
    ("MedicationAdministration", "medication_administrations", ["id"]),
    ("MedicationStatement", "medication_statements", ["id"]),
    ("Immunization",        "immunizations",         ["id"]),
    ("ImmunizationRecommendation", "immunization_recommendations", ["id"]),
    # ── Clinical — Procedures & Care Plans ──────────────────────────────────
    ("Procedure",           "procedures",            ["id"]),
    ("CarePlan",            "care_plans",            ["id"]),
    ("CareTeam",            "care_teams",            ["id"]),
    ("Goal",                "goals",                 ["id"]),
    ("ServiceRequest",      "service_requests",      ["id"]),
    ("NutritionOrder",      "nutrition_orders",      ["id"]),
    ("VisionPrescription",  "vision_prescriptions",  ["id"]),
    # ── Clinical — Documents & Summaries ────────────────────────────────────
    ("Composition",         "compositions",          ["id"]),
    ("DocumentReference",   "document_references",   ["id"]),
    ("List",                "lists",                 ["id"]),
    # ── Clinical — Risk & Research ───────────────────────────────────────────
    ("RiskAssessment",      "risk_assessments",      ["id"]),
    ("ResearchStudy",       "research_studies",      ["id"]),
    ("ResearchSubject",     "research_subjects",     ["id"]),
    # ── Workflow ─────────────────────────────────────────────────────────────
    ("Task",                "tasks",                 ["id"]),
    ("Communication",       "communications",        ["id"]),
    ("CommunicationRequest","communication_requests",["id"]),
    ("DeviceRequest",       "device_requests",       ["id"]),
    ("DeviceUseStatement",  "device_use_statements", ["id"]),
    ("Device",              "devices",               ["id"]),
    # ── Financial ────────────────────────────────────────────────────────────
    ("Account",             "accounts",              ["id"]),
    ("Coverage",            "coverages",             ["id"]),
    ("CoverageEligibilityRequest",  "coverage_eligibility_requests",  ["id"]),
    ("CoverageEligibilityResponse", "coverage_eligibility_responses", ["id"]),
    ("Claim",               "claims",                ["id"]),
    ("ClaimResponse",       "claim_responses",       ["id"]),
    ("Invoice",             "invoices",              ["id"]),
    ("PaymentNotice",       "payment_notices",       ["id"]),
    ("PaymentReconciliation","payment_reconciliations", ["id"]),
    ("ChargeItem",          "charge_items",          ["id"]),
    ("Contract",            "contracts",             ["id"]),
    ("ExplanationOfBenefit","explanation_of_benefits",["id"]),
    # ── Consent & Legal ──────────────────────────────────────────────────────
    ("Consent",             "consents",              ["id"]),
    ("Flag",                "flags",                 ["id"]),
    ("AdverseEvent",        "adverse_events",        ["id"]),
]


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def build_headers(configuration: dict) -> dict:
    """Build Accept + optional Basic Auth headers."""
    headers = {"Accept": "application/fhir+json"}
    username = configuration.get("username", "").strip()
    password = configuration.get("password", "").strip()
    if username and password:
        token = base64.b64encode(f"{username}:{password}".encode()).decode()
        headers["Authorization"] = f"Basic {token}"
    return headers


def fetch_page(url: str, params: dict, headers: dict, timeout: int = 30) -> dict:
    """GET a single FHIR Bundle page. Raises on HTTP error."""
    try:
        resp = requests.get(url, params=params, headers=headers, timeout=timeout)
        resp.raise_for_status()
        return resp.json()
    except requests.exceptions.HTTPError as e:
        log.warning(f"HTTP {e.response.status_code} for {url}: {e}")
        raise
    except requests.exceptions.RequestException as e:
        log.severe(f"Network error fetching {url}: {e}")
        raise


def get_next_url(bundle: dict) -> str:
    """Return the 'next' link URL from a FHIR Bundle, or None."""
    for link in bundle.get("link", []):
        if link.get("relation") == "next":
            return link.get("url")
    return None


# ---------------------------------------------------------------------------
# Generic flatten — turns any FHIR resource into a flat dict safe for Fivetran
# ---------------------------------------------------------------------------

def _safe_str(value) -> str:
    """Convert any value to a string, or None."""
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        return json.dumps(value)
    return str(value)


def flatten_resource(resource: dict) -> dict:
    """
    Produce a flat row from a FHIR resource.

    Strategy:
      - Scalar top-level fields → kept as-is (str/bool/int/float)
      - Nested objects / arrays → serialised to JSON strings
      - Always include: id, resourceType, meta fields
    """
    row = {}
    meta = resource.get("meta", {})

    # Standard meta fields present on every resource
    row["id"] = resource.get("id")
    row["resource_type"] = resource.get("resourceType")
    row["version_id"] = meta.get("versionId")
    row["last_updated"] = meta.get("lastUpdated")
    row["source"] = meta.get("source")
    row["profile"] = json.dumps(meta.get("profile", [])) if meta.get("profile") else None

    # All other top-level fields
    skip = {"id", "resourceType", "meta", "text"}  # text = narrative HTML, skip
    for key, value in resource.items():
        if key in skip:
            continue
        if isinstance(value, (str, bool, int, float)) or value is None:
            row[key] = value
        else:
            # Nested object or array → JSON string
            row[key] = json.dumps(value)

    return row


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------

def schema(configuration: dict) -> list:
    """Declare all FHIR resource tables with their primary keys."""
    return [
        {"table": table_name, "primary_key": pk}
        for _, table_name, pk in FHIR_RESOURCES
    ]


# ---------------------------------------------------------------------------
# Update
# ---------------------------------------------------------------------------

def update(configuration: dict, state: dict) -> list:
    """
    Sync all FHIR R4 resource types.

    For each resource type:
      1. Build query params (incremental filter if state present)
      2. Page through all Bundle pages via link[rel=next]
      3. Flatten each resource and emit op.upsert
      4. Checkpoint after every page

    State schema:
      {
        "last_synced_at": "2024-01-01T00:00:00Z",   # top-level sync timestamp
        "resource_cursors": {                         # per-resource progress
            "Patient": "completed",
            "Observation": "completed",
            ...
        }
      }
    """
    base_url = configuration.get("base_url", "https://hapi.fhir.org/baseR4").rstrip("/")
    page_size = int(configuration.get("page_size", "100"))
    request_delay = float(configuration.get("request_delay_seconds", "0.1"))
    headers = build_headers(configuration)

    last_synced_at = state.get("last_synced_at")
    resource_cursors = state.get("resource_cursors", {})
    sync_start = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    log.info(f"FHIR full sync starting. Server: {base_url}")
    log.info(f"Mode: {'incremental from ' + last_synced_at if last_synced_at else 'full (first run)'}")
    log.info(f"Resources to sync: {len(FHIR_RESOURCES)}")

    ops = []
    grand_total = 0

    for resource_type, table_name, _ in FHIR_RESOURCES:

        # Skip already-completed resources in a resumed run
        if resource_cursors.get(resource_type) == "completed":
            log.info(f"  Skipping {resource_type} (already completed this sync)")
            continue

        log.info(f"  Syncing {resource_type} → {table_name}...")

        endpoint_url = f"{base_url}/{resource_type}"
        params = {"_count": page_size, "_sort": "_lastUpdated"}
        if last_synced_at:
            params["_lastUpdated"] = f"ge{last_synced_at}"

        next_url = None
        resource_total = 0

        try:
            while True:
                url = next_url if next_url else endpoint_url
                current_params = {} if next_url else params

                # Rate-limiting courtesy delay
                if request_delay > 0:
                    time.sleep(request_delay)

                bundle = fetch_page(url, current_params, headers)
                entries = bundle.get("entry", [])

                if not entries:
                    break

                page_ops = []
                for entry in entries:
                    resource = entry.get("resource", {})
                    if not resource:
                        continue
                    if resource.get("resourceType") != resource_type:
                        continue
                    row = flatten_resource(resource)
                    page_ops.append(op.upsert(table_name, row))

                resource_total += len(page_ops)
                grand_total += len(page_ops)
                ops.extend(page_ops)

                # Checkpoint after every page
                new_state = {
                    "last_synced_at": sync_start,
                    "resource_cursors": {**resource_cursors}
                }
                ops.append(op.checkpoint(new_state))

                next_url = get_next_url(bundle)
                if not next_url:
                    break

            # Mark this resource type as done
            resource_cursors[resource_type] = "completed"
            checkpoint_state = {
                "last_synced_at": sync_start,
                "resource_cursors": {**resource_cursors}
            }
            ops.append(op.checkpoint(checkpoint_state))
            log.info(f"    ✓ {resource_type}: {resource_total} records")

        except Exception as e:
            log.warning(f"    ✗ {resource_type} failed: {e}. Skipping and continuing.")
            continue

    log.info(f"FHIR full sync complete. Grand total records: {grand_total}")
    return ops


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

connector = Connector(update=update, schema=schema)

if __name__ == "__main__":
    with open("configuration.json", "r") as f:
        configuration = json.load(f)
    connector.debug(configuration=configuration)
