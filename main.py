from fastapi import FastAPI, Request, HTTPException, BackgroundTasks
from pydantic import BaseModel
from urllib.parse import quote
import os
import re
import requests
import datetime
import json
import time

from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

import logging
import sys
import gc

from apscheduler.schedulers.asyncio import AsyncIOScheduler

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)

logger = logging.getLogger(__name__)


app = FastAPI()

scheduler = AsyncIOScheduler()

@app.on_event("startup")
async def start_scheduler():
    scheduler.add_job(update_pipeline, "cron", hour=7, minute=0)
    scheduler.start()
    logger.info("Scheduler started — pipeline will refresh daily at 07:00 UTC")

# ------------------------
# Internal: Create Initial Snapshot After Install Creation
# ------------------------
def _create_initial_snapshot_for_install(
    install_id,
    project_id,
    deal_id=None,
    access_token=None,
    headers=None,
    api_domain=None,
):
    """
    Core logic for creating an initial snapshot. Callable from both the HTTP
    endpoint below and the bulk backfill background task. Returns a dict with
    a "status" string identical to what the endpoint returns.

    If access_token / headers / api_domain are passed in, they're reused (saves
    per-call overhead in bulk loops). Otherwise this function acquires them.
    """
    if not install_id or not project_id:
        return {"status": "failed - missing install_id or project_id"}

    if not access_token:
        access_token = get_zoho_access_token()
    if not access_token:
        return {"status": "failed - no zoho token"}

    if not headers:
        headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}
    if not api_domain:
        api_domain = os.getenv("ZOHO_API_DOMAIN")

    # Pull Install record
    install_url = f"{api_domain}/crm/v2/Installs/{install_id}"
    install_response = requests.get(install_url, headers=headers)
    if install_response.status_code != 200:
        return {"status": "failed - install lookup error"}

    install_records = install_response.json().get("data", [])
    if not install_records:
        return {"status": "failed - install not found"}
    install_data = install_records[0]

    # If Active Snapshot already exists, do nothing
    if install_data.get("Active_Snapshot"):
        return {"status": "skipped - active snapshot already exists"}

    # Pull Aurora designs for project (with 429 retry)
    tenant_id = os.getenv("AURORA_TENANT_ID")
    designs_url = f"https://api.aurorasolar.com/tenants/{tenant_id}/projects/{project_id}/designs"
    designs_response = _aurora_get_with_retry(designs_url)
    if designs_response.status_code != 200:
        return {
            "status": f"failed - aurora designs pull error ({designs_response.status_code})"
        }

    designs = designs_response.json().get("designs", [])
    sold_designs = [
        d for d in designs
        if (d.get("milestone") or {}).get("milestone") == "sold"
    ]

    if len(sold_designs) != 1:
        return {
            "status": f"failed - sold design count invalid ({len(sold_designs)})"
        }

    design_id = sold_designs[0].get("id")

    # Pull full design, pricing, and summary
    design_response = pull_design(design_id)
    pricing_response = pull_pricing(design_id)
    summary_response = pull_design_summary(design_id)

    if design_response.status_code != 200 or pricing_response.status_code != 200:
        return {"status": "failed - aurora design/pricing pull error"}

    design_root = design_response.json()
    design_json = design_root.get("design", design_root)

    pricing_root = pricing_response.json()
    pricing_json = pricing_root.get("pricing", pricing_root)

    summary_json = (
        summary_response.json().get("design", {})
        if summary_response.status_code == 200
        else {}
    )

    timestamp_now = datetime.datetime.now().astimezone().replace(microsecond=0).isoformat()
    snapshot_name = f"{project_id[:8]} | {design_id[:8]} | INITIAL SOLD | {timestamp_now}"
    aurora_design_url = f"https://v2.aurorasolar.com/projects/{project_id}/designs/{design_id}/cad"
    aurora_project_url = f"https://v2.aurorasolar.com/projects/{project_id}/overview/dashboard"

    pricing_fields = extract_pricing_fields(design_json, pricing_json, summary_json)

    snapshot_data = {
        "Name": snapshot_name,
        "Aurora_Project_ID": project_id,
        "Aurora_Design_ID": design_id,
        "Install": {"id": install_id},
        "Deal": {"id": deal_id} if deal_id else None,
        "Snapshot_Is_Active": True,
        "Processing_Status": "Initial Locked",
        "Webhook_Received_At": timestamp_now,
        "Aurora_Design_URL": aurora_design_url,
        "Aurora_Project_URL": aurora_project_url,
        **pricing_fields,
    }

    snapshot_create_response = create_snapshot(snapshot_data, access_token)
    if snapshot_create_response.status_code not in [200, 201, 202]:
        return {"status": "failed - snapshot creation error"}

    # Zoho can return HTTP 2xx but include per-record failures in the body
    # (DUPLICATE_DATA, INVALID_DATA, etc.). Inspect data[0].code before
    # assuming details.id exists.
    try:
        resp_json = snapshot_create_response.json()
    except ValueError:
        return {"status": "failed - snapshot creation: non-JSON response"}

    data_list = resp_json.get("data") or []
    if not data_list:
        return {"status": "failed - snapshot creation: empty data array"}

    first = data_list[0]
    if first.get("code") != "SUCCESS":
        code = first.get("code") or "UNKNOWN"
        message = first.get("message") or "no message"
        # Zoho returns field-level diagnostic info in `details` for INVALID_DATA
        # and similar responses (e.g. {"api_name": "Aurora_Design_ID",
        # "expected_data_type": "string"}). Log the whole thing to make these
        # debuggable from the Render logs.
        details = first.get("details")
        logger.warning(
            f"create_initial_snapshot: snapshot creation rejected | "
            f"install_id={install_id} project_id={project_id} "
            f"code={code} message={message} details={json.dumps(details)}"
        )
        return {"status": f"failed - snapshot creation: {code} ({message})"}

    snapshot_id = (first.get("details") or {}).get("id")
    if not snapshot_id:
        return {"status": "failed - snapshot creation: missing id in response"}

    # Pull LightReach IDs from Aurora financings on this design.
    lightreach_fields = extract_lightreach_install_fields(design_id)
    if lightreach_fields:
        logger.info(
            f"create_initial_snapshot: writing LightReach fields | "
            f"install_id={install_id} keys={list(lightreach_fields.keys())}"
        )

    # Update Install with Active Snapshot, Aurora Details mirror, and LightReach fields
    update_payload = {
        "data": [
            {
                "id": install_id,
                "Active_Snapshot": {"id": snapshot_id},
                **aurora_details_from_pricing(pricing_fields),
                **lightreach_fields,
            }
        ]
    }

    update_url = f"{api_domain}/crm/v2/Installs"
    update_response = requests.put(update_url, headers=headers, json=update_payload)
    if update_response.status_code not in [200, 202]:
        return {"status": "failed - install update error"}

    ok, code, msg = _zoho_update_ok(update_response)
    if not ok:
        logger.warning(
            f"create_initial_snapshot: install update rejected by Zoho | "
            f"install_id={install_id} code={code} message={msg}"
        )
        return {"status": f"failed - install update: {code} ({msg})"}

    repair = _verify_and_repair_pricing(
        install_id, pricing_fields, headers, api_domain,
        label="create_initial_snapshot:"
    )
    if repair not in ("ok", "no_pricing_data"):
        logger.info(f"create_initial_snapshot: pricing verify result={repair} install_id={install_id}")

    return {"status": "initial snapshot created", "snapshot_id": snapshot_id, "pricing_verify": repair}


@app.post("/internal/create-initial-snapshot")
async def create_initial_snapshot(request: Request):
    try:
        body = await request.json()
        return _create_initial_snapshot_for_install(
            install_id=body.get("install_id"),
            project_id=body.get("project_id"),
            deal_id=body.get("deal_id"),
        )
    except Exception:
        logger.exception("Unhandled exception in initial snapshot creation")
        return {"status": "failed - exception"}

# ------------------------
# Internal: Sync New Aurora Users Only (efficient — skips existing)
# ------------------------
@app.post("/internal/sync-aurora-users")
async def sync_aurora_users_new_only(request: Request):
    try:
        tenant_id = os.getenv("AURORA_TENANT_ID")

        # Step 1: Pull all Aurora users
        users_url = f"https://api.aurorasolar.com/tenants/{tenant_id}/users"
        users_response = requests.get(users_url, headers=aurora_headers())
        if users_response.status_code != 200:
            logger.error(f"Aurora users pull failed | status={users_response.status_code}")
            return {"status": "failed - aurora users pull error"}

        aurora_users = users_response.json().get("users", [])
        aurora_by_email = {
            (u.get("email") or "").strip().lower(): u
            for u in aurora_users
            if (u.get("email") or "").strip()
        }
        logger.info(f"Pulled {len(aurora_by_email)} Aurora users")

        # Pull Aurora team and partner maps once (id -> name)
        team_map = get_aurora_team_map()
        partner_map = get_aurora_partner_map()
        logger.info(f"Loaded {len(team_map)} Aurora teams, {len(partner_map)} Aurora partners")

        # Step 2: Pull all existing Zoho Sales Rep emails (paginated)
        access_token = get_zoho_access_token()
        if not access_token:
            return {"status": "failed - no zoho token"}

        api_domain = os.getenv("ZOHO_API_DOMAIN")
        zoho_headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}

        zoho_emails = set()
        page = 1
        while True:
            list_url = f"{api_domain}/crm/v2/Sales_Reps?fields=Email&page={page}&per_page=200"
            list_response = requests.get(list_url, headers=zoho_headers)
            if list_response.status_code == 204:
                break
            if list_response.status_code != 200:
                logger.error(f"Zoho Sales Reps list failed | status={list_response.status_code}")
                return {"status": "failed - zoho list error"}
            for rec in list_response.json().get("data", []):
                email = (rec.get("Email") or "").strip().lower()
                if email:
                    zoho_emails.add(email)
            if not list_response.json().get("info", {}).get("more_records"):
                break
            page += 1

        logger.info(f"Found {len(zoho_emails)} existing Zoho Sales Reps")

        # Step 3: Only process users not already in Zoho
        new_emails = set(aurora_by_email.keys()) - zoho_emails
        if not new_emails:
            logger.info("No new Aurora users to sync")
            return {"status": "completed", "new": 0, "failed": 0}

        logger.info(f"Syncing {len(new_emails)} new users")

        created = 0
        failed = 0

        for email in new_emails:
            user = aurora_by_email[email]
            user_id = user.get("id")
            first_name = (user.get("first_name") or "").strip()
            last_name = (user.get("last_name") or "").strip()

            user_detail_url = f"https://api.aurorasolar.com/tenants/{tenant_id}/users/{user_id}"
            user_detail_response = requests.get(user_detail_url, headers=aurora_headers())
            if user_detail_response.status_code == 200:
                detail = user_detail_response.json().get("user", {})
            else:
                logger.warning(f"Could not fetch detail for {email} | status={user_detail_response.status_code}")
                detail = {}

            account_status = detail.get("account_status") or user.get("account_status")
            phone = (detail.get("phone") or "").strip() or None
            role_id = detail.get("role_id")
            raw_team_ids = detail.get("team_ids") or []
            raw_partner_ids = detail.get("partner_ids") or []
            team_ids_str = ", ".join(raw_team_ids) or None
            team_names = ", ".join(team_map.get(tid, tid) for tid in raw_team_ids) or None
            partner_ids_str = ", ".join(raw_partner_ids) or None
            partner_names = ", ".join(partner_map.get(pid, pid) for pid in raw_partner_ids) or None
            base_ppw_min = detail.get("base_price_per_watt_min")

            full_name = f"{first_name} {last_name}".strip() or email
            is_active = account_status == "active"

            record = {
                "Name": full_name,
                "Email": email,
                "Active": is_active,
                "Aurora_User_ID": user_id,
                "Aurora_Role_ID": role_id,
                "Aurora_Team_IDs": team_ids_str,
                "Aurora_Team_Names": team_names,
                "Aurora_Partner_IDs": partner_ids_str,
                "Aurora_Partner_Names": partner_names,
                "Aurora_Base_PPW_Min": base_ppw_min,
            }
            if phone:
                record["Phone"] = phone

            create_resp = requests.post(
                f"{api_domain}/crm/v2/Sales_Reps",
                headers=zoho_headers,
                json={"data": [record]},
            )
            resp_data = create_resp.json().get("data", [{}])[0] if create_resp.status_code in [200, 201, 202] else {}
            if create_resp.status_code not in [200, 201, 202] or resp_data.get("code") not in [None, "SUCCESS"]:
                logger.error(f"Failed to create {email} | status={create_resp.status_code} | body={create_resp.text}")
                failed += 1
            else:
                created += 1
                logger.info(f"Created Sales Rep: {full_name} ({email})")

        return {"status": "completed", "new": created, "failed": failed}

    except Exception:
        logger.exception("Unhandled exception in sync-aurora-users")
        return {"status": "failed - exception"}


# ------------------------
# Internal: Full Sync — Upserts All Aurora Users into Zoho Sales Reps
# ------------------------
@app.post("/internal/sync-aurora-users/full")
async def sync_aurora_users_full(request: Request):
    try:
        tenant_id = os.getenv("AURORA_TENANT_ID")
        users_url = f"https://api.aurorasolar.com/tenants/{tenant_id}/users"
        users_response = requests.get(users_url, headers=aurora_headers())

        if users_response.status_code != 200:
            logger.error(f"Aurora users pull failed | status={users_response.status_code}")
            return {"status": "failed - aurora users pull error"}

        users = users_response.json().get("users", [])
        logger.info(f"Pulled {len(users)} users from Aurora")

        # Pull Aurora team and partner maps once (id -> name)
        team_map = get_aurora_team_map()
        partner_map = get_aurora_partner_map()
        logger.info(f"Loaded {len(team_map)} Aurora teams, {len(partner_map)} Aurora partners")

        access_token = get_zoho_access_token()
        if not access_token:
            return {"status": "failed - no zoho token"}

        api_domain = os.getenv("ZOHO_API_DOMAIN")
        headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}

        created = 0
        updated = 0
        skipped = 0

        for user in users:
            user_id = user.get("id")
            first_name = (user.get("first_name") or "").strip()
            last_name = (user.get("last_name") or "").strip()
            email = (user.get("email") or "").strip()

            if not email:
                skipped += 1
                continue

            # Fetch full user detail for additional fields
            user_detail_url = f"https://api.aurorasolar.com/tenants/{tenant_id}/users/{user_id}"
            user_detail_response = requests.get(user_detail_url, headers=aurora_headers())

            if user_detail_response.status_code == 200:
                detail = user_detail_response.json().get("user", {})
            else:
                logger.warning(f"Could not fetch detail for user {email} | status={user_detail_response.status_code}")
                detail = {}

            logger.info(f"Aurora detail keys for {email}: {list(detail.keys())}")
            logger.info(f"Aurora team_ids raw for {email}: {detail.get('team_ids')}")

            account_status = detail.get("account_status") or user.get("account_status")
            phone = (detail.get("phone") or "").strip() or None
            role_id = detail.get("role_id")
            raw_team_ids = detail.get("team_ids") or []
            raw_partner_ids = detail.get("partner_ids") or []
            team_ids_str = ", ".join(raw_team_ids) or None
            team_names = ", ".join(team_map.get(tid, tid) for tid in raw_team_ids) or None
            partner_ids_str = ", ".join(raw_partner_ids) or None
            partner_names = ", ".join(partner_map.get(pid, pid) for pid in raw_partner_ids) or None
            base_ppw_min = detail.get("base_price_per_watt_min")

            full_name = f"{first_name} {last_name}".strip()
            is_active = account_status == "active"

            # Check if Sales Rep already exists by email
            search_url = f"{api_domain}/crm/v2/Sales_Reps/search?criteria=(Email:equals:{quote(email, safe='')})"
            search_response = requests.get(search_url, headers=headers)

            record = {
                "Name": full_name,
                "Email": email,
                "Active": is_active,
                "Aurora_User_ID": user_id,
                "Aurora_Role_ID": role_id,
                "Aurora_Team_IDs": team_ids_str,
                "Aurora_Team_Names": team_names,
                "Aurora_Partner_IDs": partner_ids_str,
                "Aurora_Partner_Names": partner_names,
                "Aurora_Base_PPW_Min": base_ppw_min,
            }

            if phone:
                record["Phone"] = phone

            if not full_name:
                full_name = email  # Zoho requires Name; fall back to email

            if search_response.status_code == 200 and search_response.json().get("data"):
                # Update existing record
                existing_id = search_response.json()["data"][0]["id"]
                record["id"] = existing_id
                record["Name"] = full_name
                update_url = f"{api_domain}/crm/v2/Sales_Reps"
                update_resp = requests.put(update_url, headers=headers, json={"data": [record]})
                resp_data = update_resp.json().get("data", [{}])[0] if update_resp.status_code in [200, 201, 202] else {}
                if update_resp.status_code not in [200, 201, 202] or resp_data.get("code") not in [None, "SUCCESS"]:
                    logger.error(f"Failed to update {email} | status={update_resp.status_code} | body={update_resp.text}")
                else:
                    updated += 1
                    logger.info(f"Updated Sales Rep: {full_name} ({email})")
            else:
                # Create new record
                record["Name"] = full_name
                create_url = f"{api_domain}/crm/v2/Sales_Reps"
                create_resp = requests.post(create_url, headers=headers, json={"data": [record]})
                resp_data = create_resp.json().get("data", [{}])[0] if create_resp.status_code in [200, 201, 202] else {}
                if create_resp.status_code not in [200, 201, 202] or resp_data.get("code") not in [None, "SUCCESS"]:
                    logger.error(f"Failed to create {email} | status={create_resp.status_code} | body={create_resp.text}")
                else:
                    created += 1
                    logger.info(f"Created Sales Rep: {full_name} ({email})")

        return {
            "status": "completed",
            "created": created,
            "updated": updated,
            "skipped": skipped,
        }

    except Exception:
        logger.exception("Unhandled exception in sync-aurora-users")
        return {"status": "failed - exception"}


# ------------------------
# Internal: Backfill LightReach fields onto an existing Install
# ------------------------
# POST /internal/backfill-lightreach { "install_id": "..." }
# Looks up the install's Aurora_Project_ID, finds the financing record on
# Aurora that has provider == "palmetto", and writes the resulting
# LightReach_* fields onto the Install. Use this for installs created before
# the Aurora→LightReach sync was wired in.
@app.post("/internal/backfill-lightreach")
async def backfill_lightreach(request: Request):
    try:
        body = await request.json()
        install_id = body.get("install_id")
        if not install_id:
            return {"status": "failed - missing install_id"}

        access_token = get_zoho_access_token()
        if not access_token:
            return {"status": "failed - no zoho token"}

        api_domain = os.getenv("ZOHO_API_DOMAIN")
        headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}

        # Pull the install to get its Aurora_Project_ID.
        install_resp = requests.get(f"{api_domain}/crm/v2/Installs/{install_id}", headers=headers)
        if install_resp.status_code != 200:
            return {"status": f"failed - install lookup error ({install_resp.status_code})"}
        records = install_resp.json().get("data", [])
        if not records:
            return {"status": "failed - install not found"}
        install = records[0]
        project_id = install.get("Aurora_Project_ID")
        if not project_id:
            return {"status": "failed - install has no Aurora_Project_ID"}

        # Walk every design under the project and pick the most-progressed
        # palmetto financing across the whole project (not just per-design).
        lightreach_fields = extract_lightreach_install_fields_for_project(project_id)
        if not lightreach_fields:
            return {"status": "no palmetto financing found on any design"}

        logger.info(
            f"backfill_lightreach: install_id={install_id} "
            f"keys={list(lightreach_fields.keys())}"
        )

        update_payload = {"data": [{"id": install_id, **lightreach_fields}]}
        update_resp = requests.put(
            f"{api_domain}/crm/v2/Installs", headers=headers, json=update_payload
        )
        if update_resp.status_code not in [200, 201, 202]:
            return {
                "status": "failed - install update error",
                "code": update_resp.status_code,
                "body": update_resp.text[:500],
            }

        return {"status": "ok", "fields_written": list(lightreach_fields.keys())}

    except Exception:
        logger.exception("Unhandled exception in backfill_lightreach")
        return {"status": "failed - exception"}


# ------------------------
# Internal: Bulk backfill LightReach fields across all Installs
# ------------------------
# POST /internal/backfill-lightreach-all
# Body (all optional):
#   { "force": false, "limit": 0, "dry_run": false }
#   - force=true: also re-process installs that already have LightReach_Account_ID
#   - limit=N:   only process up to N candidates (0 = no limit)
#   - dry_run:   count and log candidates but skip the actual writes
#
# Returns immediately with {"status": "started", "candidates": N}; the loop
# runs in a background task. Watch Render logs for progress and final summary.
@app.post("/internal/backfill-lightreach-all")
async def backfill_lightreach_all(request: Request, background_tasks: BackgroundTasks):
    try:
        raw = await request.body()
        body = json.loads(raw) if raw else {}
        force = bool(body.get("force"))
        limit = int(body.get("limit") or 0)
        dry_run = bool(body.get("dry_run"))

        background_tasks.add_task(
            _run_lightreach_backfill_all, force=force, limit=limit, dry_run=dry_run
        )
        return {
            "status": "started",
            "force": force,
            "limit": limit,
            "dry_run": dry_run,
            "note": "watch Render logs for progress; final summary logs as 'backfill_all complete'",
        }
    except Exception:
        logger.exception("Unhandled exception in backfill_lightreach_all")
        return {"status": "failed - exception"}


def _run_lightreach_backfill_all(force: bool, limit: int, dry_run: bool):
    """
    Background task: page through all Zoho Installs, and for each one with an
    Aurora_Project_ID (and, unless force, a missing LightReach_Account_ID),
    pull the LightReach fields from Aurora and write them to the Install.
    """
    try:
        access_token = get_zoho_access_token()
        if not access_token:
            logger.error("backfill_all: failed to obtain Zoho token")
            return

        api_domain = os.getenv("ZOHO_API_DOMAIN")
        headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}

        page = 1
        per_page = 200
        seen = 0
        skipped_no_project = 0
        skipped_already_set = 0
        attempted = 0
        succeeded = 0
        failed = 0
        no_match = 0

        logger.info(
            f"backfill_all: starting | force={force} limit={limit} dry_run={dry_run}"
        )

        while True:
            list_url = (
                f"{api_domain}/crm/v2/Installs"
                f"?fields=id,Aurora_Project_ID,LightReach_Account_ID"
                f"&page={page}&per_page={per_page}"
            )
            list_resp = requests.get(list_url, headers=headers)
            if list_resp.status_code == 401:
                # Token expired mid-run — refresh and retry once.
                access_token = get_zoho_access_token()
                headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}
                list_resp = requests.get(list_url, headers=headers)
            if list_resp.status_code != 200:
                logger.error(
                    f"backfill_all: install pull failed | "
                    f"page={page} status={list_resp.status_code} body={list_resp.text[:300]}"
                )
                break

            payload = list_resp.json()
            records = payload.get("data") or []
            if not records:
                break

            for record in records:
                seen += 1

                if limit and attempted >= limit:
                    break

                install_id = record.get("id")
                project_id = record.get("Aurora_Project_ID")
                existing_account = record.get("LightReach_Account_ID")

                if not project_id:
                    skipped_no_project += 1
                    continue
                if existing_account and not force:
                    skipped_already_set += 1
                    continue

                attempted += 1
                try:
                    fields = extract_lightreach_install_fields_for_project(project_id)
                    if not fields:
                        no_match += 1
                        continue

                    if dry_run:
                        logger.info(
                            f"backfill_all [dry-run]: would update install_id={install_id} "
                            f"project_id={project_id} keys={list(fields.keys())}"
                        )
                        succeeded += 1
                        continue

                    update_payload = {"data": [{"id": install_id, **fields}]}
                    update_resp = requests.put(
                        f"{api_domain}/crm/v2/Installs",
                        headers=headers,
                        json=update_payload,
                    )
                    if update_resp.status_code == 401:
                        access_token = get_zoho_access_token()
                        headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}
                        update_resp = requests.put(
                            f"{api_domain}/crm/v2/Installs",
                            headers=headers,
                            json=update_payload,
                        )
                    if update_resp.status_code in [200, 201, 202]:
                        succeeded += 1
                        if succeeded % 25 == 0:
                            logger.info(
                                f"backfill_all: progress | seen={seen} attempted={attempted} "
                                f"succeeded={succeeded} no_match={no_match} failed={failed}"
                            )
                    else:
                        failed += 1
                        logger.warning(
                            f"backfill_all: update failed | install_id={install_id} "
                            f"status={update_resp.status_code} body={update_resp.text[:200]}"
                        )
                except Exception:
                    failed += 1
                    logger.exception(
                        f"backfill_all: exception on install_id={install_id} "
                        f"project_id={project_id}"
                    )

                # Be polite — small delay between Aurora-heavy iterations.
                time.sleep(0.5)

            if limit and attempted >= limit:
                break

            info = payload.get("info") or {}
            if not info.get("more_records"):
                break
            page += 1

        logger.info(
            f"backfill_all complete | seen={seen} attempted={attempted} "
            f"succeeded={succeeded} no_match={no_match} failed={failed} "
            f"skipped_no_project={skipped_no_project} skipped_already_set={skipped_already_set} "
            f"dry_run={dry_run}"
        )
    except Exception:
        logger.exception("Unhandled exception in _run_lightreach_backfill_all")


# ------------------------
# Internal: Sync pricing fields from Active Snapshot → Install
# ------------------------
# POST /internal/sync-pricing-from-snapshot { "install_id": "..." }
#
# Reads pricing fields directly from the install's Active_Snapshot record
# and writes them back to the Install. Use this to repair installs where
# pricing fields are null despite a valid snapshot existing — e.g. when
# the original install-update was silently rejected by Zoho.
@app.post("/internal/sync-pricing-from-snapshot")
async def sync_pricing_from_snapshot(request: Request):
    try:
        body = await request.json()
        install_id = body.get("install_id")
        if not install_id:
            return {"status": "failed - missing install_id"}

        result = _sync_pricing_from_snapshot_for_install(install_id)
        return result
    except Exception:
        logger.exception("Unhandled exception in sync_pricing_from_snapshot")
        return {"status": "failed - exception"}


# ------------------------
# Internal: Bulk sync pricing fields from Active Snapshot → Install
# ------------------------
# POST /internal/sync-pricing-from-snapshot-all
# Body (all optional):
#   { "force": false, "limit": 0, "dry_run": false }
#   - force=true:  re-write even installs that already have Final_System_Price
#   - limit=N:     only process up to N candidates (0 = no limit)
#   - dry_run:     log candidates but skip actual writes
#
# Returns immediately; runs in background. Watch Render logs for
# 'pricing_sync complete' for the final tally.
@app.post("/internal/sync-pricing-from-snapshot-all")
async def sync_pricing_from_snapshot_all(request: Request, background_tasks: BackgroundTasks):
    try:
        raw = await request.body()
        body = json.loads(raw) if raw else {}
        force = bool(body.get("force"))
        limit = int(body.get("limit") or 0)
        dry_run = bool(body.get("dry_run"))

        background_tasks.add_task(_run_pricing_sync_all, force=force, limit=limit, dry_run=dry_run)
        return {
            "status": "started",
            "force": force,
            "limit": limit,
            "dry_run": dry_run,
            "note": "watch Render logs for progress; final summary logs as 'pricing_sync complete'",
        }
    except Exception:
        logger.exception("Unhandled exception in sync_pricing_from_snapshot_all")
        return {"status": "failed - exception"}


# Pricing fields stored on the Snapshot module that mirror onto the Install.
_SNAPSHOT_PRICING_KEYS = [
    "Final_System_Price",
    "Price_Per_Watt",
    "Gross_Price_Per_Watt",
    "Base_Price",
    "Adders_Total",
    "Discounts_Total",
    "Consultant_Comp_PPW",
    "Helio_Lead_Fee_PPW",
    "Referral_Payout_PPW",
]

_HEA_SHEET_BASE = (
    "https://docs.google.com/spreadsheets/d/"
    "1BsEFP4rAmRjPJ9_49rjAEFHnoo12jH3oWdiQ6zKUHME"
    "/gviz/tq?tqx=out:csv&sheet="
)
# Cancelled tab is intentionally excluded — records there have no corresponding
# Zoho HEA status and should not overwrite any existing status.
_HEA_SHEET_TABS = [
    "Pending%20Confirmation",
    "Confirmed",
    "HEA%20Completed",
]

# Forward-only guard: never downgrade HEA status
_HEA_STATUS_RANK = {
    "Pending Confirmation": 1,
    "Scheduled with HEA Auditor": 2,
    "HEA Auditor Confirmed Date": 3,
    "HEA Completed ( < 3Yrs Old)": 4,
}

_HEA_CANCELLED_RE = re.compile(
    r"already had|no longer|cancel|barriered|unresponsive|not interested|"
    r"refused|other vendor|another vendor|wise use|solar cancel|home too new",
    re.I,
)


def _sync_pricing_from_snapshot_for_install(
    install_id,
    force=True,
    dry_run=False,
    access_token=None,
    headers=None,
    api_domain=None,
):
    """
    Core logic: read pricing from the install's Active_Snapshot and write to Install.
    Returns a dict with a "status" key.
    """
    if not install_id:
        return {"status": "failed - missing install_id"}

    if not access_token:
        access_token = get_zoho_access_token()
    if not access_token:
        return {"status": "failed - no zoho token"}
    if not headers:
        headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}
    if not api_domain:
        api_domain = os.getenv("ZOHO_API_DOMAIN")

    # Fetch the install to get its Active_Snapshot and current pricing state.
    install_resp = requests.get(f"{api_domain}/crm/v2/Installs/{install_id}", headers=headers)
    if install_resp.status_code != 200:
        return {"status": f"failed - install lookup error ({install_resp.status_code})"}
    records = install_resp.json().get("data", [])
    if not records:
        return {"status": "failed - install not found"}
    install = records[0]

    active_snapshot = install.get("Active_Snapshot")
    if not active_snapshot:
        return {"status": "skipped - no active snapshot"}
    snapshot_id = active_snapshot.get("id") if isinstance(active_snapshot, dict) else None
    if not snapshot_id:
        return {"status": "skipped - active snapshot has no id"}

    # Skip if already populated, unless force=True.
    if not force and install.get("Final_System_Price") not in (None, 0, 0.0):
        return {"status": "skipped - pricing already populated"}

    # Fetch the snapshot record to read its pricing fields.
    snap_resp = requests.get(
        f"{api_domain}/crm/v2/Aurora_Design_Snapshots/{snapshot_id}", headers=headers
    )
    if snap_resp.status_code != 200:
        return {"status": f"failed - snapshot lookup error ({snap_resp.status_code})"}
    snap_records = snap_resp.json().get("data", [])
    if not snap_records:
        return {"status": "failed - snapshot record not found"}
    snap = snap_records[0]

    pricing_update = {k: snap[k] for k in _SNAPSHOT_PRICING_KEYS if snap.get(k) is not None}

    if not pricing_update:
        return {"status": "skipped - snapshot has no pricing data"}

    logger.info(
        f"sync_pricing: install_id={install_id} snapshot_id={snapshot_id} "
        f"dry_run={dry_run} fields={list(pricing_update.keys())}"
    )

    if dry_run:
        return {"status": "dry-run", "would_write": pricing_update}

    update_resp = requests.put(
        f"{api_domain}/crm/v2/Installs",
        headers=headers,
        json={"data": [{"id": install_id, **pricing_update}]},
    )
    if update_resp.status_code not in [200, 201, 202]:
        return {"status": f"failed - install update error ({update_resp.status_code})"}

    ok, code, msg = _zoho_update_ok(update_resp)
    if not ok:
        logger.warning(
            f"sync_pricing: install update rejected | install_id={install_id} code={code} msg={msg}"
        )
        return {"status": f"failed - install update: {code} ({msg})"}

    return {"status": "ok", "fields_written": list(pricing_update.keys())}


def _run_pricing_sync_all(force: bool, limit: int, dry_run: bool):
    """
    Background task: page through all Installs that have an Active_Snapshot,
    and for each one with null/zero Final_System_Price (or all if force=True),
    write pricing fields from the snapshot record onto the Install.
    """
    try:
        access_token = get_zoho_access_token()
        if not access_token:
            logger.error("pricing_sync_all: failed to obtain Zoho token")
            return

        api_domain = os.getenv("ZOHO_API_DOMAIN")
        headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}

        page, per_page = 1, 200
        seen = attempted = updated = skipped = failed = 0

        logger.info(
            f"pricing_sync_all: starting | force={force} limit={limit} dry_run={dry_run}"
        )

        while True:
            url = (
                f"{api_domain}/crm/v2/Installs"
                f"?fields=id,Active_Snapshot,Final_System_Price"
                f"&page={page}&per_page={per_page}"
            )
            resp = requests.get(url, headers=headers)
            if resp.status_code != 200:
                logger.error(
                    f"pricing_sync_all: install page pull failed | "
                    f"page={page} status={resp.status_code}"
                )
                break

            data = resp.json()
            records = data.get("data") or []
            if not records:
                break

            for record in records:
                seen += 1
                if limit and seen > limit:
                    break

                install_id = record.get("id")
                if not record.get("Active_Snapshot"):
                    skipped += 1
                    continue
                existing_price = record.get("Final_System_Price")
                if not force and existing_price not in (None, 0, 0.0):
                    skipped += 1
                    continue

                attempted += 1
                try:
                    result = _sync_pricing_from_snapshot_for_install(
                        install_id,
                        force=force,
                        dry_run=dry_run,
                        access_token=access_token,
                        headers=headers,
                        api_domain=api_domain,
                    )
                    status = result.get("status", "")
                    if status == "ok":
                        updated += 1
                    elif status.startswith("skipped"):
                        skipped += 1
                    else:
                        failed += 1
                        logger.warning(
                            f"pricing_sync_all: failed | install_id={install_id} result={result}"
                        )

                    if attempted % 25 == 0:
                        logger.info(
                            f"pricing_sync_all: progress | seen={seen} attempted={attempted} "
                            f"updated={updated} skipped={skipped} failed={failed}"
                        )
                except Exception:
                    failed += 1
                    logger.exception(
                        f"pricing_sync_all: exception | install_id={install_id}"
                    )

            if limit and seen >= limit:
                break
            if not data.get("info", {}).get("more_records"):
                break
            page += 1

        logger.info(
            f"pricing_sync complete | seen={seen} attempted={attempted} "
            f"updated={updated} skipped={skipped} failed={failed} dry_run={dry_run}"
        )
    except Exception:
        logger.exception("Unhandled exception in _run_pricing_sync_all")


# ------------------------
# Internal: Bulk-create initial snapshots for installs missing them
# ------------------------
# POST /internal/backfill-snapshots-all
# Body (all optional):
#   { "limit": 0, "dry_run": false }
#   - limit=N:   only process up to N candidates (0 = no limit)
#   - dry_run:   log what would be created without actually doing it
#
# Returns immediately with {"status": "started"}; the loop runs in a background
# task. Watch Render logs for 'snapshot_backfill complete' for the final tally.
@app.post("/internal/backfill-snapshots-all")
async def backfill_snapshots_all(request: Request, background_tasks: BackgroundTasks):
    try:
        raw = await request.body()
        body = json.loads(raw) if raw else {}
        limit = int(body.get("limit") or 0)
        dry_run = bool(body.get("dry_run"))

        background_tasks.add_task(_run_snapshot_backfill_all, limit=limit, dry_run=dry_run)
        return {
            "status": "started",
            "limit": limit,
            "dry_run": dry_run,
            "note": "watch Render logs for progress; final summary logs as 'snapshot_backfill complete'",
        }
    except Exception:
        logger.exception("Unhandled exception in backfill_snapshots_all")
        return {"status": "failed - exception"}


def _run_snapshot_backfill_all(limit: int, dry_run: bool):
    """
    Page through every Zoho Install. For each one with Aurora_Project_ID set
    AND no Active_Snapshot, call _create_initial_snapshot_for_install. Logs
    progress every 25 successes and a summary at the end.

    Buckets the results:
      succeeded            – snapshot created cleanly
      sold_design_invalid  – Aurora returned 0 or 2+ sold designs (the most
                             common reason an install can't be auto-bootstrapped)
      failed               – any other failure (Aurora 5xx, Zoho update error,
                             unhandled exception, etc.)
      skipped_no_project   – install has no Aurora_Project_ID
      skipped_already_set  – install already has an Active_Snapshot
    """
    try:
        access_token = get_zoho_access_token()
        if not access_token:
            logger.error("snapshot_backfill: failed to obtain Zoho token")
            return

        api_domain = os.getenv("ZOHO_API_DOMAIN")
        headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}

        page = 1
        per_page = 200
        seen = 0
        skipped_no_project = 0
        skipped_already_set = 0
        attempted = 0
        succeeded = 0
        sold_design_invalid = 0
        failed = 0

        logger.info(f"snapshot_backfill: starting | limit={limit} dry_run={dry_run}")

        while True:
            list_url = (
                f"{api_domain}/crm/v2/Installs"
                f"?fields=id,Aurora_Project_ID,Active_Snapshot"
                f"&page={page}&per_page={per_page}"
            )
            list_resp = requests.get(list_url, headers=headers)
            if list_resp.status_code == 401:
                access_token = get_zoho_access_token()
                headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}
                list_resp = requests.get(list_url, headers=headers)
            if list_resp.status_code != 200:
                logger.error(
                    f"snapshot_backfill: install pull failed | "
                    f"page={page} status={list_resp.status_code} body={list_resp.text[:300]}"
                )
                break

            payload = list_resp.json()
            records = payload.get("data") or []
            if not records:
                break

            for record in records:
                seen += 1
                if limit and attempted >= limit:
                    break

                install_id = record.get("id")
                project_id = record.get("Aurora_Project_ID")
                existing_snapshot = record.get("Active_Snapshot")

                if not project_id:
                    skipped_no_project += 1
                    continue
                if existing_snapshot:
                    skipped_already_set += 1
                    continue

                attempted += 1

                if dry_run:
                    logger.info(
                        f"snapshot_backfill [dry-run]: would create snapshot | "
                        f"install_id={install_id} project_id={project_id}"
                    )
                    succeeded += 1
                    continue

                try:
                    result = _create_initial_snapshot_for_install(
                        install_id=install_id,
                        project_id=project_id,
                        deal_id=None,
                        access_token=access_token,
                        headers=headers,
                        api_domain=api_domain,
                    )
                    status = (result or {}).get("status", "")

                    if "initial snapshot created" in status:
                        succeeded += 1
                        if succeeded % 25 == 0:
                            logger.info(
                                f"snapshot_backfill: progress | seen={seen} attempted={attempted} "
                                f"succeeded={succeeded} sold_design_invalid={sold_design_invalid} "
                                f"failed={failed}"
                            )
                    elif "sold design count invalid" in status:
                        sold_design_invalid += 1
                        logger.warning(
                            f"snapshot_backfill: sold count invalid | "
                            f"install_id={install_id} project_id={project_id} status={status}"
                        )
                    elif "skipped - active snapshot already exists" in status:
                        # Race — list said empty, but a snapshot got created in between.
                        skipped_already_set += 1
                    else:
                        failed += 1
                        logger.warning(
                            f"snapshot_backfill: failed | install_id={install_id} "
                            f"project_id={project_id} status={status}"
                        )
                except Exception:
                    failed += 1
                    logger.exception(
                        f"snapshot_backfill: exception | install_id={install_id} "
                        f"project_id={project_id}"
                    )

                # Be polite — small delay between Aurora-heavy iterations.
                time.sleep(0.5)

            if limit and attempted >= limit:
                break

            info = payload.get("info") or {}
            if not info.get("more_records"):
                break
            page += 1

        logger.info(
            f"snapshot_backfill complete | seen={seen} attempted={attempted} "
            f"succeeded={succeeded} sold_design_invalid={sold_design_invalid} "
            f"failed={failed} skipped_no_project={skipped_no_project} "
            f"skipped_already_set={skipped_already_set} dry_run={dry_run}"
        )
    except Exception:
        logger.exception("Unhandled exception in _run_snapshot_backfill_all")


# ------------------------
# Internal: Sync HEA status from Home Doctor Google Sheet → Zoho Installs
# ------------------------

def _normalize_phone(raw):
    """Strip non-digits, return last 10 digits."""
    digits = re.sub(r"\D", "", raw or "")
    return digits[-10:] if len(digits) >= 10 else digits


def _parse_hea_date(raw):
    """Parse date strings like '1/31/2025', '6/7/25'. Returns 'YYYY-MM-DD' or None."""
    if not raw:
        return None
    raw = raw.strip()
    for fmt in ("%m/%d/%Y", "%m/%d/%y"):
        try:
            return datetime.datetime.strptime(raw, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def _parse_hea_tab(url):
    """Download and parse one HEA sheet tab CSV. Returns a list of record dicts."""
    import csv
    import io

    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
    except Exception as exc:
        logger.error(f"hea_sync: tab download failed | {url} | {exc}")
        return []

    reader = csv.reader(io.StringIO(resp.text))
    rows = list(reader)

    col = {}
    section = None
    records = []

    for row in rows:
        if not any(c.strip() for c in row):
            continue

        normalized = [re.sub(r'\s+', ' ', c).strip().lower() for c in row]

        # Detect header rows by presence of name columns
        if "first name" in normalized or ("first" in normalized and "last" in normalized):
            col = {v: i for i, v in enumerate(normalized) if v}
            if "apt date" in col:
                section = "active"
            elif "hes date" in col and "lead source" in col:
                section = "pending_cancelled"
            elif "hes date" in col:
                section = "completed"
            else:
                section = "confirmed"
            continue

        if not col or not section:
            continue

        def _get(*keys):
            for k in keys:
                idx = col.get(k)
                if idx is not None and idx < len(row):
                    v = row[idx].strip()
                    if v:
                        return v
            return ""

        phone = _normalize_phone(_get("phone"))
        if not phone or len(phone) < 10:
            continue

        first = _get("first name", "first")
        last = _get("last name", "last")
        city = _get("city")
        notes = _get("notes")

        # Drop cancelled / disqualified rows
        if _HEA_CANCELLED_RE.search(notes):
            continue

        # Determine HEA status from section + notes
        if section == "completed":
            hea_status = "HEA Completed ( < 3Yrs Old)"
            apt_date_raw = _get("hes date", "hes date/time")
        elif section == "pending_cancelled":
            hea_status = "Pending Confirmation"
            apt_date_raw = _get("apt date", "hes date/time", "hes date")
        elif "info confirmed" in notes.lower():
            hea_status = "HEA Auditor Confirmed Date"
            apt_date_raw = _get("apt date", "hes date/time", "hes date")
        else:
            hea_status = "Scheduled with HEA Auditor"
            apt_date_raw = _get("apt date", "hes date/time", "hes date")

        records.append({
            "phone": phone,
            "first_name": first,
            "last_name": last,
            "city": city,
            "hea_status": hea_status,
            "apt_date": _parse_hea_date(apt_date_raw),
        })

    return records


def _parse_hea_sheet():
    """Read all active HEA tabs and return combined records."""
    all_records = []
    for tab in _HEA_SHEET_TABS:
        tab_records = _parse_hea_tab(_HEA_SHEET_BASE + tab)
        logger.info(f"hea_sync: {tab} → {len(tab_records)} records")
        all_records.extend(tab_records)
    logger.info(f"hea_sync: parsed {len(all_records)} records total from {len(_HEA_SHEET_TABS)} tabs")
    return all_records


async def _run_hea_sync():
    """Core HEA sync logic. Reads the Home Doctor sheet and updates Zoho Installs."""
    access_token = get_zoho_access_token()
    if not access_token:
        logger.error("hea_sync: no zoho token")
        return {"status": "failed", "reason": "no zoho token"}

    headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}
    api_domain = os.getenv("ZOHO_API_DOMAIN")

    records = _parse_hea_sheet()
    if not records:
        return {"status": "ok", "synced": 0, "not_found": 0, "skipped": 0, "total_parsed": 0}

    synced = 0
    skipped = 0
    not_found = 0
    not_found_names = []
    skipped_names = []

    for rec in records:
        phone = rec["phone"]

        # --- Lookup installs by phone (may return multiple for same customer) ---
        installs = []
        search_url = (
            f"{api_domain}/crm/v2/Installs/search"
            f"?criteria=(Primary_Phone:equals:{phone})"
        )
        r = requests.get(search_url, headers=headers)
        if r.status_code == 200:
            installs = r.json().get("data", [])

        # --- Fallback: last name + city ---
        if not installs and rec["last_name"] and rec["city"]:
            search_url2 = (
                f"{api_domain}/crm/v2/Installs/search"
                f"?criteria=((Name:contains:{rec['last_name']})"
                f"AND(Site_Location:contains:{rec['city']}))"
            )
            r2 = requests.get(search_url2, headers=headers)
            if r2.status_code == 200:
                installs = r2.json().get("data", [])

        if not installs:
            not_found += 1
            label = f"{rec['first_name']} {rec['last_name']} ({phone})"
            not_found_names.append(label)
            logger.info(f"hea_sync: no install found for {label}")
            continue

        new_status = rec["hea_status"]

        for install in installs:
            install_id = install["id"]

            # --- Forward-only guard: never downgrade status ---
            current_status = install.get("Home_Energy_Audit_Status") or ""
            current_rank = _HEA_STATUS_RANK.get(current_status, 0)
            new_rank = _HEA_STATUS_RANK.get(new_status, 0)
            if new_rank > 0 and new_rank < current_rank:
                label = f"{rec['first_name']} {rec['last_name']} ({phone}) [{current_status} → {new_status}]"
                logger.info(f"hea_sync: skipping downgrade for {install_id} | {label}")
                skipped_names.append(label)
                skipped += 1
                continue

            # --- Build update payload ---
            update = {
                "id": install_id,
                "Home_Energy_Audit_Status": new_status,
                "HEA_Audit_Company": "Home Doctor",
            }
            if rec["apt_date"]:
                if new_status == "HEA Completed ( < 3Yrs Old)":
                    update["Energy_Audit_Completed_On"] = rec["apt_date"]
                else:
                    update["Energy_Audit_Scheduled_For"] = rec["apt_date"] + "T12:00:00+00:00"

            put_r = requests.put(
                f"{api_domain}/crm/v2/Installs",
                headers=headers,
                json={"data": [update]},
            )
            if put_r.status_code in [200, 201, 202]:
                synced += 1
                logger.info(f"hea_sync: updated install {install_id} | {new_status}")
            else:
                skipped += 1
                logger.error(
                    f"hea_sync: update failed for {install_id} | "
                    f"{put_r.status_code} | {put_r.text}"
                )

    result = {
        "status": "ok",
        "synced": synced,
        "not_found": not_found,
        "not_found_names": not_found_names,
        "skipped": skipped,
        "skipped_names": skipped_names,
        "total_parsed": len(records),
    }
    logger.info(f"hea_sync: complete | {result}")
    return result


@app.post("/internal/sync-hea")
async def sync_hea(request: Request):
    """Sync HEA status from Home Doctor Google Sheet to Zoho Installs."""
    try:
        result = await _run_hea_sync()
        return result
    except Exception:
        logger.exception("Unhandled exception in sync_hea")
        return {"status": "failed", "reason": "exception"}


# ------------------------
# Google Calendar helpers (used by Zoho blueprint webhooks)
# ------------------------
# Service account JSON lives in env var GOOGLE_SERVICE_ACCOUNT_JSON.
# Domain-wide delegation is authorized in Workspace admin for the scope
# https://www.googleapis.com/auth/calendar.events, so the service account can
# act as any @helio.solar user. We impersonate `installs@helio.solar` (the
# Install Department mailbox) so events appear with that calendar/account as
# both creator and organizer.
GCAL_INSTALL_DEPT = "installs@helio.solar"
GCAL_DEFAULT_ATTENDEES = [
    "dhfargnoli@helio.solar",
    "rgoncalves@helio.solar",
    "wvargas@helio.solar",
]
GCAL_SITE_SURVEY_DURATION_MIN = 60
GCAL_DEFAULT_TIMEZONE = "America/New_York"


def _build_calendar_service(impersonate_email):
    """
    Build a Calendar API client that acts on behalf of `impersonate_email`.
    Returns None if GOOGLE_SERVICE_ACCOUNT_JSON isn't configured.
    """
    raw = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON")
    if not raw:
        logger.error("GOOGLE_SERVICE_ACCOUNT_JSON env var is missing")
        return None
    try:
        info = json.loads(raw)
    except ValueError:
        logger.exception("GOOGLE_SERVICE_ACCOUNT_JSON is not valid JSON")
        return None
    creds = service_account.Credentials.from_service_account_info(
        info, scopes=["https://www.googleapis.com/auth/calendar.events"]
    )
    delegated = creds.with_subject(impersonate_email)
    return build("calendar", "v3", credentials=delegated, cache_discovery=False)


def _format_event_time(dt):
    """Render a datetime as '11am' / '1pm' / '1:30pm' for the event title."""
    h = dt.hour
    m = dt.minute
    suffix = "am" if h < 12 else "pm"
    h_12 = h % 12 or 12
    return f"{h_12}{suffix}" if m == 0 else f"{h_12}:{m:02d}{suffix}"


def _extract_city_from_address(address):
    """
    Pull the city out of a US-style street address.

    Examples:
      "66 Wilson St, Stamford, CT 06902, USA"        → "Stamford"
      "66 Wilson St, Apt 2, Stamford, CT 06902, USA" → "Stamford"
      "Stamford, CT 06902"                            → "Stamford"
    """
    if not address:
        return ""
    parts = [p.strip() for p in str(address).split(",") if p.strip()]
    if not parts:
        return ""
    # The city is conventionally the segment immediately before the
    # state-and-zip segment. Identify state-and-zip by looking for a 5-digit zip.
    for i, p in enumerate(parts):
        if re.search(r"\b\d{5}(-\d{4})?\b", p):
            if i > 0:
                return parts[i - 1]
            break
    if len(parts) >= 3:
        return parts[-2]
    return parts[0]


# ------------------------
# Webhook: Zoho Blueprint — Site Survey Scheduled
# ------------------------
# Triggered by a Zoho CRM blueprint transition action. Body should contain:
#   { "install_id": "<zoho install record id>" }
# Pulls Survey_Scheduled_For, Site_Location, Name, and Primary_Phone from the
# Install record, then creates a 1-hour Google Calendar event on the
# installs@helio.solar calendar with the standard attendee list.
# Zoho user ID -> display name. Used to resolve mention tags to a name,
# which is then looked up in the Network_Members module for the phone number.
# Add new reps here (get their Zoho user ID from /debug/zoho-users).
REP_NAMES = {
    "5264387000072521001": "Harry Dohnert",
    "5264387000046043007": "Walter Carmona",
    "5264387000041419001": "Fred Stevens",
    "5264387000064733001": "Jenna Stockwell",
    "5264387000062145001": "Jenna Stockwell",
    "5264387000020373001": "Douglas Hoffman",
    "5264387000020377001": "Douglas Hoffman",
    "5264387000047189001": "Tiffany Vilayphonh",
    "5264387000000380001": "Brian Tilford",
    "5264387000001296001": "Brian Tilford",
}

# In-memory cache: name.lower() -> E.164 phone, populated from Network_Members on first use.
_network_member_phone_cache: dict = {}

def _get_phone_for_name(name: str, access_token: str) -> str | None:
    key = name.lower()
    if key in _network_member_phone_cache:
        return _network_member_phone_cache[key]
    try:
        resp = requests.get(
            "https://www.zohoapis.com/crm/v2/Network_Members/search",
            headers={"Authorization": f"Zoho-oauthtoken {access_token}"},
            params={"criteria": f"(Name:equals:{name})", "fields": "Phone,Mobile"},
            timeout=10,
        )
        logger.info(f"_get_phone_for_name: {name} -> {resp.status_code} {resp.text[:200]}")
        if resp.status_code == 200:
            data = resp.json().get("data", [])
            if data:
                raw = (data[0].get("Mobile") or data[0].get("Phone") or "").strip()
                digits = re.sub(r"[^\d]", "", raw)
                if len(digits) == 10:
                    phone = "+1" + digits
                elif len(digits) == 11 and digits.startswith("1"):
                    phone = "+" + digits
                else:
                    phone = None
                if phone:
                    _network_member_phone_cache[key] = phone
                    return phone
    except Exception:
        logger.exception(f"_get_phone_for_name: error looking up {name}")
    return None

def _normalize_sms(text: str) -> str:
    import unicodedata
    text = unicodedata.normalize("NFKD", text)
    replacements = [
        ("\u2018", "'"), ("\u2019", "'"),
        ("\u201c", '"'), ("\u201d", '"'),
        ("\u2013", "-"), ("\u2014", "-"),
        ("\u2026", "..."),
        ("\u00a0", " "),
        ("\u2022", "*"),
    ]
    for char, replacement in replacements:
        text = text.replace(char, replacement)
    text = text.encode("ascii", errors="ignore").decode("ascii")
    return text
def _send_sms(to_number: str, body: str):
    """Returns the Twilio message sid on confirmed send, None on failure.
    Existing callers that ignore the return value are unaffected."""
    from twilio.rest import Client
    body = _normalize_sms(body)
    max_len = 1200
    if len(body) > max_len:
        body = body[:max_len] + "... [truncated]"
    client = Client(
        os.environ.get("TWILIO_ACCOUNT_SID"),
        os.environ.get("TWILIO_AUTH_TOKEN"),
    )
    try:
        msg = client.messages.create(
            to=to_number,
            from_=os.environ.get("TWILIO_FROM_NUMBER"),
            body=body,
        )
        logger.info(f"_send_sms: sent to {to_number}, sid={msg.sid}, status={msg.status}")
        return msg.sid
    except Exception:
        logger.exception(f"_send_sms: failed to send to {to_number}")
        return None

class SmsSendRequest(BaseModel):
    to: str
    message: str

@app.post("/sms/send")
async def sms_send(req: SmsSendRequest):
    _send_sms(req.to, req.message)
    return {"status": "sent", "to": req.to}

@app.post("/webhook/zoho/note-added")
async def zoho_note_added(request: Request):
    try:
        try:
            raw = await request.body()
        except Exception:
            raw = b""
        body_text = raw.decode("utf-8", errors="replace") if raw else ""
        logger.info(f"zoho_note_added payload: {body_text}")

        # Parse record_id from query params, JSON body, or form data
        params = dict(request.query_params)
        try:
            payload = json.loads(body_text) if body_text else {}
        except Exception:
            payload = {}

        # Try form-encoded body as fallback
        form_data = {}
        try:
            form_data = dict(await request.form())
        except Exception:
            pass

        logger.info(f"zoho_note_added query_params: {params}, form_data: {form_data}")

        record_id = (
            params.get("record_id")
            or payload.get("record_id")
            or form_data.get("record_id")
        )
        if not record_id:
            logger.info("zoho_note_added: no record_id, skipping")
            return {"status": "skipped", "reason": "no record_id"}

        # Fetch the most recent note on this Install record from Zoho
        access_token = get_zoho_access_token()
        if not access_token:
            logger.error("zoho_note_added: could not get Zoho access token")
            return {"status": "error", "reason": "no zoho token"}

        headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}
        notes_resp = requests.get(
            f"https://www.zohoapis.com/crm/v2/Installs/{record_id}/Notes",
            headers=headers,
            params={"sort_by": "Created_Time", "sort_order": "desc", "per_page": 1},
        )
        logger.info(f"zoho_note_added: notes API response {notes_resp.status_code}: {notes_resp.text[:500]}")

        if notes_resp.status_code != 200:
            return {"status": "error", "reason": f"notes API returned {notes_resp.status_code}"}

        notes_data = notes_resp.json().get("data", [])
        if not notes_data:
            return {"status": "skipped", "reason": "no notes found"}

        latest_note = notes_data[0]
        note_content = (latest_note.get("Note_Content") or "").strip()
        note_title = (latest_note.get("Note_Title") or "").strip()
        deal_name = (latest_note.get("Parent_Id", {}) or {}).get("name") or "Unknown deal"

        if not note_content:
            return {"status": "skipped", "reason": "empty note content"}

        logger.info(f"zoho_note_added: note content (len={len(note_content)}): {note_content[:1000]}")

        # Zoho returns mentions in two formats:
        #   Plain text: crm[user#USERID#NOTEID]crm  → extract USERID directly
        #   HTML:       <a ...>Name,</a>            → no ID in tag; match name against known reps
        # Try plain-text format first.
        tagged_user_ids = re.findall(r'\[user#(\d+)#\d+\]', note_content)

        # If HTML format, extract visible anchor text and match against rep names.
        # Store matched names separately so we can look up phones directly by name.
        tagged_names_from_html = []
        if not tagged_user_ids and '<' in note_content:
            anchor_texts = re.findall(r'<a\b[^>]*>(.*?)</a>', note_content, re.IGNORECASE)
            known_names = {v.lower(): v for v in REP_NAMES.values()}
            for text in anchor_texts:
                clean_text = re.sub(r'<[^>]+>', '', text).strip().rstrip(',').lower()
                if clean_text in known_names:
                    canonical = known_names[clean_text]
                    if canonical not in tagged_names_from_html:
                        tagged_names_from_html.append(canonical)

        logger.info(f"zoho_note_added: tagged user IDs: {tagged_user_ids}")

        # Build clean note text: strip HTML tags, then replace plain-text mention markers with names.
        def _replace_mention(m):
            return REP_NAMES.get(m.group(1), "")
        clean_note = re.sub(r'<[^>]+>', '', note_content)
        clean_note = re.sub(r'crm\[user#(\d+)#\d+\]crm', _replace_mention, clean_note).strip()

        # Build list of (name, label) to notify — from user IDs or HTML anchor text
        names_to_notify = [(REP_NAMES[uid], uid) for uid in tagged_user_ids if uid in REP_NAMES]
        names_to_notify += [(n, n) for n in tagged_names_from_html]

        notified = []
        seen_phones = set()
        for rep_name, label in names_to_notify:
            phone = _get_phone_for_name(rep_name, access_token)
            if phone and phone not in seen_phones:
                seen_phones.add(phone)
                header = f"Helio note on {deal_name}"
                if note_title:
                    header += f" — {note_title}"
                zoho_link = f"https://crm.zoho.com/crm/heliosolar/tab/CustomModule6/{record_id}"
                # Reserve space for header + link; truncate note body to fit in ~8 segments total
                prefix = f"{header}\n{zoho_link}\n\n"
                max_note = max(0, 900 - len(prefix))
                if len(clean_note) <= max_note:
                    note_part = clean_note
                else:
                    note_part = clean_note[:max_note] + "... [note truncated - tap link above for full note]"
                msg = f"{prefix}{note_part}"
                logger.info(f"zoho_note_added: clean_note len={len(clean_note)}, prefix len={len(prefix)}, max_note={max_note}, msg len={len(msg)}")
                _send_sms(phone, msg)
                notified.append(rep_name)
                logger.info(f"zoho_note_added: SMS sent to {rep_name} ({phone})")

        return {"status": "ok", "notified": notified}

    except Exception:
        logger.exception("zoho_note_added: unhandled error")
        return {"status": "error"}


@app.post("/webhook/zoho/site-survey-scheduled")
async def site_survey_scheduled_webhook(request: Request):
    try:
        try:
            raw = await request.body()
        except Exception:
            raw = b""
        body_text = raw.decode("utf-8", errors="replace") if raw else ""
        try:
            body = json.loads(body_text) if body_text else {}
        except ValueError:
            body = {}
        logger.info(
            f"site-survey-scheduled: webhook received | "
            f"content_type={request.headers.get('content-type')!r} "
            f"raw_body={body_text[:500]!r} parsed_keys={list(body.keys())}"
        )

        install_id = body.get("install_id")
        if not install_id:
            logger.warning(
                f"site-survey-scheduled: missing install_id in body | body={body!r}"
            )
            return {"status": "failed - missing install_id", "body": body}

        access_token = get_zoho_access_token()
        if not access_token:
            logger.error("site-survey-scheduled: failed to obtain Zoho token")
            return {"status": "failed - no zoho token"}

        api_domain = os.getenv("ZOHO_API_DOMAIN")
        zoho_headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}

        install_resp = requests.get(
            f"{api_domain}/crm/v2/Installs/{install_id}", headers=zoho_headers
        )
        if install_resp.status_code != 200:
            logger.warning(
                f"site-survey-scheduled: install lookup failed | "
                f"install_id={install_id} status={install_resp.status_code} "
                f"body={install_resp.text[:300]}"
            )
            return {
                "status": f"failed - install lookup error ({install_resp.status_code})"
            }
        records = install_resp.json().get("data") or []
        if not records:
            logger.warning(
                f"site-survey-scheduled: install not found | install_id={install_id}"
            )
            return {"status": "failed - install not found"}
        install = records[0]

        name = install.get("Name") or "Customer"
        survey_for = install.get("Survey_Scheduled_For")
        site_location = install.get("Site_Location") or ""
        phone = install.get("Primary_Phone") or ""

        # Site_Surveyor may be a plain text field or a Zoho user/contact
        # lookup ({"id": ..., "name": "Walter Vargas"}). Handle both.
        surveyor_raw = install.get("Site_Surveyor")
        if isinstance(surveyor_raw, dict):
            surveyor_full = surveyor_raw.get("name") or ""
        else:
            surveyor_full = (surveyor_raw or "").strip()
        # Title shows just the first name (e.g. "Walter" rather than
        # "Walter Vargas") to match the existing manual event format.
        surveyor_first = surveyor_full.split()[0] if surveyor_full else ""

        if not survey_for:
            logger.warning(
                f"site-survey-scheduled: no Survey_Scheduled_For | install_id={install_id}"
            )
            return {"status": "failed - install has no Survey_Scheduled_For"}

        # Parse Zoho datetime. Zoho returns ISO 8601 — handle both 'Z' and offset forms.
        try:
            start_dt = datetime.datetime.fromisoformat(
                survey_for.replace("Z", "+00:00")
            )
        except ValueError:
            logger.exception(
                f"site-survey-scheduled: cannot parse Survey_Scheduled_For | "
                f"install_id={install_id} value={survey_for}"
            )
            return {"status": "failed - cannot parse Survey_Scheduled_For"}

        end_dt = start_dt + datetime.timedelta(minutes=GCAL_SITE_SURVEY_DURATION_MIN)

        time_str = _format_event_time(start_dt)
        city = _extract_city_from_address(site_location)

        # Title format:  "Helio SS: <Name> (<Surveyor>) <time> <city>"
        customer_with_surveyor = (
            f"{name} ({surveyor_first})" if surveyor_first else name
        )
        title_parts = [f"Helio SS: {customer_with_surveyor}"]
        if time_str:
            title_parts.append(time_str)
        if city:
            title_parts.append(city)
        title = " ".join(title_parts)

        description_lines = [name]
        if phone:
            description_lines.append(f"Phone # {phone}")
        description = "\n".join(description_lines)

        # Use the offset embedded in the parsed datetime when available,
        # otherwise fall back to the org's default timezone.
        if start_dt.tzinfo is not None:
            tz_string = GCAL_DEFAULT_TIMEZONE  # readable label; offset already in dateTime
            start_iso = start_dt.isoformat()
            end_iso = end_dt.isoformat()
        else:
            tz_string = GCAL_DEFAULT_TIMEZONE
            start_iso = start_dt.isoformat()
            end_iso = end_dt.isoformat()

        event = {
            "summary": title,
            "location": site_location,
            "description": description,
            "start": {"dateTime": start_iso, "timeZone": tz_string},
            "end": {"dateTime": end_iso, "timeZone": tz_string},
            "attendees": [{"email": e} for e in GCAL_DEFAULT_ATTENDEES],
            # "2" = Sage (light green) — matches the existing manual events
            # the team has been creating for Site Surveys.
            "colorId": "2",
        }

        calendar = _build_calendar_service(GCAL_INSTALL_DEPT)
        if calendar is None:
            return {"status": "failed - calendar service unavailable"}

        try:
            created = calendar.events().insert(
                calendarId=GCAL_INSTALL_DEPT,
                body=event,
                sendUpdates="all",  # emails attendees
            ).execute()
        except HttpError as e:
            logger.exception(
                f"site-survey-scheduled: calendar insert failed | "
                f"install_id={install_id} status={e.resp.status} content={e.content[:300]}"
            )
            return {
                "status": f"failed - calendar api error ({e.resp.status})",
                "detail": e.content.decode("utf-8", errors="replace")[:500],
            }
        except Exception:
            logger.exception(
                f"site-survey-scheduled: calendar insert exception | "
                f"install_id={install_id}"
            )
            return {"status": "failed - calendar api exception"}

        event_id = created.get("id")
        event_link = created.get("htmlLink")
        logger.info(
            f"site-survey-scheduled: event created | install_id={install_id} "
            f"event_id={event_id} title={title!r} link={event_link}"
        )

        return {
            "status": "ok",
            "event_id": event_id,
            "event_link": event_link,
            "title": title,
        }

    except Exception:
        logger.exception("Unhandled exception in site_survey_scheduled_webhook")
        return {"status": "failed - exception"}


# ------------------------
# Health Check
# ------------------------
@app.get("/")
def health_check():
    return {"status": "Aurora-Zoho Sync Service Running"}


# ------------------------
# Get Zoho Access Token
# ------------------------
_ZOHO_TOKEN_CACHE: dict = {"token": None, "expires_at": 0}

def get_zoho_access_token():
    now = time.time()
    if _ZOHO_TOKEN_CACHE["token"] and now < _ZOHO_TOKEN_CACHE["expires_at"]:
        return _ZOHO_TOKEN_CACHE["token"]
    url = "https://accounts.zoho.com/oauth/v2/token"
    payload = {
        "grant_type": "refresh_token",
        "client_id": os.getenv("ZOHO_CLIENT_ID"),
        "client_secret": os.getenv("ZOHO_CLIENT_SECRET"),
        "refresh_token": os.getenv("ZOHO_REFRESH_TOKEN"),
    }
    response = requests.post(url, data=payload)
    response.close()
    data = response.json()
    token = data.get("access_token")
    if token:
        # Zoho tokens last 1 hour; refresh after 55 minutes to be safe
        _ZOHO_TOKEN_CACHE["token"] = token
        _ZOHO_TOKEN_CACHE["expires_at"] = now + 3300
    return token


# ------------------------
# Aurora API Helpers
# ------------------------
def extract_pricing_fields(design_json, pricing_json, summary_json):
    """
    Parses design, pricing, and summary JSON from Aurora into a flat dict
    of snapshot fields. Used by both the webhook and the initial snapshot endpoint.
    """
    fields = {}

    # --- System Size ---
    breakdown = pricing_json.get("system_price_breakdown", [])
    pricing_method = (pricing_json.get("pricing_method") or "").strip().lower()
    ppw = float(pricing_json.get("price_per_watt") or 0)
    base_price_for_size = 0.0
    for item in breakdown:
        if item.get("item_type") == "base_price":
            base_price_for_size = float(item.get("item_price") or 0)
            break

    if ("price per watt" in pricing_method) and ppw > 0 and base_price_for_size > 0:
        system_size_watts = int(round(base_price_for_size / ppw))
    else:
        max_qty = 0.0
        for item in breakdown:
            if item.get("item_type") in ["adders", "discounts"]:
                for sub in item.get("subcomponents", []):
                    qty = sub.get("quantity")
                    if qty is None:
                        continue
                    try:
                        qty_f = float(qty)
                    except (TypeError, ValueError):
                        continue
                    if qty_f >= 1000 and qty_f > max_qty:
                        max_qty = qty_f
        system_size_watts = int(round(max_qty)) if max_qty > 0 else 0

    fields["System_Size_STC_Watts"] = system_size_watts

    # --- Milestone / Design Metadata ---
    milestone = design_json.get("milestone", {})
    fields["Aurora_Milestone"] = milestone.get("milestone")
    fields["Aurora_Milestone_ID"] = milestone.get("id")
    fields["Aurora_Milestone_Notes"] = milestone.get("notes")
    fields["Aurora_Design_Name"] = design_json.get("name")

    milestone_time_raw = milestone.get("recorded_at")
    fields["Milestone_Recorded_At"] = (
        datetime.datetime.fromisoformat(milestone_time_raw.replace("Z", "+00:00"))
        .astimezone().replace(microsecond=0).isoformat()
        if milestone_time_raw else None
    )

    aurora_created_raw = design_json.get("created_at")
    fields["Aurora_Created_At"] = (
        datetime.datetime.fromisoformat(aurora_created_raw.replace("Z", "+00:00"))
        .astimezone().replace(microsecond=0).isoformat()
        if aurora_created_raw else None
    )

    # --- Pricing ---
    final_price = pricing_json.get("system_price")
    fields["Price_Per_Watt"] = pricing_json.get("price_per_watt")
    fields["Final_System_Price"] = round(float(final_price or 0), 2)
    fields["Gross_Price_Per_Watt"] = (
        round(float(final_price) / system_size_watts, 4)
        if system_size_watts and float(final_price or 0) > 0 else 0
    )

    base_price = 0.0
    total_adders = 0.0
    total_discounts = 0.0
    for item in breakdown:
        item_type = item.get("item_type")
        item_price = float(item.get("item_price", 0) or 0)
        if item_type == "base_price":
            base_price = round(item_price, 2)
        elif item_type == "adders":
            total_adders = round(item_price, 2)
        elif item_type == "discounts":
            total_discounts = round(item_price, 2)

    fields["Base_Price"] = base_price
    fields["Adders_Total"] = total_adders
    fields["Discounts_Total"] = total_discounts

    # --- Commission Adders ---
    consultant_comp_ppw = 0.0
    helio_lead_fee_ppw = 0.0
    referral_payout = 0.0
    es_upline_discount_ppw = 0.0
    evp_upline_discount_ppw = 0.0

    for adder in pricing_json.get("adders", []):
        name = (adder.get("adder_name") or "").strip()
        value = float(adder.get("adder_value") or 0)
        if name == "A - Consultant Comp":
            consultant_comp_ppw = value
        elif name == "A - Helio Provided Lead":
            helio_lead_fee_ppw = value
        elif name == "A - Referral Payout":
            referral_payout = value
        elif name == "A - COMP: ES Upline Discount":
            es_upline_discount_ppw = value
        elif name == "A - COMP: EVP Upline Discount":
            evp_upline_discount_ppw = value

    fields["Consultant_Comp_PPW"] = consultant_comp_ppw
    fields["Helio_Lead_Fee_PPW"] = helio_lead_fee_ppw
    fields["Referral_Payout"] = referral_payout
    fields["ES_Upline_Discount_PPW"] = es_upline_discount_ppw
    fields["EVP_Upline_Discount_PPW"] = evp_upline_discount_ppw

    # --- Adder / Discount Lists ---
    fields["Adder_Name_List"] = ", ".join(
        a.get("adder_name") for a in pricing_json.get("adders", []) if not a.get("is_discount")
    )
    fields["Discount_Name_List"] = ", ".join(
        a.get("adder_name") for a in pricing_json.get("adders", []) if a.get("is_discount")
    )

    adder_details = []
    discount_details = []
    for item in pricing_json.get("system_price_breakdown", []):
        item_type = item.get("item_type")
        if item_type in ["adders", "discounts"]:
            for sub in item.get("subcomponents", []):
                rec = {"name": sub.get("adder_name"), "quantity": sub.get("quantity"), "total": sub.get("item_price")}
                if item_type == "adders":
                    adder_details.append(rec)
                else:
                    discount_details.append(rec)

    fields["Adder_Details_JSON"] = json.dumps(adder_details)
    fields["Discount_Details_JSON"] = json.dumps(discount_details)

    # --- Equipment ---
    module_model = None
    module_count = 0
    inverter_model = None
    inverter_count = 0
    optimizer_count = 0

    for item in summary_json.get("bill_of_materials", []):
        ct = item.get("component_type")
        name = item.get("name")
        mfr = item.get("manufacturer_name", "")
        qty = int(float(item.get("quantity") or 0))
        full = f"{mfr} {name}".strip() if mfr else name
        if ct == "modules":
            module_model, module_count = full, qty
        elif ct in ("inverters", "microinverters", "string_inverters"):
            inverter_model, inverter_count = full, qty
        elif ct == "dc_optimizers":
            optimizer_count = qty

    if not inverter_model:
        for inv in summary_json.get("string_inverters", []):
            mfr = inv.get("manufacturer_name", "")
            name = inv.get("name")
            inverter_model = f"{mfr} {name}".strip() if mfr else name
            inverter_count = int(float(inv.get("quantity") or 0))
            break

    if not inverter_model:
        for component in pricing_json.get("pricing_by_component", []):
            ct = component.get("component_type")
            mfr = component.get("manufacturer_name", "")
            name = component.get("name")
            qty = int(float(component.get("quantity") or 0))
            full = f"{mfr} {name}".strip() if mfr else name
            if ct in ("inverters", "microinverters", "string_inverters"):
                inverter_model, inverter_count = full, qty
            elif ct == "dc_optimizers" and optimizer_count == 0:
                optimizer_count = qty

    if not module_model:
        for adder in pricing_json.get("adders", []):
            adder_name = (adder.get("adder_name") or "").strip()
            if adder_name.upper().startswith("A. EQUIP:"):
                module_model = adder_name[9:].strip().replace(" (TPO ONLY)", "").replace(" (TPO)", "").strip()
                break

    fields["Module_Model"] = module_model
    fields["Module_Count"] = module_count
    fields["Inverter_Model"] = inverter_model
    fields["Inverter_Count"] = inverter_count
    fields["Optimizer_Count"] = optimizer_count

    # --- Battery ---
    battery_model = None
    battery_count = 0
    battery_base_price = 0.0
    for component in pricing_json.get("pricing_by_component", []):
        if component.get("component_type") == "batteries":
            battery_model = component.get("name")
            battery_count = int(float(component.get("quantity") or 0))
            battery_base_price = float(component.get("price") or 0)

    fields["Battery_Model"] = battery_model
    fields["Battery_Count"] = battery_count
    fields["Battery_Base_Price"] = battery_base_price

    # --- Incentives ---
    solar_incentives_total = 0.0
    storage_incentives_total = 0.0
    incentive_names = [inc.get("name") for inc in pricing_json.get("incentives", []) if inc.get("name")]

    for item in pricing_json.get("system_price_breakdown", []):
        if item.get("item_type") == "incentives":
            solar_incentives_total = float(item.get("item_price") or 0)

    solar_price_before_incentives = 0.0
    for item in pricing_json.get("system_price_breakdown", []):
        if item.get("item_type") == "discounts":
            solar_price_before_incentives = float(item.get("cumulative_price") or 0)

    storage_price_before_incentives = 0.0
    for item in pricing_json.get("storage_system_price_breakdown", []):
        if item.get("item_type") == "discounts":
            storage_price_before_incentives = float(item.get("cumulative_price") or 0)
        if item.get("item_type") == "incentives":
            storage_incentives_total = float(item.get("item_price") or 0)

    fields["Solar_Incentives_Total"] = round(solar_incentives_total, 2)
    fields["Storage_Incentives_Total"] = round(storage_incentives_total, 2)
    fields["Incentives_Total"] = round(solar_incentives_total + storage_incentives_total, 2)
    fields["Incentive_Name_List"] = ", ".join(incentive_names)
    fields["Solar_System_Price_Before_Incentives"] = round(solar_price_before_incentives, 2)
    fields["Storage_System_Price_Before_Incentives"] = round(storage_price_before_incentives, 2)
    fields["Total_Price_Before_Incentives"] = round(solar_price_before_incentives + storage_price_before_incentives, 2)

    fields["Raw_Design_JSON"] = json.dumps(design_json)
    fields["Raw_Pricing_JSON"] = json.dumps(pricing_json)

    return fields


def get_aurora_team_map():
    """Returns a dict of {team_id: team_name} for the tenant."""
    tenant_id = os.getenv("AURORA_TENANT_ID")
    url = f"https://api.aurorasolar.com/tenants/{tenant_id}/teams"
    response = requests.get(url, headers=aurora_headers())
    if response.status_code != 200:
        logger.warning(f"Could not fetch Aurora teams | status={response.status_code}")
        return {}
    return {t["id"]: t["name"] for t in response.json().get("teams", [])}


def get_aurora_partner_map():
    """Returns a dict of {partner_id: partner_name} for the tenant."""
    tenant_id = os.getenv("AURORA_TENANT_ID")
    url = f"https://api.aurorasolar.com/tenants/{tenant_id}/partners"
    response = requests.get(url, headers=aurora_headers())
    if response.status_code != 200:
        logger.warning(f"Could not fetch Aurora partners | status={response.status_code}")
        return {}
    return {p["id"]: p["name"] for p in response.json().get("partners", [])}


def aurora_headers():
    return {
        "Authorization": f"Bearer {os.getenv('AURORA_API_KEY')}",
        "Content-Type": "application/json",
    }


def pull_design(design_id):
    tenant_id = os.getenv("AURORA_TENANT_ID")
    url = f"https://api.aurorasolar.com/tenants/{tenant_id}/designs/{design_id}?include_layout=true"
    return requests.get(url, headers=aurora_headers())


def pull_design_summary(design_id):
    tenant_id = os.getenv("AURORA_TENANT_ID")
    url = f"https://api.aurorasolar.com/tenants/{tenant_id}/designs/{design_id}/summary"
    return requests.get(url, headers=aurora_headers())


def pull_pricing(design_id):
    tenant_id = os.getenv("AURORA_TENANT_ID")
    url = f"https://api.aurorasolar.com/tenants/{tenant_id}/designs/{design_id}/pricing"
    return requests.get(url, headers=aurora_headers())


def _aurora_get_with_retry(url, max_retries=5):
    """
    GET an Aurora URL with retry-on-429 backoff. Aurora's rate limit returns
    a Retry-After header; we honor it when present, otherwise exponential
    backoff starting at 1s. Returns the final Response object (which may
    still be 429 if every retry is exhausted).
    """
    backoff = 1.0
    resp = None
    for attempt in range(max_retries):
        resp = requests.get(url, headers=aurora_headers())
        if resp.status_code != 429:
            return resp
        retry_after = resp.headers.get("Retry-After")
        try:
            sleep_for = float(retry_after) if retry_after else backoff
        except (TypeError, ValueError):
            sleep_for = backoff
        logger.warning(
            f"Aurora 429 — sleeping {sleep_for:.1f}s before retry "
            f"(attempt {attempt + 1}/{max_retries}) | url={url}"
        )
        time.sleep(sleep_for)
        backoff = min(backoff * 2, 30.0)
    return resp


def _normalize_aurora_datetime(s):
    """
    Convert Aurora's 'YYYY-MM-DD HH:MM:SS UTC' string format to ISO 8601 so it
    parses cleanly into Zoho DateTime fields. Returns the original input on
    any parse failure so we never block an update on date formatting.
    """
    if not s or not isinstance(s, str):
        return s
    try:
        cleaned = s.replace(" UTC", "").strip()
        dt = datetime.datetime.strptime(cleaned, "%Y-%m-%d %H:%M:%S")
        return dt.replace(tzinfo=datetime.timezone.utc).isoformat()
    except (ValueError, TypeError):
        return s


def pull_financings(design_id):
    """List all financings for a design (palmetto, sungage, cash, etc.)."""
    tenant_id = os.getenv("AURORA_TENANT_ID")
    url = f"https://api.aurorasolar.com/tenants/{tenant_id}/designs/{design_id}/financings"
    return _aurora_get_with_retry(url)


def pull_financing(design_id, financing_id):
    """Retrieve the full record for one financing by ID."""
    tenant_id = os.getenv("AURORA_TENANT_ID")
    url = f"https://api.aurorasolar.com/tenants/{tenant_id}/designs/{design_id}/financings/{financing_id}"
    return _aurora_get_with_retry(url)


def extract_lightreach_install_fields(design_id):
    """
    Walk every financing on a design, find the LightReach (provider == "palmetto")
    one, and return a dict of Zoho Install field updates.

    Returns {} if the design has no LightReach financing.

    Field mapping (verified against the Aurora financing payload):
      financing.financier.external.consumer_id        -> LightReach_Account_ID
      financing.financier.external.request_id         -> LightReach_Request_ID
      financing.financier.external.quote_id           -> LightReach_Quote_ID
      financing.financier.external.provider_status    -> LightReach_Finance_Status
      financing.financier.external.contract_signed_at -> LightReach_Contract_Signed_At
      financing.financier.status                      -> LightReach_Application_Status
    """
    list_resp = pull_financings(design_id)
    if list_resp.status_code != 200:
        logger.warning(
            f"extract_lightreach_install_fields: list failed | "
            f"design_id={design_id} status={list_resp.status_code}"
        )
        return {}

    listed = list_resp.json()
    summaries = listed.get("financings") if isinstance(listed, dict) else listed
    if not summaries:
        return {}

    # Pull each financing's full record; keep the palmetto ones that have a consumer_id.
    palmetto_records = []
    for s in summaries:
        f_id = s.get("id") if isinstance(s, dict) else None
        if not f_id:
            continue
        full_resp = pull_financing(design_id, f_id)
        if full_resp.status_code != 200:
            continue
        full = full_resp.json().get("financing", full_resp.json())
        financier = full.get("financier") or {}
        if financier.get("provider") != "palmetto":
            continue
        external = financier.get("external") or {}
        if not external.get("consumer_id"):
            continue
        palmetto_records.append({"financier": financier, "external": external})

    if not palmetto_records:
        return {}

    # Multiple palmetto financings can exist (re-quotes). Prefer the most-progressed:
    # contract_signed_at > request_id > quote_id.
    def _progress_score(rec):
        ext = rec["external"]
        return (
            1 if ext.get("contract_signed_at") else 0,
            1 if ext.get("request_id") else 0,
            1 if ext.get("quote_id") else 0,
        )

    best = max(palmetto_records, key=_progress_score)
    external = best["external"]
    financier = best["financier"]

    fields = {}
    if external.get("consumer_id"):
        fields["LightReach_Account_ID"] = external["consumer_id"]
        fields["LightReach_Account_URL"] = f"https://palmetto.finance/accounts/{external['consumer_id']}"
    if external.get("request_id"):
        fields["LightReach_Request_ID"] = external["request_id"]
    if external.get("quote_id"):
        fields["LightReach_Quote_ID"] = external["quote_id"]
    if external.get("provider_status"):
        fields["LightReach_Finance_Status"] = external["provider_status"]
    if external.get("contract_signed_at"):
        fields["LightReach_Contract_Signed_At"] = _normalize_aurora_datetime(
            external["contract_signed_at"]
        )
    if financier.get("status"):
        fields["LightReach_Application_Status"] = financier["status"]
    return fields


def extract_lightreach_install_fields_for_project(project_id):
    """
    Walk every design under a project, gather every palmetto financing across
    all of them, and return the field dict for the most-progressed one. This
    is strictly better than picking the first design with a palmetto financing
    since LightReach state evolves on whichever design was the actual contract.

    Returns {} if no palmetto financing exists anywhere on the project.
    """
    tenant_id = os.getenv("AURORA_TENANT_ID")
    designs_url = f"https://api.aurorasolar.com/tenants/{tenant_id}/projects/{project_id}/designs"
    designs_resp = _aurora_get_with_retry(designs_url)
    if designs_resp.status_code != 200:
        logger.warning(
            f"extract_lightreach_install_fields_for_project: designs pull failed | "
            f"project_id={project_id} status={designs_resp.status_code}"
        )
        return {}
    designs = designs_resp.json().get("designs", [])
    if not designs:
        return {}

    # Gather every palmetto financing across every design.
    all_palmetto = []
    for d in designs:
        d_id = d.get("id")
        if not d_id:
            continue
        list_resp = pull_financings(d_id)
        if list_resp.status_code != 200:
            continue
        listed = list_resp.json()
        summaries = listed.get("financings") if isinstance(listed, dict) else listed
        if not summaries:
            continue
        for s in summaries:
            f_id = s.get("id") if isinstance(s, dict) else None
            if not f_id:
                continue
            full_resp = pull_financing(d_id, f_id)
            if full_resp.status_code != 200:
                continue
            full = full_resp.json().get("financing", full_resp.json())
            financier = full.get("financier") or {}
            if financier.get("provider") != "palmetto":
                continue
            external = financier.get("external") or {}
            if not external.get("consumer_id"):
                continue
            all_palmetto.append({"financier": financier, "external": external})

    if not all_palmetto:
        return {}

    def _progress_score(rec):
        ext = rec["external"]
        return (
            1 if ext.get("contract_signed_at") else 0,
            1 if ext.get("request_id") else 0,
            1 if ext.get("quote_id") else 0,
        )

    best = max(all_palmetto, key=_progress_score)
    external = best["external"]
    financier = best["financier"]

    fields = {}
    if external.get("consumer_id"):
        fields["LightReach_Account_ID"] = external["consumer_id"]
        fields["LightReach_Account_URL"] = f"https://palmetto.finance/accounts/{external['consumer_id']}"
    if external.get("request_id"):
        fields["LightReach_Request_ID"] = external["request_id"]
    if external.get("quote_id"):
        fields["LightReach_Quote_ID"] = external["quote_id"]
    if external.get("provider_status"):
        fields["LightReach_Finance_Status"] = external["provider_status"]
    if external.get("contract_signed_at"):
        fields["LightReach_Contract_Signed_At"] = _normalize_aurora_datetime(
            external["contract_signed_at"]
        )
    if financier.get("status"):
        fields["LightReach_Application_Status"] = financier["status"]
    return fields


# ------------------------
# Find Install by Aurora Project ID
# ------------------------
def find_install(project_id, access_token):
    headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}

    api_domain = os.getenv("ZOHO_API_DOMAIN")
    url = f"{api_domain}/crm/v2/Installs/search?criteria=(Aurora_Project_ID:equals:{project_id})"

    return requests.get(url, headers=headers)


# ------------------------
# Aurora Details mirror fields
# ------------------------
def _verify_and_repair_pricing(install_id, pricing_fields, headers, api_domain, label=""):
    """
    After writing an install update that included aurora_details_from_pricing,
    re-read the install to confirm Final_System_Price was actually persisted.
    If it's still null/zero, do a second targeted PUT with only the pricing fields.

    Returns "ok" | "repaired" | "repair_failed" | "no_pricing_data"
    """
    pricing_payload = aurora_details_from_pricing(pricing_fields)
    if not pricing_payload or not any(v for v in pricing_payload.values() if v):
        return "no_pricing_data"

    try:
        verify_resp = requests.get(
            f"{api_domain}/crm/v2/Installs/{install_id}"
            f"?fields=id,Final_System_Price",
            headers=headers,
        )
        if verify_resp.status_code != 200:
            logger.warning(f"{label} pricing verify: install re-read failed ({verify_resp.status_code})")
            return "repair_failed"

        data = verify_resp.json().get("data") or []
        if not data:
            return "repair_failed"

        current_price = data[0].get("Final_System_Price")
        if current_price not in (None, 0, 0.0):
            return "ok"

        # Price is missing — retry with a dedicated write.
        logger.warning(f"{label} pricing verify: Final_System_Price missing after write, retrying")
        repair_resp = requests.put(
            f"{api_domain}/crm/v2/Installs",
            headers=headers,
            json={"data": [{"id": install_id, **pricing_payload}]},
        )
        ok, code, msg = _zoho_update_ok(repair_resp)
        if ok and repair_resp.status_code in [200, 201, 202]:
            logger.info(f"{label} pricing verify: repair write succeeded | install_id={install_id}")
            return "repaired"
        else:
            logger.warning(
                f"{label} pricing verify: repair write failed | "
                f"install_id={install_id} http={repair_resp.status_code} code={code} msg={msg}"
            )
            return "repair_failed"

    except Exception:
        logger.exception(f"{label} pricing verify: exception during verify/repair")
        return "repair_failed"


def _zoho_update_ok(response) -> tuple:
    """
    Inspect a Zoho CRM PUT/POST response body for per-record success.
    Returns (ok: bool, code: str, message: str).
    Zoho returns HTTP 200 even for per-record failures (INVALID_DATA, etc.),
    so checking HTTP status alone is insufficient.
    """
    try:
        first = (response.json().get("data") or [{}])[0]
        code = first.get("code") or "UNKNOWN"
        msg = first.get("message") or ""
        return code == "SUCCESS", code, msg
    except Exception:
        return True, "UNKNOWN", ""  # non-JSON body; assume OK if HTTP was 2xx


def aurora_details_from_pricing(pricing_fields):
    """Return the subset of snapshot pricing_fields to mirror onto the Install record."""
    keys = [
        "Final_System_Price",
        "Price_Per_Watt",
        "Gross_Price_Per_Watt",
        "Base_Price",
        "Adders_Total",
        "Discounts_Total",
        "Consultant_Comp_PPW",
        "Helio_Lead_Fee_PPW",
    ]
    result = {k: pricing_fields[k] for k in keys if k in pricing_fields}
    if "Referral_Payout" in pricing_fields:
        result["Referral_Payout_PPW"] = pricing_fields["Referral_Payout"]
    return result


# ------------------------
# Create Snapshot Record
# ------------------------
def create_snapshot(snapshot_data, access_token):
    headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}

    api_domain = os.getenv("ZOHO_API_DOMAIN")
    url = f"{api_domain}/crm/v2/Aurora_Design_Snapshots"

    payload = {"data": [snapshot_data]}

    return requests.post(url, headers=headers, json=payload)


# ------------------------
# Webhook: Aurora — Milestone Created (auto-snapshot on "sold")
# ------------------------
# Aurora fires this webhook every time a milestone is created on a project.
# We filter to the `sold` stage server-side, look up the matching Zoho Install
# by Aurora_Project_ID, and call the same snapshot helper that
# /internal/create-initial-snapshot uses. This closes the timing gap that
# leaves Zoho-side workflow rules (which fire on Install creation) unable to
# reliably trigger snapshot creation when the rep marks the design "sold"
# *after* the Install record was already created in Zoho.
#
# Aurora's URL template style (from their docs):
#   https://your-app.example.com/webhook/aurora/milestone-created
#       ?project_id=<PROJECT_ID>&design_id=<DESIGN_ID>
#       &stage=<STAGE>&source=<SOURCE>
#
# Optional shared-secret auth: set AURORA_WEBHOOK_TOKEN in env, then include
# `&token=<value>` in the URL Aurora is configured to call. If the env var
# is unset, the endpoint is open (use only inside a trusted network).
@app.api_route("/webhook/aurora/milestone-created", methods=["GET", "POST"])
async def aurora_milestone_created_webhook(request: Request):
    try:
        # Aurora's URL template substitutes everything as query params, but
        # accept body fields as a fallback in case POST sends a JSON body.
        params = dict(request.query_params)
        body = {}
        if request.method == "POST":
            try:
                raw = await request.body()
                if raw:
                    body = json.loads(raw)
            except (ValueError, json.JSONDecodeError):
                body = {}

        def _pick(key):
            return params.get(key) or body.get(key)

        project_id = _pick("project_id")
        design_id = _pick("design_id")
        stage = _pick("stage")
        source = _pick("source")
        token = _pick("token")

        logger.info(
            f"Aurora milestone webhook | project_id={project_id} design_id={design_id} "
            f"stage={stage} source={source}"
        )

        # Optional token check
        expected_token = os.getenv("AURORA_WEBHOOK_TOKEN")
        if expected_token and token != expected_token:
            logger.warning("Aurora milestone webhook rejected — invalid token")
            raise HTTPException(status_code=401, detail="Unauthorized")

        if not project_id:
            return {"status": "ignored - missing project_id"}

        # Server-side filter: only act on "sold" milestones, even if Aurora's
        # filter happens to pass us something else.
        if (stage or "").lower() != "sold":
            return {"status": "ignored - stage is not sold", "stage": stage}

        # Look up the Zoho Install by Aurora_Project_ID.
        access_token = get_zoho_access_token()
        if not access_token:
            logger.error("Aurora milestone webhook: failed to obtain Zoho token")
            return {"status": "failed - no zoho token"}

        find_resp = find_install(project_id, access_token)
        if find_resp.status_code != 200:
            logger.warning(
                f"Aurora milestone webhook: install search failed | "
                f"project_id={project_id} status={find_resp.status_code}"
            )
            return {"status": "failed - install lookup error"}

        records = find_resp.json().get("data", []) or []
        if not records:
            logger.warning(
                f"Aurora milestone webhook: no install found | project_id={project_id}"
            )
            return {"status": "no install found for project"}

        install = records[0]
        install_id = install.get("id")

        # If the install has a Deal lookup, pass it through to the snapshot.
        deal = install.get("Deal") or {}
        deal_id = deal.get("id") if isinstance(deal, dict) else None

        result = _create_initial_snapshot_for_install(
            install_id=install_id,
            project_id=project_id,
            deal_id=deal_id,
        )
        logger.info(
            f"Aurora milestone webhook: result | install_id={install_id} "
            f"project_id={project_id} status={result.get('status')}"
        )
        return result

    except HTTPException:
        raise
    except Exception:
        logger.exception("Unhandled exception in aurora_milestone_created_webhook")
        return {"status": "failed - exception"}


# ------------------------
# LightReach requirement/milestone log helpers
#
# Field names below come from Palmetto's published webhook docs
# (docs.palmetto.com/finance/webhooks/), not guesswork:
#
#   requirementStatusChanged: { accountId, requirementStatusUpdates: [
#     { requirementType, newStatus, previousStatus } ] }
#     newStatus/previousStatus one of: completed, error, inProgress, pending,
#     rejected, resubmitted, submitted. No reason/comment field is documented.
#
#   milestoneStatusChanged: { accountId, milestoneType, newStatus,
#     previousStatus } — newStatus/previousStatus one of: approved,
#     conditionallyApproved, paused, pending, rejected, restarted,
#     resubmitted, submitted. This is the actual approve/reject signal for
#     M0/M1/M2 — milestoneAchieved only means the milestone was *reached*,
#     not that it passed review.
#
#   milestoneAchieved: { accountId, newMilestone, organizationId } —
#     newMilestone one of: noticeToProceed, install, activation (= M0/M1/M2).
#
#   allConsumerTaskEvents (optional, not yet subscribed): { accountId,
#     applicationId, taskId, name, description, type, activityType
#     (contract|requirement|review|stipulation), status
#     (ready|pending|completed|rejected|voided), rejectionReasons: [...],
#     startedAt, completedAt, programType }. This is the only event with an
#     explicit reason field — requirementStatusChanged/milestoneStatusChanged
#     give a status enum but no "why".
# ------------------------
LIGHTREACH_LOG_MAX_CHARS = 31000  # stay under the 32000-char large-textarea limit


def _extract_requirement_updates(body):
    """Returns a list of (requirement_type, status, previous_status, reason)
    tuples — one per entry in requirementStatusChanged's requirementStatusUpdates
    array. requirementCompleted's payload shape isn't documented, so we also
    accept a flatter single-update shape as a fallback."""
    updates = body.get("requirementStatusUpdates")
    if isinstance(updates, list) and updates:
        out = []
        for u in updates:
            if not isinstance(u, dict):
                continue
            req_type = u.get("requirementType") or ""
            status = u.get("newStatus") or ""
            prev_status = u.get("previousStatus") or ""
            reason = u.get("reason") or u.get("comment") or ""
            if req_type:
                out.append((str(req_type), str(status), str(prev_status), str(reason)))
        return out

    # Fallback for requirementCompleted (undocumented shape) or any variant.
    req_type = (
        body.get("requirementType") or body.get("requirementId")
        or body.get("requirementName") or ""
    )
    status = body.get("newStatus") or body.get("status") or ""
    prev_status = body.get("previousStatus") or ""
    reason = body.get("reason") or body.get("comment") or ""
    if not req_type:
        return []
    return [(str(req_type), str(status), str(prev_status), str(reason))]


def _extract_consumer_task_fields(body):
    """allConsumerTaskEvents — the only LightReach event with an explicit
    rejection reason. Only meaningful once that event is subscribed."""
    name = body.get("name") or body.get("description") or body.get("type") or ""
    activity_type = body.get("activityType") or ""
    status = body.get("status") or ""
    reasons = body.get("rejectionReasons")
    reason = "; ".join(str(r) for r in reasons) if isinstance(reasons, list) else ""
    return str(name), str(activity_type), str(status), reason


def _extract_milestone_fields(body):
    """milestoneAchieved uses `newMilestone`; milestoneStatusChanged uses
    `milestoneType`/`newStatus`/`previousStatus`. Neither documents a
    reason field."""
    name = body.get("milestoneType") or body.get("newMilestone") or ""
    status = body.get("newStatus") or ""
    prev_status = body.get("previousStatus") or ""
    return str(name), str(status), str(prev_status)


def _get_install_field(access_token, api_domain, install_id, field_api_name):
    """Fetch a single field's current value from an Install record (for append-only logs)."""
    try:
        resp = requests.get(
            f"{api_domain}/crm/v2/Installs/{install_id}",
            headers={"Authorization": f"Zoho-oauthtoken {access_token}"},
            params={"fields": field_api_name},
        )
        if resp.status_code == 200:
            records = resp.json().get("data", [])
            if records:
                return records[0].get(field_api_name)
    except Exception:
        logger.exception(f"Failed to fetch {field_api_name} for Install id={install_id}")
    return None


def _append_log_entry(current_value, entry_or_entries, max_chars=LIGHTREACH_LOG_MAX_CHARS):
    """Parse an existing JSON-array field value, append one entry or a list of
    entries, and re-serialize — dropping the oldest entries first if the
    result would exceed max_chars."""
    try:
        log = json.loads(current_value) if current_value else []
        if not isinstance(log, list):
            log = []
    except Exception:
        log = []
    if isinstance(entry_or_entries, list):
        log.extend(entry_or_entries)
    else:
        log.append(entry_or_entries)
    serialized = json.dumps(log)
    while len(serialized) > max_chars and log:
        log.pop(0)
        serialized = json.dumps(log)
    return serialized


def _upsert_overrides_materials(proj_id: str, customer: str, materials_actual: float) -> None:
    """
    Write or update the Materials Actual (col J) in the Dashboard Overrides tab for proj_id.
    If a row for proj_id already exists, updates col J in place.
    If not, appends a new row.
    """
    svc = _build_sheets_service()
    if not svc:
        raise RuntimeError("Could not build Sheets service")
    sheets = svc.spreadsheets()

    data = sheets.values().get(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{CASHFLOW_OVERRIDES_TAB}'!A2:N200",
        valueRenderOption="FORMATTED_VALUE",
    ).execute().get("values", [])

    for i, row in enumerate(data):
        if row and str(row[0]).strip() == proj_id:
            # Update col J on existing row (preserve K and L)
            sheets.values().update(
                spreadsheetId=CASHFLOW_SHEET_ID,
                range=f"'{CASHFLOW_OVERRIDES_TAB}'!J{i + 2}",
                valueInputOption="USER_ENTERED",
                body={"values": [[materials_actual]]},
            ).execute()
            logger.info(f"_upsert_overrides_materials: updated row {i+2} for {proj_id} → {materials_actual}")
            return

    # Not found — append new row (cols A:L, K and L blank)
    next_row = len(data) + 2
    sheets.values().update(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{CASHFLOW_OVERRIDES_TAB}'!A{next_row}:L{next_row}",
        valueInputOption="USER_ENTERED",
        body={"values": [[proj_id, customer, "", "", "", "Auto-updated by LightReach directPayEvent", "", "", "", materials_actual, "", ""]]},
    ).execute()
    logger.info(f"_upsert_overrides_materials: appended row {next_row} for {proj_id} → {materials_actual}")


# ------------------------
# Webhook: LightReach (Palmetto) — Contract Signed & Status Events
# ------------------------
@app.post("/webhook/lightreach")
async def lightreach_webhook(request: Request):
    try:
        # Validate Palmetto-generated API key (sent as `apiKey` header)
        expected_key = os.getenv("LIGHTREACH_API_KEY")
        received_key = request.headers.get("apiKey")

        if expected_key and received_key != expected_key:
            logger.warning(
                f"LightReach webhook rejected — invalid apiKey | "
                f"headers={dict(request.headers)}"
            )
            raise HTTPException(status_code=401, detail="Unauthorized")

        body = await request.json()
        logger.info(f"LightReach webhook received | payload={json.dumps(body)}")

        # --- Extract fields from payload (flexible — log raw if structure changes) ---
        event_type = body.get("event") or body.get("eventType") or body.get("type") or "unknown"
        # LightReach's `accountId` is the primary stable identifier on every event.
        # We mirror it onto the Install as LightReach_Account_ID via Aurora's
        # financing.financier.external.consumer_id field.
        account_id = (
            body.get("accountId")
            or body.get("account_id")
            or (body.get("account") or {}).get("id")
        )
        quote_id = (
            body.get("quoteId")
            or body.get("quote_id")
            or (body.get("quote") or {}).get("id")
        )
        contact_id = (
            body.get("contactId")
            or body.get("contact_id")
            or body.get("alchemyContactId")
        )

        customer = body.get("customer") or body.get("homeowner") or body.get("applicant") or {}
        customer_email = (
            body.get("email")
            or customer.get("email")
            or ""
        ).strip().lower()

        signed_at = (
            body.get("signedAt")
            or body.get("signed_at")
            or body.get("contractSignedAt")
            or body.get("timestamp")
        )

        logger.info(
            f"LightReach event | type={event_type} account_id={account_id} "
            f"quote_id={quote_id} contact_id={contact_id} email={customer_email}"
        )

        # --- Find matching Zoho Install ---
        # Primary path: match by LightReach_Account_ID (populated by aurora-zoho-sync
        # from financing.financier.external.consumer_id). This is the steady state.
        # Fallbacks: email, then LightReach_Quote_ID, for installs not yet bootstrapped.
        access_token = get_zoho_access_token()
        if not access_token:
            logger.error("LightReach webhook: failed to obtain Zoho token")
            return {"status": "failed - no zoho token"}

        api_domain = os.getenv("ZOHO_API_DOMAIN")
        headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}

        install_id = None

        if account_id:
            search_url = (
                f"{api_domain}/crm/v2/Installs/search"
                f"?criteria=(LightReach_Account_ID:equals:{quote(account_id, safe='')})"
            )
            search_resp = requests.get(search_url, headers=headers)
            if search_resp.status_code == 200:
                records = search_resp.json().get("data", [])
                if records:
                    install_id = records[0].get("id")

        if not install_id and customer_email:
            search_url = (
                f"{api_domain}/crm/v2/Installs/search"
                f"?criteria=(Primary_Email:equals:{quote(customer_email, safe='')})"
            )
            search_resp = requests.get(search_url, headers=headers)
            if search_resp.status_code == 200:
                records = search_resp.json().get("data", [])
                if records:
                    install_id = records[0].get("id")

        if not install_id and quote_id:
            search_url = (
                f"{api_domain}/crm/v2/Installs/search"
                f"?criteria=(LightReach_Quote_ID:equals:{quote(quote_id, safe='')})"
            )
            search_resp = requests.get(search_url, headers=headers)
            if search_resp.status_code == 200:
                records = search_resp.json().get("data", [])
                if records:
                    install_id = records[0].get("id")

        if not install_id:
            logger.warning(
                f"LightReach webhook: no Install found | "
                f"account_id={account_id} email={customer_email} quote_id={quote_id}"
            )
            return {"status": "logged - no matching install"}

        logger.info(f"LightReach webhook: matched Install id={install_id}")

        # --- Build update fields ---
        timestamp_now = datetime.datetime.now().astimezone().replace(microsecond=0).isoformat()

        update_fields = {
            "id": install_id,
            "LightReach_Finance_Status": event_type,
            "LightReach_Last_Updated": timestamp_now,
            "LightReach_Raw_Payload": json.dumps(body),
        }
        if account_id:
            # Persist the link so future webhooks for this install short-circuit
            # to the LightReach_Account_ID branch above.
            update_fields["LightReach_Account_ID"] = account_id
            update_fields["LightReach_Account_URL"] = f"https://palmetto.finance/accounts/{account_id}"
        if quote_id:
            update_fields["LightReach_Quote_ID"] = quote_id
        if contact_id:
            update_fields["LightReach_Contact_ID"] = contact_id

        # --- Event-specific logic ---
        if event_type == "contractSigned":
            update_fields["LightReach_Contract_Status"] = "contractSigned"
            if signed_at:
                update_fields["LightReach_Contract_Signed_At"] = signed_at

        elif event_type == "applicationStatus":
            status = (
                body.get("status")
                or body.get("applicationStatus")
                or body.get("state")
                or event_type
            )
            update_fields["LightReach_Finance_Status"] = status

        elif event_type == "stipulationAdded":
            stip = body.get("stipulation") or body.get("requirement") or {}
            stip_name = (
                stip.get("name") or stip.get("description") or stip.get("type")
                or body.get("stipulationName") or body.get("stipulationDescription")
                or "Unknown stipulation"
            )
            update_fields["LightReach_Stipulation_Action_Needed"] = True
            update_fields["LightReach_Outstanding_Stipulations"] = stip_name
            logger.info(f"LightReach stipulation added: {stip_name}")

        elif event_type == "allStipulationsCleared":
            update_fields["LightReach_Stipulation_Action_Needed"] = False
            update_fields["LightReach_Outstanding_Stipulations"] = ""

        elif event_type == "stipulationCleared":
            stip = body.get("stipulation") or body.get("requirement") or {}
            stip_name = (
                stip.get("name") or stip.get("description")
                or body.get("stipulationName") or body.get("requirementName") or ""
            )
            if stip_name:
                logger.info(f"LightReach {event_type}: {stip_name}")

        elif event_type in ("requirementCompleted", "requirementStatusChanged"):
            # Per-item (M0/M1/M2 checklist row) status. requirementStatusChanged
            # can report multiple requirements in one call (requirementStatusUpdates
            # array) — no reason/comment field is documented for either event.
            updates = _extract_requirement_updates(body)
            if updates:
                entries = []
                for req_type, status, prev_status, reason in updates:
                    if not status and event_type == "requirementCompleted":
                        status = "completed"
                    logger.info(
                        f"LightReach {event_type}: type={req_type} "
                        f"status={status} prev={prev_status}"
                    )
                    entries.append({
                        "event": event_type,
                        "code": req_type,
                        "name": req_type,
                        "status": status,
                        "previous_status": prev_status,
                        "reason": reason,
                        "at": timestamp_now,
                    })
                current_log = _get_install_field(
                    access_token, api_domain, install_id, "LightReach_RequirementLog"
                )
                update_fields["LightReach_RequirementLog"] = _append_log_entry(current_log, entries)

        elif event_type == "allConsumerTaskEvents":
            # Only meaningful once this event is subscribed in the LightReach
            # webhook admin — it's the only event with an explicit rejection
            # reason. We fold "requirement" activity into the same log as
            # requirementStatusChanged/requirementCompleted; other activity
            # types (contract/review/stipulation) are logged but not persisted,
            # since they're covered by their own dedicated fields already.
            task_name, activity_type, status, reason = _extract_consumer_task_fields(body)
            logger.info(
                f"LightReach consumer task: activity={activity_type} name={task_name} "
                f"status={status} reason={reason}"
            )
            if activity_type == "requirement" and task_name:
                current_log = _get_install_field(
                    access_token, api_domain, install_id, "LightReach_RequirementLog"
                )
                entry = {
                    "event": event_type,
                    "code": task_name,
                    "name": task_name,
                    "status": status,
                    "previous_status": "",
                    "reason": reason,
                    "at": timestamp_now,
                }
                update_fields["LightReach_RequirementLog"] = _append_log_entry(current_log, entry)

        elif event_type in ("milestoneAchieved", "milestoneStatusChanged"):
            # milestoneAchieved just means the milestone was *reached*;
            # milestoneStatusChanged carries the actual approve/reject outcome
            # (newStatus includes "rejected", "conditionallyApproved", etc.).
            # Neither documents a reason field.
            ms_name, ms_status, ms_prev_status = _extract_milestone_fields(body)
            if not ms_status and event_type == "milestoneAchieved":
                ms_status = "achieved"
            logger.info(
                f"LightReach {event_type}: milestone={ms_name} status={ms_status} prev={ms_prev_status}"
            )
            milestone_l = ms_name.lower()
            if (
                "ntp" in milestone_l
                or "noticetoproceed" in milestone_l
                or "notice to proceed" in milestone_l
            ):
                update_fields["LightReach_NTP_Granted_At"] = timestamp_now
                logger.info(f"LightReach NTP granted for Install id={install_id}")

            if ms_name:
                current_log = _get_install_field(
                    access_token, api_domain, install_id, "LightReach_MilestoneLog"
                )
                entry = {
                    "event": event_type,
                    "milestone": ms_name,
                    "status": ms_status,
                    "previous_status": ms_prev_status,
                    "reason": "",
                    "at": timestamp_now,
                }
                update_fields["LightReach_MilestoneLog"] = _append_log_entry(current_log, entry)

        elif event_type == "directPayEvent":
            # Payout events: MATERIALS_INVOICE, INSTALL_APPROVED, DC_HOLDBACK, etc.
            # Try multiple field name patterns since LightReach payload structure is not fully documented.
            pay_event_type = (
                body.get("payoutEvent") or body.get("payEventType") or body.get("eventSubType")
                or body.get("payEvent") or body.get("type") or ""
            ).upper().replace(" ", "_")
            amount_raw = (
                body.get("amount") or body.get("payoutAmount") or body.get("netAmount")
                or (body.get("payout") or {}).get("amount")
            )
            try:
                amount = float(str(amount_raw).replace("$", "").replace(",", "")) if amount_raw is not None else None
            except (ValueError, TypeError):
                amount = None

            logger.info(f"LightReach directPayEvent: pay_event_type={pay_event_type} amount={amount} raw={json.dumps(body)}")

            update_fields["LightReach_Finance_Status"] = f"directPayEvent:{pay_event_type}"

            if pay_event_type == "MATERIALS_INVOICE" and amount is not None and install_id:
                # Look up project_id from Zoho Install so we can update the Overrides tab
                proj_id_resp = requests.get(
                    f"{api_domain}/crm/v2/Installs/{install_id}",
                    headers=headers,
                )
                proj_id = None
                if proj_id_resp.status_code == 200:
                    rec = proj_id_resp.json().get("data", [{}])[0]
                    proj_id = rec.get("Project_ID") or rec.get("Zoho_Project_ID") or rec.get("Name")
                    customer_name = rec.get("Account_Name", {})
                    if isinstance(customer_name, dict):
                        customer_name = customer_name.get("name", "")

                if proj_id:
                    try:
                        _upsert_overrides_materials(proj_id, customer_name or "", abs(amount))
                        logger.info(f"LightReach directPayEvent: wrote materials actual ${abs(amount)} for {proj_id}")
                    except Exception as e:
                        logger.error(f"LightReach directPayEvent: failed to write Overrides tab: {e}")
                else:
                    logger.warning(f"LightReach directPayEvent: could not resolve project_id for install {install_id}")

        update_resp = requests.put(
            f"{api_domain}/crm/v2/Installs",
            headers=headers,
            json={"data": [update_fields]},
        )

        if update_resp.status_code not in [200, 201, 202]:
            logger.error(
                f"LightReach webhook: Install update failed | "
                f"status={update_resp.status_code} | body={update_resp.text}"
            )
            return {"status": "failed - install update error"}

        logger.info(
            f"LightReach webhook: Install id={install_id} updated | "
            f"event={event_type} quote_id={quote_id}"
        )
        return {"status": "processed"}

    except HTTPException:
        raise
    except Exception:
        logger.exception("Unhandled exception in LightReach webhook")
        return {"status": "failed - exception"}


@app.api_route("/webhook/aurora", methods=["GET", "POST"])
async def aurora_webhook(request: Request):
    try:
        # Validate secret
        expected_secret = os.getenv("AURORA_WEBHOOK_SECRET")
        received_secret = request.headers.get("X-Aurora-Webhook-Secret")

        if received_secret != expected_secret:
            raise HTTPException(status_code=401, detail="Unauthorized")

        params = dict(request.query_params)

        project_id = params.get("project_id")
        design_id = params.get("design_id")

        logger.info(f"Webhook received | project_id={project_id} design_id={design_id}")

        if not project_id or not design_id:
            logger.warning("Missing project_id or design_id")
            return {"status": "ignored - missing ids"}

        event_id = f"{project_id[:6]}-{design_id[:6]}"
        logger.info(f"[{event_id}] Processing milestone event")

        # ------------------------
        # Pull Aurora Data
        # ------------------------
        design_response = pull_design(design_id)
        pricing_response = pull_pricing(design_id)
        summary_response = pull_design_summary(design_id)

        logger.info(f"[{event_id}] Design pull status={design_response.status_code}")
        logger.info(f"[{event_id}] Pricing pull status={pricing_response.status_code}")

        if design_response.status_code != 200 or pricing_response.status_code != 200:
            logger.error(f"[{event_id}] Aurora pull failed")
            return {"status": "failed - aurora pull error"}

        design_root = design_response.json()
        design_json = design_root.get("design", design_root)

        pricing_root = pricing_response.json()
        pricing_json = pricing_root.get("pricing", pricing_root)

        summary_json = summary_response.json().get("design", {}) if summary_response.status_code == 200 else {}

        # Extract all pricing/equipment/milestone fields via shared helper
        pricing_fields = extract_pricing_fields(design_json, pricing_json, summary_json)
        system_size_watts = pricing_fields["System_Size_STC_Watts"]
        milestone_name = pricing_fields["Aurora_Milestone"]
        es_upline_discount_ppw = pricing_fields["ES_Upline_Discount_PPW"]
        evp_upline_discount_ppw = pricing_fields["EVP_Upline_Discount_PPW"]

        logger.info(f"[{event_id}] Resolved System Size (Watts)={system_size_watts}")



        # ------------------------
        # Zoho Token
        # ------------------------
        access_token = get_zoho_access_token()
        if not access_token:
            logger.error(f"[{event_id}] Failed to obtain Zoho access token")
            return {"status": "failed - no zoho token"}

        # ------------------------
        # Find Install
        # ------------------------
        install_response = find_install(project_id, access_token)

        if install_response.status_code == 204:
            # 204 = no records found — Install not yet created, graceful skip
            logger.info(
                f"[{event_id}] Install not yet created for project_id={project_id} | "
                f"milestone={milestone_name} | skipping (204)"
            )
            return {"status": "skipped - install not yet created"}

        if install_response.status_code != 200:
            logger.error(
                f"[{event_id}] Install search failed | "
                f"status={install_response.status_code} | "
                f"body={install_response.text}"
            )
            return {"status": "failed - install search error"}

        install_data = install_response.json().get("data")
        if not install_data:
            # Install doesn't exist yet — expected when a milestone fires before the
            # Install record is created in Zoho. The initial sold snapshot is handled
            # by /internal/create-initial-snapshot (triggered on Install creation).
            # Future milestone webhooks will find the install once it exists.
            logger.info(
                f"[{event_id}] Install not yet created for project_id={project_id} | "
                f"milestone={milestone_name} | skipping"
            )
            return {"status": "skipped - install not yet created"}

        install_record = install_data[0]
        install_id = install_record.get("id")

        opportunity = install_record.get("Opportunity")
        deal_id = opportunity.get("id") if opportunity else None

        # Decide what to do with this milestone snapshot:
        #   * "advancing" milestones (sold, installed, permission_to_operate)
        #     should become the install's Active_Snapshot — these reflect
        #     forward progress in the project lifecycle.
        #   * everything else (canceled_*, offer, etc.) just appends to the
        #     install's snapshot related list as historical record without
        #     touching Active_Snapshot.
        # On the *very first* sold milestone we additionally pull LightReach
        # IDs from Aurora's financings (one-time bootstrap). Subsequent
        # promotions don't refresh LightReach fields — the LightReach webhook
        # handler is the authoritative source for those after bootstrap.
        ADVANCING_MILESTONES = {
            "sold",
            "installed",
            "permission_to_operate",
            "permission to operate",
            "pto",
            "permissiontooperate",
        }
        milestone_lc = (milestone_name or "").lower().strip()
        is_advancing = milestone_lc in ADVANCING_MILESTONES

        existing_active_snapshot = install_record.get("Active_Snapshot")
        is_initial_sold = milestone_lc == "sold" and not existing_active_snapshot
        previous_active_snapshot_id = (
            existing_active_snapshot.get("id")
            if isinstance(existing_active_snapshot, dict)
            else None
        )

        # ------------------------
        # Pull Sales Org Redline from Install (Formula Field)
        # ------------------------
        try:
            sales_org_redline_ppw = float(install_record.get("Sales_Org_Redline_PPW") or 0)
        except (TypeError, ValueError):
            sales_org_redline_ppw = 0.0

        # ------------------------
        # Calculate Effective Redline At Sale
        # ------------------------
        redline_at_sale = (
            sales_org_redline_ppw
            + es_upline_discount_ppw
            + evp_upline_discount_ppw
        )

        # ------------------------
        # Snapshot Creation
        # ------------------------
        timestamp_now = datetime.datetime.now().astimezone().replace(microsecond=0).isoformat()

        snapshot_name = f"{project_id[:8]} | {design_id[:8]} | {milestone_name} | {timestamp_now}"

        aurora_design_url = f"https://v2.aurorasolar.com/projects/{project_id}/designs/{design_id}/cad"
        aurora_project_url = f"https://v2.aurorasolar.com/projects/{project_id}/overview/dashboard"

        snapshot_data = {
            "Name": snapshot_name,
            "Aurora_Project_ID": project_id,
            "Aurora_Design_ID": design_id,
            "Webhook_Received_At": timestamp_now,
            "Install": {"id": install_id},
            "Deal": {"id": deal_id} if deal_id else None,
            "Aurora_Design_URL": aurora_design_url,
            "Aurora_Project_URL": aurora_project_url,
            "Sales_Org_Redline_PPW": sales_org_redline_ppw,
            "Redline_At_Sale": redline_at_sale,
            "Processing_Status": "Initial Locked" if is_initial_sold else "Processed",
            "Snapshot_Is_Active": is_advancing,
            **pricing_fields,
        }

        snapshot_create_response = create_snapshot(snapshot_data, access_token)

        if snapshot_create_response.status_code not in [200, 201, 202]:
            logger.error(
                f"[{event_id}] Snapshot creation failed | "
                f"status={snapshot_create_response.status_code} | "
                f"body={snapshot_create_response.text}"
            )
            return {"status": "failed - snapshot creation error"}

        # Handle Zoho's per-record success/failure code in the body.
        try:
            create_resp_json = snapshot_create_response.json()
        except ValueError:
            create_resp_json = {}
        first_record = (create_resp_json.get("data") or [{}])[0]
        if first_record.get("code") and first_record.get("code") != "SUCCESS":
            logger.warning(
                f"[{event_id}] Snapshot creation rejected | "
                f"code={first_record.get('code')} message={first_record.get('message')} "
                f"details={json.dumps(first_record.get('details'))}"
            )
            return {"status": f"failed - snapshot creation: {first_record.get('code')}"}

        snapshot_id = (first_record.get("details") or {}).get("id")

        logger.info(
            f"[{event_id}] Snapshot created successfully | "
            f"status={snapshot_create_response.status_code} snapshot_id={snapshot_id} "
            f"milestone={milestone_lc} is_advancing={is_advancing} "
            f"is_initial_sold={is_initial_sold}"
        )

        # If this milestone advances the project (sold / installed / PTO),
        # promote the new snapshot to active. Also demote the previously-active
        # snapshot so Snapshot_Is_Active is mutually exclusive in practice. On
        # the very first sold, additionally bootstrap LightReach fields.
        if is_advancing and snapshot_id:
            api_domain = os.getenv("ZOHO_API_DOMAIN")
            zoho_headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}

            # Demote the previously-active snapshot, if any and if it's not
            # the one we just created (it isn't — different ID).
            if previous_active_snapshot_id and previous_active_snapshot_id != snapshot_id:
                demote_payload = {
                    "data": [{
                        "id": previous_active_snapshot_id,
                        "Snapshot_Is_Active": False,
                    }]
                }
                demote_resp = requests.put(
                    f"{api_domain}/crm/v2/Aurora_Design_Snapshots",
                    headers=zoho_headers,
                    json=demote_payload,
                )
                if demote_resp.status_code in [200, 201, 202]:
                    logger.info(
                        f"[{event_id}] Previous active snapshot demoted | "
                        f"snapshot_id={previous_active_snapshot_id}"
                    )
                else:
                    logger.warning(
                        f"[{event_id}] Previous active snapshot demote failed | "
                        f"snapshot_id={previous_active_snapshot_id} "
                        f"status={demote_resp.status_code} body={demote_resp.text[:300]}"
                    )

            install_update = {
                "id": install_id,
                "Active_Snapshot": {"id": snapshot_id},
                **aurora_details_from_pricing(pricing_fields),
            }
            # LightReach bootstrap only on the very first sold — subsequent
            # promotions leave LightReach fields alone (they're maintained by
            # the LightReach webhook handler from then on).
            if is_initial_sold:
                lightreach_fields = extract_lightreach_install_fields(design_id)
                install_update.update(lightreach_fields)
            else:
                lightreach_fields = {}

            update_resp = requests.put(
                f"{api_domain}/crm/v2/Installs",
                headers=zoho_headers,
                json={"data": [install_update]},
            )
            if update_resp.status_code not in [200, 201, 202]:
                logger.warning(
                    f"[{event_id}] Install promotion update failed (HTTP) | "
                    f"status={update_resp.status_code} body={update_resp.text[:300]}"
                )
            else:
                ok, code, msg = _zoho_update_ok(update_resp)
                if ok:
                    logger.info(
                        f"[{event_id}] Install promoted with active snapshot | "
                        f"install_id={install_id} milestone={milestone_lc} "
                        f"lightreach_keys={list(lightreach_fields.keys())}"
                    )
                    repair = _verify_and_repair_pricing(
                        install_id, pricing_fields, zoho_headers, api_domain,
                        label=f"[{event_id}] milestone_webhook:"
                    )
                    if repair not in ("ok", "no_pricing_data"):
                        logger.info(
                            f"[{event_id}] pricing verify result={repair} install_id={install_id}"
                        )
                else:
                    logger.warning(
                        f"[{event_id}] Install promotion update rejected by Zoho | "
                        f"install_id={install_id} code={code} message={msg}"
                    )
                    repair = _verify_and_repair_pricing(
                        install_id, pricing_fields, zoho_headers, api_domain,
                        label=f"[{event_id}] milestone_webhook:"
                    )
                    logger.info(
                        f"[{event_id}] pricing repair after rejected update result={repair} install_id={install_id}"
                    )

        return {
            "status": "processed",
            "is_advancing": is_advancing,
            "is_initial_sold": is_initial_sold,
        }
    except Exception:
        logger.exception("Unhandled exception during webhook processing")


# ------------------------
# IC Monitor
# ------------------------

@app.post("/run-ic-monitor")
async def run_ic_monitor_endpoint(background_tasks: BackgroundTasks):
    from ic_monitor import run_ic_monitor
    background_tasks.add_task(run_ic_monitor, get_zoho_access_token)
    return {"status": "ic monitor started"}


@app.post("/run-ic-monitor-single")
async def run_ic_monitor_single_endpoint(request: Request, background_tasks: BackgroundTasks):
    from ic_monitor import run_ic_monitor_single
    body = await request.json()
    install_id = body.get("install_id")
    if not install_id:
        return {"status": "failed", "reason": "missing install_id"}
    lookback_days = body.get("lookback_days")
    background_tasks.add_task(run_ic_monitor_single, install_id, get_zoho_access_token, lookback_days)
    return {"status": "ic monitor single started", "install_id": install_id, "lookback_days": lookback_days}


@app.post("/clean-ic-notes")
async def clean_ic_notes_endpoint(background_tasks: BackgroundTasks):
    from ic_monitor import clean_ic_notes
    background_tasks.add_task(clean_ic_notes, get_zoho_access_token)
    return {"status": "ic note cleanup started"}

# ------------------------
# Commissions Data Endpoint
# ------------------------

@app.post("/commissions")
async def get_commissions(request: Request):
    """
    Accepts: {"project_ids": ["aurora-uuid-1", ...]}
    Returns commission-relevant pricing pulled fresh from Aurora for each project.

    Commission formula:
      base_ppw          = base_price / system_size_watts
      base_commission   = (base_ppw - 2.50) * system_size_watts
      consultant_comm   = consultant_comp_ppw * system_size_watts
      total_commission  = base_commission + consultant_commission
    """
    body = await request.json()
    project_ids = body.get("project_ids") or []
    if not project_ids:
        raise HTTPException(status_code=400, detail="project_ids required")

    tenant_id = os.getenv("AURORA_TENANT_ID")
    BASE_PPW_FLOOR = 2.50
    results = []

    for project_id in project_ids:
        designs_url = f"https://api.aurorasolar.com/tenants/{tenant_id}/projects/{project_id}/designs"
        designs_resp = _aurora_get_with_retry(designs_url)
        if designs_resp.status_code != 200:
            results.append({"project_id": project_id, "error": f"designs fetch failed ({designs_resp.status_code})"})
            continue

        designs = designs_resp.json().get("designs", [])
        if not designs:
            results.append({"project_id": project_id, "error": "no designs found"})
            continue

        def pick_design(designs):
            for ms in ("permission_to_operate", "installed", "sold"):
                matches = [d for d in designs if (d.get("milestone") or {}).get("milestone") == ms]
                if matches:
                    return matches[0]
            return None

        chosen = pick_design(designs)
        if not chosen:
            results.append({"project_id": project_id, "error": "no usable design found (tried PTO, installed, sold)"})
            continue
        design_id = chosen.get("id")

        pricing_resp = pull_pricing(design_id)
        if pricing_resp.status_code != 200:
            results.append({"project_id": project_id, "design_id": design_id, "error": f"pricing fetch failed ({pricing_resp.status_code})"})
            continue

        design_resp = pull_design(design_id)
        summary_resp = pull_design_summary(design_id)
        design_json = design_resp.json() if design_resp.status_code == 200 else {}
        pricing_raw = pricing_resp.json()
        pricing_json = pricing_raw.get("pricing") or pricing_raw
        summary_json = summary_resp.json() if summary_resp.status_code == 200 else {}

        fields = extract_pricing_fields(design_json, pricing_json, summary_json)

        system_size_watts = fields.get("System_Size_STC_Watts") or 0
        base_price = float(fields.get("Base_Price") or 0)
        consultant_comp_ppw = float(fields.get("Consultant_Comp_PPW") or 0)
        referral_payout_ppw = float(fields.get("Referral_Payout_PPW") or 0)
        helio_lead_fee_ppw = float(fields.get("Helio_Lead_Fee_PPW") or 0)
        adder_name_list = fields.get("Adder_Name_List") or ""
        adder_details_raw = fields.get("Adder_Details_JSON") or "[]"
        discounts_total = float(fields.get("Discounts_Total") or 0)
        discount_name_list = fields.get("Discount_Name_List") or ""
        discount_details_raw = fields.get("Discount_Details_JSON") or "[]"

        base_ppw = round(base_price / system_size_watts, 6) if system_size_watts else 0.0
        base_commission = round((base_ppw - BASE_PPW_FLOOR) * system_size_watts, 2) if system_size_watts else 0.0
        consultant_commission = round(consultant_comp_ppw * system_size_watts, 2)
        total_commission = round(base_commission + consultant_commission, 2)

        try:
            adder_details = json.loads(adder_details_raw) if isinstance(adder_details_raw, str) else adder_details_raw
        except (ValueError, TypeError):
            adder_details = []

        try:
            discount_details = json.loads(discount_details_raw) if isinstance(discount_details_raw, str) else discount_details_raw
        except (ValueError, TypeError):
            discount_details = []

        results.append({
            "project_id": project_id,
            "design_id": design_id,
            "system_size_watts": system_size_watts,
            "system_size_kw": round(system_size_watts / 1000, 3) if system_size_watts else 0,
            "base_price": base_price,
            "base_ppw": base_ppw,
            "consultant_comp_ppw": consultant_comp_ppw,
            "referral_payout_ppw": referral_payout_ppw,
            "helio_lead_fee_ppw": helio_lead_fee_ppw,
            "adder_name_list": adder_name_list,
            "adder_details": adder_details,
            "base_commission": base_commission,
            "consultant_commission": consultant_commission,
            "total_commission": total_commission,
            "discounts_total": discounts_total,
            "discount_name_list": discount_name_list,
            "discount_details": discount_details,
        })

    return {"results": results}


# ------------------------
# Debug: Raw Aurora Pricing
# ------------------------

@app.post("/commissions/debug-pricing")
async def debug_pricing(request: Request):
    """Returns raw Aurora pricing JSON for the first design of a project."""
    body = await request.json()
    project_id = body.get("project_id")
    if not project_id:
        raise HTTPException(status_code=400, detail="project_id required")

    tenant_id = os.getenv("AURORA_TENANT_ID")
    designs_url = f"https://api.aurorasolar.com/tenants/{tenant_id}/projects/{project_id}/designs"
    designs_resp = _aurora_get_with_retry(designs_url)
    if designs_resp.status_code != 200:
        return {"error": f"designs fetch failed ({designs_resp.status_code})", "body": designs_resp.text}

    designs = designs_resp.json().get("designs", [])
    if not designs:
        return {"error": "no designs found", "raw": designs_resp.json()}

    def pick_design(designs):
        for ms in ("permission_to_operate", "installed", "sold"):
            matches = [d for d in designs if (d.get("milestone") or {}).get("milestone") == ms]
            if matches:
                return matches[0]
        return None

    chosen = pick_design(designs)
    if not chosen:
        return {"error": "no usable design found (tried PTO, installed, sold)", "designs": [
            {"id": d.get("id"), "milestone": (d.get("milestone") or {}).get("milestone"), "updated_at": d.get("updated_at")}
            for d in designs
        ]}
    design_id = chosen.get("id")

    pricing_resp = pull_pricing(design_id)
    return {
        "design_id": design_id,
        "pricing_status": pricing_resp.status_code,
        "pricing_keys": list(pricing_resp.json().keys()) if pricing_resp.status_code == 200 else None,
        "pricing_raw": pricing_resp.json() if pricing_resp.status_code == 200 else pricing_resp.text,
    }


@app.post("/commissions/debug-commission")
async def debug_commission(request: Request):
    """Returns computed commission + subcontractor data for a given Aurora project UUID."""
    body = await request.json()
    aurora_project_id = body.get("aurora_project_id")
    if not aurora_project_id:
        raise HTTPException(status_code=400, detail="aurora_project_id required")
    try:
        data = _get_commission_data_for_project(aurora_project_id)
        return data
    except Exception as e:
        return {"error": str(e)}


# ============================================================================
# Commission Run — Automated Sheet Output
# ============================================================================
#
# POST /commissions/run
#   Pulls all Zoho Installs with an Aurora_Project_ID created on or after
#   a cutoff date (default 2026-01-01), fetches fresh pricing from Aurora
#   for the sold design on each project, calculates commissions, and writes
#   a new tab to the master commission Google Sheet with live formulas.
#
# POST /webhook/zoho/project-intake
#   Triggered by a Zoho blueprint when a project moves to Project Intake.
#   Runs the same logic for that single project and appends a tab.
#
# Master sheet ID (create once, tabs accumulate per run):
COMMISSION_SHEET_ID = "1JUXFXJJFOpbzNAnl-UH1bN_HIoYvFQtbnuwSFYA8L5I"

# Impersonate this user when writing to Sheets (must be in the same Google Workspace).
SHEETS_IMPERSONATE_EMAIL = "hdohnert@helio.solar"

COMMISSION_PPW_FLOOR = 2.50


_SHEETS_SERVICE_CACHE = None

def _build_sheets_service():
    """
    Build a Sheets API v4 client using the service account directly (no impersonation).
    The sheet must be shared with the service account email as Editor.
    Cached as a module-level singleton to avoid rebuilding the discovery document
    (~50MB overhead) on every request.
    """
    global _SHEETS_SERVICE_CACHE
    if _SHEETS_SERVICE_CACHE is not None:
        return _SHEETS_SERVICE_CACHE
    raw = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON")
    if not raw:
        logger.error("GOOGLE_SERVICE_ACCOUNT_JSON env var is missing")
        return None
    try:
        info = json.loads(raw)
    except ValueError:
        logger.exception("GOOGLE_SERVICE_ACCOUNT_JSON is not valid JSON")
        return None
    creds = service_account.Credentials.from_service_account_info(
        info,
        scopes=["https://www.googleapis.com/auth/spreadsheets"],
    )
    _SHEETS_SERVICE_CACHE = _reuse_sheets_resources(
        build("sheets", "v4", credentials=creds, cache_discovery=False)
    )
    return _SHEETS_SERVICE_CACHE


def _reuse_sheets_resources(svc):
    """
    Make svc.spreadsheets() and svc.spreadsheets().values() return the same
    object every time. googleapiclient otherwise rebuilds the whole Sheets
    client on each call, several MB apiece that isn't handed back to the OS.
    The canvass sync plus the nightly update_pipeline make 100+ such calls,
    enough to run the 512MB instance out of memory (found 2026-12-27).
    """
    spreadsheets = svc.spreadsheets()
    values = spreadsheets.values()
    spreadsheets.values = lambda: values
    svc.spreadsheets = lambda: spreadsheets
    return svc


def _fetch_all_commission_projects(cutoff_date: str = "2026-01-01") -> list[dict]:
    """
    Pull all Zoho Installs with an Aurora_Project_ID created on or after
    cutoff_date. Returns list of dicts with keys: customer, project_id,
    zoho_record_id, aurora_project_id, rep, stage.
    """
    token = get_zoho_access_token()
    if not token:
        return []
    api_domain = os.getenv("ZOHO_API_DOMAIN")
    headers = {"Authorization": f"Zoho-oauthtoken {token}"}

    fields = "Name,Project_ID,Aurora_Project_ID,Sales_Representative,Owner,Project_Stage,Project_Created_Date,Commissions_Paid,Commissions_Fully_Paid,Substantial_Completion,Anticipated_Substantial_Completion_Date,Lending_Status"

    criteria = f"(Project_Created_Date:greater_equal:{cutoff_date})"
    results = []
    page = 1
    while True:
        url = (
            f"{api_domain}/crm/v7/Installs/search"
            f"?criteria={criteria}&fields={fields}&page={page}&per_page=200"
        )
        resp = requests.get(url, headers=headers)
        if resp.status_code != 200:
            logger.error(f"_fetch_all_commission_projects: Zoho fetch failed status={resp.status_code} body={resp.text[:200]}")
            break
        data = resp.json().get("data") or []
        for r in data:
            aurora_id = (r.get("Aurora_Project_ID") or "").strip()
            if not aurora_id:
                continue
            stage = (r.get("Project_Stage") or "").strip()
            # Skip cancelled/lost — on-hold projects are kept and routed to On Hold tab
            if stage.lower() in ("cancelled", "canceled", "lost"):
                continue
            owner_obj = r.get("Owner")
            owner_name = (owner_obj.get("name") or "").strip() if isinstance(owner_obj, dict) else ""
            rep_obj = r.get("Sales_Representative")
            rep_name = (rep_obj.get("name") or "").strip() if isinstance(rep_obj, dict) else (rep_obj or "").strip()
            # Determine install date: actual SC > anticipated > stage-based projection
            actual_sc = (r.get("Substantial_Completion") or "").strip()
            anticipated = (r.get("Anticipated_Substantial_Completion_Date") or "").strip()
            if actual_sc:
                install_date = actual_sc
                install_date_type = "Actual"
            elif anticipated:
                install_date = anticipated
                install_date_type = "Projected"
            elif stage in CASHFLOW_STAGE_DAYS_TO_SC:
                days = CASHFLOW_STAGE_DAYS_TO_SC[stage]
                install_date = (datetime.date.today() + datetime.timedelta(days=days)).isoformat()
                install_date_type = "Projected"
            else:
                install_date = ""
                install_date_type = ""
            results.append({
                "customer": (r.get("Name") or "").strip(),
                "project_id": (r.get("Project_ID") or "").strip(),
                "zoho_record_id": r.get("id") or "",
                "aurora_project_id": aurora_id,
                "rep": rep_name,
                "owner": owner_name,
                "stage": stage,
                "created_date": (r.get("Project_Created_Date") or "").strip(),
                "commissions_paid": r.get("Commissions_Paid") or "",
                "fully_paid": bool(r.get("Commissions_Fully_Paid")),
                "install_date": install_date,
                "install_date_type": install_date_type,
                "finance_type": _classify_finance_type(r.get("Lending_Status") or ""),
            })
        info = resp.json().get("info") or {}
        if not info.get("more_records"):
            break
        page += 1
        if page > 50:
            break
    return results


# ── Adder cost classification (2026-09-18, revised after the live dry-run) ──
# Explicit name -> classification map. SUBCONTRACTOR is real cash out the
# door to an outside vendor; INTERNAL is in-house crew labor / markup / a
# cost tracked elsewhere, with no separate subcontractor cash outflow here.
# Anything not listed here is UNKNOWN and must be surfaced for review --
# never silently assumed either way. Confirmed with Harry 2026-09-18; see
# CLAUDE.md "Subcontractor cost classification".
#
# The first version of this table used exact matches for everything except
# trenching. A live dry-run against all 49 active Installs (2026-09-18)
# showed that was too narrow: most B. LABOR: / C. ELECTRICAL: internal items
# carry a per-project pricing/detail suffix in the real Aurora catalog that
# CLAUDE.md's shorthand names didn't include (e.g. "B. LABOR: High Pitch"
# is actually stored as "B. LABOR: High Pitch (Over 33-Deg)"), and there are
# three entire "A." adder categories -- A. EQUIP:, A - Consultant Comp,
# A - INSURANCE: -- that hadn't been discussed at all. Prefix matching
# (below) covers the confirmed-varying names; exact matching stays for
# names confirmed to never vary.
_SUBCONTRACTOR_ADDER_NAMES = {
    "d. misc: tree removal / trimming",
}
# Prefixes for subcontractor items whose full name varies per project.
# Roof Replacement: Harry 2026-09-18 -- ALL variants, including "INTERNAL HGC
# ROOFING" (that name is misleading -- HGC is still an outside roofing sub,
# not an in-house crew; the deny-list this classifier replaced had this one
# wrong, not just incomplete).
# Trenching: Harry confirmed EVERY B. LABOR: *Trenching* variant, 2026-09-18.
# Critter Guard: Harry 2026-09-18 -- an exception carved out of the otherwise-
# internal "A. EQUIP:" bucket below because it's "an expense I need to
# track" (this classifier's subcontractor_total is the only mechanism that
# surfaces a dollar figure in the sheet; internal items are simply excluded).
# NOTE: prefix membership here is never used to infer a classification for a
# name that doesn't literally match one of these -- most other "D. MISC:" and
# "A. EQUIP:" items are internal (see below); the prefix is only a way to
# cover known name variants of an already-confirmed subcontractor item.
_SUBCONTRACTOR_ADDER_PREFIXES = (
    "d. misc: roof replacement (",
    "a. equip: critter guard",
)


def _is_trenching(n: str) -> bool:
    return n.startswith("b. labor:") and "trenching" in n


_INTERNAL_ADDER_NAMES = {
    "d. misc: custom electrical work needed",
    "d. misc: removal of existing pv system",
}
# Prefixes for internal items whose full name varies per project (confirmed
# empirically 2026-09-18 against live data -- see the long comment above).
_INTERNAL_ADDER_PREFIXES = (
    "b. labor: ground mount (>6kw)",
    "b. labor: ev charger level 2",
    "b. labor: high pitch",
    "b. labor: high roof",
    "b. labor: ballasted flat roof",
    "b. labor: over 3 arrays",
    "b. labor: small system upcharge",
    "b. labor: relocate roof vent pipe",
    "c. electrical: 200a main service",
    "c. electrical: 125a main panel replacement",
    "c. electrical: 200a main panel replacement",
    "c. electrical: 200a span smart panel",
    "c. electrical: lumin smart load management",
    "c. electrical: lumin smart load mangement",  # real typo in Aurora's own catalog, confirmed 2026-09-18
    # Equipment upcharges (Harry 2026-09-18): additional amount charged above
    # the sales rep's standard adder when the equipment costs more than the
    # standard -- not a subcontractor cost, and not meaningful for
    # forecasting ("will not give you the correct numbers"). Critter Guard
    # is carved out above as the one tracked exception.
    "a. equip:",
    # Sales/consultant compensation (Harry didn't call this one out by name;
    # classified internal by the same logic already applied to "A - Referral
    # Payout", which this codebase already excludes from subcontractor_total
    # entirely -- neither is a cost to an outside sub performing physical
    # work. Flagged in CLAUDE.md as an inference to confirm, not a
    # Harry-confirmed exact match.)
    "a - consultant comp",
    # Insurance/warranty products, e.g. SolarInsure (Harry 2026-09-18): cash-
    # job only, already captured in the cashflow file as payable after the
    # final milestone payment. Ignore entirely here.
    "a - insurance:",
)


def classify_adder(name: str) -> str:
    """Returns 'subcontractor', 'internal', or 'unknown'. A name only ever
    matches by exact string or by one of the confirmed-varying prefixes
    above -- a genuine near-miss (a typo, a brand-new adder name) must fall
    through to 'unknown' and get reviewed, not get silently misclassified."""
    n = (name or "").strip().lower()
    if not n:
        return "unknown"
    if n in _SUBCONTRACTOR_ADDER_NAMES or _is_trenching(n):
        return "subcontractor"
    if any(n.startswith(p) for p in _SUBCONTRACTOR_ADDER_PREFIXES):
        return "subcontractor"
    if n in _INTERNAL_ADDER_NAMES:
        return "internal"
    if any(n.startswith(p) for p in _INTERNAL_ADDER_PREFIXES):
        return "internal"
    return "unknown"


def _get_commission_data_for_project(aurora_project_id: str) -> dict:
    """
    Pull fresh pricing from Aurora for the sold design on a project.
    Returns a flat dict of commission fields, or {"error": "..."} on failure.
    """
    tenant_id = os.getenv("AURORA_TENANT_ID")
    designs_url = f"https://api.aurorasolar.com/tenants/{tenant_id}/projects/{aurora_project_id}/designs"
    designs_resp = _aurora_get_with_retry(designs_url)
    if designs_resp.status_code != 200:
        designs_resp.close()
        return {"error": f"designs fetch failed ({designs_resp.status_code})"}

    designs_data = designs_resp.json()
    designs_resp.close()
    designs = designs_data.get("designs", [])
    def get_base_price_for_design(design_id: str) -> float:
        r = pull_pricing(design_id)
        if r.status_code != 200:
            r.close()
            return 0.0
        raw = r.json()
        r.close()
        pj = raw.get("pricing") or raw
        for item in pj.get("system_price_breakdown", []):
            if item.get("item_type") == "base_price":
                return float(item.get("item_price") or 0)
        return 0.0

    chosen = None
    for ms in ("permission_to_operate", "installed", "sold"):
        matches = [d for d in designs if (d.get("milestone") or {}).get("milestone") == ms]
        if not matches:
            continue
        candidate = matches[0]
        bp = get_base_price_for_design(candidate["id"])
        if bp > 0:
            chosen = candidate
            break

    if not chosen:
        return {"error": "no usable design found (tried PTO, installed, sold — all had $0 base price)"}

    design_id = chosen.get("id")
    pricing_resp = pull_pricing(design_id)
    if pricing_resp.status_code != 200:
        pricing_resp.close()
        return {"error": f"pricing fetch failed ({pricing_resp.status_code})"}

    pricing_raw = pricing_resp.json()
    pricing_resp.close()
    pricing_json = pricing_raw.get("pricing") or pricing_raw

    # design_json and summary_json are not needed for commission/cashflow calculations —
    # all required fields (system size, pricing, adders) come from pricing_json alone.
    fields = extract_pricing_fields({}, pricing_json, {})

    system_size_watts = fields.get("System_Size_STC_Watts") or 0
    base_price = float(fields.get("Base_Price") or 0)
    consultant_comp_ppw = float(fields.get("Consultant_Comp_PPW") or 0)
    referral_payout_ppw = float(fields.get("Referral_Payout_PPW") or 0)
    helio_lead_fee_ppw = float(fields.get("Helio_Lead_Fee_PPW") or 0)
    adder_name_list = fields.get("Adder_Name_List") or ""

    # Flat referral/subcontractor amounts from adder_details
    adder_details_raw = fields.get("Adder_Details_JSON") or "[]"
    try:
        adder_details = json.loads(adder_details_raw) if isinstance(adder_details_raw, str) else adder_details_raw
    except (ValueError, TypeError):
        adder_details = []

    # Classification via classify_adder() (see that function's docstring and
    # CLAUDE.md "Subcontractor cost classification") -- covers all adder
    # prefixes (A./B. LABOR:/C. ELECTRICAL:/D. MISC:), not just D. MISC:.
    # unknown_adders is never silently dropped -- surfaced in the return dict
    # and logged, so a genuinely new adder name gets reviewed instead of
    # defaulting either way.
    referral_flat = 0.0
    subcontractor_total = 0.0
    subcontractor_notes = []
    unknown_adders = []
    for adder in adder_details:
        name = (adder.get("name") or "").strip()
        total = float(adder.get("total") or 0)
        if name == "A - Referral Payout":
            referral_flat += total
            continue
        if not name or total <= 0:
            continue
        cls = classify_adder(name)
        if cls == "subcontractor":
            subcontractor_total += total
            subcontractor_notes.append(f"{name} ${total:,.2f}")
        elif cls == "unknown":
            unknown_adders.append(f"{name} (${total:,.2f})")

    if unknown_adders:
        logger.warning(
            f"_get_commission_data_for_project: unrecognized adder name(s) on "
            f"project {aurora_project_id} -- not classified either way, needs "
            f"review: {unknown_adders}"
        )

    final_system_price = float(fields.get("Final_System_Price") or 0)

    design_milestone = (chosen.get("milestone") or {}).get("milestone", "")
    milestone_label = {"permission_to_operate": "PTO", "installed": "Installed", "sold": "Sold"}.get(design_milestone, design_milestone)

    return {
        "design_id": design_id,
        "design_milestone": milestone_label,
        "system_size_watts": system_size_watts,
        "base_price": base_price,
        "final_system_price": final_system_price,
        "consultant_comp_ppw": consultant_comp_ppw,
        "referral_payout_ppw": referral_payout_ppw,
        "referral_flat": referral_flat,
        "helio_lead_fee_ppw": helio_lead_fee_ppw,
        "adder_name_list": adder_name_list,
        "subcontractor_total": subcontractor_total,
        "subcontractor_notes": " | ".join(subcontractor_notes) if subcontractor_notes else "",
        "unknown_adders": unknown_adders,
        "adder_details": adder_details,  # additive -- lets a caller reclassify without re-fetching Aurora
    }


def _write_commission_tab(svc, tab_name: str, rows: list[dict]) -> None:
    """
    Add a new tab to COMMISSION_SHEET_ID with:
      Aurora Data (A-P), Fred's Input blanks (Q-U), Pay formulas (V-Y), Links (Z-AA).
    Below the data: total row, Fred's Input Validation, Rep Summary (SUMIF so
    rep-name edits propagate), Job Breakout by Deal (cell refs so row edits propagate).
    """
    sheets = svc.spreadsheets()
    valid_rows = [r for r in rows if "error" not in r]
    N = len(valid_rows)

    # ── 1. Create tab ────────────────────────────────────────────────────────
    existing = sheets.get(spreadsheetId=COMMISSION_SHEET_ID).execute()
    for s in existing.get("sheets", []):
        if s["properties"]["title"] == tab_name:
            sheets.batchUpdate(
                spreadsheetId=COMMISSION_SHEET_ID,
                body={"requests": [{"deleteSheet": {"sheetId": s["properties"]["sheetId"]}}]}
            ).execute()
            break
    resp = sheets.batchUpdate(
        spreadsheetId=COMMISSION_SHEET_ID,
        body={"requests": [{"addSheet": {"properties": {"title": tab_name}}}]}
    ).execute()
    sheet_id = resp["replies"][0]["addSheet"]["properties"]["sheetId"]

    zoho_base = "https://crm.zoho.com/crm/heliosolar/tab/CustomModule6/"
    aurora_base = "https://v2.aurorasolar.com/projects/"
    pay_label = _payroll_friday_label()

    # ── 2. Section header (row 1) + column headers (row 2) + data (rows 3..2+N) ──
    section_row = (
        ["Aurora Data"] + [""] * 15 +
        ["Fred's Input"] + [""] * 3 +
        [f"Pay on Week of {pay_label}"] + [""] * 4 +
        [""] * 2
    )
    col_headers = [
        "Customer", "Install Owner (ES)", "Sales Rep", "EVP",
        "Project ID", "Aurora Project ID",
        "System Size (W)", "System Size (kW)",
        "Base Price ($)", "Base Price Per Watt ($/W)", "PPW Floor",
        "Base PPW - Floor", "Base Commission = (Base PPW - Floor) × Size (W)",
        "Consultant Comp PPW ($/W)", "Consultant Commissions", "Total Comp on Deal",
        "ES Payout ($)", "EVP Payout ($)", "SR Payout ($)", "Fred's Total", "Run %",
        "ES Payout", "SR Payout", "EVP Payout", "Total Payout",
        "Zoho Link", "Aurora Link",
    ]

    data_value_rows = [section_row, col_headers]
    for i, row in enumerate(valid_rows, start=3):
        r = str(i)
        d = row["data"]
        zoho_id = row.get("zoho_record_id", "")
        aurora_id = row.get("aurora_project_id", "")
        zoho_link = f'=HYPERLINK("{zoho_base}{zoho_id}","Zoho")' if zoho_id else ""
        aurora_link = f'=HYPERLINK("{aurora_base}{aurora_id}","Aurora")' if aurora_id else ""
        data_value_rows.append([
            row.get("customer", ""),          # A
            row.get("owner", ""),             # B  Install Owner (ES)
            row.get("rep", ""),               # C  Sales Rep
            "Fred Stevens",                   # D  EVP
            row.get("project_id", ""),        # E
            aurora_id,                        # F
            d["system_size_watts"],           # G
            f"=G{r}/1000",                    # H  kW
            d["base_price"],                  # I
            f"=IFERROR(I{r}/G{r},0)",         # J  Base PPW
            COMMISSION_PPW_FLOOR,             # K  floor
            f"=J{r}-K{r}",                    # L  margin
            f"=L{r}*G{r}",                    # M  base commission
            d["consultant_comp_ppw"],         # N  consultant PPW
            f"=N{r}*G{r}",                    # O  consultant commission
            f"=M{r}+O{r}",                    # P  total comp
            "",                               # Q  ES Payout $ (Fred fills in)
            "",                               # R  EVP Payout $ (Fred fills in)
            "",                               # S  SR Payout $ (Fred fills in)
            f"=Q{r}+R{r}+S{r}",              # T  Fred's Total
            "",                               # U  Run % (Fred fills in)
            f"=Q{r}",                         # V  ES Payout
            f"=S{r}",                         # W  SR Payout
            f"=R{r}",                         # X  EVP Payout
            f"=V{r}+W{r}+X{r}",              # Y  Total Payout
            zoho_link,                        # Z
            aurora_link,                      # AA
        ])

    last_data = 2 + N   # last data row (1-indexed)

    data_value_rows.append([""] * 27)   # empty row N+3
    data_value_rows.append([            # total row N+4
        "Total", "", "", "", "", "",
        f"=SUM(G3:G{last_data})", f"=SUM(H3:H{last_data})", f"=SUM(I3:I{last_data})",
        "", "", "",
        f"=SUM(M3:M{last_data})", "",
        f"=SUM(O3:O{last_data})", f"=SUM(P3:P{last_data})",
        f"=SUM(Q3:Q{last_data})", f"=SUM(R3:R{last_data})", f"=SUM(S3:S{last_data})", "", "",
        f"=SUM(V3:V{last_data})", f"=SUM(W3:W{last_data})",
        f"=SUM(X3:X{last_data})", f"=SUM(Y3:Y{last_data})",
        "", "",
    ])

    sheets.values().update(
        spreadsheetId=COMMISSION_SHEET_ID,
        range=f"'{tab_name}'!A1",
        valueInputOption="USER_ENTERED",
        body={"values": data_value_rows},
    ).execute()

    # ── 3. Fred's Input Validation (row N+7 onward) ─────────────────────────
    val_header = N + 7
    val_data_start = N + 9

    val_rows = [
        ["Fred's Input Validation"],
        ["Job", "Fred's Total", "Should Equal", "Difference", "Status"],
    ]
    for i in range(N):
        dr = i + 3
        vr = val_data_start + i
        val_rows.append([
            f"=A{dr}",
            f"=T{dr}",
            f"=P{dr}*U{dr}",
            f"=B{vr}-C{vr}",
            f'=IF(ABS(B{vr}-C{vr})<5,"\u2713 Balanced","\u26a0 Check amounts")',
        ])

    sheets.values().update(
        spreadsheetId=COMMISSION_SHEET_ID,
        range=f"'{tab_name}'!A{val_header}",
        valueInputOption="USER_ENTERED",
        body={"values": val_rows},
    ).execute()

    # ── 4. Rep Summary (row 2N+11 onward) — SUMIF so rep-name edits propagate ─
    rep_hdr = 2 * N + 11
    rep_data_start = 2 * N + 12

    seen_reps: set = set()
    all_reps: list = []
    for row in valid_rows:
        for name in [row.get("owner", ""), row.get("rep", ""), "Fred Stevens"]:
            if name and name not in seen_reps:
                seen_reps.add(name)
                all_reps.append(name)
    R = len(all_reps)

    rep_rows = [["Rep", "ES Payout", "Sales Rep Payout", "EVP Payout", "Deductions", "Total"]]
    for i, rep in enumerate(all_reps):
        rr = rep_data_start + i
        rep_rows.append([
            rep,
            f"=SUMIF(B$3:B${last_data},A{rr},V$3:V${last_data})",
            f"=SUMIF(C$3:C${last_data},A{rr},W$3:W${last_data})",
            f"=SUMIF(D$3:D${last_data},A{rr},X$3:X${last_data})",
            "",
            f"=SUM(B{rr}:D{rr})-E{rr}",
        ])
    rep_total = rep_data_start + R
    rep_rows.append([
        "Total",
        f"=SUM(B{rep_data_start}:B{rep_total - 1})",
        f"=SUM(C{rep_data_start}:C{rep_total - 1})",
        f"=SUM(D{rep_data_start}:D{rep_total - 1})",
        f"=SUM(E{rep_data_start}:E{rep_total - 1})",
        f"=SUM(F{rep_data_start}:F{rep_total - 1})",
    ])

    sheets.values().update(
        spreadsheetId=COMMISSION_SHEET_ID,
        range=f"'{tab_name}'!A{rep_hdr}",
        valueInputOption="USER_ENTERED",
        body={"values": rep_rows},
    ).execute()

    # ── 5. Job Breakout by Deal — cell refs so row edits propagate ───────────
    brk_hdr = rep_total + 2
    brk_data_start = brk_hdr + 2
    brk_last = brk_data_start + N - 1

    brk_rows = [
        ["Job Breakout by Deal"],
        ["Job", "Run %", "ES", "ES Payout", "Sales Rep", "SR Payout", "EVP", "EVP Payout", "Total"],
    ]
    for i in range(N):
        dr = i + 3
        brk_rows.append([
            f"=A{dr}", f"=U{dr}", f"=B{dr}", f"=V{dr}",
            f"=C{dr}", f"=W{dr}", f"=D{dr}", f"=X{dr}", f"=Y{dr}",
        ])
    brk_rows.append([
        "Total", "",
        "", f"=SUM(D{brk_data_start}:D{brk_last})",
        "", f"=SUM(F{brk_data_start}:F{brk_last})",
        "", f"=SUM(H{brk_data_start}:H{brk_last})",
        f"=SUM(I{brk_data_start}:I{brk_last})",
    ])

    sheets.values().update(
        spreadsheetId=COMMISSION_SHEET_ID,
        range=f"'{tab_name}'!A{brk_hdr}",
        valueInputOption="USER_ENTERED",
        body={"values": brk_rows},
    ).execute()

    # ── 6. Formatting ─────────────────────────────────────────────────────────
    dark_bg = {"red": 0.12, "green": 0.12, "blue": 0.15}
    grey_bg = {"red": 0.85, "green": 0.85, "blue": 0.85}
    alt_bg  = {"red": 0.95, "green": 0.95, "blue": 0.95}
    white_t = {"red": 1.0, "green": 1.0, "blue": 1.0}
    bold_tf = {"bold": True}
    dollar_nf = {"type": "CURRENCY", "pattern": '"$"#,##0.00'}
    pct_nf    = {"type": "PERCENT", "pattern": "0%"}

    def _fmt(r0, r1, c0, c1, bg=None, fg=None, text_fmt=None, num_fmt=None):
        uf, fields = {}, []
        if bg:
            uf["backgroundColor"] = bg; fields.append("userEnteredFormat.backgroundColor")
        if fg or text_fmt:
            tf = {}
            if fg: tf["foregroundColor"] = fg
            if text_fmt: tf.update(text_fmt)
            uf["textFormat"] = tf; fields.append("userEnteredFormat.textFormat")
        if num_fmt:
            uf["numberFormat"] = num_fmt; fields.append("userEnteredFormat.numberFormat")
        if not fields:
            return None
        return {"repeatCell": {
            "range": {"sheetId": sheet_id,
                      "startRowIndex": r0, "endRowIndex": r1,
                      "startColumnIndex": c0, "endColumnIndex": c1},
            "cell": {"userEnteredFormat": uf},
            "fields": ",".join(fields),
        }}

    fmt_reqs = []
    # Section header row 1: dark bg, white bold
    fmt_reqs.append(_fmt(0, 1, 0, 27, bg=dark_bg, fg=white_t, text_fmt=bold_tf))
    # Col header row 2: grey bg, bold
    fmt_reqs.append(_fmt(1, 2, 0, 27, bg=grey_bg, text_fmt=bold_tf))
    # Freeze rows 1-2
    fmt_reqs.append({
        "updateSheetProperties": {
            "properties": {"sheetId": sheet_id, "gridProperties": {"frozenRowCount": 2}},
            "fields": "gridProperties.frozenRowCount",
        }
    })
    # Total row N+4: bold
    fmt_reqs.append(_fmt(N + 3, N + 4, 0, 27, text_fmt=bold_tf))
    # Dollar format data + total rows: I(8), J(9), K(10), L(11), M(12), N(13), O(14),
    #   P(15), Q(16), R(17), S(18), V(21), W(22), X(23), Y(24)
    for col in [8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 21, 22, 23, 24]:
        fmt_reqs.append(_fmt(2, N + 5, col, col + 1, num_fmt=dollar_nf))
    # Percent format U(20)
    fmt_reqs.append(_fmt(2, N + 5, 20, 21, num_fmt=pct_nf))

    # Fred's Input Validation header / col-header rows
    v0 = val_header - 1
    fmt_reqs.append(_fmt(v0, v0 + 1, 0, 5, bg=dark_bg, fg=white_t, text_fmt=bold_tf))
    fmt_reqs.append(_fmt(v0 + 1, v0 + 2, 0, 5, bg=grey_bg, text_fmt=bold_tf))

    # Rep Summary header and total rows
    rh0 = rep_hdr - 1
    fmt_reqs.append(_fmt(rh0, rh0 + 1, 0, 6, bg=dark_bg, fg=white_t, text_fmt=bold_tf))
    fmt_reqs.append(_fmt(rep_total - 1, rep_total, 0, 6, text_fmt=bold_tf))
    for col in [1, 2, 3, 5]:
        fmt_reqs.append(_fmt(rep_data_start - 1, rep_total, col, col + 1, num_fmt=dollar_nf))

    # Job Breakout header, col-header, data, total
    bh0 = brk_hdr - 1
    fmt_reqs.append(_fmt(bh0, bh0 + 1, 0, 9, bg=dark_bg, fg=white_t, text_fmt=bold_tf))
    fmt_reqs.append(_fmt(bh0 + 1, bh0 + 2, 0, 9, bg=grey_bg, text_fmt=bold_tf))
    for i in range(N):
        if i % 2 == 1:
            fmt_reqs.append(_fmt(brk_data_start - 1 + i, brk_data_start + i, 0, 9, bg=alt_bg))
    fmt_reqs.append(_fmt(brk_last, brk_last + 1, 0, 9, bg=dark_bg, fg=white_t, text_fmt=bold_tf))
    for col in [3, 5, 7, 8]:
        fmt_reqs.append(_fmt(brk_data_start - 1, brk_last + 1, col, col + 1, num_fmt=dollar_nf))
    fmt_reqs.append(_fmt(brk_data_start - 1, brk_last, 1, 2, num_fmt=pct_nf))

    sheets.batchUpdate(
        spreadsheetId=COMMISSION_SHEET_ID,
        body={"requests": [r for r in fmt_reqs if r is not None]}
    ).execute()
    logger.info(
        f"_write_commission_tab: {N} rows -> '{tab_name}' "
        f"(val@{val_header}, reps@{rep_hdr}, breakout@{brk_hdr})"
    )

def _run_commission_batch(projects: list[dict], tab_name: str) -> dict:
    """Core logic: fetch Aurora data for each project and write to Sheets."""
    svc = _build_sheets_service()
    if not svc:
        return {"status": "failed", "reason": "could not build Sheets service"}

    rows = []
    for p in projects:
        logger.info(f"commission_batch: fetching {p['aurora_project_id']} ({p['customer']})")
        data = _get_commission_data_for_project(p["aurora_project_id"])
        if "error" in data:
            rows.append({**p, "error": data["error"]})
        else:
            rows.append({**p, "data": data})

    succeeded = [r for r in rows if "error" not in r]
    failed = [r for r in rows if "error" in r]
    _write_commission_tab(svc, tab_name, succeeded)
    return {"status": "ok", "tab": tab_name, "succeeded": len(succeeded), "failed": len(failed),
            "failed_projects": [{"project_id": r.get("project_id"), "error": r.get("error")} for r in failed]}


def _run_commission_batch_task(cutoff: str, tab_name: str) -> None:
    """Background task body for /commissions/run."""
    try:
        projects = _fetch_all_commission_projects(cutoff_date=cutoff)
        if not projects:
            logger.warning(f"commission_run_task: no projects found for cutoff={cutoff}")
            return
        logger.info(f"commission_run_task: found {len(projects)} projects, writing tab '{tab_name}'")
        result = _run_commission_batch(projects, tab_name)
        logger.info(f"commission_run_task: done | {result}")
    except Exception:
        logger.exception(f"commission_run_task: unhandled exception for tab '{tab_name}'")


@app.post("/commissions/run")
async def commissions_run(request: Request):
    """
    On-demand / backfill. Runs synchronously — may be slow for large batches.
    Pulls all Zoho projects with an Aurora ID created since cutoff_date,
    fetches Aurora pricing for the sold design, and writes a new tab.
    Body (optional): {"cutoff_date": "2026-01-01"}
    """
    try:
        body = await request.json()
    except Exception:
        body = {}
    cutoff = (body.get("cutoff_date") or "2026-01-01") if isinstance(body, dict) else "2026-01-01"
    tab_name = f"Payroll {_payroll_friday_label()}"
    projects = _fetch_all_commission_projects(cutoff_date=cutoff)
    if not projects:
        return {"status": "no projects found", "cutoff_date": cutoff}
    try:
        result = _run_commission_batch(projects, tab_name)
        result["project_count"] = len(projects)
        result["cutoff_date"] = cutoff
        return result
    except Exception as e:
        import traceback
        return {"error": str(e), "traceback": traceback.format_exc(), "project_count": len(projects)}


@app.post("/commissions/run-sync")
async def commissions_run_sync(request: Request):
    """Synchronous commission run for debugging — returns full result. Slow."""
    try:
        body = await request.json()
    except Exception:
        body = {}
    cutoff = (body.get("cutoff_date") or "2026-06-01") if isinstance(body, dict) else "2026-06-01"
    tab_name = f"Payroll {_payroll_friday_label()}"
    projects = _fetch_all_commission_projects(cutoff_date=cutoff)
    if not projects:
        return {"status": "no projects found", "cutoff_date": cutoff}
    try:
        result = _run_commission_batch(projects, tab_name)
        result["project_count"] = len(projects)
        return result
    except Exception as e:
        import traceback
        return {"error": str(e), "traceback": traceback.format_exc(), "project_count": len(projects)}


@app.post("/webhook/zoho/project-intake")
async def project_intake_webhook(request: Request):
    """
    Triggered by Zoho blueprint when a project moves to Project Intake.
    Expected body: {"install_id": "...", "project_id": "PROJ-XXXX", "customer": "..."}
    """
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON body")

    install_id = body.get("install_id") or ""
    project_id = body.get("project_id") or ""
    customer = body.get("customer") or ""

    # Look up Aurora Project ID, owner, and rep from Zoho if not provided
    aurora_project_id = body.get("aurora_project_id") or ""
    owner = body.get("owner") or ""
    rep = body.get("rep") or ""
    if (not aurora_project_id or not owner) and install_id:
        token = get_zoho_access_token()
        api_domain = os.getenv("ZOHO_API_DOMAIN")
        r = requests.get(
            f"{api_domain}/crm/v2/Installs/{install_id}?fields=Aurora_Project_ID,Name,Project_ID,Sales_Representative,Owner,Project_Stage",
            headers={"Authorization": f"Zoho-oauthtoken {token}"},
        )
        if r.status_code == 200:
            rec = (r.json().get("data") or [{}])[0]
            aurora_project_id = aurora_project_id or (rec.get("Aurora_Project_ID") or "").strip()
            if not customer:
                customer = (rec.get("Name") or "").strip()
            if not project_id:
                project_id = (rec.get("Project_ID") or "").strip()
            if not rep:
                rep_obj = rec.get("Sales_Representative")
                rep = (rep_obj.get("name") or "").strip() if isinstance(rep_obj, dict) else (rep_obj or "").strip()
            if not owner:
                owner_obj = rec.get("Owner")
                owner = (owner_obj.get("name") or "").strip() if isinstance(owner_obj, dict) else ""

    if not aurora_project_id:
        logger.warning(f"project_intake_webhook: no Aurora Project ID for install_id={install_id}")
        return {"status": "skipped - no Aurora Project ID"}

    project = {
        "customer": customer,
        "project_id": project_id,
        "zoho_record_id": install_id,
        "aurora_project_id": aurora_project_id,
        "rep": rep,
        "owner": owner,
        "stage": "Project Intake",
    }

    tab_name = f"{customer} — Project Intake"
    result = _run_commission_batch([project], tab_name)
    return result


@app.get("/debug/zoho-users")
async def debug_zoho_users():
    token = get_zoho_access_token()
    if not token:
        return {"error": "no token"}
    resp = requests.get(
        "https://www.zohoapis.com/crm/v2/users?type=AllUsers",
        headers={"Authorization": f"Zoho-oauthtoken {token}"},
    )
    users = resp.json().get("users", [])
    return [{"name": u.get("full_name"), "id": u.get("id"), "email": u.get("email")} for u in users]


@app.get("/commissions/debug-zoho")
async def debug_zoho():
    """Quick diagnostic: test Zoho token and list endpoint."""
    # Show what env vars are present (masked)
    client_id = os.getenv("ZOHO_CLIENT_ID")
    client_secret = os.getenv("ZOHO_CLIENT_SECRET")
    refresh_token = os.getenv("ZOHO_REFRESH_TOKEN")
    api_domain = os.getenv("ZOHO_API_DOMAIN")
    env_check = {
        "ZOHO_CLIENT_ID": "set" if client_id else "MISSING",
        "ZOHO_CLIENT_SECRET": "set" if client_secret else "MISSING",
        "ZOHO_REFRESH_TOKEN": "set" if refresh_token else "MISSING",
        "ZOHO_API_DOMAIN": api_domain or "MISSING",
    }

    # Try token exchange directly and show raw response
    token_resp = requests.post("https://accounts.zoho.com/oauth/v2/token", data={
        "grant_type": "refresh_token",
        "client_id": client_id,
        "client_secret": client_secret,
        "refresh_token": refresh_token,
    })
    token_body = token_resp.json()
    token = token_body.get("access_token")
    if not token:
        return {"env": env_check, "token_status": token_resp.status_code, "token_error": token_body}

    url = f"{api_domain}/crm/v7/Installs/search?criteria=(Project_Created_Date:greater_equal:2026-01-01)&fields=Name,Project_ID,Aurora_Project_ID&per_page=3"
    resp = requests.get(url, headers={"Authorization": f"Zoho-oauthtoken {token}"})
    return {"env": env_check, "token": "ok", "search_status": resp.status_code, "body": resp.json()}


@app.get("/commissions/check-zoho-fields")
async def check_zoho_fields():
    """List commission-related fields on the Installs module."""
    token = get_zoho_access_token()
    if not token:
        return {"error": "no token"}
    api_domain = os.getenv("ZOHO_API_DOMAIN")
    resp = requests.get(
        f"{api_domain}/crm/v2/settings/fields?module=Installs",
        headers={"Authorization": f"Zoho-oauthtoken {token}"},
    )
    if resp.status_code != 200:
        return {"error": f"status {resp.status_code}", "body": resp.text[:500]}
    fields = resp.json().get("fields", [])
    commission_fields = [
        {"api_name": f["api_name"], "display_label": f["display_label"], "data_type": f["data_type"]}
        for f in fields
        if any(kw in f["api_name"].lower() for kw in ("commission", "paid", "remaining"))
    ]
    return {"commission_fields": commission_fields, "total_fields": len(fields)}


@app.get("/commissions/debug-sheets")
async def debug_sheets():
    """Write one test row to the master sheet and return any error."""
    try:
        svc = _build_sheets_service()
        if not svc:
            return {"error": "could not build sheets service - check GOOGLE_SERVICE_ACCOUNT_JSON"}

        sheets = svc.spreadsheets()

        # Try adding a test tab
        tab_name = "DEBUG TEST"
        try:
            add_resp = sheets.batchUpdate(
                spreadsheetId=COMMISSION_SHEET_ID,
                body={"requests": [{"addSheet": {"properties": {"title": tab_name}}}]}
            ).execute()
            sheet_id = add_resp["replies"][0]["addSheet"]["properties"]["sheetId"]
        except Exception as e:
            return {"error": f"addSheet failed: {e}"}

        # Try writing a test value
        try:
            sheets.values().update(
                spreadsheetId=COMMISSION_SHEET_ID,
                range=f"'{tab_name}'!A1",
                valueInputOption="USER_ENTERED",
                body={"values": [["Hello", "=1+1", "=A1&\" world\""]]},
            ).execute()
        except Exception as e:
            return {"sheet_id": sheet_id, "error": f"values.update failed: {e}"}

        return {"status": "ok", "tab": tab_name, "sheet_id": sheet_id}
    except Exception as e:
        return {"error": f"unexpected: {e}"}


@app.get("/commissions/lookup-reps")
async def lookup_reps(project_ids: str = ""):
    """Return sales rep names for a comma-separated list of Zoho project IDs."""
    pids = [p.strip() for p in project_ids.split(",") if p.strip()]
    if not pids:
        return {"error": "pass ?project_ids=PROJ-1,PROJ-2"}
    token = get_zoho_access_token()
    if not token:
        return {"error": "could not get Zoho token"}
    api_domain = os.getenv("ZOHO_API_DOMAIN")
    headers = {"Authorization": f"Zoho-oauthtoken {token}"}
    results = {}
    for pid in pids:
        url = f"{api_domain}/crm/v7/Installs/search?criteria=(Project_ID:equals:{pid})&fields=Project_ID,Sales_Representative,Owner"
        resp = requests.get(url, headers=headers)
        if resp.status_code == 200:
            records = resp.json().get("data", [])
            if records:
                rep = records[0].get("Sales_Representative")
                owner = records[0].get("Owner")
                results[pid] = {
                    "rep": rep.get("name", "") if isinstance(rep, dict) else (rep or ""),
                    "owner": owner.get("name", "") if isinstance(owner, dict) else (owner or ""),
                }
            else:
                results[pid] = {"error": "not found"}
        else:
            results[pid] = {"error": f"status {resp.status_code}"}
    return results


@app.post("/commissions/sync-to-zoho")
async def sync_commissions_to_zoho():
    """
    Scan all Payroll tabs on both sheets, calculate paid/remaining amounts
    per project from Aurora pricing, and write back to Zoho:
      - Commissions_Paid  → percentage paid (80 at install, 100 when fully paid)
      - Commission_Remaining → dollar amount still owed
      - Commissions_Fully_Paid → true when all tranches paid
    """
    try:
        svc = _build_sheets_service()
        if not svc:
            return {"status": "error", "reason": "could not build Sheets service"}

        token = get_zoho_access_token()
        if not token:
            return {"status": "error", "reason": "could not get Zoho token"}

        api_domain = os.getenv("ZOHO_API_DOMAIN")
        zoho_headers = {
            "Authorization": f"Zoho-oauthtoken {token}",
            "Content-Type": "application/json",
        }

        # Scan both sheets for paid tranches
        main_paid = _scan_paid_tranches(svc, COMMISSION_SHEET_ID)
        doug_paid = _scan_paid_tranches(svc, DOUG_SHEET_ID)
        all_paid = {**main_paid}
        for pid, tranches in doug_paid.items():
            all_paid.setdefault(pid, set()).update(tranches)

        if not all_paid:
            return {"status": "ok", "updated": 0, "message": "no paid projects found"}

        # Fetch Aurora pricing for each paid project to get dollar amounts
        # We need Zoho record IDs — fetch from Zoho by project ID
        projects = _fetch_all_commission_projects(cutoff_date="2025-01-01")
        proj_map = {p["project_id"]: p for p in projects}

        updated = []
        errors = []

        for pid, tranches in all_paid.items():
            project = proj_map.get(pid)
            if not project:
                errors.append({"project_id": pid, "error": "not found in Zoho fetch"})
                continue

            # Get commission total from Aurora
            aurora_data = _get_commission_data_for_project(project["aurora_project_id"])
            gc.collect()
            if "error" in aurora_data:
                errors.append({"project_id": pid, "error": aurora_data["error"]})
                continue

            sw = aurora_data.get("system_size_watts", 0) or 0
            bp = aurora_data.get("base_price", 0) or 0
            bppw = bp / sw if sw else 0
            bpf = max(bppw - 2.50, 0)
            bc = bpf * sw
            cppw = aurora_data.get("consultant_comp_ppw", 0) or 0
            cc = cppw * sw
            total_commission = round(bc + cc, 2)

            # Determine how much has been paid based on tranches
            has_80  = any("80"  in t for t in tranches)
            has_20  = any("20"  in t for t in tranches)
            has_100 = any("100" in t for t in tranches)
            ft = project.get("finance_type", "").upper()

            if "CASH" in ft or "SE" in ft:
                paid_amt = total_commission if (has_100 or has_20) else 0.0
                fully_paid = paid_amt >= total_commission
            else:
                # LR: 80% at install, 20% at activation
                if has_20:
                    paid_amt = total_commission
                    fully_paid = True
                elif has_80:
                    paid_amt = round(total_commission * 0.80, 2)
                    fully_paid = False
                else:
                    paid_amt = 0.0
                    fully_paid = False

            remaining = round(max(total_commission - paid_amt, 0), 2)

            # Update Zoho
            zoho_id = project.get("zoho_record_id")
            if not zoho_id:
                errors.append({"project_id": pid, "error": "no Zoho record ID"})
                continue

            if "CASH" in ft or "SE" in ft:
                pct_paid = 100 if fully_paid else 0
            else:
                pct_paid = 100 if fully_paid else (80 if has_80 else 0)

            payload = {"data": [{
                "Commission_Paid_Amount": paid_amt,
                "Commission_Remaining": remaining,
                "Commissions_Fully_Paid": fully_paid,
                "Commissions_Paid": pct_paid,
            }], "trigger": []}
            resp = requests.put(
                f"{api_domain}/crm/v7/Installs/{zoho_id}",
                headers=zoho_headers,
                json=payload,
            )
            if resp.status_code in (200, 201):
                updated.append({"project_id": pid, "paid": paid_amt, "remaining": remaining, "fully_paid": fully_paid})
            else:
                errors.append({"project_id": pid, "error": f"Zoho update failed ({resp.status_code}): {resp.text[:200]}"})

        return {
            "status": "ok",
            "updated": len(updated),
            "projects": updated,
            "errors": errors,
        }
    except Exception as e:
        logger.exception("sync_commissions_to_zoho failed")
        return {"status": "error", "reason": str(e)}


@app.get("/commissions/debug-run")
async def debug_run():
    """Synchronous single-project commission run — surfaces errors directly."""
    try:
        # Use Frank Fazzino as the test project
        project = {
            "customer": "Frank Fazzino",
            "project_id": "PROJ-1606",
            "zoho_record_id": "",
            "aurora_project_id": "644ce760-a6d4-43e8-a9e0-04d02400dc76",
            "rep": "Erik Williams",
            "owner": "Fred Stevens",
            "stage": "Test",
        }
        data = _get_commission_data_for_project(project["aurora_project_id"])
        if "error" in data:
            return {"step": "aurora_fetch", "error": data["error"]}

        svc = _build_sheets_service()
        if not svc:
            return {"step": "sheets_service", "error": "could not build service"}

        tab_name = "DEBUG RUN"
        try:
            _write_commission_tab(svc, tab_name, [{**project, "data": data}])
        except Exception as e:
            return {"step": "write_tab", "error": str(e), "aurora_data": data}

        return {"status": "ok", "tab": tab_name, "aurora_data": data}
    except Exception as e:
        return {"error": f"unexpected: {e}"}


# ============================================================================
# Commissions Pipeline Tab — rebuild on demand
# ============================================================================

DOUG_SHEET_ID = "1eDbMfrWzhOv9sS0yrhoOKSEsPg_dkXHIeqfSm_KqNLQ"

DOUG_TIFFANY_EMAILS = {"tiffany.v@myheliosolar.com", "douglas.h@gohelioenergy.com"}

def _is_doug_tiffany(project: dict) -> bool:
    owner = (project.get("owner") or "").lower()
    rep   = (project.get("rep")   or "").lower()
    return (
        "hoffman" in owner or "doug" in owner or
        "vilayphonh" in owner or "tiffany" in owner or
        "hoffman" in rep or "doug" in rep or
        "vilayphonh" in rep or "tiffany" in rep
    )

def _scan_paid_tranches(svc, sheet_id: str) -> dict:
    """Return {project_id: set of run-pct strings} from all Payroll tabs.
    Dynamically finds Project ID and Run % columns from the header row."""
    meta = svc.spreadsheets().get(spreadsheetId=sheet_id).execute()
    paid = {}
    for s in meta["sheets"]:
        title = s["properties"]["title"]
        if not title.startswith("Payroll"):
            continue
        result = svc.spreadsheets().values().get(
            spreadsheetId=sheet_id, range=f"'{title}'!A1:Z100"
        ).execute()
        rows = result.get("values", [])
        # Find header row (first row containing "Project ID")
        pid_col = pct_col = None
        data_start = 2
        for hi, hrow in enumerate(rows[:4]):
            for ci, cell in enumerate(hrow):
                cv = str(cell).strip().lower()
                if cv == "project id":
                    pid_col = ci
                if "run %" in cv or cv == "run%":
                    pct_col = ci
            if pid_col is not None:
                data_start = hi + 1
                break
        if pid_col is None:
            pid_col, pct_col = 4, 20  # fallback to main-sheet defaults
        for row in rows[data_start:]:
            if len(row) <= pid_col:
                continue
            pid = str(row[pid_col]).strip()
            pct = str(row[pct_col]).strip() if pct_col is not None and len(row) > pct_col else ""
            if pid.startswith("PROJ-") and pct:
                paid.setdefault(pid, set()).add(pct)
    return paid

def _commission_status(pid: str, finance_type: str, paid_map: dict, fully_paid_zoho: bool = False) -> str:
    if fully_paid_zoho:
        return "Commission Paid ✓"
    tranches = paid_map.get(pid, set())
    if not tranches:
        return ""
    has_80  = any("80"  in t for t in tranches)
    has_20  = any("20"  in t for t in tranches)
    has_100 = any("100" in t for t in tranches)
    ft = str(finance_type).upper()
    if "CASH" in ft or "SE" in ft:
        return "Commission Paid ✓" if (has_100 or has_20) else ""
    if has_20:
        return "Commission Paid ✓"
    if has_80:
        return "Install Comm Paid ✓"
    return ""

def _build_pipeline_rows(projects: list[dict], paid_map: dict) -> list[list]:
    """Build data rows for the Pipeline tab from a list of commission projects."""
    tenant_id = os.getenv("AURORA_TENANT_ID", "")
    rows = []
    for p in projects:
        pid        = p.get("project_id", "")
        aurora_id  = p.get("aurora_project_id", "")
        zoho_id    = p.get("zoho_record_id", "")
        rep        = p.get("rep", "")
        stage      = p.get("stage", "")
        ft         = p.get("finance_type", "")
        install_dt = p.get("install_date", "")
        date_type  = p.get("install_date_type", "")
        data       = p.get("data", {})

        zoho_url   = (f'=HYPERLINK("https://crm.zoho.com/crm/heliosolar/tab/CustomModule6/{zoho_id}","Zoho ↗")'
                      if zoho_id else "")
        design_id  = data.get("design_id", "")
        aurora_url = (f'=HYPERLINK("https://v2.aurorasolar.com/projects/{aurora_id}/designs/{design_id}/cad","Aurora ↗")'
                      if aurora_id and design_id else "")
        milestone  = data.get("design_milestone", "")

        if "error" in data:
            rows.append([p.get("customer", ""), pid, ft, rep, stage, install_dt, date_type,
                         "", "", "", "", "", "", "", "", f"ERROR: {data['error']}",
                         "", zoho_url, aurora_url])
            continue

        sw   = data.get("system_size_watts", 0) or 0
        skw  = round(sw / 1000, 3) if sw else ""
        bp   = data.get("base_price", 0) or 0
        bppw = round(bp / sw, 4) if sw else ""
        floor_val = 2.50
        bpf  = round(bppw - floor_val, 4) if bppw else ""
        bc   = round(bpf * sw, 2) if bpf and sw else ""
        cppw = data.get("consultant_comp_ppw", 0) or 0
        cc   = round(cppw * sw, 2) if cppw and sw else ""
        tc   = round((bc or 0) + (cc or 0), 2)

        status = _commission_status(pid, ft, paid_map, fully_paid_zoho=bool(p.get("fully_paid")))

        rows.append([
            p.get("customer", ""), pid, ft, rep, stage, install_dt, date_type,
            sw, skw, bp, bppw, floor_val, bpf, bc, cppw, cc, tc,
            status, milestone, zoho_url, aurora_url,
        ])
    return rows

def _read_pipeline_statuses(svc, sheet_id: str, title: str = "Pipeline") -> dict:
    """Read {project_id: commission_status} from current pipeline tab before refresh."""
    try:
        result = svc.spreadsheets().values().get(
            spreadsheetId=sheet_id,
            range=f"'{title}'!A1:R300",
            valueRenderOption="FORMATTED_VALUE",
        ).execute()
        statuses = {}
        for row in result.get("values", [])[2:]:  # skip title + header rows
            proj_id = row[1] if len(row) > 1 else ""
            status = row[17] if len(row) > 17 else ""
            if proj_id and status:
                statuses[proj_id] = status
        return statuses
    except Exception:
        return {}


def _read_paid_project_ids(svc, sheet_id: str) -> set:
    """Read all project IDs currently in the Paid tab so they survive a refresh."""
    try:
        result = svc.spreadsheets().values().get(
            spreadsheetId=sheet_id,
            range="Paid!B1:B300",
            valueRenderOption="FORMATTED_VALUE",
        ).execute()
        return {row[0] for row in result.get("values", [])[2:] if row and row[0].startswith("PROJ-")}
    except Exception:
        return set()


def _write_pipeline_tab(svc, sheet_id: str, rows: list[list], title: str = "Pipeline") -> None:
    """Create or replace a Pipeline tab in the given sheet."""
    # Ensure tab exists
    meta = svc.spreadsheets().get(spreadsheetId=sheet_id).execute()
    existing = {s["properties"]["title"]: s["properties"]["sheetId"] for s in meta["sheets"]}

    requests = []
    if title in existing:
        requests.append({"deleteSheet": {"sheetId": existing[title]}})
    requests.append({"addSheet": {"properties": {"title": title, "index": 0}}})
    svc.spreadsheets().batchUpdate(spreadsheetId=sheet_id, body={"requests": requests}).execute()

    headers = [
        "Customer", "Project ID", "Finance Type", "Sales Rep", "Stage",
        "Install Date", "Actual / Projected",
        "System (W)", "System (kW)",
        "Base Price ($)", "Base PPW ($/W)", "PPW Floor", "Base PPW − Floor", "Base Commission",
        "Consultant PPW", "Consultant Commission", "Total Commission",
        "Commission Status", "Design Used", "Zoho Record", "Aurora Design",
    ]

    all_rows = [["Commission Pipeline — updated automatically"], headers] + rows
    svc.spreadsheets().values().update(
        spreadsheetId=sheet_id,
        range=f"'{title}'!A1",
        valueInputOption="USER_ENTERED",
        body={"values": all_rows},
    ).execute()

    # Get real sheetId after recreation
    meta2 = svc.spreadsheets().get(spreadsheetId=sheet_id).execute()
    tab_id = next(s["properties"]["sheetId"] for s in meta2["sheets"] if s["properties"]["title"] == title)

    fmt_reqs = []
    # Title row merge + bold
    fmt_reqs.append({"mergeCells": {
        "range": {"sheetId": tab_id, "startRowIndex": 0, "endRowIndex": 1,
                  "startColumnIndex": 0, "endColumnIndex": len(headers)},
        "mergeType": "MERGE_ALL",
    }})
    fmt_reqs.append({"repeatCell": {
        "range": {"sheetId": tab_id, "startRowIndex": 0, "endRowIndex": 2,
                  "startColumnIndex": 0, "endColumnIndex": len(headers)},
        "cell": {"userEnteredFormat": {"textFormat": {"bold": True}}},
        "fields": "userEnteredFormat.textFormat.bold",
    }})
    # Freeze first two rows
    fmt_reqs.append({"updateSheetProperties": {
        "properties": {"sheetId": tab_id, "gridProperties": {"frozenRowCount": 2}},
        "fields": "gridProperties.frozenRowCount",
    }})
    # Color status rows — status is at fixed index 17 (Commission Status column)
    STATUS_COL = 17
    for i, row in enumerate(rows):
        status = row[STATUS_COL] if len(row) > STATUS_COL else ""
        if not status:
            continue
        color = ({"red": 0.85, "green": 0.93, "blue": 0.83} if status == "Commission Paid ✓"
                 else {"red": 1.0, "green": 0.95, "blue": 0.6})
        fmt_reqs.append({"repeatCell": {
            "range": {"sheetId": tab_id, "startRowIndex": i + 2, "endRowIndex": i + 3,
                      "startColumnIndex": 0, "endColumnIndex": len(headers)},
            "cell": {"userEnteredFormat": {"backgroundColor": color}},
            "fields": "userEnteredFormat.backgroundColor",
        }})

    svc.spreadsheets().batchUpdate(spreadsheetId=sheet_id, body={"requests": fmt_reqs}).execute()


@app.post("/commissions/update-pipeline")
async def update_pipeline():
    """
    Rebuild the Pipeline tab on both the main commissions sheet and Doug's sheet.
    Pulls all active pipeline projects from Zoho, fetches Aurora pricing (PTO → installed → sold),
    and auto-marks paid status by scanning existing Payroll tabs.
    Returns counts of projects written and any errors.
    """
    try:
        svc = _build_sheets_service()
        if not svc:
            return {"status": "error", "reason": "could not build Sheets service"}

        projects = _fetch_all_commission_projects(cutoff_date="2026-01-01")
        if not projects:
            return {"status": "error", "reason": "no projects returned from Zoho"}

        # Separate Doug/Tiffany
        main_projects = [p for p in projects if not _is_doug_tiffany(p)]
        doug_projects  = [p for p in projects if _is_doug_tiffany(p)]
        del projects  # free the unsplit list immediately
        gc.collect()

        errors = []
        STATUS_COL = 17
        PROJ_ID_COL = 1

        # Read existing manual statuses before any writes so they survive the refresh
        main_existing_statuses = _read_pipeline_statuses(svc, COMMISSION_SHEET_ID, "Pipeline")
        doug_existing_statuses = _read_pipeline_statuses(svc, DOUG_SHEET_ID, "Pipeline")

        # ── Main sheet: fetch Aurora data one project at a time, free after use ──
        main_paid = _scan_paid_tranches(svc, COMMISSION_SHEET_ID)
        for p in main_projects:
            p["data"] = _get_commission_data_for_project(p["aurora_project_id"])
            if "error" in p["data"]:
                errors.append({"project_id": p["project_id"], "error": p["data"]["error"]})
            gc.collect()
        main_all_rows = _build_pipeline_rows(main_projects, main_paid)
        del main_projects, main_paid
        gc.collect()
        # Restore any custom statuses that the auto-scanner didn't set
        for r in main_all_rows:
            proj_id = r[PROJ_ID_COL] if len(r) > PROJ_ID_COL else ""
            if proj_id and not r[STATUS_COL] and proj_id in main_existing_statuses:
                r[STATUS_COL] = main_existing_statuses[proj_id]
        # Split: active vs fully paid vs on-hold
        main_on_hold = [r for r in main_all_rows if (r[4] if len(r) > 4 else "").lower() == "on hold"]
        main_active = [r for r in main_all_rows if r[STATUS_COL] != "Commission Paid ✓" and (r[4] if len(r) > 4 else "").lower() != "on hold"]
        main_paid_rows = [r for r in main_all_rows if r[STATUS_COL] == "Commission Paid ✓"]
        del main_all_rows
        _write_pipeline_tab(svc, COMMISSION_SHEET_ID, main_active, "Pipeline")
        _write_pipeline_tab(svc, COMMISSION_SHEET_ID, main_paid_rows, "Paid")
        _write_pipeline_tab(svc, COMMISSION_SHEET_ID, main_on_hold, "On Hold")
        main_count = len(main_active)
        del main_active, main_paid_rows, main_on_hold
        gc.collect()

        # ── Doug's sheet: same pattern ──
        doug_paid = _scan_paid_tranches(svc, DOUG_SHEET_ID)
        for p in doug_projects:
            p["data"] = _get_commission_data_for_project(p["aurora_project_id"])
            if "error" in p["data"]:
                errors.append({"project_id": p["project_id"], "error": p["data"]["error"]})
            gc.collect()
        doug_all_rows = _build_pipeline_rows(doug_projects, doug_paid)
        del doug_projects, doug_paid
        gc.collect()
        # Restore any custom statuses that the auto-scanner didn't set
        for r in doug_all_rows:
            proj_id = r[PROJ_ID_COL] if len(r) > PROJ_ID_COL else ""
            if proj_id and not r[STATUS_COL] and proj_id in doug_existing_statuses:
                r[STATUS_COL] = doug_existing_statuses[proj_id]
        doug_on_hold = [r for r in doug_all_rows if (r[4] if len(r) > 4 else "").lower() == "on hold"]
        doug_active = [r for r in doug_all_rows if r[STATUS_COL] != "Commission Paid ✓" and (r[4] if len(r) > 4 else "").lower() != "on hold"]
        doug_paid_rows = [r for r in doug_all_rows if r[STATUS_COL] == "Commission Paid ✓"]
        del doug_all_rows
        _write_pipeline_tab(svc, DOUG_SHEET_ID, doug_active, "Pipeline")
        _write_pipeline_tab(svc, DOUG_SHEET_ID, doug_paid_rows, "Paid")
        _write_pipeline_tab(svc, DOUG_SHEET_ID, doug_on_hold, "On Hold")
        doug_count = len(doug_active)
        del doug_active, doug_paid_rows, doug_on_hold
        gc.collect()

        # Sync paid amounts back to Zoho automatically
        zoho_sync = await sync_commissions_to_zoho()
        zoho_updated = zoho_sync.get("updated", 0)
        zoho_errors = zoho_sync.get("errors", [])

        # The nightly run has no caller to read the return value, so log it.
        logger.info(
            f"update_pipeline finished | main_rows={main_count} doug_rows={doug_count} "
            f"zoho_status={zoho_sync.get('status')} zoho_synced={zoho_updated} "
            f"project_errors={len(errors)} zoho_errors={len(zoho_errors)}"
        )
        return {
            "status": "ok",
            "main_sheet_rows": main_count,
            "doug_sheet_rows": doug_count,
            "errors": errors,
            "zoho_synced": zoho_updated,
            "zoho_errors": zoho_errors,
        }
    except Exception as e:
        logger.exception("update_pipeline failed")
        return {"status": "error", "reason": str(e)}


# ============================================================================
# Cash Flow Run — Automated Pipeline Sheet Output
# ============================================================================
#
# POST /cashflow/run
#   Pulls all Zoho Installs that are installed (have Substantial_Completion date
#   OR are in Energized/PTO/Inspection/Project Closeout stage), created on or
#   after a cutoff date. Fetches Aurora pricing/subcontractor data, calculates
#   payment dates and amounts by finance type, and writes a Pipeline tab to
#   the cash flow Google Sheet.
#
CASHFLOW_SHEET_ID = "1ktCKriA4W97Cxy-bubTD2zSP8W1X8fP52BLXvElkp5g"
DASHBOARD_SHEET_ID = CASHFLOW_SHEET_ID  # same file — all tabs live together
CASHFLOW_MATERIALS_PPW = 1.26  # LR materials estimate $/W
CASHFLOW_LR_WARRANTY = 250.00  # LR warranty deduction from 20% final
CASHFLOW_LR_HOLDBACK_PPW = 0.20        # LR DC holdback: $0.20/W for projects created on/after 2026-03-06
CASHFLOW_LR_HOLDBACK_PPW_LEGACY = 0.05 # $0.05/W for projects created before 2026-03-06
CASHFLOW_LR_HOLDBACK_CUTOFF = "2026-03-06"

def _lr_holdback_ppw(created_date_str: str) -> float:
    """Return the correct holdback $/W based on project creation date."""
    if created_date_str and created_date_str < CASHFLOW_LR_HOLDBACK_CUTOFF:
        return CASHFLOW_LR_HOLDBACK_PPW_LEGACY
    return CASHFLOW_LR_HOLDBACK_PPW

CASHFLOW_INSTALLED_STAGES = {
    "Energized", "PTO", "Inspection", "Witness Test / PTO"
}

CASHFLOW_CT_GREEN_PPW = 0.25  # $0.25/W cost owed to CT Green Estates at final payment

# Lending statuses that indicate all payments have been received — exclude from cash flow
CASHFLOW_FULLY_PAID_STATUSES = {
    "Cash - paid in full",
    "CF - Phase 2 Funded",
    "SG - PTO Package Paid",
    "SE- Final 1/3 Payment Funded",
    "LR - Fully Paid",
}

# LR statuses where the 80% draw has already been received — show only 20% final
CASHFLOW_LR_DRAW_PAID_STATUSES = {
    "LR - Install Package Paid",
    "LR - Activation Package Submitted",
    "Cash - 20PCT deposit paid",
}

# LR status where both M1 and M2 are received — show only DC holdback
CASHFLOW_LR_ACTIVATION_PAID_STATUSES = {
    "LR - Activation Package Paid",
}

CASHFLOW_CASH_PROGRESS_PAID_STATUSES = {
    "Cash - 60PCT paid",
}

CASHFLOW_PIPELINE_STAGES = {
    "Sales Ops Review", "Project Intake", "Site Survey", "Engineering", "Plan Review",
    "Interconnection", "Permitting", "Procurement & Scheduling",
    "Active Installation",
}

# Days remaining to Substantial Completion from each pipeline stage (sequential model)
CASHFLOW_STAGE_DAYS_TO_SC = {
    "Sales Ops Review": 47,
    "Project Intake": 45,
    "Site Survey": 43,
    "Engineering": 40,
    "Plan Review": 38,
    "Interconnection": 38,
    "Permitting": 22,
    "Procurement & Scheduling": 12,
    "Active Installation": 5,
    "Inspection": 2,
    "Witness Test / PTO": 2,
}


def _classify_finance_type(lending_status: str) -> str:
    s = (lending_status or "").strip().upper()
    if s.startswith("LR"):
        return "LR"
    if s.startswith("CASH"):
        return "CASH"
    if s.startswith("CF"):
        return "CF"
    if s in ("SG", "SO") or s.startswith("SG"):
        return "SG"
    if s in ("SE", "SMART E LOAN", "SMART E", "SMART E-LOAN") or s.startswith("SE"):
        return "SE"
    return s or "UNKNOWN"


def _next_monday_on_or_after(d: datetime.date) -> datetime.date:
    """Return d if already Monday, else the next Monday."""
    days = (7 - d.weekday()) % 7
    return d + datetime.timedelta(days=days)


def _payroll_friday_label() -> str:
    """Return the Friday of the current week as M/D (e.g. '7/25')."""
    today = datetime.date.today()
    # weekday(): Mon=0 … Fri=4 … Sun=6
    days_to_friday = (4 - today.weekday()) % 7
    friday = today + datetime.timedelta(days=days_to_friday)
    return f"{friday.month}/{friday.day}"


def _fetch_all_cashflow_projects(cutoff_date: str = "2026-01-01", override_proj_ids: set = None, ct_green_paid_ids: set = None) -> list[dict]:
    """
    Pull all Zoho Installs for cash flow pipeline. Filters to projects that
    are installed (have Substantial_Completion OR are in an installed stage),
    created on or after cutoff_date.
    override_proj_ids: project IDs from the Overrides tab — these are always
    included even if their stage would normally be skipped (e.g. Project Closeout).
    """
    token = get_zoho_access_token()
    if not token:
        return []
    api_domain = os.getenv("ZOHO_API_DOMAIN")
    headers = {"Authorization": f"Zoho-oauthtoken {token}"}
    if override_proj_ids is None:
        override_proj_ids = set()
    if ct_green_paid_ids is None:
        ct_green_paid_ids = set()

    fields = (
        "Name,Project_ID,Aurora_Project_ID,Sales_Representative,Owner,"
        "Project_Stage,Project_Created_Date,Substantial_Completion,"
        "Lending_Status,System_kW_DC,Base_Price,Price_Per_Watt,Utility_PTO,"
        "ICA_Contingent_Approval"
    )
    criteria = f"(Project_Created_Date:greater_equal:{cutoff_date})"
    results = []
    page = 1
    while True:
        url = (
            f"{api_domain}/crm/v7/Installs/search"
            f"?criteria={criteria}&fields={fields}&page={page}&per_page=200"
        )
        resp = requests.get(url, headers=headers)
        if resp.status_code != 200:
            logger.error(
                f"_fetch_all_cashflow_projects: Zoho fetch failed "
                f"status={resp.status_code} body={resp.text[:200]}"
            )
            break
        data = resp.json().get("data") or []
        for r in data:
            aurora_id = (r.get("Aurora_Project_ID") or "").strip()
            if not aurora_id:
                continue
            stage = (r.get("Project_Stage") or "").strip()
            proj_id = (r.get("Project_ID") or "").strip()
            substantial_completion = (r.get("Substantial_Completion") or "").strip()
            is_installed = bool(substantial_completion) or stage in CASHFLOW_INSTALLED_STAGES
            is_pipeline = stage in CASHFLOW_PIPELINE_STAGES
            in_overrides = proj_id in override_proj_ids
            lending_status = (r.get("Lending_Status") or "").strip()
            # Activation-paid LR projects still have a DC holdback pending — keep them
            has_pending_holdback = lending_status in CASHFLOW_LR_ACTIVATION_PAID_STATUSES
            # Always exclude On Hold projects regardless of any other status
            if stage == "On Hold":
                continue
            # Project Closeout: skip unless in Overrides tab or has a pending holdback
            if stage == "Project Closeout" and not in_overrides and not has_pending_holdback:
                continue
            if not is_installed and not is_pipeline and not in_overrides and not has_pending_holdback:
                continue
            # Skip fully paid projects — all payments received, nothing pending.
            # Exception: keep if CT Green Estates payment is still outstanding
            # (SC after cutoff date and not explicitly marked paid in Overrides).
            ct_green_only = False
            if lending_status in CASHFLOW_FULLY_PAID_STATUSES:
                sc_str = (r.get("Substantial_Completion") or "").strip()
                ct_green_pending = (sc_str > "2026-06-08" and proj_id not in ct_green_paid_ids)
                if not ct_green_pending:
                    continue
                ct_green_only = True
            owner_obj = r.get("Owner")
            owner_name = owner_obj.get("name", "") if isinstance(owner_obj, dict) else ""
            results.append({
                "customer": (r.get("Name") or "").strip(),
                "project_id": (r.get("Project_ID") or "").strip(),
                "zoho_record_id": r.get("id") or "",
                "aurora_project_id": aurora_id,
                "rep": (r.get("Sales_Representative") or {}).get("name", "").strip() if isinstance(r.get("Sales_Representative"), dict) else (r.get("Sales_Representative") or "").strip(),
                "owner": owner_name,
                "stage": stage,
                "created_date": (r.get("Project_Created_Date") or "").strip(),
                "substantial_completion": substantial_completion,
                "finance_type": _classify_finance_type(lending_status),
                "lending_status": lending_status,
                "system_kw_zoho": float(r.get("System_kW_DC") or 0),
                "base_price_zoho": float(r.get("Base_Price") or 0),
                "price_per_watt_zoho": float(r.get("Price_Per_Watt") or 0),
                "pto_date": (r.get("Utility_PTO") or "").strip(),
                "ica_contingent_approval": (r.get("ICA_Contingent_Approval") or "").strip(),
                "ct_green_only": ct_green_only,
            })
        info = resp.json().get("info") or {}
        if not info.get("more_records"):
            break
        page += 1
        if page > 50:
            break
    return results


def _write_cashflow_tab(svc, tab_name: str, rows: list[dict]) -> None:
    """
    Write a Pipeline tab to CASHFLOW_SHEET_ID with per-project payment dates,
    amounts, materials, subcontractor costs, and commission payouts.

    Column layout (A:AA):
      A  Customer
      B  Project ID
      C  Finance Type
      D  Stage
      E  SC / Projected SC        (prefixed with ~ when projected from stage timing)
      F  kW
      G  Rev $/W
      H  Total Revenue            $
      I  Payment 1 Date           LR: 80% draw; Cash: 20% deposit; Loans: full
      J  Payment 1 Amt            $
      K  Payment 2 Date           LR: 20% final; Cash: 60% progress
      L  Payment 2 Amt            $
      M  Payment 3 Date           Cash: 20% final at Energized
      N  Payment 3 Amt            $
      O  Materials (est)          $ (LR only, at $1.26/W)
      P  Subcontractor Cost       $
      Q  Subcontractor Notes
      R  Referral Payout          $
      S  Total Commission         $
      T  Comm Payout 1 Date
      U  Comm Payout 1 Amt        $
      V  Comm Payout 2 Date
      W  Comm Payout 2 Amt        $
      X  Comm Payout 3 Date       (Cash only)
      Y  Comm Payout 3 Amt        $
      Z  Zoho Link
      AA Aurora Link
    """
    sheets = svc.spreadsheets()
    today = datetime.date.today()

    # Delete existing tab with same name
    existing = sheets.get(spreadsheetId=CASHFLOW_SHEET_ID).execute()
    for s in existing.get("sheets", []):
        if s["properties"]["title"] == tab_name:
            sheets.batchUpdate(
                spreadsheetId=CASHFLOW_SHEET_ID,
                body={"requests": [{"deleteSheet": {"sheetId": s["properties"]["sheetId"]}}]}
            ).execute()
            break

    resp = sheets.batchUpdate(
        spreadsheetId=CASHFLOW_SHEET_ID,
        body={"requests": [{"addSheet": {"properties": {"title": tab_name}}}]}
    ).execute()
    sheet_id = resp["replies"][0]["addSheet"]["properties"]["sheetId"]

    headers = [
        "Customer", "Project ID", "Finance Type", "Stage",
        "SC / Projected SC", "kW", "Rev $/W", "Total Revenue",
        "Payment 1 Date", "Payment 1 Amt",
        "Payment 2 Date", "Payment 2 Amt",
        "Payment 3 Date", "Payment 3 Amt",
        "Materials (est)", "Subcontractor Cost", "Subcontractor Notes",
        "Referral Payout", "Total Commission",
        "Comm Payout 1 Date", "Comm Payout 1 Amt",
        "Comm Payout 2 Date", "Comm Payout 2 Amt",
        "Comm Payout 3 Date", "Comm Payout 3 Amt",
        "Zoho Link", "Aurora Link",
    ]

    zoho_base = "https://crm.zoho.com/crm/heliosolar/tab/CustomModule6/"
    aurora_base = "https://v2.aurorasolar.com/projects/"

    value_rows = [headers]
    for row in rows:
        zoho_id = row.get("zoho_record_id", "")
        aurora_id = row.get("aurora_project_id", "")
        zoho_link = f'=HYPERLINK("{zoho_base}{zoho_id}","Zoho")' if zoho_id else ""
        aurora_link = f'=HYPERLINK("{aurora_base}{aurora_id}","Aurora")' if aurora_id else ""

        finance_type = row.get("finance_type", "")
        if finance_type == "PPA":
            finance_type = "LR"
        lending_status = row.get("lending_status", "")
        stage = row.get("stage", "")
        sc_date_str = row.get("substantial_completion", "")
        created_date_str = row.get("created_date", "")
        d = row.get("data", {})

        # System size and pricing — prefer Aurora data, fall back to Zoho
        system_watts = d.get("system_size_watts") or int(row.get("system_kw_zoho", 0) * 1000)
        system_kw = round(system_watts / 1000, 3) if system_watts else row.get("system_kw_zoho", 0)
        base_price = d.get("base_price") or row.get("base_price_zoho", 0)
        contract_price = d.get("final_system_price") or base_price
        rev_ppw = (
            round(contract_price / system_watts, 4)
            if system_watts else row.get("price_per_watt_zoho", 0)
        )
        base_ppw = base_price / system_watts if system_watts else 0
        base_commission = max(0, (base_ppw - COMMISSION_PPW_FLOOR) * system_watts) if system_watts else 0
        consultant_comp_ppw = float(d.get("consultant_comp_ppw") or 0)
        total_commission = round(base_commission + consultant_comp_ppw * system_watts, 2)
        referral_flat = float(d.get("referral_flat") or 0)
        # No Aurora commission data at all (Active_Snapshot missing, or every
        # design has $0 base price) is NOT the same fact as "no adders on a
        # real project" -- None here, not 0, so the sheet shows unknown
        # rather than a false zero (CLAUDE.md "Subcontractor cost
        # classification", defect 3).
        has_commission_data = "error" not in d
        subcontractor_total = d.get("subcontractor_total", 0) if has_commission_data else None
        subcontractor_notes = d.get("subcontractor_notes", "") if has_commission_data else "NO ADDER DATA (no Aurora commission data for this project)"
        materials_est = (
            round(system_watts * CASHFLOW_MATERIALS_PPW, 2)
            if system_watts and finance_type == "LR" else ""
        )
        # Determine effective SC date — actual if available, else project from stage timing
        is_projected_sc = False
        effective_sc_str = sc_date_str
        if not sc_date_str and stage in CASHFLOW_STAGE_DAYS_TO_SC:
            days_to_sc = CASHFLOW_STAGE_DAYS_TO_SC[stage]
            effective_sc_str = (today + datetime.timedelta(days=days_to_sc)).isoformat()
            is_projected_sc = True

        sc_display = f"~{effective_sc_str}" if is_projected_sc else (sc_date_str or "(no SC)")

        payment1_date = payment1_amt = ""
        payment2_date = payment2_amt = ""
        payment3_date = payment3_amt = ""
        comm_payout1_date = comm_payout1_amt = ""
        comm_payout2_date = comm_payout2_amt = ""
        comm_payout3_date = comm_payout3_amt = ""

        if finance_type == "LR" and effective_sc_str:
            try:
                sc = datetime.date.fromisoformat(effective_sc_str)
                # 80% draw: SC + 14 → next Monday
                draw_date = _next_monday_on_or_after(sc + datetime.timedelta(days=14))
                # 20% final: SC + 33 → next Monday (Inspection 5 + Witness Test 14 + 14)
                final_date = _next_monday_on_or_after(sc + datetime.timedelta(days=33))
                mat = materials_est if isinstance(materials_est, (int, float)) else 0
                draw_amt = round(contract_price * 0.8 - mat, 2)
                final_amt = round(contract_price * 0.2 - CASHFLOW_LR_WARRANTY, 2)
                payment1_date = draw_date.isoformat()
                payment1_amt = draw_amt
                payment2_date = final_date.isoformat()
                payment2_amt = final_amt
                # Commissions: 80% of comp + 100% referral at draw; 20% of comp at final
                comm_payout1_date = draw_date.isoformat()
                comm_payout1_amt = round(total_commission * 0.8 + referral_flat, 2)
                comm_payout2_date = final_date.isoformat()
                comm_payout2_amt = round(total_commission * 0.2, 2)
            except (ValueError, TypeError):
                pass

            # M1 already received — keep date/amount so it stays visible in the
            # correct week as received revenue rather than disappearing entirely.

        elif finance_type == "CASH" and effective_sc_str:
            try:
                sc = datetime.date.fromisoformat(effective_sc_str)
                # Payment 1: 20% deposit received ~11 days after project creation
                if created_date_str:
                    created = datetime.date.fromisoformat(created_date_str)
                    deposit_received = created + datetime.timedelta(days=11)
                else:
                    deposit_received = today
                # Payment 2: 60% progress at Procurement & Scheduling (SC - 12 days) + 7
                progress_received = sc - datetime.timedelta(days=5)  # SC - 12 + 7
                # Payment 3: 20% final at Energized (SC + 19) + 7 = SC + 26
                final_received = sc + datetime.timedelta(days=26)
                payment1_date = deposit_received.isoformat()
                payment1_amt = round(contract_price * 0.2, 2)
                payment2_date = progress_received.isoformat()
                payment2_amt = round(contract_price * 0.6, 2)
                payment3_date = final_received.isoformat()
                payment3_amt = round(contract_price * 0.2, 2)
                # Commission paid once in full at final payment (100% collected)
                comm_payout1_date = comm_payout1_amt = ""
                comm_payout2_date = comm_payout2_amt = ""
                comm_payout3_date = final_received.isoformat()
                comm_payout3_amt = round(total_commission + referral_flat, 2)
            except (ValueError, TypeError):
                pass
            # M1 already received — clear Payment 1
            if lending_status in CASHFLOW_LR_DRAW_PAID_STATUSES:
                payment1_date = payment1_amt = ""
                comm_payout1_date = comm_payout1_amt = ""
            # M1 + M2 both received — clear both, show only DC holdback
            if lending_status in CASHFLOW_LR_ACTIVATION_PAID_STATUSES:
                payment1_date = payment1_amt = ""
                comm_payout1_date = comm_payout1_amt = ""
                payment2_date = payment2_amt = ""
                comm_payout2_date = comm_payout2_amt = ""
            # 60% progress already collected — clear Payment 1 and Payment 2
            if lending_status in CASHFLOW_CASH_PROGRESS_PAID_STATUSES:
                payment1_date = payment1_amt = ""
                comm_payout1_date = comm_payout1_amt = ""
                payment2_date = payment2_amt = ""
                comm_payout2_date = comm_payout2_amt = ""

        elif effective_sc_str:
            # CF, SG, SE, etc. — single payment at SC
            try:
                sc = datetime.date.fromisoformat(effective_sc_str)
                payment1_date = sc.isoformat()
                payment1_amt = contract_price
                comm_payout1_date = sc.isoformat()
                comm_payout1_amt = round(total_commission + referral_flat, 2)
            except (ValueError, TypeError):
                pass

        # Apply manual payment date and amount overrides (from Overrides tab)
        pov = row.get("payment_overrides", {})
        if pov.get("payment1"):
            payment1_date = pov["payment1"]
            comm_payout1_date = pov["payment1"]
        if pov.get("payment2"):
            payment2_date = pov["payment2"]
            comm_payout2_date = pov["payment2"]
        if pov.get("payment3"):
            payment3_date = pov["payment3"]
            comm_payout3_date = pov["payment3"]
        if pov.get("amount1") is not None:
            payment1_amt = pov["amount1"]
        if pov.get("amount2") is not None:
            payment2_amt = pov["amount2"]
        if pov.get("amount3") is not None:
            payment3_amt = pov["amount3"]

        # Project is fully paid — only CT Green is still pending; zero out cash payment amounts
        # but keep dates so SolarInsure can still generate from the pipeline row.
        if row.get("ct_green_only"):
            payment1_amt = ""
            payment2_amt = ""
            payment3_amt = ""
            comm_payout1_date = comm_payout1_amt = ""
            comm_payout2_date = comm_payout2_amt = ""
            comm_payout3_date = comm_payout3_amt = ""

        notes_col = subcontractor_notes

        value_rows.append([
            row.get("customer", ""),
            row.get("project_id", ""),
            finance_type,
            stage,
            sc_display,
            system_kw,
            rev_ppw,
            contract_price,
            payment1_date,
            payment1_amt,
            payment2_date,
            payment2_amt,
            payment3_date,
            payment3_amt,
            materials_est,
            "UNKNOWN" if subcontractor_total is None else (subcontractor_total if subcontractor_total else ""),
            notes_col,
            referral_flat if referral_flat else "",
            total_commission,
            comm_payout1_date,
            comm_payout1_amt,
            comm_payout2_date,
            comm_payout2_amt,
            comm_payout3_date,
            comm_payout3_amt,
            zoho_link,
            aurora_link,
        ])

    sheets.values().update(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{tab_name}'!A1",
        valueInputOption="USER_ENTERED",
        body={"values": value_rows},
    ).execute()

    # Currency formatting (0-based col indices):
    # H=7, J=9, L=11, N=13, O=14, P=15, R=17, S=18, U=20, W=22, Y=24
    dollar_fmt = {"numberFormat": {"type": "CURRENCY", "pattern": '"$"#,##0.00'}}
    dollar_requests = [
        {
            "repeatCell": {
                "range": {
                    "sheetId": sheet_id,
                    "startRowIndex": 1,
                    "startColumnIndex": col,
                    "endColumnIndex": col + 1,
                },
                "cell": {"userEnteredFormat": dollar_fmt},
                "fields": "userEnteredFormat.numberFormat",
            }
        }
        for col in [7, 9, 11, 13, 14, 15, 17, 18, 20, 22, 24]
    ]
    format_requests = [
        {
            "repeatCell": {
                "range": {"sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": 1},
                "cell": {"userEnteredFormat": {"textFormat": {"bold": True}}},
                "fields": "userEnteredFormat.textFormat.bold",
            }
        },
        {
            "updateSheetProperties": {
                "properties": {
                    "sheetId": sheet_id,
                    "gridProperties": {"frozenRowCount": 1},
                },
                "fields": "gridProperties.frozenRowCount",
            }
        },
        *dollar_requests,
    ]
    sheets.batchUpdate(
        spreadsheetId=CASHFLOW_SHEET_ID,
        body={"requests": format_requests}
    ).execute()
    logger.info(f"_write_cashflow_tab: wrote {len(rows)} rows to tab '{tab_name}'")


CASHFLOW_WEEKLY_TAB = "Weekly Payments"
CASHFLOW_OVERRIDES_TAB = "Overrides"


OVERRIDES_HEADERS = [
    "Active", "Project ID", "Customer", "Payment 1 Date", "Payment 2 Date", "Payment 3 Date",
    "Notes", "Payment 1 Amt", "Payment 2 Amt", "Payment 3 Amt", "Materials Actual",
    "Materials Paid Date", "Comm Payout 1 Date", "Comm Payout 1 Amt",
    "Comm Payout 2 Date", "Comm Payout 2 Amt",
    "Holdback Date", "Holdback Amt", "CT Green Paid", "CT Green Paid Date",
    # Read-only reference columns (populated by /cashflow/populate-overrides, not used by apply-overrides)
    "Finance Type", "Stage", "SC Date",
]

def _ensure_overrides_tab(svc) -> None:
    """Create the Overrides tab with headers if it doesn't already exist.
    If it already exists, patch any missing header columns without touching data."""
    sheets = svc.spreadsheets()
    existing = sheets.get(spreadsheetId=CASHFLOW_SHEET_ID).execute()
    for s in existing.get("sheets", []):
        if s["properties"]["title"] == CASHFLOW_OVERRIDES_TAB:
            # Tab exists — patch any missing headers (e.g. new columns added to code)
            try:
                result = sheets.values().get(
                    spreadsheetId=CASHFLOW_SHEET_ID,
                    range=f"'{CASHFLOW_OVERRIDES_TAB}'!1:1",
                ).execute()
                existing_headers = (result.get("values") or [[]])[0]
                if existing_headers != OVERRIDES_HEADERS:
                    sheets.values().update(
                        spreadsheetId=CASHFLOW_SHEET_ID,
                        range=f"'{CASHFLOW_OVERRIDES_TAB}'!A1",
                        valueInputOption="USER_ENTERED",
                        body={"values": [OVERRIDES_HEADERS]},
                    ).execute()
            except Exception:
                pass
            return

    resp = sheets.batchUpdate(
        spreadsheetId=CASHFLOW_SHEET_ID,
        body={"requests": [{"addSheet": {"properties": {"title": CASHFLOW_OVERRIDES_TAB}}}]}
    ).execute()
    sheet_id = resp["replies"][0]["addSheet"]["properties"]["sheetId"]

    sheets.values().update(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{CASHFLOW_OVERRIDES_TAB}'!A1",
        valueInputOption="USER_ENTERED",
        body={"values": [
            OVERRIDES_HEADERS,
            ["# Example: PROJ-1234", "", "2026-08-01", "", "", "LR draw delayed — paid week of 8/1", "", "", "", "", "", "", "", ""],
        ]},
    ).execute()

    sheets.batchUpdate(
        spreadsheetId=CASHFLOW_SHEET_ID,
        body={"requests": [
            {
                "repeatCell": {
                    "range": {"sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": 1},
                    "cell": {"userEnteredFormat": {"textFormat": {"bold": True}}},
                    "fields": "userEnteredFormat.textFormat.bold",
                }
            },
            {
                "updateSheetProperties": {
                    "properties": {
                        "sheetId": sheet_id,
                        "gridProperties": {"frozenRowCount": 1},
                    },
                    "fields": "gridProperties.frozenRowCount",
                }
            },
        ]},
    ).execute()
    logger.info("_ensure_overrides_tab: created Overrides tab")


CASHFLOW_RECONCILIATION_TAB = "Reconciliation"

# Column order is deliberate, not alphabetical or chronological-of-design:
# raw transaction facts (A-C) -> the decision, match + the checkbox for it,
# side by side (D-E) -> supporting detail (F-H) -> secondary/audit facts
# (I-J) -> status tracking (K-L) -> internal/hidden (M). Harry's eye only
# ever needs to travel A through E for the common case.
RECONCILIATION_HEADERS = [
    "Date", "Amount", "Payee",                          # A-C: raw fact
    "Proposed Match", "Approved",                        # D-E: the decision
    "Match Basis", "Manual Category", "Notes",           # F-H: supporting detail
    "Account", "Direction",                              # I-J: secondary/audit
    "Applied", "Applied Date",                            # K-L: status tracking
    "Match Key",                                          # M: internal, hidden
]
# 0-based column indices, matching the order above -- used throughout instead
# of magic numbers.
RECON_COL = {
    "date": 0, "amount": 1, "payee": 2,
    "proposed_match": 3, "approved": 4,
    "match_basis": 5, "manual_category": 6, "notes": 7,
    "account": 8, "direction": 9,
    "applied": 10, "applied_date": 11,
    "match_key": 12,
}


_RECON_MAX_ROW = 5000  # generous bound for data validation / conditional formatting ranges


_RECON_FIXED_PROJECT_EXPENSE_CATS = {
    "Commissions", "Materials", "SolarInsure/Warranty", "Subcontractor",
    "Subcontractor Payments", "CT Green Estates", "Manual",
}


def _reconciliation_manual_category_options(svc) -> list:
    """Master dropdown list for the Manual Category column: recurring Config
    categories, the fixed set of project-linked Expense categories, every
    Revenue category, and whatever's currently in the Vendor Map tab (so a
    newly-added Vendor Map row, e.g. "Engineering Costs (Plansets)", shows
    up here automatically next time this runs -- no code change needed).
    A dropdown-only value here is what actually prevents the typo Harry
    flagged: a category string that doesn't match Expenses/Revenue exactly
    means /cashflow/reconcile-apply's Match Key lookup can never miss it
    again from a fat-fingered entry."""
    cats = set(_RECON_FIXED_PROJECT_EXPENSE_CATS) | set(_REVENUE_KNOWN_CATEGORIES)
    try:
        cats |= {item["category"] for item in _read_config(svc) if item.get("category")}
    except Exception:
        pass
    try:
        cats |= {v["category"] for v in _read_vendor_map(svc) if v.get("category")}
    except Exception:
        pass
    return sorted(cats)


def _reconciliation_ui_requests(sheet_id: int, category_options: list,
                                 include_conditional_formatting: bool = True) -> list:
    """Checkboxes on Approved/Applied, a dropdown (not free text) on Manual
    Category, Match Key hidden (internal, Apply-only), and confidence
    color-coding on Match Basis: green for an exact amount match, yellow for
    anything softer (payee-name fallback, tolerant-amount, Heartland) so a
    glance at the row color tells Harry how much scrutiny it deserves before
    checking Approved. Re-applied on every _ensure call (not just at tab
    creation) so a tab created before this existed still gets it.

    include_conditional_formatting=False skips the two addConditionalFormatRule
    requests -- unlike the filter views (deduped by title) or setDataValidation
    (idempotent, replaces whatever rule was there), addConditionalFormatRule
    has no identity to dedupe against and just keeps inserting a new rule
    every call. _ensure_reconciliation_tab passes False once 2+ rules already
    exist so this doesn't grow without bound across every propose run."""
    checkbox_reqs = [
        {
            "setDataValidation": {
                "range": {
                    "sheetId": sheet_id, "startRowIndex": 1, "endRowIndex": _RECON_MAX_ROW,
                    "startColumnIndex": col, "endColumnIndex": col + 1,
                },
                "rule": {
                    "condition": {"type": "BOOLEAN"},
                    "showCustomUi": True,
                    "strict": True,
                },
            }
        }
        for col in (RECON_COL["approved"], RECON_COL["applied"])
    ]
    manual_category_dropdown = {
        "setDataValidation": {
            "range": {
                "sheetId": sheet_id, "startRowIndex": 1, "endRowIndex": _RECON_MAX_ROW,
                "startColumnIndex": RECON_COL["manual_category"], "endColumnIndex": RECON_COL["manual_category"] + 1,
            },
            "rule": {
                "condition": {"type": "ONE_OF_LIST", "values": [{"userEnteredValue": c} for c in category_options]},
                "showCustomUi": True,
                "strict": True,
            },
        }
    }
    hide_match_key = {
        "updateDimensionProperties": {
            "range": {
                "sheetId": sheet_id, "dimension": "COLUMNS",
                "startIndex": RECON_COL["match_key"], "endIndex": RECON_COL["match_key"] + 1,
            },
            "properties": {"hiddenByUser": True},
            "fields": "hiddenByUser",
        }
    }
    basis_col_letter = chr(ord("A") + RECON_COL["match_basis"])
    color_rules = {
        "addConditionalFormatRule": {
            "rule": {
                "ranges": [{
                    "sheetId": sheet_id, "startRowIndex": 1, "endRowIndex": _RECON_MAX_ROW,
                    "startColumnIndex": 0, "endColumnIndex": len(RECONCILIATION_HEADERS),
                }],
                "booleanRule": {
                    "condition": {"type": "CUSTOM_FORMULA", "values": [
                        {"userEnteredValue": f'=REGEXMATCH(${basis_col_letter}2, "exact amount")'}
                    ]},
                    "format": {"backgroundColor": {"red": 0.85, "green": 0.95, "blue": 0.85}},
                },
            },
            "index": 0,
        }
    }
    softer_match_rule = {
        "addConditionalFormatRule": {
            "rule": {
                "ranges": [{
                    "sheetId": sheet_id, "startRowIndex": 1, "endRowIndex": _RECON_MAX_ROW,
                    "startColumnIndex": 0, "endColumnIndex": len(RECONCILIATION_HEADERS),
                }],
                "booleanRule": {
                    "condition": {"type": "CUSTOM_FORMULA", "values": [
                        {"userEnteredValue": f'=REGEXMATCH(${basis_col_letter}2, "name match|Heartland|Vendor Map")'}
                    ]},
                    "format": {"backgroundColor": {"red": 1.0, "green": 0.97, "blue": 0.78}},
                },
            },
            "index": 1,
        }
    }
    format_reqs = [color_rules, softer_match_rule] if include_conditional_formatting else []
    return [*checkbox_reqs, manual_category_dropdown, hide_match_key, *format_reqs]


def _reconciliation_filter_view_requests(sheet_id: int, existing_titles: set) -> list:
    """Needs Review (has a match, not yet Approved) and Unmatched (no match)
    -- saved Filter Views over the SAME data, so Approved stays a live,
    editable checkbox in either view; nothing is duplicated or synced.
    Skips a title that's already present so re-running this doesn't create
    duplicates on every propose call."""
    approved_col = RECON_COL["approved"]
    match_key_col = RECON_COL["match_key"]
    reqs = []
    if "Needs Review" not in existing_titles:
        reqs.append({"addFilterView": {"filter": {
            "title": "Needs Review",
            "range": {"sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": _RECON_MAX_ROW,
                      "startColumnIndex": 0, "endColumnIndex": len(RECONCILIATION_HEADERS)},
            "criteria": {
                str(approved_col): {"hiddenValues": ["TRUE"]},
                str(match_key_col): {"condition": {"type": "NOT_BLANK"}},
            },
        }}})
    if "Unmatched" not in existing_titles:
        reqs.append({"addFilterView": {"filter": {
            "title": "Unmatched",
            "range": {"sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": _RECON_MAX_ROW,
                      "startColumnIndex": 0, "endColumnIndex": len(RECONCILIATION_HEADERS)},
            "criteria": {
                str(match_key_col): {"condition": {"type": "BLANK"}},
            },
        }}})
    return reqs


def _ensure_reconciliation_tab(svc) -> None:
    """Create the Reconciliation tab with headers if it doesn't already exist.
    If it already exists, patch any missing header columns without touching
    data. Mirrors _ensure_overrides_tab exactly -- same pattern, same reason:
    a human-editable tab a script reads back (see /cashflow/reconcile-apply)."""
    sheets = svc.spreadsheets()
    existing = sheets.get(spreadsheetId=CASHFLOW_SHEET_ID).execute()
    for s in existing.get("sheets", []):
        if s["properties"]["title"] == CASHFLOW_RECONCILIATION_TAB:
            sheet_id = s["properties"]["sheetId"]
            try:
                result = sheets.values().get(
                    spreadsheetId=CASHFLOW_SHEET_ID,
                    range=f"'{CASHFLOW_RECONCILIATION_TAB}'!1:1",
                ).execute()
                existing_headers = (result.get("values") or [[]])[0]
                if existing_headers != RECONCILIATION_HEADERS:
                    sheets.values().update(
                        spreadsheetId=CASHFLOW_SHEET_ID,
                        range=f"'{CASHFLOW_RECONCILIATION_TAB}'!A1",
                        valueInputOption="USER_ENTERED",
                        body={"values": [RECONCILIATION_HEADERS]},
                    ).execute()
                existing_titles = {fv.get("filter", {}).get("title") for fv in s.get("filterViews", [])}
                have_format_rules = len(s.get("conditionalFormats", [])) >= 2
                category_options = _reconciliation_manual_category_options(svc)
                sheets.batchUpdate(
                    spreadsheetId=CASHFLOW_SHEET_ID,
                    body={"requests": [
                        *_reconciliation_ui_requests(sheet_id, category_options,
                                                      include_conditional_formatting=not have_format_rules),
                        *_reconciliation_filter_view_requests(sheet_id, existing_titles),
                    ]},
                ).execute()
            except Exception:
                # Not swallowed silently: this used to catch-and-log here,
                # which was hiding the real cause when the UI patch failed
                # entirely (checkboxes never actually applied). Data has
                # already been written successfully by this point in the
                # caller (write-proposals writes rows AFTER calling this),
                # so a UI-patch failure shouldn't block that -- but it must
                # not disappear either.
                logger.exception("_ensure_reconciliation_tab: UI patch failed")
            return

    resp = sheets.batchUpdate(
        spreadsheetId=CASHFLOW_SHEET_ID,
        body={"requests": [{"addSheet": {"properties": {"title": CASHFLOW_RECONCILIATION_TAB}}}]}
    ).execute()
    sheet_id = resp["replies"][0]["addSheet"]["properties"]["sheetId"]

    sheets.values().update(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{CASHFLOW_RECONCILIATION_TAB}'!A1",
        valueInputOption="USER_ENTERED",
        body={"values": [RECONCILIATION_HEADERS]},
    ).execute()

    sheets.batchUpdate(
        spreadsheetId=CASHFLOW_SHEET_ID,
        body={"requests": [
            {
                "repeatCell": {
                    "range": {"sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": 1},
                    "cell": {"userEnteredFormat": {"textFormat": {"bold": True}}},
                    "fields": "userEnteredFormat.textFormat.bold",
                }
            },
            {
                "updateSheetProperties": {
                    "properties": {
                        "sheetId": sheet_id,
                        "gridProperties": {"frozenRowCount": 1},
                    },
                    "fields": "gridProperties.frozenRowCount",
                }
            },
            *_reconciliation_ui_requests(sheet_id, _reconciliation_manual_category_options(svc)),
            *_reconciliation_filter_view_requests(sheet_id, set()),
        ]},
    ).execute()
    logger.info("_ensure_reconciliation_tab: created Reconciliation tab")


CASHFLOW_VENDOR_MAP_TAB = "Vendor Map"

VENDOR_MAP_HEADERS = ["Payee Contains", "Category", "Notes"]


def _ensure_vendor_map_tab(svc) -> None:
    """Create the Vendor Map tab with headers if it doesn't already exist.
    Same pattern as _ensure_overrides_tab / _ensure_reconciliation_tab: a
    human-maintained tab a script reads back. Harry adds a row any time a
    Chase payee string should map to a category -- either an existing
    Expenses/Revenue category (restricts the reconciliation matcher's
    candidate search to that category) or a brand-new label for a vendor
    with no forecast candidate at all (becomes the category on the Manual
    row created at /cashflow/reconcile-apply time)."""
    sheets = svc.spreadsheets()
    existing = sheets.get(spreadsheetId=CASHFLOW_SHEET_ID).execute()
    for s in existing.get("sheets", []):
        if s["properties"]["title"] == CASHFLOW_VENDOR_MAP_TAB:
            try:
                result = sheets.values().get(
                    spreadsheetId=CASHFLOW_SHEET_ID,
                    range=f"'{CASHFLOW_VENDOR_MAP_TAB}'!1:1",
                ).execute()
                existing_headers = (result.get("values") or [[]])[0]
                if existing_headers != VENDOR_MAP_HEADERS:
                    sheets.values().update(
                        spreadsheetId=CASHFLOW_SHEET_ID,
                        range=f"'{CASHFLOW_VENDOR_MAP_TAB}'!A1",
                        valueInputOption="USER_ENTERED",
                        body={"values": [VENDOR_MAP_HEADERS]},
                    ).execute()
            except Exception:
                pass
            return

    resp = sheets.batchUpdate(
        spreadsheetId=CASHFLOW_SHEET_ID,
        body={"requests": [{"addSheet": {"properties": {"title": CASHFLOW_VENDOR_MAP_TAB}}}]}
    ).execute()
    sheet_id = resp["replies"][0]["addSheet"]["properties"]["sheetId"]

    seed_rows = [
        ["zoho", "Subscriptions", "Zoho One"],
        ["mulligan", "Debt Service", "Mulligan Funding"],
        ["groupmanagements", "Payroll & Benefits", "Payroll processor"],
        ["td auto finance", "Fleet", ""],
        ["ct green", "CT Green Estates", ""],
        ["nextrenewab", "Engineering Costs (Plansets)", "No forecast candidate yet -- files as Manual on apply"],
        ["united illuminating", "Interconnection Fees", "No forecast candidate yet -- files as Manual on apply"],
        ["eversource", "Interconnection Fees", "No forecast candidate yet -- files as Manual on apply"],
        ["heartland", "Heartland", "Handled specially -- card-fee-adjusted batch match, revenue side only"],
    ]

    sheets.values().update(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{CASHFLOW_VENDOR_MAP_TAB}'!A1",
        valueInputOption="USER_ENTERED",
        body={"values": [VENDOR_MAP_HEADERS] + seed_rows},
    ).execute()

    sheets.batchUpdate(
        spreadsheetId=CASHFLOW_SHEET_ID,
        body={"requests": [
            {
                "repeatCell": {
                    "range": {"sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": 1},
                    "cell": {"userEnteredFormat": {"textFormat": {"bold": True}}},
                    "fields": "userEnteredFormat.textFormat.bold",
                }
            },
            {
                "updateSheetProperties": {
                    "properties": {
                        "sheetId": sheet_id,
                        "gridProperties": {"frozenRowCount": 1},
                    },
                    "fields": "gridProperties.frozenRowCount",
                }
            },
        ]},
    ).execute()
    logger.info("_ensure_vendor_map_tab: created Vendor Map tab")


def _read_vendor_map(svc) -> list:
    """Returns [{"payee_contains": str, "category": str, "notes": str}, ...]."""
    try:
        raw = svc.spreadsheets().values().get(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{CASHFLOW_VENDOR_MAP_TAB}'!A2:C500",
            valueRenderOption="FORMATTED_VALUE",
        ).execute().get("values", [])
    except Exception:
        return []
    out = []
    for row in raw:
        if not row or not str(row[0]).strip():
            continue
        out.append({
            "payee_contains": str(row[0]).strip().lower(),
            "category": str(row[1]).strip() if len(row) > 1 else "",
            "notes": str(row[2]).strip() if len(row) > 2 else "",
        })
    return out


def _read_payment_overrides(svc) -> dict:
    """
    Read the Overrides tab and return a dict keyed by project_id.
    Only rows where col A (Active) = TRUE are processed.

    Columns: A=Active, B=Project ID, C=Customer (ignored), D=Payment 1 Date,
             E=Payment 2 Date, F=Payment 3 Date, G=Notes, H=Payment 1 Amt,
             I=Payment 2 Amt, J=Payment 3 Amt, K=Materials Actual,
             L=Materials Paid Date, M=Comm Payout 1 Date, N=Comm Payout 1 Amt,
             O=Comm Payout 2 Date, P=Comm Payout 2 Amt, Q=Holdback Date,
             R=Holdback Amt, S=CT Green Paid, T=CT Green Paid Date
             (U=Finance Type, V=Stage, W=SC Date are reference-only, ignored here)
    """
    sheets = svc.spreadsheets()
    try:
        data = sheets.values().get(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{CASHFLOW_OVERRIDES_TAB}'!A2:T200",
            valueRenderOption="FORMATTED_VALUE",
        ).execute().get("values", [])
    except Exception:
        return {}

    def valid_date(s):
        s = (s or "").strip()
        try:
            datetime.date.fromisoformat(s)
            return s
        except (ValueError, AttributeError):
            pass
        try:
            d = datetime.datetime.strptime(s, "%m/%d/%Y").date()
            return d.isoformat()
        except (ValueError, AttributeError):
            return None

    def parse_amt(s):
        try:
            return float(str(s or "").replace("$", "").replace(",", "").strip())
        except (ValueError, AttributeError):
            return None

    overrides = {}
    for row in data:
        if not row:
            continue
        # col A: Active flag — must be TRUE (checkbox) to be processed
        active = str(row[0]).strip().upper() if row else ""
        if active != "TRUE":
            continue
        proj_id = row[1].strip() if len(row) > 1 else ""
        if not proj_id or proj_id.startswith("#"):
            continue
        entry = {}
        if len(row) > 3 and valid_date(row[3]):
            entry["payment1"] = valid_date(row[3])
        if len(row) > 4 and valid_date(row[4]):
            entry["payment2"] = valid_date(row[4])
        if len(row) > 5 and valid_date(row[5]):
            entry["payment3"] = valid_date(row[5])
        if len(row) > 7 and parse_amt(row[7]) is not None:
            entry["amount1"] = parse_amt(row[7])
        if len(row) > 8 and parse_amt(row[8]) is not None:
            entry["amount2"] = parse_amt(row[8])
        if len(row) > 9 and parse_amt(row[9]) is not None:
            entry["amount3"] = parse_amt(row[9])
        if len(row) > 10 and parse_amt(row[10]) is not None:
            entry["materials"] = parse_amt(row[10])
        if len(row) > 11 and valid_date(row[11]):
            entry["materials_date"] = valid_date(row[11])
        if len(row) > 12 and valid_date(row[12]):
            entry["comm_payout1_date"] = valid_date(row[12])
        if len(row) > 13 and parse_amt(row[13]) is not None:
            entry["comm_payout1"] = parse_amt(row[13])
        if len(row) > 14 and valid_date(row[14]):
            entry["comm_payout2_date"] = valid_date(row[14])
        if len(row) > 15 and parse_amt(row[15]) is not None:
            entry["comm_payout2"] = parse_amt(row[15])
        if len(row) > 16 and valid_date(row[16]):
            entry["holdback_date"] = valid_date(row[16])
        if len(row) > 17 and parse_amt(row[17]) is not None:
            entry["holdback_amt"] = parse_amt(row[17])
        if len(row) > 18 and str(row[18]).strip().upper() == "TRUE":
            entry["ct_green_paid"] = True
        if len(row) > 19 and valid_date(row[19]):
            entry["ct_green_date"] = valid_date(row[19])
        if entry:
            if proj_id in overrides:
                overrides[proj_id].update(entry)
            else:
                overrides[proj_id] = entry
            logger.info(f"_read_payment_overrides: {proj_id} → {entry}")
    logger.info(f"_read_payment_overrides: loaded {len(overrides)} override(s)")
    return overrides


def _populate_overrides_from_pipeline(svc) -> dict:
    """
    Sync the Overrides tab from the latest Pipeline tab so every project appears
    as a row the user can inspect and optionally activate.

    Rules:
    - Rows already marked Active=TRUE are preserved exactly as-is.
    - All other pipeline projects are upserted with their current pipeline values
      and Active=FALSE.
    - Projects no longer in the pipeline are left in place (marked stale in Notes).
    - Rows are sorted: Active=TRUE first, then by Project ID.
    """
    sheets = svc.spreadsheets()

    tab_name = _find_current_pipeline_tab(svc)
    if not tab_name:
        return {"status": "failed", "reason": "no Pipeline tab found — run /cashflow/run first"}

    # Read current overrides to preserve Active=TRUE rows
    raw_overrides = sheets.values().get(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{CASHFLOW_OVERRIDES_TAB}'!A2:S200",
        valueRenderOption="FORMATTED_VALUE",
    ).execute().get("values", [])

    # Index existing override rows by project_id
    existing = {}  # proj_id → full row list
    for row in raw_overrides:
        if not row:
            continue
        proj_id = row[1].strip() if len(row) > 1 else ""
        if not proj_id:
            continue
        existing[proj_id] = row

    # Read pipeline
    pipeline_raw = sheets.values().get(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{tab_name}'!A1:AI200",
        valueRenderOption="FORMATTED_VALUE",
    ).execute().get("values", [])

    if not pipeline_raw:
        return {"status": "failed", "reason": "pipeline tab is empty"}

    headers = pipeline_raw[0]
    def _ci(name):
        try:
            return headers.index(name)
        except ValueError:
            return None

    ci_customer  = _ci("Customer")
    ci_proj      = _ci("Project ID")
    ci_fin       = _ci("Finance Type")
    ci_stage     = _ci("Stage")
    ci_sc        = _ci("SC / Projected SC")
    ci_pay1d     = _ci("Payment 1 Date")
    ci_pay1a     = _ci("Payment 1 Amt")
    ci_pay2d     = _ci("Payment 2 Date")
    ci_pay2a     = _ci("Payment 2 Amt")
    ci_pay3d     = _ci("Payment 3 Date")
    ci_pay3a     = _ci("Payment 3 Amt")
    ci_mat       = _ci("Materials (est)")
    ci_comm1a    = _ci("Comm Payout 1 Amt")
    ci_comm2a    = _ci("Comm Payout 2 Amt")

    def _cell(row, ci):
        return row[ci].strip() if ci is not None and len(row) > ci else ""

    new_rows = []  # will become the full Overrides body (excluding header)
    seen_in_pipeline = set()

    for row in pipeline_raw[1:]:
        proj_id = _cell(row, ci_proj)
        if not proj_id or proj_id == "Project ID":
            continue
        seen_in_pipeline.add(proj_id)

        customer  = _cell(row, ci_customer)
        fin_type  = _cell(row, ci_fin)
        stage     = _cell(row, ci_stage)
        sc        = _cell(row, ci_sc)
        pay1d     = _cell(row, ci_pay1d)
        pay1a     = _cell(row, ci_pay1a)
        pay2d     = _cell(row, ci_pay2d)
        pay2a     = _cell(row, ci_pay2a)
        pay3d     = _cell(row, ci_pay3d)
        pay3a     = _cell(row, ci_pay3a)
        mat       = _cell(row, ci_mat)
        comm1a    = _cell(row, ci_comm1a)
        comm2a    = _cell(row, ci_comm2a)

        if proj_id in existing:
            ex = existing[proj_id]
            active = str(ex[0]).strip().upper() if ex else ""
            if active == "TRUE":
                # Preserve the user's active override exactly; just refresh reference cols
                preserved = list(ex) + [""] * (19 - len(ex))
                preserved[16] = fin_type   # col Q: Finance Type
                preserved[17] = stage      # col R: Stage
                preserved[18] = sc         # col S: SC Date
                new_rows.append((True, preserved))
                continue
            # Not active — refresh baseline values from pipeline
            notes = ex[6] if len(ex) > 6 else ""
        else:
            notes = ""

        pipeline_row = [
            False,       # A: Active (unchecked)
            proj_id,     # B: Project ID
            customer,    # C: Customer
            pay1d,       # D: Payment 1 Date
            pay2d,       # E: Payment 2 Date
            pay3d,       # F: Payment 3 Date
            notes,       # G: Notes
            pay1a,       # H: Payment 1 Amt
            pay2a,       # I: Payment 2 Amt
            pay3a,       # J: Payment 3 Amt
            mat,         # K: Materials Actual
            comm1a,      # L: Comm Payout 1 Amt
            comm2a,      # M: Comm Payout 2 Amt
            "",          # N: Holdback Date
            "",          # O: Holdback Amt
            "",          # P: CT Green Paid
            fin_type,    # Q: Finance Type (ref)
            stage,       # R: Stage (ref)
            sc,          # S: SC Date (ref)
        ]
        new_rows.append((False, pipeline_row))

    # Preserve any override rows not in current pipeline as-is (no stale note)
    for proj_id, ex_row in existing.items():
        if proj_id in seen_in_pipeline:
            continue
        active = str(ex_row[0]).strip().upper() if ex_row else ""
        preserved = list(ex_row) + [""] * (19 - len(ex_row))
        new_rows.append((active == "TRUE", preserved))

    # Sort: Active=TRUE first, then by project ID
    new_rows.sort(key=lambda x: (not x[0], x[1][1]))

    write_rows = [r for _, r in new_rows]

    # Clear existing body and rewrite
    sheets.values().clear(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{CASHFLOW_OVERRIDES_TAB}'!A2:S500",
    ).execute()

    if write_rows:
        sheets.values().update(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{CASHFLOW_OVERRIDES_TAB}'!A2",
            valueInputOption="USER_ENTERED",
            body={"values": write_rows},
        ).execute()

    # Apply checkbox data validation to col A
    meta = sheets.get(spreadsheetId=CASHFLOW_SHEET_ID).execute()
    overrides_sheet_id = next(
        s["properties"]["sheetId"] for s in meta["sheets"]
        if s["properties"]["title"] == CASHFLOW_OVERRIDES_TAB
    )
    sheets.batchUpdate(
        spreadsheetId=CASHFLOW_SHEET_ID,
        body={"requests": [{
            "setDataValidation": {
                "range": {
                    "sheetId": overrides_sheet_id,
                    "startRowIndex": 1,
                    "endRowIndex": 1 + len(write_rows),
                    "startColumnIndex": 0,
                    "endColumnIndex": 1,
                },
                "rule": {
                    "condition": {"type": "BOOLEAN"},
                    "showCustomUi": True,
                    "strict": True,
                },
            }
        }]},
    ).execute()

    active_count = sum(1 for active, _ in new_rows if active)
    inactive_count = len(new_rows) - active_count
    logger.info(f"_populate_overrides_from_pipeline: {active_count} active, {inactive_count} inactive, pipeline tab={tab_name}")
    return {
        "status": "ok",
        "pipeline_tab": tab_name,
        "total_projects": len(new_rows),
        "active_overrides": active_count,
        "pipeline_rows_added_or_refreshed": inactive_count,
    }


def _write_weekly_payments_tab(svc, rows: list[dict]) -> None:
    """
    Write (or overwrite) a 'Weekly Payments' tab that shows one row per
    payment event, sorted by payment date, so it's easy to see what's
    expected each week.

    Columns:
      A  Week Of          (Monday of the payment week, YYYY-MM-DD)
      B  Payment Date
      C  Customer
      D  Finance Type
      E  Payment Type     (e.g. "LR 80% Draw", "LR 20% Final", "Cash Progress 60%", …)
      F  Amount
      G  Commission Date
      H  Commission Amt
      I  Stage
      J  SC / Projected SC
      K  Project ID
      L  Zoho Link
    """
    sheets = svc.spreadsheets()
    today = datetime.date.today()

    tab_name = CASHFLOW_WEEKLY_TAB

    # Delete and recreate tab
    existing = sheets.get(spreadsheetId=CASHFLOW_SHEET_ID).execute()
    for s in existing.get("sheets", []):
        if s["properties"]["title"] == tab_name:
            sheets.batchUpdate(
                spreadsheetId=CASHFLOW_SHEET_ID,
                body={"requests": [{"deleteSheet": {"sheetId": s["properties"]["sheetId"]}}]}
            ).execute()
            break

    resp = sheets.batchUpdate(
        spreadsheetId=CASHFLOW_SHEET_ID,
        body={"requests": [{"addSheet": {"properties": {"title": tab_name}}}]}
    ).execute()
    sheet_id = resp["replies"][0]["addSheet"]["properties"]["sheetId"]

    zoho_base = "https://crm.zoho.com/crm/heliosolar/tab/CustomModule6/"

    def week_of(date_str):
        """Return the Monday of the week containing date_str."""
        try:
            d = datetime.date.fromisoformat(date_str)
            return (d - datetime.timedelta(days=d.weekday())).isoformat()
        except (ValueError, TypeError):
            return ""

    event_rows = []

    for row in rows:
        finance_type = row.get("finance_type", "")
        if finance_type == "PPA":
            finance_type = "LR"
        lending_status = row.get("lending_status", "")
        stage = row.get("stage", "")
        sc_date_str = row.get("substantial_completion", "")
        created_date_str = row.get("created_date", "")
        d = row.get("data", {})
        customer = row.get("customer", "")
        project_id = row.get("project_id", "")
        zoho_id = row.get("zoho_record_id", "")
        zoho_link = f'=HYPERLINK("{zoho_base}{zoho_id}","Zoho")' if zoho_id else ""

        system_watts = d.get("system_size_watts") or int(row.get("system_kw_zoho", 0) * 1000)
        base_price = d.get("base_price") or row.get("base_price_zoho", 0)
        contract_price = d.get("final_system_price") or base_price
        base_ppw = base_price / system_watts if system_watts else 0
        base_commission = max(0, (base_ppw - COMMISSION_PPW_FLOOR) * system_watts) if system_watts else 0
        consultant_comp_ppw = float(d.get("consultant_comp_ppw") or 0)
        total_commission = round(base_commission + consultant_comp_ppw * system_watts, 2)
        referral_flat = float(d.get("referral_flat") or 0)
        materials_est = round(system_watts * CASHFLOW_MATERIALS_PPW, 2) if system_watts and finance_type == "LR" else 0

        is_projected_sc = False
        effective_sc_str = sc_date_str
        if not sc_date_str and stage in CASHFLOW_STAGE_DAYS_TO_SC:
            days_to_sc = CASHFLOW_STAGE_DAYS_TO_SC[stage]
            effective_sc_str = (today + datetime.timedelta(days=days_to_sc)).isoformat()
            is_projected_sc = True

        sc_display = f"~{effective_sc_str}" if is_projected_sc else (sc_date_str or "(no SC)")

        def add_event(pay_date, pay_type, pay_amt, comm_date="", comm_amt=""):
            if not pay_date:
                return
            event_rows.append([
                week_of(pay_date),
                pay_date,
                customer,
                finance_type,
                pay_type,
                pay_amt,
                comm_date,
                comm_amt,
                stage,
                sc_display,
                project_id,
                zoho_link,
            ])

        pov = row.get("payment_overrides", {})

        if finance_type == "LR" and effective_sc_str:
            try:
                sc = datetime.date.fromisoformat(effective_sc_str)
                draw_date_str = pov.get("payment1") or _next_monday_on_or_after(sc + datetime.timedelta(days=14)).isoformat()
                final_date_str = pov.get("payment2") or _next_monday_on_or_after(sc + datetime.timedelta(days=33)).isoformat()
                mat = materials_est if isinstance(materials_est, (int, float)) else 0
                draw_amt = round(contract_price * 0.8 - mat, 2)
                final_amt = round(contract_price * 0.2 - CASHFLOW_LR_WARRANTY, 2)
                comm1_amt = round(total_commission * 0.8 + referral_flat, 2)
                comm2_amt = round(total_commission * 0.2, 2)

                if lending_status not in CASHFLOW_LR_DRAW_PAID_STATUSES:
                    add_event(draw_date_str, "LR 80% Draw", draw_amt, draw_date_str, comm1_amt)
                add_event(final_date_str, "LR 20% Final", final_amt, final_date_str, comm2_amt)
                # DC holdback: 25 days after activation — only if not yet activated
                if system_watts and lending_status not in CASHFLOW_FULLY_PAID_STATUSES:
                    holdback_date_str = (datetime.date.fromisoformat(final_date_str) + datetime.timedelta(days=25)).isoformat()
                    holdback_amt = round(system_watts * _lr_holdback_ppw(created_date_str), 2)
                    add_event(holdback_date_str, "LR DC Holdback", holdback_amt)
            except (ValueError, TypeError):
                pass

        elif finance_type == "CASH" and effective_sc_str:
            try:
                sc = datetime.date.fromisoformat(effective_sc_str)
                if created_date_str:
                    created = datetime.date.fromisoformat(created_date_str)
                    deposit_date_str = pov.get("payment1") or (created + datetime.timedelta(days=11)).isoformat()
                else:
                    deposit_date_str = pov.get("payment1") or today.isoformat()
                progress_date_str = pov.get("payment2") or (sc - datetime.timedelta(days=5)).isoformat()
                final_date_str = pov.get("payment3") or (sc + datetime.timedelta(days=26)).isoformat()

                if lending_status not in CASHFLOW_LR_DRAW_PAID_STATUSES and lending_status not in CASHFLOW_CASH_PROGRESS_PAID_STATUSES:
                    add_event(deposit_date_str, "Cash 20% Deposit",
                              round(contract_price * 0.2, 2),
                              deposit_date_str, round(total_commission * 0.2, 2))
                if lending_status not in CASHFLOW_CASH_PROGRESS_PAID_STATUSES:
                    add_event(progress_date_str, "Cash 60% Progress",
                              round(contract_price * 0.6, 2),
                              progress_date_str, round(total_commission * 0.6, 2))
                add_event(final_date_str, "Cash 20% Final",
                          round(contract_price * 0.2, 2),
                          final_date_str, round(total_commission * 0.2 + referral_flat, 2))
            except (ValueError, TypeError):
                pass

        elif effective_sc_str:
            try:
                sc = datetime.date.fromisoformat(effective_sc_str)
                pay_date_str = pov.get("payment1") or sc.isoformat()
                add_event(pay_date_str, "Loan / Full Payment", contract_price,
                          pay_date_str, round(total_commission + referral_flat, 2))
            except (ValueError, TypeError):
                pass

    # Sort by payment date
    event_rows.sort(key=lambda r: r[1] if r[1] else "9999")

    headers = [
        "Week Of", "Payment Date", "Customer", "Finance Type", "Payment Type",
        "Amount", "Commission Date", "Commission Amt",
        "Stage", "SC / Projected SC", "Project ID", "Zoho Link",
    ]
    value_rows = [headers] + event_rows

    sheets.values().update(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{tab_name}'!A1",
        valueInputOption="USER_ENTERED",
        body={"values": value_rows},
    ).execute()

    dollar_cols = [5, 7]  # 0-indexed: F=5, H=7
    dollar_fmt = {"numberFormat": {"type": "CURRENCY", "pattern": '"$"#,##0.00'}}
    format_requests = [
        {
            "repeatCell": {
                "range": {"sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": 1},
                "cell": {"userEnteredFormat": {"textFormat": {"bold": True}}},
                "fields": "userEnteredFormat.textFormat.bold",
            }
        },
        {
            "updateSheetProperties": {
                "properties": {
                    "sheetId": sheet_id,
                    "gridProperties": {"frozenRowCount": 1},
                },
                "fields": "gridProperties.frozenRowCount",
            }
        },
        *[
            {
                "repeatCell": {
                    "range": {
                        "sheetId": sheet_id,
                        "startRowIndex": 1,
                        "startColumnIndex": col,
                        "endColumnIndex": col + 1,
                    },
                    "cell": {"userEnteredFormat": dollar_fmt},
                    "fields": "userEnteredFormat.numberFormat",
                }
            }
            for col in dollar_cols
        ],
    ]
    sheets.batchUpdate(
        spreadsheetId=CASHFLOW_SHEET_ID,
        body={"requests": format_requests}
    ).execute()
    logger.info(f"_write_weekly_payments_tab: wrote {len(event_rows)} payment events")


def _compute_cashflow_row(row: dict, today: datetime.date, zoho_base: str, aurora_base: str):
    """
    Compute the Pipeline tab row values and weekly payment events for a single
    project row (with 'data' key containing Aurora fields and optional
    'payment_overrides' key).

    Returns (pipeline_row_list, pay_events_list).
    pay_events_list entries: [pay_date, customer, finance_type, pay_type,
                               pay_amt, comm_date, comm_amt, stage, sc_display,
                               project_id, zoho_link]  (11 fields, week_of prepended by caller)
    """
    zoho_id = row.get("zoho_record_id", "")
    aurora_id = row.get("aurora_project_id", "")
    zoho_link = f'=HYPERLINK("{zoho_base}{zoho_id}","Zoho")' if zoho_id else ""
    aurora_link = f'=HYPERLINK("{aurora_base}{aurora_id}","Aurora")' if aurora_id else ""

    finance_type = row.get("finance_type", "")
    if finance_type == "PPA":
        finance_type = "LR"  # Lightreach is a PPA product — treat identically
    lending_status = row.get("lending_status", "")
    stage = row.get("stage", "")
    sc_date_str = row.get("substantial_completion", "")
    created_date_str = row.get("created_date", "")
    d = row.get("data", {})
    pov = row.get("payment_overrides", {})
    customer = row.get("customer", "")
    project_id = row.get("project_id", "")

    system_watts = d.get("system_size_watts") or int(row.get("system_kw_zoho", 0) * 1000)
    system_kw = round(system_watts / 1000, 3) if system_watts else row.get("system_kw_zoho", 0)
    base_price = d.get("base_price") or row.get("base_price_zoho", 0)
    # Use final system price (base + adders - discounts) for payment amounts; fall back to base_price
    contract_price = d.get("final_system_price") or base_price
    rev_ppw = round(contract_price / system_watts, 4) if system_watts else row.get("price_per_watt_zoho", 0)
    base_ppw = base_price / system_watts if system_watts else 0
    base_commission = max(0, (base_ppw - COMMISSION_PPW_FLOOR) * system_watts) if system_watts else 0
    consultant_comp_ppw = float(d.get("consultant_comp_ppw") or 0)
    total_commission = round(base_commission + consultant_comp_ppw * system_watts, 2)
    referral_flat = float(d.get("referral_flat") or 0)
    # See the identical comment in _write_cashflow_tab's row loop -- no Aurora
    # commission data is a distinct fact from "no adders", so None not 0.
    has_commission_data = "error" not in d
    subcontractor_total = d.get("subcontractor_total", 0) if has_commission_data else None
    subcontractor_notes = d.get("subcontractor_notes", "") if has_commission_data else "NO ADDER DATA (no Aurora commission data for this project)"
    materials_est = round(system_watts * CASHFLOW_MATERIALS_PPW, 2) if system_watts else ""
    if pov.get("materials") is not None:
        materials_est = pov["materials"]

    is_projected_sc = False
    effective_sc_str = sc_date_str
    if not sc_date_str and stage in CASHFLOW_STAGE_DAYS_TO_SC:
        effective_sc_str = (today + datetime.timedelta(days=CASHFLOW_STAGE_DAYS_TO_SC[stage])).isoformat()
        is_projected_sc = True
    sc_display = f"~{effective_sc_str}" if is_projected_sc else (sc_date_str or "(no SC)")

    payment1_date = payment1_amt = ""
    payment2_date = payment2_amt = ""
    payment3_date = payment3_amt = ""
    comm_payout1_date = comm_payout1_amt = ""
    comm_payout2_date = comm_payout2_amt = ""
    comm_payout3_date = comm_payout3_amt = ""
    holdback_date = holdback_amt = ""

    if finance_type in ("LR", "SG") and effective_sc_str:
        try:
            sc = datetime.date.fromisoformat(effective_sc_str)
            # Materials deducted from draw only for LR (not SG)
            mat = materials_est if (isinstance(materials_est, (int, float)) and finance_type == "LR") else 0
            warranty = CASHFLOW_LR_WARRANTY if finance_type == "LR" else 0
            payment1_date = _next_monday_on_or_after(sc + datetime.timedelta(days=14)).isoformat()
            payment1_amt = round(contract_price * 0.8 - mat, 2)
            payment2_date = _next_monday_on_or_after(sc + datetime.timedelta(days=33)).isoformat()
            payment2_amt = round(contract_price * 0.2 - warranty, 2)
            comm_payout1_date = payment1_date
            comm_payout1_amt = round(total_commission * 0.8 + referral_flat, 2)
            comm_payout2_date = payment2_date
            comm_payout2_amt = round(total_commission * 0.2, 2)
            # M1 already received — keep date/amount so it stays visible in the
            # correct week as received revenue rather than disappearing entirely.
        except (ValueError, TypeError):
            pass

    elif finance_type == "CASH" and effective_sc_str:
        try:
            sc = datetime.date.fromisoformat(effective_sc_str)
            if created_date_str:
                created = datetime.date.fromisoformat(created_date_str)
                payment1_date = (created + datetime.timedelta(days=11)).isoformat()
            else:
                payment1_date = today.isoformat()
            payment2_date = (sc - datetime.timedelta(days=5)).isoformat()
            payment3_date = (sc + datetime.timedelta(days=7)).isoformat()
            payment1_amt = round(contract_price * 0.2, 2)
            payment2_amt = round(contract_price * 0.6, 2)
            payment3_amt = round(contract_price * 0.2, 2)
            # Commission paid once in full at final payment (100% collected)
            comm_payout1_date = comm_payout1_amt = ""
            comm_payout2_date = comm_payout2_amt = ""
            comm_payout3_date = payment3_date
            comm_payout3_amt = round(total_commission + referral_flat, 2)
            # M1 already received — clear Payment 1
            if lending_status in CASHFLOW_LR_DRAW_PAID_STATUSES:
                payment1_date = payment1_amt = ""
                comm_payout1_date = comm_payout1_amt = ""
            # M1 + M2 both received — clear both, show only DC holdback
            if lending_status in CASHFLOW_LR_ACTIVATION_PAID_STATUSES:
                payment1_date = payment1_amt = ""
                comm_payout1_date = comm_payout1_amt = ""
                payment2_date = payment2_amt = ""
                comm_payout2_date = comm_payout2_amt = ""
            # 60% progress already collected — clear Payment 1 and Payment 2
            if lending_status in CASHFLOW_CASH_PROGRESS_PAID_STATUSES:
                payment1_date = payment1_amt = ""
                comm_payout1_date = comm_payout1_amt = ""
                payment2_date = payment2_amt = ""
                comm_payout2_date = comm_payout2_amt = ""
        except (ValueError, TypeError):
            pass

    elif finance_type == "SE" and effective_sc_str:
        try:
            sc = datetime.date.fromisoformat(effective_sc_str)
            # Payment 1 (33%): loan closes ~10 days after project creation
            if created_date_str:
                created = datetime.date.fromisoformat(created_date_str)
                payment1_date = (created + datetime.timedelta(days=10)).isoformat()
            else:
                payment1_date = (sc - datetime.timedelta(days=60)).isoformat()
            payment1_amt = round(contract_price * 0.33, 2)
            comm_payout1_date = payment1_date
            comm_payout1_amt = round(total_commission * 0.33 + referral_flat, 2)
            # Payment 2 (33%): ICA contingent approval + 10 days
            # Use actual ICA date if available; project as SC - 28 days otherwise
            ica_date_str = row.get("ica_contingent_approval", "")
            if ica_date_str:
                ica = datetime.date.fromisoformat(ica_date_str)
            else:
                ica = sc - datetime.timedelta(days=28)
            payment2_date = (ica + datetime.timedelta(days=10)).isoformat()
            payment2_amt = round(contract_price * 0.33, 2)
            comm_payout2_date = payment2_date
            comm_payout2_amt = round(total_commission * 0.33, 2)
            # Payment 3 (34%): PTO + 14 days → next Monday; fall back to SC + 60 if no PTO
            pto_date_str = row.get("pto_date", "")
            if pto_date_str:
                pto = datetime.date.fromisoformat(pto_date_str)
                payment3_date = _next_monday_on_or_after(pto + datetime.timedelta(days=14)).isoformat()
            else:
                payment3_date = _next_monday_on_or_after(sc + datetime.timedelta(days=60)).isoformat()
            payment3_amt = round(contract_price * 0.34, 2)
            comm_payout3_date = payment3_date
            comm_payout3_amt = round(total_commission * 0.34, 2)
        except (ValueError, TypeError):
            pass

    elif effective_sc_str:
        try:
            sc = datetime.date.fromisoformat(effective_sc_str)
            payment1_date = sc.isoformat()
            payment1_amt = contract_price
            comm_payout1_date = sc.isoformat()
            comm_payout1_amt = round(total_commission + referral_flat, 2)
        except (ValueError, TypeError):
            pass

    # Apply manual payment date and amount overrides
    if pov.get("payment1"):
        payment1_date = pov["payment1"]
        comm_payout1_date = pov.get("comm_payout1_date") or pov["payment1"]
    if pov.get("payment2"):
        payment2_date = pov["payment2"]
        comm_payout2_date = pov.get("comm_payout2_date") or pov["payment2"]
    if pov.get("payment3"):
        payment3_date = pov["payment3"]
        comm_payout3_date = pov["payment3"]
    if pov.get("comm_payout1_date") and not pov.get("payment1"):
        comm_payout1_date = pov["comm_payout1_date"]
    if pov.get("comm_payout2_date") and not pov.get("payment2"):
        comm_payout2_date = pov["comm_payout2_date"]
    if pov.get("amount1") is not None:
        payment1_amt = pov["amount1"]
    if pov.get("amount2") is not None:
        payment2_amt = pov["amount2"]
    if pov.get("amount3") is not None:
        payment3_amt = pov["amount3"]
    if pov.get("comm_payout1") is not None:
        comm_payout1_amt = pov["comm_payout1"]
    if pov.get("comm_payout2") is not None:
        comm_payout2_amt = pov["comm_payout2"]

    # Fully-paid project kept in only for CT Green — zero out all cash payment amounts
    # but keep the dates so SolarInsure (which only needs the date) still generates correctly.
    if row.get("ct_green_only"):
        payment1_amt = ""
        payment2_amt = ""
        payment3_amt = ""
        comm_payout1_date = comm_payout1_amt = ""
        comm_payout2_date = comm_payout2_amt = ""
        comm_payout3_date = comm_payout3_amt = ""

    # Status-based clearing for LR/SG — runs AFTER pov overrides so Zoho status always wins.
    # Only revenue payments are cleared (already received from lender); commission payouts
    # remain visible as pending expenses until manually cleared or project fully paid.
    _payment2_date_before_clear = payment2_date  # saved for CT Green before status-based clearing
    if finance_type in ("LR", "SG"):
        if lending_status in CASHFLOW_LR_DRAW_PAID_STATUSES:
            payment1_date = payment1_amt = ""
        # Both M1 and M2 received: clear revenue only; only DC holdback remains.
        if lending_status in CASHFLOW_LR_ACTIVATION_PAID_STATUSES:
            payment1_date = payment1_amt = ""
            payment2_date = payment2_amt = ""

    # Cash materials cost: $1.26/W at 60% progress (Cash) or Payment 2 (SE) date
    cash_materials_date = cash_materials_amt = ""
    if finance_type in ("CASH", "SE") and system_watts and payment2_date:
        cash_materials_date = pov.get("materials_date") or payment2_date
        cash_materials_amt = pov["materials"] if pov.get("materials") is not None else round(system_watts * CASHFLOW_MATERIALS_PPW, 2)

    # CT Green Estates cost: $0.25/W, paid once project is fully paid (activation/final)
    # Only applies to projects with SC date after 2026-06-08 (CT Green contract start)
    # Suppressed only when explicitly marked paid via "CT Green Paid" column in Overrides tab.
    # NOTE: lending_status is intentionally NOT used to suppress CT Green — marking activation
    # paid in Zoho does not mean CT Green has been paid; those are independent events.
    ct_green_date = ct_green_amt = ""
    _ct_green_cutoff = "2026-06-08"
    _sc_for_ct = effective_sc_str or ""
    # CASH/SE deals with a payment3 override are definitionally post-cutoff — bypass the SC check.
    _cash_override_bypasses_cutoff = finance_type in ("CASH", "SE") and bool(pov.get("payment3"))
    if system_watts and not pov.get("ct_green_paid") and (_sc_for_ct > _ct_green_cutoff or _cash_override_bypasses_cutoff):
        if lending_status in CASHFLOW_FULLY_PAID_STATUSES or lending_status in CASHFLOW_LR_ACTIVATION_PAID_STATUSES:
            # Use the computed payment2 date (saved before clearing); override takes precedence
            final_date_for_ct = pov.get("payment2") or _payment2_date_before_clear or effective_sc_str
        elif finance_type == "LR":
            # Use activation payment date; fall back to SC date if activation not yet scheduled
            final_date_for_ct = payment2_date or effective_sc_str
        elif finance_type in ("CASH", "SE"):
            final_date_for_ct = payment3_date
        else:
            final_date_for_ct = payment1_date
        if final_date_for_ct:
            ct_green_date = pov.get("ct_green_date") or final_date_for_ct
            ct_green_amt = round(system_watts * CASHFLOW_CT_GREEN_PPW, 2)
    elif pov.get("ct_green_date") and system_watts and not pov.get("ct_green_paid"):
        # Manual date set even if auto conditions not met
        ct_green_date = pov["ct_green_date"]
        ct_green_amt = round(system_watts * CASHFLOW_CT_GREEN_PPW, 2)

    # Pre-compute LR DC holdback so it lands in the pipeline tab (AH/AI columns).
    # Must happen before pipeline_row is constructed; pay_events uses the same vars below.
    if finance_type == "LR" and system_watts and lending_status not in CASHFLOW_FULLY_PAID_STATUSES:
        try:
            _hb_base = payment2_date or (
                _next_monday_on_or_after(
                    datetime.date.fromisoformat(effective_sc_str) + datetime.timedelta(days=33)
                ).isoformat() if effective_sc_str else None
            )
            if _hb_base:
                holdback_date = pov.get("holdback_date") or (
                    datetime.date.fromisoformat(_hb_base) + datetime.timedelta(days=25)
                ).isoformat()
                holdback_amt = pov.get("holdback_amt") or round(system_watts * _lr_holdback_ppw(created_date_str), 2)
        except (ValueError, TypeError):
            pass

    pipeline_row = [
        customer, project_id, finance_type, stage, sc_display,
        system_kw, rev_ppw, contract_price,
        payment1_date, payment1_amt,
        payment2_date, payment2_amt,
        payment3_date, payment3_amt,
        materials_est,
        "UNKNOWN" if subcontractor_total is None else (subcontractor_total if subcontractor_total else ""),
        subcontractor_notes,
        referral_flat if referral_flat else "", total_commission,
        comm_payout1_date, comm_payout1_amt,
        comm_payout2_date, comm_payout2_amt,
        comm_payout3_date, comm_payout3_amt,
        zoho_link, aurora_link,
        ct_green_date, ct_green_amt,
        cash_materials_date, cash_materials_amt,
        round(system_watts * 0.10, 2) if (finance_type not in ("LR", "SG") and system_watts) else "",
        created_date_str,
        holdback_date, holdback_amt,
    ]

    PAYMENT_TYPE_MAP = {
        ("LR",   0): "LR/SG M1",
        ("LR",   1): "LR/SG M2",
        ("SG",   0): "LR/SG M1",
        ("SG",   1): "LR/SG M2",
        ("CF",   0): "CF M1",
        ("CF",   1): "CF M2",
        ("SE",   0): "SE M1",
        ("SE",   1): "SE M2",
        ("SE",   2): "SE M3",
        ("CASH", 0): "Cash Deposit",
        ("CASH", 1): "Cash Progress",
        ("CASH", 2): "Cash Final",
    }
    pay_slots = [
        (payment1_date, payment1_amt, comm_payout1_date, comm_payout1_amt),
        (payment2_date, payment2_amt, comm_payout2_date, comm_payout2_amt),
        (payment3_date, payment3_amt, comm_payout3_date, comm_payout3_amt),
    ]
    pay_events = []
    for i, (pd, pa, cd, ca) in enumerate(pay_slots):
        pay_type = PAYMENT_TYPE_MAP.get((finance_type, i), "Loan / Full Payment")
        if not pd or not pa:
            # Revenue already received; emit commission-only event if commission is still pending.
            try:
                if cd and ca and float(str(ca).replace(",", "")) > 0:
                    pay_events.append([cd, customer, finance_type, pay_type, "", cd, ca, stage, sc_display, project_id, zoho_link])
            except (ValueError, TypeError):
                pass
            continue
        pay_events.append([pd, customer, finance_type, pay_type, pa, cd, ca, stage, sc_display, project_id, zoho_link])

    if ct_green_date and ct_green_amt:
        pay_events.append([ct_green_date, customer, finance_type, "CT Green Estates", ct_green_amt,
                           "", "", stage, sc_display, project_id, zoho_link])

    if cash_materials_date and cash_materials_amt:
        pay_events.append([cash_materials_date, customer, finance_type, "Cash Materials", cash_materials_amt,
                           "", "", stage, sc_display, project_id, zoho_link])

    # LR DC Holdback — already computed above before pipeline_row; just emit the pay event.
    if holdback_date and holdback_amt:
        pay_events.append([holdback_date, customer, finance_type, "LR DC Holdback", holdback_amt,
                           "", "", stage, sc_display, project_id, zoho_link])

    # SolarInsure: $0.10/watt at final payment for non-LR projects
    if finance_type not in ("LR", "SG") and system_watts:
        si_date = payment3_date or payment2_date or payment1_date
        if si_date:
            si_amt = round(system_watts * 0.10, 2)
            pay_events.append([si_date, customer, finance_type, "SolarInsure", si_amt,
                               "", "", stage, sc_display, project_id, zoho_link])

    # Subcontractor payments — paid in same proportions as project payments received
    if subcontractor_total and subcontractor_total > 0:
        if finance_type == "LR":
            sub_slots = [
                (payment1_date, round(subcontractor_total * 0.8, 2)),
                (payment2_date, round(subcontractor_total * 0.2, 2)),
            ]
        elif finance_type == "CASH":
            sub_slots = [
                (payment1_date, round(subcontractor_total * 0.2, 2)),
                (payment2_date, round(subcontractor_total * 0.6, 2)),
                (payment3_date, round(subcontractor_total * 0.2, 2)),
            ]
        elif finance_type == "SE":
            sub_slots = [
                (payment1_date, round(subcontractor_total * 0.33, 2)),
                (payment2_date, round(subcontractor_total * 0.33, 2)),
                (payment3_date, round(subcontractor_total * 0.34, 2)),
            ]
        else:
            sub_slots = [(payment1_date, subcontractor_total)]
        for sub_date, sub_amt in sub_slots:
            if sub_date and sub_amt:
                pay_events.append([sub_date, customer, finance_type, "Subcontractor", sub_amt,
                                   "", "", stage, sc_display, project_id, zoho_link])

    return pipeline_row, pay_events


def _write_weekly_payments_from_events(svc, weekly_events: list) -> None:
    """Write the Weekly Payments tab from pre-sorted event rows."""
    sheets = svc.spreadsheets()
    tab_name = CASHFLOW_WEEKLY_TAB

    existing = sheets.get(spreadsheetId=CASHFLOW_SHEET_ID).execute()
    weekly_sheet_id = None
    for s in existing.get("sheets", []):
        if s["properties"]["title"] == tab_name:
            weekly_sheet_id = s["properties"]["sheetId"]
            break

    if weekly_sheet_id is None:
        resp = sheets.batchUpdate(
            spreadsheetId=CASHFLOW_SHEET_ID,
            body={"requests": [{"addSheet": {"properties": {"title": tab_name}}}]}
        ).execute()
        weekly_sheet_id = resp["replies"][0]["addSheet"]["properties"]["sheetId"]
    else:
        # Clear existing content so filter views are preserved
        sheets.values().clear(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{tab_name}'!A:Z",
        ).execute()

    headers = [
        "Week Of", "Payment Date", "Customer", "Finance Type", "Payment Type",
        "Amount", "Commission Date", "Commission Amt",
        "Stage", "SC / Projected SC", "Project ID", "Zoho Link",
    ]
    # Write data without relying on USER_ENTERED to parse HYPERLINK — replace
    # zoho_link cells with empty placeholder so the main write is plain data.
    plain_events = [evt[:11] + [""] for evt in weekly_events]
    sheets.values().update(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{tab_name}'!A1",
        valueInputOption="USER_ENTERED",
        body={"values": [headers] + plain_events},
    ).execute()

    # Write HYPERLINK formulas for column L (Zoho Link) explicitly via formulaValue
    formula_requests = []
    for row_idx, evt in enumerate(weekly_events):
        formula = evt[11] if len(evt) > 11 else ""
        if formula and formula.startswith("="):
            formula_requests.append({
                "updateCells": {
                    "range": {
                        "sheetId": weekly_sheet_id,
                        "startRowIndex": row_idx + 1,
                        "endRowIndex": row_idx + 2,
                        "startColumnIndex": 11,
                        "endColumnIndex": 12,
                    },
                    "rows": [{"values": [{"userEnteredValue": {"formulaValue": formula}}]}],
                    "fields": "userEnteredValue",
                }
            })
    if formula_requests:
        sheets.batchUpdate(
            spreadsheetId=CASHFLOW_SHEET_ID,
            body={"requests": formula_requests},
        ).execute()

    dollar_fmt = {"numberFormat": {"type": "CURRENCY", "pattern": '"$"#,##0.00'}}
    sheets.batchUpdate(
        spreadsheetId=CASHFLOW_SHEET_ID,
        body={"requests": [
            {
                "repeatCell": {
                    "range": {"sheetId": weekly_sheet_id, "startRowIndex": 0, "endRowIndex": 1},
                    "cell": {"userEnteredFormat": {"textFormat": {"bold": True}}},
                    "fields": "userEnteredFormat.textFormat.bold",
                }
            },
            {
                "updateSheetProperties": {
                    "properties": {"sheetId": weekly_sheet_id, "gridProperties": {"frozenRowCount": 1}},
                    "fields": "gridProperties.frozenRowCount",
                }
            },
            *[
                {
                    "repeatCell": {
                        "range": {"sheetId": weekly_sheet_id, "startRowIndex": 1,
                                  "startColumnIndex": col, "endColumnIndex": col + 1},
                        "cell": {"userEnteredFormat": dollar_fmt},
                        "fields": "userEnteredFormat.numberFormat",
                    }
                }
                for col in [5, 7]
            ],
        ]},
    ).execute()
    logger.info(f"_write_weekly_payments_from_events: wrote {len(weekly_events)} events")


CASHFLOW_README_TAB = "README"
CASHFLOW_SUMMARY_TAB = "Summary"


def _write_readme_tab(svc) -> None:
    """Overwrite column A of the README tab with current documentation.
    Columns B+ are left untouched so existing buttons are preserved."""
    readme_rows = [
        ["Helio Solar — Dashboard README"],
        [""],
        ["HOW TO RUN:"],
        ["  All actions are available from the Helio menu in the Google Sheets menu bar."],
        [""],
        ["  • Run Cash Flow — pulls fresh data from Zoho + Aurora, creates a new dated Pipeline tab,"],
        ["    rebuilds Weekly Payments and Summary, and updates all Cash Flow formulas. Takes ~2-3 min."],
        ["  • Apply Overrides — applies manual payment date overrides from the Overrides tab without"],
        ["    re-fetching all data. Use for quick date tweaks between full syncs."],
        ["  • Sync Expenses — regenerates recurring expense rows from the Config tab. Also updates"],
        ["    the 'Paid This Week' row in Cash Flow (row 32)."],
        ["  • Sync Submissions — promotes approved rows from the Submissions tab into Expenses."],
        ["  • Rebuild Dashboard Structure — recreates all tab layouts and formulas. Use after structural"],
        ["    changes or if the Cash Flow tab looks broken. Does not delete manual entries."],
        [""],
        ["TABS:"],
        ["  • Cash Flow — 17-week weekly forecast. Green = money in, Red = money out."],
        ["    Row 30 (TOTAL MONEY OUT) = only rows NOT marked Paid — your go-forward view."],
        ["    Row 31 (NET CASH FLOW) = TOTAL MONEY IN minus TOTAL MONEY OUT."],
        ["    Row 32 (Paid This Week) = expenses already marked Paid; excluded from the totals above."],
        ["  • Summary — P&L view: Revenue → Gross Profit → Operating Expenses → Net Income."],
        ["    Use the 'Through Date' cell at the top to filter the P&L to any week."],
        ["  • Revenue — auto-written on each Cash Flow run. Category='Manual' rows are preserved."],
        ["  • Expenses — recurring costs from Config + project costs + approved Submissions."],
        ["    Column F (Status): 'Active' (default) or 'Paid'. Setting a row to 'Paid' removes it from"],
        ["    Cash Flow totals immediately. Paid markings survive every sync and cashflow run."],
        ["    Column E (Recurring): 'Yes' = Config-driven, 'No' = manual (always preserved), 'Auto' = project."],
        ["  • Inputs — set your opening balance and date here."],
        ["  • Config — define recurring expenses. Columns:"],
        ["    A=Name, B=Category, C=Amount, D=Frequency (weekly/monthly), E=Billing Day, F=Status, G=Skip Weeks"],
        ["    Skip Weeks (col G): comma-separated dates (YYYY-MM-DD or M/D/YYYY) to skip for that item."],
        ["  • Submissions — Google Form responses. Set Status='Approved' then run Sync Submissions."],
        ["  • Overrides — manually override payment dates/amounts by Project ID. Columns:"],
        ["    A=Project ID, B=Customer (ignored), C=Pay1 Date, D=Pay2 Date, E=Pay3 Date, F=Notes,"],
        ["    G=Pay1 Amt, H=Pay2 Amt, I=Pay3 Amt, J=Materials $, K=Comm Payout1 $, L=Comm Payout2 $,"],
        ["    M=Holdback Date, N=Holdback Amt. Dates in YYYY-MM-DD. Prefix row with # to disable."],
        ["  • Pipeline [date] — auto-generated; one row per active project with all payment dates/amounts."],
        ["  • Weekly Payments — chronological list of all payment events."],
        [""],
        ["TRUE-UP WORKFLOW (end-of-week):"],
        ["  1. Go to the Expenses tab."],
        ["  2. For each expense that has already been paid, set column F to 'Paid'."],
        ["  3. The expense disappears from TOTAL MONEY OUT immediately (formula filters to Active only)."],
        ["  4. Row 32 in Cash Flow shows the total of all Paid expenses for each week."],
        ["  5. Run any sync — the Paid markings are preserved automatically."],
        ["  Note: manually-added rows (col E = 'No') are always preserved across syncs."],
        [""],
        ["STATUS-BASED AUTO-CLEARING (LR projects):"],
        ["  When a project's Zoho lending status advances, revenue dates are auto-cleared from Cash Flow:"],
        ["  • 'LR - Install Package Paid' → M1 draw cleared (already received)"],
        ["  • 'LR - Activation Package Submitted' → M1 draw cleared"],
        ["  • 'LR - Activation Package Paid' → both M1 and M2 cleared"],
        ["  Commission payouts are NOT cleared — they remain until the project is fully paid."],
        [""],
        ["PAYMENT LOGIC:"],
        ["  LR (Lightreach):"],
        ["    • 80% draw ~14 days post-SC = Contract Price × 80% − materials ($1.26/W)"],
        ["    • 20% final ~33 days post-SC = Contract Price × 20% − $250 warranty"],
        ["    • DC Holdback = $0.20/W (created ≥ 2026-03-06) or $0.05/W (older), 25 days after M2"],
        ["    • Commissions: 80% with draw, 20% with final"],
        [""],
        ["  CASH:"],
        ["    • 20% deposit ~11 days after contract signed"],
        ["    • 60% progress ~5 days before SC"],
        ["    • 20% final ~7 days post-SC"],
        ["    • Materials: $1.26/W shown in column O; date follows Payment 2 date"],
        ["    • Commissions: 20% / 60% / 20%"],
        [""],
        ["  SE (Smart E-Loan):"],
        ["    • Three payments of 33% / 33% / 34% at 14 / 33 / 60 days post-SC"],
        ["    • Materials: $1.26/W at Payment 2 date"],
        [""],
        ["COSTS:"],
        ["  • CT Green Estates: $0.25/W at final payment date (pre-2026-06-08 cutoff only)"],
        ["  • SolarInsure / Warranty: $0.10/W at final payment (non-LR projects)"],
        ["  • Subcontractor: pulled from Aurora project notes per project"],
        ["  • Commissions: above $2.50/W floor on base price + consultant $/W"],
    ]

    sheets = svc.spreadsheets()
    # Create README tab if it doesn't exist
    existing_tabs = {s["properties"]["title"] for s in sheets.get(spreadsheetId=CASHFLOW_SHEET_ID).execute().get("sheets", [])}
    if CASHFLOW_README_TAB not in existing_tabs:
        sheets.batchUpdate(
            spreadsheetId=CASHFLOW_SHEET_ID,
            body={"requests": [{"addSheet": {"properties": {"title": CASHFLOW_README_TAB}}}]},
        ).execute()

    sheets.values().update(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{CASHFLOW_README_TAB}'!A1:A{len(readme_rows)}",
        valueInputOption="RAW",
        body={"values": readme_rows},
    ).execute()
    logger.info("_write_readme_tab: README tab updated")


def _write_summary_tab(svc, pipeline_tab_name: str) -> None:
    """Create/replace a Summary tab with totals pulled from the Pipeline tab."""
    sheets = svc.spreadsheets()
    p = pipeline_tab_name

    # Delete existing Summary tab if present
    existing = sheets.get(spreadsheetId=CASHFLOW_SHEET_ID).execute()
    for s in existing.get("sheets", []):
        if s["properties"]["title"] == CASHFLOW_SUMMARY_TAB:
            sheets.batchUpdate(
                spreadsheetId=CASHFLOW_SHEET_ID,
                body={"requests": [{"deleteSheet": {"sheetId": s["properties"]["sheetId"]}}]}
            ).execute()
            break

    resp = sheets.batchUpdate(
        spreadsheetId=CASHFLOW_SHEET_ID,
        body={"requests": [{"addSheet": {"properties": {"title": CASHFLOW_SUMMARY_TAB, "gridProperties": {"columnCount": 4, "rowCount": 45}}}}]}
    ).execute()
    sheet_id = resp["replies"][0]["addSheet"]["properties"]["sheetId"]

    # P&L pulls from Cash Flow tab filtered by "Through Date" in Summary!B2.
    # If B2 is blank, sums all 17 weeks. Cash Flow row 2 has week-start date serials.
    cf = "Cash Flow"
    thru = "Summary!$B$2"   # the user-editable "through date" cell

    def cf_sum(row):
        # SUMPRODUCT: include week column only if its date (row 2) <= through date.
        # If through-date cell is blank, include all columns (treat as very large date).
        return (
            f"=SUMPRODUCT(('{cf}'!B2:R2<=IF({thru}=\"\",99999999,{thru}))"
            f"*('{cf}'!B{row}:R{row}))"
        )

    # Row references (sheet rows, 1-indexed):
    # Revenue section starts at sheet row 5 (0-idx 4), data rows:
    #   5=LR/SG M1, 6=LR/SG M2, 7=CF M1, 8=CF M2, 9=SE M1, 10=SE M2, 11=SE M3
    #   12=Cash Deposit, 13=Cash Progress, 14=Cash Final, 15=Manual, 16=LR DC Holdback
    #   17=TOTAL MONEY IN
    # Cost rows: 19=Payroll, 20=Subcontractor, 21=Materials, 22=Commissions
    #            23=SolarInsure, 24=Debt, 25=Subscriptions, 26=Office, 27=Fleet, 28=Misc, 29=CT Green
    #            30=TOTAL MONEY OUT, 31=NET

    # P&L sheet row layout (1-indexed for formula references):
    # 1  = title
    # 2  = blank
    # 3  = REVENUE header
    # 4  = col headers
    # 5-15 = revenue line items
    # 16 = blank
    # 17 = TOTAL REVENUE         ← B17
    # 18 = blank
    # 19 = COST OF REVENUE header
    # 20 = col headers
    # 21-26 = COGS line items
    # 27 = blank
    # 28 = GROSS PROFIT          ← B28 = B17 - sum(B21:B26)
    # 29 = blank
    # 30 = OPERATING EXPENSES header
    # 31 = col headers
    # 32-37 = OpEx line items
    # 38 = blank
    # 39 = TOTAL OPERATING EXPENSES ← B39
    # 40 = blank
    # 41 = NET INCOME            ← B41 = B28 - B39
    # 42 = blank
    # 43 = Project Count

    rows = [
        # Row 1
        ["Helio Solar — Profit & Loss", "", "", ""],
        # Row 2 — through-date filter (user edits col B; leave blank for all weeks)
        ["Through Date", "", "", "← Enter a week date to filter (leave blank for all weeks)"],
        # Row 3 — blank spacer
        ["", "", "", ""],
        # Row 4 — REVENUE section header
        ["REVENUE", "", "", ""],
        # Row 5 — column headers
        ["", "Amount", "% of Revenue", ""],
        # Rows 6-16 — revenue line items
        ["  LR/SG M1 — 80% Draws",   cf_sum(5),  "=B6/B$19",  ""],
        ["  LR/SG M2 — 20% Finals",  cf_sum(6),  "=B7/B$19",  ""],
        ["  CF M1",                  cf_sum(7),  "=B8/B$19",  ""],
        ["  CF M2",                  cf_sum(8),  "=B9/B$19",  ""],
        ["  SE M1",                  cf_sum(9),  "=B10/B$19", ""],
        ["  SE M2",                  cf_sum(10), "=B11/B$19", ""],
        ["  SE M3",                  cf_sum(11), "=B12/B$19", ""],
        ["  Cash Deposit",           cf_sum(12), "=B13/B$19", ""],
        ["  Cash Progress",          cf_sum(13), "=B14/B$19", ""],
        ["  Cash Final",             cf_sum(14), "=B15/B$19", ""],
        ["  LR DC Holdback",         cf_sum(16), "=B16/B$19", "$0.25/W released ~25 days post-activation"],
        ["  Manual Revenue",         cf_sum(15), "=B17/B$19", ""],
        # Row 18
        ["", "", "", ""],
        # Row 19 — TOTAL REVENUE
        ["TOTAL REVENUE",            cf_sum(17), "",           ""],
        # Row 20
        ["", "", "", ""],
        # Row 21 — COGS header
        ["COST OF REVENUE", "", "", "Direct project costs"],
        # Row 22 — column headers
        ["", "Amount", "% of Revenue", ""],
        # Rows 23-27 — COGS
        ["  Subcontractor",          cf_sum(20), "=B23/B$19", ""],
        ["  Materials",              cf_sum(21), "=B24/B$19", "LR estimates + Cash/SE actuals"],
        ["  Commissions",            cf_sum(22), "=B25/B$19", "Rep + consultant payouts (incl. referrals)"],
        ["  SolarInsure / Warranty", cf_sum(23), "=B26/B$19", "$0.10/W on non-LR projects"],
        ["  CT Green Estates",       cf_sum(29), "=B27/B$19", "$0.25/W on pre-install projects"],
        # Row 28
        ["", "", "", ""],
        # Row 29 — GROSS PROFIT
        ["GROSS PROFIT",             "=B19-SUM(B23:B27)", "=B29/B$19", "Revenue minus direct project costs"],
        # Row 30
        ["", "", "", ""],
        # Row 31 — OPEX header
        ["OPERATING EXPENSES", "", "", "Overhead and fixed costs"],
        # Row 32 — column headers
        ["", "Amount", "% of Revenue", ""],
        # Rows 33-38 — OpEx
        ["  Payroll & Benefits",     cf_sum(19), "=B33/B$19", ""],
        ["  Debt Service",           cf_sum(24), "=B34/B$19", ""],
        ["  Subscriptions",          cf_sum(25), "=B35/B$19", ""],
        ["  Office & Operating",     cf_sum(26), "=B36/B$19", ""],
        ["  Fleet",                  cf_sum(27), "=B37/B$19", ""],
        ["  Misc",                   cf_sum(28), "=B38/B$19", ""],
        # Row 39
        ["", "", "", ""],
        # Row 40 — TOTAL OPEX
        ["TOTAL OPERATING EXPENSES", "=SUM(B33:B38)", "=B40/B$19", ""],
        # Row 41
        ["", "", "", ""],
        # Row 42 — NET INCOME
        ["NET INCOME",               "=B29-B40",  "=B42/B$19", "Gross Profit minus Operating Expenses"],
        # Row 43
        ["", "", "", ""],
        # Row 44
        ["Active Projects",          f"=COUNTA('{p}'!A2:A)", "", ""],
    ]

    sheets.values().update(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{CASHFLOW_SUMMARY_TAB}'!A1",
        valueInputOption="USER_ENTERED",
        body={"values": rows},
    ).execute()

    # Formatting
    # Colors
    dark_green  = {"red": 0.13, "green": 0.37, "blue": 0.20}   # Revenue header
    dark_red    = {"red": 0.50, "green": 0.13, "blue": 0.13}   # COGS header
    dark_blue   = {"red": 0.17, "green": 0.35, "blue": 0.55}   # OpEx header
    mid_green   = {"red": 0.72, "green": 0.88, "blue": 0.75}   # Gross Profit row
    mid_blue    = {"red": 0.68, "green": 0.80, "blue": 0.93}   # Total OpEx row
    gold        = {"red": 1.00, "green": 0.88, "blue": 0.40}   # Net Income row
    white       = {"red": 1.0,  "green": 1.0,  "blue": 1.0}
    col_hdr_bg  = {"red": 0.85, "green": 0.85, "blue": 0.85}

    def section_hdr(row_0, bg):
        return {"repeatCell": {
            "range": {"sheetId": sheet_id, "startRowIndex": row_0, "endRowIndex": row_0+1, "startColumnIndex": 0, "endColumnIndex": 4},
            "cell": {"userEnteredFormat": {"textFormat": {"bold": True, "fontSize": 11, "foregroundColor": white}, "backgroundColor": bg}},
            "fields": "userEnteredFormat(textFormat,backgroundColor)"}}

    def col_hdr(row_0):
        return {"repeatCell": {
            "range": {"sheetId": sheet_id, "startRowIndex": row_0, "endRowIndex": row_0+1, "startColumnIndex": 0, "endColumnIndex": 4},
            "cell": {"userEnteredFormat": {"textFormat": {"bold": True}, "backgroundColor": col_hdr_bg}},
            "fields": "userEnteredFormat(textFormat,backgroundColor)"}}

    def subtotal_row(row_0, bg):
        return {"repeatCell": {
            "range": {"sheetId": sheet_id, "startRowIndex": row_0, "endRowIndex": row_0+1, "startColumnIndex": 0, "endColumnIndex": 3},
            "cell": {"userEnteredFormat": {"textFormat": {"bold": True}, "backgroundColor": bg}},
            "fields": "userEnteredFormat(textFormat,backgroundColor)"}}

    format_requests = [
        # Title (row 0)
        {"repeatCell": {"range": {"sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": 1, "startColumnIndex": 0, "endColumnIndex": 4},
            "cell": {"userEnteredFormat": {"textFormat": {"bold": True, "fontSize": 14}}},
            "fields": "userEnteredFormat.textFormat"}},
        # Through-date label (row 1 = 0-idx 1) — highlight col A label
        {"repeatCell": {"range": {"sheetId": sheet_id, "startRowIndex": 1, "endRowIndex": 2, "startColumnIndex": 0, "endColumnIndex": 1},
            "cell": {"userEnteredFormat": {"textFormat": {"bold": True}}},
            "fields": "userEnteredFormat.textFormat"}},
        # Through-date value cell (B2 = 0-idx row 1 col 1) — yellow highlight + date format
        {"repeatCell": {"range": {"sheetId": sheet_id, "startRowIndex": 1, "endRowIndex": 2, "startColumnIndex": 1, "endColumnIndex": 2},
            "cell": {"userEnteredFormat": {
                "backgroundColor": {"red": 1.0, "green": 0.95, "blue": 0.60},
                "numberFormat": {"type": "DATE", "pattern": "m/d/yyyy"},
            }},
            "fields": "userEnteredFormat(backgroundColor,numberFormat)"}},
        # Section headers (0-indexed): REVENUE=row4(idx3), COGS=row21(idx20), OPEX=row31(idx30)
        section_hdr(3,  dark_green),
        section_hdr(20, dark_red),
        section_hdr(30, dark_blue),
        # Column sub-headers
        col_hdr(4),   # row 5
        col_hdr(21),  # row 22
        col_hdr(31),  # row 32
        # Subtotal / key rows (0-indexed)
        subtotal_row(18, mid_green),   # TOTAL REVENUE  (sheet row 19)
        subtotal_row(28, mid_green),   # GROSS PROFIT   (sheet row 29)
        subtotal_row(39, mid_blue),    # TOTAL OPEX     (sheet row 40)
        subtotal_row(41, gold),        # NET INCOME     (sheet row 42)
        # Currency format col B
        {"repeatCell": {"range": {"sheetId": sheet_id, "startRowIndex": 3, "endRowIndex": 43, "startColumnIndex": 1, "endColumnIndex": 2},
            "cell": {"userEnteredFormat": {"numberFormat": {"type": "CURRENCY", "pattern": '"$"#,##0.00'}}},
            "fields": "userEnteredFormat.numberFormat"}},
        # Percentage format col C
        {"repeatCell": {"range": {"sheetId": sheet_id, "startRowIndex": 3, "endRowIndex": 43, "startColumnIndex": 2, "endColumnIndex": 3},
            "cell": {"userEnteredFormat": {"numberFormat": {"type": "PERCENT", "pattern": "0.0%"}}},
            "fields": "userEnteredFormat.numberFormat"}},
        # Column widths
        {"updateDimensionProperties": {"range": {"sheetId": sheet_id, "dimension": "COLUMNS", "startIndex": 0, "endIndex": 1},
            "properties": {"pixelSize": 230}, "fields": "pixelSize"}},
        {"updateDimensionProperties": {"range": {"sheetId": sheet_id, "dimension": "COLUMNS", "startIndex": 1, "endIndex": 2},
            "properties": {"pixelSize": 150}, "fields": "pixelSize"}},
        {"updateDimensionProperties": {"range": {"sheetId": sheet_id, "dimension": "COLUMNS", "startIndex": 2, "endIndex": 3},
            "properties": {"pixelSize": 120}, "fields": "pixelSize"}},
        {"updateDimensionProperties": {"range": {"sheetId": sheet_id, "dimension": "COLUMNS", "startIndex": 3, "endIndex": 4},
            "properties": {"pixelSize": 260}, "fields": "pixelSize"}},
    ]
    sheets.batchUpdate(spreadsheetId=CASHFLOW_SHEET_ID, body={"requests": format_requests}).execute()
    logger.info("_write_summary_tab: Summary tab written")


# ---- Dashboard expense sync data ----------------------------------------
def _sheets_serial(d: datetime.date) -> int:
    """Convert a date to a Google Sheets date serial (days since 1899-12-30)."""
    return (d - datetime.date(1899, 12, 30)).days




def _read_config(svc) -> list:
    """Read Config tab and return list of dicts with keys: name, category, amount, frequency, billing_day, status, skip_weeks."""
    raw = svc.spreadsheets().values().get(
        spreadsheetId=DASHBOARD_SHEET_ID,
        range="Config!A2:G200",
        valueRenderOption="UNFORMATTED_VALUE",
    ).execute().get("values", [])
    items = []
    for row in raw:
        if not row or not row[0]:
            continue
        name        = str(row[0]).strip() if len(row) > 0 else ""
        category    = str(row[1]).strip() if len(row) > 1 else ""
        amount      = row[2] if len(row) > 2 else ""
        frequency   = str(row[3]).strip().lower() if len(row) > 3 else "weekly"
        billing_day = int(row[4]) if len(row) > 4 and row[4] != "" else None
        status      = str(row[5]).strip() if len(row) > 5 else "Active"
        skip_raw    = str(row[6]).strip() if len(row) > 6 else ""
        if not name or status.lower() != "active":
            continue
        try:
            amount = float(amount) if amount != "" else ""
        except (ValueError, TypeError):
            amount = ""
        # Parse skip_weeks: may be a Sheets serial number (UNFORMATTED_VALUE returns dates as ints)
        # or a comma-separated string of dates in YYYY-MM-DD or M/D/YYYY format.
        skip_weeks = set()
        raw_skip = row[6] if len(row) > 6 else ""
        if isinstance(raw_skip, (int, float)) and raw_skip > 0:
            # Single serial date from a date-formatted cell
            skip_weeks.add(datetime.date(1899, 12, 30) + datetime.timedelta(days=int(raw_skip)))
        else:
            for part in str(raw_skip).replace(";", ",").split(","):
                part = part.strip()
                if not part:
                    continue
                parsed = None
                for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%m/%d/%y"):
                    try:
                        parsed = datetime.datetime.strptime(part, fmt).date()
                        break
                    except ValueError:
                        continue
                if parsed:
                    skip_weeks.add(parsed)
        items.append({
            "name": name, "category": category, "amount": amount,
            "frequency": frequency, "billing_day": billing_day,
            "skip_weeks": skip_weeks,
        })
    return items


def _read_expense_paid_keys(svc) -> set:
    """Return (week_serial_int, category, description) for every Expenses row with Status='Paid'."""
    try:
        raw = svc.spreadsheets().values().get(
            spreadsheetId=DASHBOARD_SHEET_ID,
            range="Expenses!A2:F",
            valueRenderOption="UNFORMATTED_VALUE",
        ).execute().get("values", [])
    except Exception:
        return set()
    paid = set()
    for row in raw:
        if len(row) < 6:
            continue
        if str(row[5]).strip().lower() != "paid":
            continue
        try:
            w_int = int(row[0]) if isinstance(row[0], (int, float)) else None
        except (TypeError, ValueError):
            w_int = None
        if w_int is None:
            continue
        paid.add((w_int, str(row[1]).strip(), str(row[2]).strip()))
    return paid


def _restore_expense_paid_statuses(svc, paid_keys: set) -> None:
    """Re-stamp 'Paid' on Expenses rows that match saved (week_serial_int, category, description) keys."""
    if not paid_keys:
        return
    try:
        raw = svc.spreadsheets().values().get(
            spreadsheetId=DASHBOARD_SHEET_ID,
            range="Expenses!A2:F",
            valueRenderOption="UNFORMATTED_VALUE",
        ).execute().get("values", [])
    except Exception:
        return
    updates = []
    for i, row in enumerate(raw):
        if len(row) < 3:
            continue
        try:
            w_int = int(row[0]) if isinstance(row[0], (int, float)) else None
        except (TypeError, ValueError):
            w_int = None
        if w_int is None:
            continue
        key = (w_int, str(row[1]).strip(), str(row[2]).strip())
        if key in paid_keys:
            updates.append({"range": f"Expenses!F{i + 2}", "values": [["Paid"]]})
    if updates:
        svc.spreadsheets().values().batchUpdate(
            spreadsheetId=DASHBOARD_SHEET_ID,
            body={"valueInputOption": "USER_ENTERED", "data": updates},
        ).execute()
        logger.info(f"_restore_expense_paid_statuses: restored Paid on {len(updates)} rows")


def _write_dashboard_expenses(svc) -> int:
    """
    Generate and write expense rows to the dashboard Expenses tab.
    Reads schedule from the Config tab and week dates from Cash Flow row 2.
    Returns number of rows written.
    """
    import calendar as _cal

    sheets = svc.spreadsheets()

    # Read Config tab
    config_items = _read_config(svc)
    if not config_items:
        logger.warning("_write_dashboard_expenses: Config tab is empty or missing")
        return 0

    # Read week dates from Cash Flow row 2
    raw = sheets.values().get(
        spreadsheetId=DASHBOARD_SHEET_ID,
        range="'Cash Flow'!B2:S2",
        valueRenderOption="UNFORMATTED_VALUE",
    ).execute().get("values", [[]])[0]

    week_dates = []
    for val in raw:
        if isinstance(val, (int, float)) and val > 0:
            week_dates.append(datetime.date(1899, 12, 30) + datetime.timedelta(days=int(val)))

    if not week_dates:
        logger.warning("_write_dashboard_expenses: no week dates found in dashboard")
        return 0

    rows = []

    # Pre-compute medical premium from Config so we can add it to first-Friday payroll weeks.
    # "Payroll Health Insurance" is excluded from normal monthly billing and handled here instead.
    medical_premium = next(
        (i["amount"] for i in config_items
         if i["name"].lower() == "payroll health insurance"),
        0,
    )

    for week_monday in week_dates:
        week_serial = _sheets_serial(week_monday)
        week_days = [week_monday + datetime.timedelta(days=i) for i in range(7)]

        # Determine if the Friday of this week is the first Friday of its calendar month.
        # Test: Friday - 7 days falls in the prior month → this is the first Friday.
        friday = week_monday + datetime.timedelta(days=4)
        is_first_friday_of_month = (friday - datetime.timedelta(days=7)).month != friday.month

        for item in config_items:
            name        = item["name"]
            category    = item["category"]
            amount      = item["amount"]
            frequency   = item["frequency"]
            billing_day = item["billing_day"]
            skip_weeks  = item.get("skip_weeks", set())

            # Medical premium is folded into weekly Payroll on first-Friday weeks; skip it here.
            if name.lower() == "payroll health insurance":
                continue

            # Skip this week if listed in the item's Skip Weeks column
            if week_monday in skip_weeks:
                continue

            if frequency == "weekly":
                week_amount = amount
                if name.lower() == "payroll" and is_first_friday_of_month and medical_premium:
                    week_amount = amount + medical_premium
                rows.append([week_serial, category, name, week_amount, "Yes", "Active", "", ""])
            elif frequency == "monthly" and billing_day:
                for d in week_days:
                    max_day = _cal.monthrange(d.year, d.month)[1]
                    effective_day = min(billing_day, max_day)
                    if d.day == effective_day:
                        rows.append([week_serial, category, name, amount, "Yes", "Active", "", ""])
                        break

    # Save 'Paid' statuses before clearing so they survive the rewrite
    paid_keys = _read_expense_paid_keys(svc)

    # Preserve manually-entered rows (Recurring = "No") before clearing
    existing = sheets.values().get(
        spreadsheetId=DASHBOARD_SHEET_ID,
        range="Expenses!A2:H",
        valueRenderOption="FORMATTED_VALUE",
    ).execute().get("values", [])
    # Never preserve project-calculated categories unless they came from Submissions (have email in col G)
    _PROJECT_CATS = {"Commissions", "Materials", "SolarInsure/Warranty", "Subcontractor", "Subcontractor Payments", "CT Green Estates"}
    manual_rows = [r for r in existing
                   if len(r) > 4 and str(r[4]).strip() == "No"]
    # Preserve Auto project rows (commissions, materials, etc.) so sync-expenses doesn't lose them.
    # _write_dashboard_project_expenses will clear and replace these when a full cashflow runs.
    auto_project_rows = [r for r in existing
                         if len(r) > 4 and str(r[4]).strip() == "Auto"
                         and len(r) > 1 and r[1] in _PROJECT_CATS]

    # Clear and rewrite auto rows, then append preserved manual and project rows
    sheets.values().clear(
        spreadsheetId=DASHBOARD_SHEET_ID,
        range="Expenses!A2:H",
    ).execute()

    all_rows = rows + manual_rows + auto_project_rows
    if all_rows:
        sheets.values().update(
            spreadsheetId=DASHBOARD_SHEET_ID,
            range="Expenses!A2",
            valueInputOption="USER_ENTERED",
            body={"values": all_rows},
        ).execute()

    # Re-apply 'Paid' status to rows that were marked before the rewrite
    _restore_expense_paid_statuses(svc, paid_keys)

    # Keep "Paid This Week" row (row 32) in Cash Flow tab in sync
    # Formula: sum of all Expense rows for that week where Status="Paid"
    try:
        cf_updates = [{"range": "'Cash Flow'!A32", "values": [["  Paid This Week"]]}]
        for i, wd in enumerate(week_dates):
            col = _col_letter(i + 1)  # B, C, D, …
            formula = (f'=SUMIFS(Expenses!$D:$D,Expenses!$A:$A,{col}$2,Expenses!$F:$F,"Paid")')
            cf_updates.append({"range": f"'Cash Flow'!{col}32", "values": [[formula]]})
        sheets.values().batchUpdate(
            spreadsheetId=DASHBOARD_SHEET_ID,
            body={"valueInputOption": "USER_ENTERED", "data": cf_updates},
        ).execute()
    except Exception as _e:
        logger.warning(f"_write_dashboard_expenses: could not update Cash Flow row 32: {_e}")

    logger.info(f"_write_dashboard_expenses: wrote {len(rows)} expense rows across {len(week_dates)} weeks")
    return len(rows)


def _week_of_date(date_str: str) -> str:
    """Return ISO Monday date for the week containing date_str."""
    try:
        d = datetime.date.fromisoformat(date_str)
        return (d - datetime.timedelta(days=d.weekday())).isoformat()
    except (ValueError, TypeError):
        return ""


def _write_dashboard_project_expenses(svc, weekly_events: list) -> int:
    """
    Append project-based expense rows to the dashboard Expenses tab:
    commissions, Cash/SE materials, and SolarInsure warranty.
    Call AFTER _write_dashboard_expenses (which handles the clear).
    weekly_events: 12-field lists [week_of, pay_date, customer, finance_type,
                   pay_type, pay_amt, comm_date, comm_amt, stage, sc_display,
                   project_id, zoho_link]
    """
    sheets = _build_sheets_service().spreadsheets()

    # Read existing rows before touching anything
    _PROJECT_CATS = {"Commissions", "Materials", "SolarInsure/Warranty", "Subcontractor", "Subcontractor Payments", "CT Green Estates"}
    existing = sheets.values().get(
        spreadsheetId=DASHBOARD_SHEET_ID,
        range="Expenses!A2:H",
        valueRenderOption="FORMATTED_VALUE",
    ).execute().get("values", [])

    # Paid auto project rows are immutable historical records — never remove them.
    # Active auto project rows are replaced with fresh data from weekly_events.
    paid_project_rows = [
        r for r in existing
        if len(r) > 5 and str(r[5]).strip() == "Paid"
        and len(r) > 4 and str(r[4]).strip() == "Auto"
        and len(r) > 1 and str(r[1]).strip() in _PROJECT_CATS
    ]
    # (category, customer, week_serial) triples already marked Paid — skip adding a new Active row
    # for that specific week only. Using a 3-tuple prevents a paid M1 from suppressing M2.
    def _row_week_serial(r):
        raw = str(r[0]).strip()
        try:
            return int(raw)
        except ValueError:
            pass
        for fmt in ("%m/%d/%Y", "%Y-%m-%d"):
            try:
                d = datetime.datetime.strptime(raw, fmt).date()
                return _sheets_serial(d)
            except ValueError:
                continue
        return raw
    paid_pairs = {(str(r[1]).strip(), str(r[2]).strip(), _row_week_serial(r)) for r in paid_project_rows}

    # Remove stale Active auto project rows; keep everything else (manual, overhead, Paid project)
    kept = [r for r in existing
            if not (len(r) > 4 and str(r[4]).strip() == "Auto"
                    and len(r) > 1 and str(r[1]).strip() in _PROJECT_CATS
                    and not (len(r) > 5 and str(r[5]).strip() == "Paid"))]
    sheets.values().clear(spreadsheetId=DASHBOARD_SHEET_ID, range="Expenses!A2:H").execute()
    if kept:
        sheets.values().update(
            spreadsheetId=DASHBOARD_SHEET_ID,
            range="Expenses!A2",
            valueInputOption="USER_ENTERED",
            body={"values": kept},
        ).execute()

    rows = []

    for evt in weekly_events:
        if len(evt) < 8:
            continue
        customer    = evt[2]
        pay_type    = evt[4]
        pay_amt     = evt[5]
        comm_date   = evt[6]
        comm_amt    = evt[7]

        # Subcontractor costs
        if pay_type == "Subcontractor" and pay_amt:
            try:
                d = datetime.date.fromisoformat(evt[1])
                serial = _sheets_serial(d - datetime.timedelta(days=d.weekday()))
            except Exception:
                serial = evt[0]
            if ("Subcontractor", customer, serial) not in paid_pairs:
                rows.append([serial, "Subcontractor", customer, pay_amt, "Auto", "Active", "", ""])

        # Cash/SE materials outflow
        if pay_type == "Cash Materials" and pay_amt:
            try:
                d = datetime.date.fromisoformat(evt[1])
                serial = _sheets_serial(d - datetime.timedelta(days=d.weekday()))
            except Exception:
                serial = evt[0]
            if ("Materials", customer, serial) not in paid_pairs:
                rows.append([serial, "Materials", customer, pay_amt, "Auto", "Active", "", ""])

        # SolarInsure warranty fee
        if pay_type == "SolarInsure" and pay_amt:
            try:
                d = datetime.date.fromisoformat(evt[1])
                serial = _sheets_serial(d - datetime.timedelta(days=d.weekday()))
            except Exception:
                serial = evt[0]
            if ("SolarInsure/Warranty", customer, serial) not in paid_pairs:
                rows.append([serial, "SolarInsure/Warranty", customer, pay_amt, "Auto", "Active", "", ""])

        # CT Green Estates cost
        if pay_type == "CT Green Estates" and pay_amt:
            try:
                d = datetime.date.fromisoformat(evt[1])
                serial = _sheets_serial(d - datetime.timedelta(days=d.weekday()))
            except Exception:
                serial = evt[0]
            if ("CT Green Estates", customer, serial) not in paid_pairs:
                rows.append([serial, "CT Green Estates", customer, pay_amt, "Auto", "Active", "", ""])

        # Commission payouts (keyed to comm_date, not pay_date)
        if comm_date and comm_amt and comm_amt != "" and comm_amt != 0:
            try:
                cd = datetime.date.fromisoformat(comm_date)
                comm_serial = _sheets_serial(cd - datetime.timedelta(days=cd.weekday()))
            except Exception:
                comm_serial = evt[0]
            if ("Commissions", customer, comm_serial) not in paid_pairs:
                rows.append([comm_serial, "Commissions", customer, comm_amt, "Auto", "Active", "", ""])

    if rows:
        sheets.values().append(
            spreadsheetId=DASHBOARD_SHEET_ID,
            range="Expenses!A:H",
            valueInputOption="USER_ENTERED",
            insertDataOption="INSERT_ROWS",
            body={"values": rows},
        ).execute()

    logger.info(f"_write_dashboard_project_expenses: appended {len(rows)} project expense rows, {len(paid_project_rows)} Paid rows preserved")
    return len(rows)


_REVENUE_KNOWN_CATEGORIES = {
    "LR/SG M1", "LR/SG M2",
    "CF M1", "CF M2",
    "SE M1", "SE M2", "SE M3",
    "Cash Deposit", "Cash Progress", "Cash Final",
    "LR DC Holdback",
    "Manual",
}
_REVENUE_SKIP = {"CT Green Estates", "Cash Materials", "Subcontractor", "SolarInsure"}


def _read_revenue_received_keys(svc) -> dict:
    """Return {(week_serial_int, category, customer): received_date} for every
    Revenue row with a non-empty Received (col F). Mirrors
    _read_expense_paid_keys' key shape exactly, for the same reason: so a
    full tab rewrite (_write_dashboard_revenue_tab) can restore confirmed
    status by content, not by row position."""
    try:
        raw = svc.spreadsheets().values().get(
            spreadsheetId=DASHBOARD_SHEET_ID,
            range="Revenue!A2:G",
            valueRenderOption="UNFORMATTED_VALUE",
        ).execute().get("values", [])
    except Exception:
        return {}
    received = {}
    for row in raw:
        if len(row) < 6 or not row[5]:
            continue
        try:
            w_int = int(row[0]) if isinstance(row[0], (int, float)) else None
        except (TypeError, ValueError):
            w_int = None
        if w_int is None:
            continue
        key = (w_int, str(row[1]).strip(), str(row[3]).strip())
        received[key] = row[6] if len(row) > 6 else ""
    return received


def _restore_revenue_received_statuses(svc, received_keys: dict) -> None:
    """Re-stamp Received/Received Date on Revenue rows matching saved
    (week_serial_int, category, customer) keys. Mirrors
    _restore_expense_paid_statuses."""
    if not received_keys:
        return
    try:
        raw = svc.spreadsheets().values().get(
            spreadsheetId=DASHBOARD_SHEET_ID,
            range="Revenue!A2:D",
            valueRenderOption="UNFORMATTED_VALUE",
        ).execute().get("values", [])
    except Exception:
        return
    updates = []
    for i, row in enumerate(raw):
        if len(row) < 4:
            continue
        try:
            w_int = int(row[0]) if isinstance(row[0], (int, float)) else None
        except (TypeError, ValueError):
            w_int = None
        if w_int is None:
            continue
        key = (w_int, str(row[1]).strip(), str(row[3]).strip())
        if key in received_keys:
            updates.append({"range": f"Revenue!F{i + 2}", "values": [["TRUE"]]})
            updates.append({"range": f"Revenue!G{i + 2}", "values": [[received_keys[key]]]})
    if updates:
        svc.spreadsheets().values().batchUpdate(
            spreadsheetId=DASHBOARD_SHEET_ID,
            body={"valueInputOption": "USER_ENTERED", "data": updates},
        ).execute()


def _write_dashboard_revenue_tab(svc, weekly_events: list) -> None:
    """
    Write payment revenue rows to the Revenue tab of the dashboard sheet.
    weekly_events entries: [week_of, pay_date, customer, finance_type, pay_type,
                            pay_amt, comm_date, comm_amt, stage, sc_display,
                            project_id, zoho_link]  (12 fields)
    Revenue tab columns: A=Week, B=Category, C=Amount, D=Project, E=Notes,
    F=Received, G=Received Date (F/G stamped by /cashflow/reconcile-apply
    once a Chase deposit is matched and approved — see bank reconciliation).
    """
    if not DASHBOARD_SHEET_ID:
        return
    sheets = svc.spreadsheets()

    # Preserve manually-entered rows (Category="Manual") and Received status
    # (keyed by content, not row position) before clearing.
    existing_rev = sheets.values().get(
        spreadsheetId=DASHBOARD_SHEET_ID,
        range="Revenue!A2:G",
        valueRenderOption="FORMATTED_VALUE",
    ).execute().get("values", [])
    manual_rev_rows = [r for r in existing_rev if len(r) > 1 and str(r[1]).strip() == "Manual"]
    received_keys = _read_revenue_received_keys(svc)

    # Clear existing data rows (keep header row 1)
    sheets.values().clear(
        spreadsheetId=DASHBOARD_SHEET_ID,
        range="Revenue!A2:G",
    ).execute()

    rows = []
    for evt in weekly_events:
        if len(evt) < 6:
            continue
        pay_date_str = evt[1]
        customer = evt[2]
        pay_type = evt[4]
        pay_amt  = evt[5]

        if pay_type in _REVENUE_SKIP:
            continue
        if not pay_amt or pay_amt == "":
            continue

        try:
            pd = datetime.date.fromisoformat(pay_date_str)
            week_serial = _sheets_serial(pd - datetime.timedelta(days=pd.weekday()))
        except Exception:
            week_serial = evt[0]  # fallback to string if parse fails

        category = pay_type if pay_type in _REVENUE_KNOWN_CATEGORIES else "Other"
        rows.append([week_serial, category, pay_amt, customer, pay_type])

    all_rev_rows = rows + manual_rev_rows
    if all_rev_rows:
        sheets.values().update(
            spreadsheetId=DASHBOARD_SHEET_ID,
            range="Revenue!A2",
            valueInputOption="USER_ENTERED",
            body={"values": all_rev_rows},
        ).execute()
    _restore_revenue_received_statuses(svc, received_keys)
    logger.info(f"_write_dashboard_revenue_tab: wrote {len(rows)} revenue rows + {len(manual_rev_rows)} manual")


def _run_cashflow_batch(projects: list[dict], tab_name: str) -> dict:
    """
    Fetch Aurora data one project at a time and stream rows directly to the
    Pipeline tab, keeping memory usage flat regardless of project count.
    Weekly payment events are accumulated as minimal 12-field tuples only.
    """
    import gc
    svc = _build_sheets_service()
    if not svc:
        return {"status": "failed", "reason": "could not build Sheets service"}

    _ensure_overrides_tab(svc)
    overrides = _read_payment_overrides(svc)

    # --- Set up Pipeline tab (headers + formatting shell) ---
    sheets = svc.spreadsheets()
    existing = sheets.get(spreadsheetId=CASHFLOW_SHEET_ID).execute()
    for s in existing.get("sheets", []):
        if s["properties"]["title"] == tab_name:
            sheets.batchUpdate(
                spreadsheetId=CASHFLOW_SHEET_ID,
                body={"requests": [{"deleteSheet": {"sheetId": s["properties"]["sheetId"]}}]}
            ).execute()
            break
    resp = sheets.batchUpdate(
        spreadsheetId=CASHFLOW_SHEET_ID,
        body={"requests": [{"addSheet": {"properties": {"title": tab_name, "gridProperties": {"columnCount": 32}}}}]}
    ).execute()
    sheet_id = resp["replies"][0]["addSheet"]["properties"]["sheetId"]

    pipeline_headers = [
        "Customer", "Project ID", "Finance Type", "Stage",
        "SC / Projected SC", "kW", "Rev $/W", "Total Revenue",
        "Payment 1 Date", "Payment 1 Amt",
        "Payment 2 Date", "Payment 2 Amt",
        "Payment 3 Date", "Payment 3 Amt",
        "Materials (est)", "Subcontractor Cost", "Subcontractor Notes",
        "Referral Payout", "Total Commission",
        "Comm Payout 1 Date", "Comm Payout 1 Amt",
        "Comm Payout 2 Date", "Comm Payout 2 Amt",
        "Comm Payout 3 Date", "Comm Payout 3 Amt",
        "Zoho Link", "Aurora Link",
        "CT Green Date", "CT Green Amt",
        "Cash Materials Date", "Cash Materials Amt",
        "SolarInsure Amt",
        "Created Date",
        "LR Holdback Date", "LR Holdback Amt",
    ]
    sheets.values().update(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{tab_name}'!A1",
        valueInputOption="USER_ENTERED",
        body={"values": [pipeline_headers]},
    ).execute()

    zoho_base = "https://crm.zoho.com/crm/heliosolar/tab/CustomModule6/"
    aurora_base = "https://v2.aurorasolar.com/projects/"
    today = datetime.date.today()

    def week_of(date_str):
        try:
            d = datetime.date.fromisoformat(date_str)
            return (d - datetime.timedelta(days=d.weekday())).isoformat()
        except (ValueError, TypeError):
            return ""

    total = 0
    overrides_applied = 0
    weekly_events = []
    pipeline_rows = []

    for p in projects:
        logger.info(f"cashflow_batch: fetching {p['aurora_project_id']} ({p['customer']})")
        aurora_data = _get_commission_data_for_project(p["aurora_project_id"])
        if "error" in aurora_data:
            # Keep the "error" key rather than resetting to {} -- _compute_cashflow_row's
            # has_commission_data check relies on it to distinguish "no adder data" (unknown)
            # from a real project with $0 adders (CLAUDE.md "Subcontractor cost
            # classification", defect 3). Resetting to {} here silently produced a false
            # zero for every project with no Active_Snapshot / no sold design.
            logger.info(f"cashflow_batch: no Aurora sold design for {p['customer']} ({aurora_data['error']}) — using Zoho data")

        proj_id = p.get("project_id", "")
        pov = overrides.get(proj_id, {})
        if pov:
            overrides_applied += 1

        row = {**p, "data": aurora_data, "payment_overrides": pov}
        pipeline_row, pay_events = _compute_cashflow_row(row, today, zoho_base, aurora_base)
        pipeline_rows.append(pipeline_row)
        for evt in pay_events:
            weekly_events.append([week_of(evt[0])] + evt)
        total += 1

    # Write all pipeline rows in one request to avoid Sheets write-rate limits
    if pipeline_rows:
        sheets.values().update(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{tab_name}'!A2",
            valueInputOption="USER_ENTERED",
            body={"values": pipeline_rows},
        ).execute()

    # Apply Pipeline tab formatting
    dollar_fmt = {"numberFormat": {"type": "CURRENCY", "pattern": '"$"#,##0.00'}}
    format_requests = [
        {
            "repeatCell": {
                "range": {"sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": 1},
                "cell": {"userEnteredFormat": {"textFormat": {"bold": True}}},
                "fields": "userEnteredFormat.textFormat.bold",
            }
        },
        {
            "updateSheetProperties": {
                "properties": {"sheetId": sheet_id, "gridProperties": {"frozenRowCount": 1}},
                "fields": "gridProperties.frozenRowCount",
            }
        },
        *[
            {
                "repeatCell": {
                    "range": {"sheetId": sheet_id, "startRowIndex": 1,
                              "startColumnIndex": col, "endColumnIndex": col + 1},
                    "cell": {"userEnteredFormat": dollar_fmt},
                    "fields": "userEnteredFormat.numberFormat",
                }
            }
            for col in [7, 9, 11, 13, 14, 15, 17, 18, 20, 22, 24, 28, 30]
        ],
    ]
    sheets.batchUpdate(spreadsheetId=CASHFLOW_SHEET_ID, body={"requests": format_requests}).execute()

    # Write Weekly Payments tab
    weekly_events.sort(key=lambda r: r[1] if r[1] else "9999")
    _write_weekly_payments_from_events(svc, weekly_events)

    # Write Revenue + Expenses tabs to dashboard sheet
    _write_dashboard_revenue_tab(svc, weekly_events)
    _write_dashboard_expenses(svc)
    _write_dashboard_project_expenses(svc, weekly_events)

    _write_summary_tab(svc, tab_name)
    _write_readme_tab(svc)

    formula_result = _update_cashflow_formulas(svc, tab_name)
    return {
        "status": "ok",
        "tab": tab_name,
        "total": total,
        "overrides_applied": overrides_applied,
        "formulas": formula_result,
    }


CASHFLOW_MAIN_TAB = "Cash Flow"


def _col_letter(idx):
    if idx < 26:
        return chr(65 + idx)
    return chr(65 + idx // 26 - 1) + chr(65 + idx % 26)


def _update_cashflow_formulas(svc, pipeline_tab_name: str) -> dict:
    """
    Rewrite the SUMPRODUCT formulas in the 'Cash Flow' tab to pull from
    the given pipeline_tab_name instead of the old Jobs tab.

    Rows updated (found by label in column A):
      • LR 80% Draws / Cash 60% Pre-Install  → Payment 1 (all) + Cash Payment 2 (60%)
      • LR 20% Finals / Cash 20% Finals       → LR Payment 2 + Cash Payment 3
      • Commissions (Payout 1)                → Comm Payout 1
      • Commissions (Payout 2)                → Comm Payout 2 + Comm Payout 3
    """
    sheets = svc.spreadsheets()

    # Read column A (up to row 60) to locate label rows
    col_a_vals = sheets.values().get(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{CASHFLOW_MAIN_TAB}'!A1:A70",
        valueRenderOption="FORMATTED_VALUE",
    ).execute().get("values", [])
    col_a = [r[0].strip() if r else "" for r in col_a_vals]

    def find_row(fragment):
        for i, v in enumerate(col_a):
            if fragment.lower() in v.lower():
                return i + 1  # 1-indexed sheet row
        return None

    row_draws        = find_row("LR 80% Draws")
    row_finals       = find_row("LR 20% Finals")
    row_comm1        = find_row("Commissions (Payout 1)")
    row_comm2        = find_row("Commissions (Payout 2)")
    row_ct_green     = find_row("CT Green Estates")
    row_cash_mat     = find_row("Materials (Cash Deals)")
    row_sub_ref      = find_row("Subcontractor + Referral")

    missing = [k for k, v in {"lr_draws": row_draws, "lr_finals": row_finals,
                               "comm1": row_comm1, "comm2": row_comm2}.items() if not v]
    if missing:
        return {"error": f"Could not find rows: {missing}"}

    # Read row 2 to discover week-date columns (D onward)
    row2 = sheets.values().get(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{CASHFLOW_MAIN_TAB}'!2:2",
        valueRenderOption="FORMATTED_VALUE",
    ).execute().get("values", [[]])[0]

    start_col = 3  # 0-indexed — column D
    end_col = start_col
    for i in range(start_col, len(row2)):
        if row2[i]:
            end_col = i
    num_weeks = end_col - start_col + 1

    # Read existing CT Green row values — skip any column that already has a value
    ct_green_existing = set()
    if row_ct_green:
        ct_row_data = sheets.values().get(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{CASHFLOW_MAIN_TAB}'!{row_ct_green}:{row_ct_green}",
            valueRenderOption="UNFORMATTED_VALUE",
        ).execute().get("values", [[]])[0]
        for i, val in enumerate(ct_row_data):
            # Only protect cells with actual numeric values (e.g. the $8,500)
            # Error cells (#REF!, etc.) return empty with UNFORMATTED_VALUE
            try:
                if val and float(val) != 0 and i >= start_col:
                    ct_green_existing.add(i)
            except (ValueError, TypeError):
                pass

    p = f"'{pipeline_tab_name}'"
    updates = []

    for w in range(num_weeks):
        c = _col_letter(start_col + w)

        # Payment 1 (LR 80% draw / SE 33% / loan) + Cash Payment 2 (60% progress)
        f_draws = (
            f"=SUMPRODUCT(ISNUMBER({p}!$I$2:$I$200)*({p}!$I$2:$I$200>={c}$2)*({p}!$I$2:$I$200<{c}$2+7)*ISNUMBER({p}!$J$2:$J$200)*({p}!$J$2:$J$200))"
            f"+SUMPRODUCT(ISNUMBER({p}!$K$2:$K$200)*({p}!$K$2:$K$200>={c}$2)*({p}!$K$2:$K$200<{c}$2+7)*(LEFT({p}!$C$2:$C$200,4)=\"CASH\")*ISNUMBER({p}!$L$2:$L$200)*({p}!$L$2:$L$200))"
        )
        # LR 20% final + Cash 20% final + SE Payment 2 (33%) + SE Payment 3 (34%)
        f_finals = (
            f"=SUMPRODUCT(ISNUMBER({p}!$K$2:$K$200)*({p}!$K$2:$K$200>={c}$2)*({p}!$K$2:$K$200<{c}$2+7)*({p}!$C$2:$C$200=\"LR\")*ISNUMBER({p}!$L$2:$L$200)*({p}!$L$2:$L$200))"
            f"+SUMPRODUCT(ISNUMBER({p}!$M$2:$M$200)*({p}!$M$2:$M$200>={c}$2)*({p}!$M$2:$M$200<{c}$2+7)*(LEFT({p}!$C$2:$C$200,4)=\"CASH\")*ISNUMBER({p}!$N$2:$N$200)*({p}!$N$2:$N$200))"
            f"+SUMPRODUCT(ISNUMBER({p}!$K$2:$K$200)*({p}!$K$2:$K$200>={c}$2)*({p}!$K$2:$K$200<{c}$2+7)*({p}!$C$2:$C$200=\"SE\")*ISNUMBER({p}!$L$2:$L$200)*({p}!$L$2:$L$200))"
            f"+SUMPRODUCT(ISNUMBER({p}!$M$2:$M$200)*({p}!$M$2:$M$200>={c}$2)*({p}!$M$2:$M$200<{c}$2+7)*({p}!$C$2:$C$200=\"SE\")*ISNUMBER({p}!$N$2:$N$200)*({p}!$N$2:$N$200))"
        )
        # Comm Payout 1
        f_comm1 = (
            f"=SUMPRODUCT(ISNUMBER({p}!$T$2:$T$200)*({p}!$T$2:$T$200>={c}$2)*({p}!$T$2:$T$200<{c}$2+7)*ISNUMBER({p}!$U$2:$U$200)*({p}!$U$2:$U$200))"
        )
        # Comm Payout 2 + Comm Payout 3
        f_comm2 = (
            f"=SUMPRODUCT(ISNUMBER({p}!$V$2:$V$200)*({p}!$V$2:$V$200>={c}$2)*({p}!$V$2:$V$200<{c}$2+7)*ISNUMBER({p}!$W$2:$W$200)*({p}!$W$2:$W$200))"
            f"+SUMPRODUCT(ISNUMBER({p}!$X$2:$X$200)*({p}!$X$2:$X$200>={c}$2)*({p}!$X$2:$X$200<{c}$2+7)*ISNUMBER({p}!$Y$2:$Y$200)*({p}!$Y$2:$Y$200))"
        )

        # CT Green Estates: $0.25/W at final payment for pre-install jobs (Pipeline tab col AB/AC)
        f_ct_green = (
            f"=SUMPRODUCT(ISNUMBER({p}!$AB$2:$AB$200)*({p}!$AB$2:$AB$200>={c}$2)*({p}!$AB$2:$AB$200<{c}$2+7)*ISNUMBER({p}!$AC$2:$AC$200)*({p}!$AC$2:$AC$200))"
        )

        for row, formula in [(row_draws, f_draws), (row_finals, f_finals),
                              (row_comm1, f_comm1), (row_comm2, f_comm2)]:
            updates.append({"range": f"'{CASHFLOW_MAIN_TAB}'!{c}{row}", "values": [[formula]]})

        # Cash materials: $1.26/W at 60% progress date (Pipeline tab col AD/AE)
        f_cash_mat = (
            f"=SUMPRODUCT(ISNUMBER({p}!$AD$2:$AD$200)*({p}!$AD$2:$AD$200>={c}$2)*({p}!$AD$2:$AD$200<{c}$2+7)*ISNUMBER({p}!$AE$2:$AE$200)*({p}!$AE$2:$AE$200))"
        )

        # Only write CT Green formula if cell is currently empty
        col_idx = start_col + w
        if row_ct_green and col_idx not in ct_green_existing:
            updates.append({"range": f"'{CASHFLOW_MAIN_TAB}'!{c}{row_ct_green}", "values": [[f_ct_green]]})

        if row_cash_mat:
            updates.append({"range": f"'{CASHFLOW_MAIN_TAB}'!{c}{row_cash_mat}", "values": [[f_cash_mat]]})

        # Subcontractor + Referral: Pipeline cols P (subcontractor) + R (referral)
        if row_sub_ref:
            f_sub_ref = (
                f"=SUMPRODUCT(ISNUMBER({p}!$I$2:$I$200)*({p}!$I$2:$I$200>={c}$2)*({p}!$I$2:$I$200<{c}$2+7)*ISNUMBER({p}!$P$2:$P$200)*({p}!$P$2:$P$200))"
                f"+SUMPRODUCT(ISNUMBER({p}!$M$2:$M$200)*({p}!$M$2:$M$200>={c}$2)*({p}!$M$2:$M$200<{c}$2+7)*(LEFT({p}!$C$2:$C$200,4)=\"CASH\")*ISNUMBER({p}!$P$2:$P$200)*({p}!$P$2:$P$200))"
                f"+SUMPRODUCT(ISNUMBER({p}!$I$2:$I$200)*({p}!$I$2:$I$200>={c}$2)*({p}!$I$2:$I$200<{c}$2+7)*ISNUMBER({p}!$R$2:$R$200)*({p}!$R$2:$R$200))"
            )
            updates.append({"range": f"'{CASHFLOW_MAIN_TAB}'!{c}{row_sub_ref}", "values": [[f_sub_ref]]})

        # $0.10/watt fee for non-LR final payments (col M = payment3_date, col F = system_kw)
        # Skip column I — cell I53 contains a hard-coded value
        if c != "I":
            f_warranty = (
                f"=SUMPRODUCT(ISNUMBER({p}!$M$2:$M$200)*({p}!$M$2:$M$200>={c}$2)*({p}!$M$2:$M$200<{c}$2+7)"
                f"*(LEFT({p}!$C$2:$C$200,2)<>\"LR\")*ISNUMBER({p}!$F$2:$F$200)*({p}!$F$2:$F$200)*100)"
            )
            updates.append({"range": f"'{CASHFLOW_MAIN_TAB}'!{c}53", "values": [[f_warranty]]})

    sheets.values().batchUpdate(
        spreadsheetId=CASHFLOW_SHEET_ID,
        body={"valueInputOption": "USER_ENTERED", "data": updates},
    ).execute()

    logger.info(f"_update_cashflow_formulas: updated {len(updates)} cells → '{pipeline_tab_name}'")
    return {"status": "ok", "pipeline_tab": pipeline_tab_name, "cells_updated": len(updates)}


@app.get("/cashflow/debug-row")
async def debug_cashflow_row(row: int = 53):
    """Read a specific row from the Cash Flow tab — shows formula and display value."""
    svc = _build_sheets_service()
    sheets = svc.spreadsheets()
    formatted = sheets.values().get(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{CASHFLOW_MAIN_TAB}'!{row}:{row}",
        valueRenderOption="FORMATTED_VALUE",
    ).execute().get("values", [[]])[0]
    formula = sheets.values().get(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{CASHFLOW_MAIN_TAB}'!{row}:{row}",
        valueRenderOption="FORMULA",
    ).execute().get("values", [[]])[0]
    return {"row": row, "formatted": formatted[:10], "formula": formula[:10]}


@app.post("/cashflow/run")
async def cashflow_run(request: Request):
    """
    Pull all installed Zoho projects since cutoff_date, fetch Aurora data,
    calculate payment dates/amounts by finance type, and write a Pipeline tab
    to the cash flow Google Sheet.

    LR: 80% draw ~14 days post-Substantial Completion (next Monday), 20%
        final 21 days later. Materials deducted at $1.26/W, $250 warranty
        deducted from final.
    CF/SG/SE/Smart E (loans): single payment = contract price on SC date.
    Cash: single payment = contract price on SC/PTO date.

    Body (optional): {"cutoff_date": "2025-06-01"}
    """
    try:
        body = await request.json()
    except Exception:
        body = {}
    cutoff = (body.get("cutoff_date") or "2025-06-01") if isinstance(body, dict) else "2025-06-01"
    now_label = datetime.datetime.now(datetime.timezone.utc).strftime("%-m-%-d-%Y")
    tab_name = f"Pipeline {now_label}"
    svc = _build_sheets_service()
    payment_overrides = _read_payment_overrides(svc) if svc else {}
    override_ids = set(payment_overrides.keys())
    ct_green_paid_ids = {pid for pid, v in payment_overrides.items() if v.get("ct_green_paid")}
    projects = _fetch_all_cashflow_projects(cutoff_date=cutoff, override_proj_ids=override_ids, ct_green_paid_ids=ct_green_paid_ids)
    if not projects:
        return {"status": "no installed projects found", "cutoff_date": cutoff}
    try:
        result = _run_cashflow_batch(projects, tab_name)
        result["project_count"] = len(projects)
        result["cutoff_date"] = cutoff
        if svc:
            try:
                _ensure_overrides_tab(svc)
                overrides_result = _populate_overrides_from_pipeline(svc)
                result["overrides_sync"] = overrides_result
            except Exception as oe:
                logger.warning(f"cashflow_run: overrides sync failed (non-fatal): {oe}")
        gc.collect()
        return result
    except Exception as e:
        import traceback
        gc.collect()
        return {
            "error": str(e),
            "traceback": traceback.format_exc(),
            "project_count": len(projects),
        }


def _find_current_pipeline_tab(svc) -> str | None:
    """Return the most recently created Pipeline tab name, or None."""
    sheets = svc.spreadsheets()
    meta = sheets.get(spreadsheetId=CASHFLOW_SHEET_ID).execute()
    pipeline_tabs = [
        s["properties"]["title"]
        for s in meta.get("sheets", [])
        if s["properties"]["title"].startswith("Pipeline ")
    ]
    if not pipeline_tabs:
        return None
    # Sort by sheet index (order in workbook) — most recent is last added
    tab_order = {
        s["properties"]["title"]: s["properties"]["index"]
        for s in meta.get("sheets", [])
    }
    return max(pipeline_tabs, key=lambda t: tab_order.get(t, 0))


def _apply_overrides_to_pipeline_tab(svc, tab_name: str, overrides: dict) -> dict:
    """
    Patch payment date, payment amount, and commission date cells in an existing
    Pipeline tab for any project listed in overrides.

    Pipeline columns (1-indexed):
      B=2  Project ID       C=3  Finance Type    H=8  Contract Price   F=6  kW
      I=9  Payment 1 Date   J=10 Payment 1 Amt   T=20 Comm Payout 1 Date
      K=11 Payment 2 Date   L=12 Payment 2 Amt   V=22 Comm Payout 2 Date
      M=13 Payment 3 Date   N=14 Payment 3 Amt   X=24 Comm Payout 3 Date
    """
    sheets = svc.spreadsheets()

    # Read full pipeline to get project IDs, finance type, contract price, and kW
    raw = sheets.values().get(
        spreadsheetId=CASHFLOW_SHEET_ID,
        range=f"'{tab_name}'!A1:AI200",
        valueRenderOption="FORMATTED_VALUE",
    ).execute().get("values", [])

    if not raw:
        return {"patched": [], "cells_updated": 0}

    headers = raw[0]
    def _ci(name):
        try:
            return headers.index(name)
        except ValueError:
            return None

    ci_proj   = _ci("Project ID")
    ci_fin    = _ci("Finance Type")
    ci_price  = _ci("Total Revenue")
    ci_kw     = _ci("kW")

    def _parse_currency(s):
        try:
            return float(str(s or "").replace("$", "").replace(",", "").strip())
        except (ValueError, AttributeError):
            return None

    ci_pay1 = _ci("Payment 1 Date")
    ci_pay2 = _ci("Payment 2 Date")
    ci_pay3 = _ci("Payment 3 Date")

    def _cell(row, ci):
        return row[ci].strip() if ci is not None and len(row) > ci else ""

    # Build {project_id: (row_number_1indexed, finance_type, contract_price, system_watts, pay1, pay2, pay3)}
    proj_info = {}
    for i, row in enumerate(raw[1:], start=2):
        pid = _cell(row, ci_proj)
        if not pid or pid == "Project ID":
            continue
        fin   = _cell(row, ci_fin)
        price = _parse_currency(row[ci_price])  if ci_price is not None and len(row) > ci_price else None
        kw    = _parse_currency(row[ci_kw])     if ci_kw    is not None and len(row) > ci_kw    else None
        pay1  = _cell(row, ci_pay1)
        pay2  = _cell(row, ci_pay2)
        pay3  = _cell(row, ci_pay3)
        proj_info[pid] = (i, fin, price, kw * 1000 if kw else None, pay1, pay2, pay3)

    # payment key → (date col, amt col, comm date col)
    PAY_COLS = {
        "payment1": ("I", "J", "T"),
        "payment2": ("K", "L", "V"),
        "payment3": ("M", "N", "X"),
    }

    updates = []
    patched = []
    for proj_id, pov in overrides.items():
        info = proj_info.get(proj_id)
        if not info:
            logger.warning(f"apply_overrides: {proj_id} not found in {tab_name}")
            continue
        row_num, finance_type, contract_price, system_watts, cur_pay1, cur_pay2, cur_pay3 = info
        current_pay = {"payment1": cur_pay1, "payment2": cur_pay2, "payment3": cur_pay3}

        # Date overrides — skip if the pipeline already has a blank date for this slot:
        # a blank means the full run intentionally cleared it (status-based) and we must not restore it.
        for key, (pay_col, amt_col, comm_col) in PAY_COLS.items():
            if pov.get(key):
                if not current_pay[key]:
                    # Pipeline cleared this slot; don't restore the stale override date.
                    continue
                date_val = pov[key]
                updates.append({"range": f"'{tab_name}'!{pay_col}{row_num}", "values": [[date_val]]})
                updates.append({"range": f"'{tab_name}'!{comm_col}{row_num}", "values": [[date_val]]})

        # Payment amount overrides
        for key, (pay_col, amt_col, comm_col) in PAY_COLS.items():
            amt_key = key.replace("payment", "amount")
            if pov.get(amt_key) is not None:
                updates.append({"range": f"'{tab_name}'!{amt_col}{row_num}", "values": [[pov[amt_key]]]})

        # Commission payout amount overrides (cols U and W)
        # Pipeline tab: T=Comm Payout 1 Date, U=Comm Payout 1 Amt, V=Comm Payout 2 Date, W=Comm Payout 2 Amt
        if pov.get("comm_payout1") is not None:
            updates.append({"range": f"'{tab_name}'!U{row_num}", "values": [[pov["comm_payout1"]]]})
        if pov.get("comm_payout2") is not None:
            updates.append({"range": f"'{tab_name}'!W{row_num}", "values": [[pov["comm_payout2"]]]})

        # Holdback date/amount overrides (cols AH/AI)
        if pov.get("holdback_date"):
            updates.append({"range": f"'{tab_name}'!AH{row_num}", "values": [[pov["holdback_date"]]]})
        elif pov.get("payment2") and finance_type in ("LR", "SG") and current_pay["payment2"]:
            # Auto-shift holdback 25 days after the overridden activation date
            try:
                auto_hb = (datetime.date.fromisoformat(pov["payment2"]) + datetime.timedelta(days=25)).isoformat()
                updates.append({"range": f"'{tab_name}'!AH{row_num}", "values": [[auto_hb]]})
            except (ValueError, TypeError):
                pass
        if pov.get("holdback_amt") is not None:
            updates.append({"range": f"'{tab_name}'!AI{row_num}", "values": [[pov["holdback_amt"]]]})

        # For CASH/SE: if payment2 date was overridden, move the cash materials date with it
        if pov.get("payment2") and finance_type in ("CASH", "SE") and current_pay["payment2"]:
            updates.append({"range": f"'{tab_name}'!AD{row_num}", "values": [[pov["payment2"]]]})

        # Comm payout date overrides — always applied after PAY_COLS so they win over payment-derived dates
        if pov.get("comm_payout1_date"):
            updates.append({"range": f"'{tab_name}'!T{row_num}", "values": [[pov["comm_payout1_date"]]]})
        if pov.get("comm_payout2_date"):
            updates.append({"range": f"'{tab_name}'!V{row_num}", "values": [[pov["comm_payout2_date"]]]})
        if pov.get("comm_payout3_date"):
            updates.append({"range": f"'{tab_name}'!X{row_num}", "values": [[pov["comm_payout3_date"]]]})

        # CT Green Date (col AB) + CT Green Amt (col AC)
        if pov.get("ct_green_date"):
            updates.append({"range": f"'{tab_name}'!AB{row_num}", "values": [[pov["ct_green_date"]]]})
        elif (not pov.get("ct_green_paid") and pov.get("payment2")
                and finance_type in ("LR", "SG") and system_watts and current_pay["payment2"]):
            # Auto-derive CT Green from overridden activation date
            updates.append({"range": f"'{tab_name}'!AB{row_num}", "values": [[pov["payment2"]]]})
            updates.append({"range": f"'{tab_name}'!AC{row_num}", "values": [[round(system_watts * CASHFLOW_CT_GREEN_PPW, 2)]]})

        # Materials Paid Date override (col AD) — overrides auto-computed cash materials date
        if pov.get("materials_date"):
            updates.append({"range": f"'{tab_name}'!AD{row_num}", "values": [[pov["materials_date"]]]})

        # Materials override
        if pov.get("materials") is not None:
            mat = pov["materials"]
            if finance_type == "LR" and pov.get("amount1") is None and contract_price:
                # LR: recalculate the 80% draw net of materials
                new_draw = round(contract_price * 0.8 - mat, 2)
                updates.append({"range": f"'{tab_name}'!J{row_num}", "values": [[new_draw]]})
            elif finance_type in ("CASH", "SE"):
                # CASH/SE: write the override directly to the cash materials amount column
                updates.append({"range": f"'{tab_name}'!AE{row_num}", "values": [[mat]]})
            # Always update the Materials (est) column O for visibility
            updates.append({"range": f"'{tab_name}'!O{row_num}", "values": [[mat]]})

        patched.append(proj_id)

    if updates:
        sheets.values().batchUpdate(
            spreadsheetId=CASHFLOW_SHEET_ID,
            body={"valueInputOption": "USER_ENTERED", "data": updates},
        ).execute()

    logger.info(f"_apply_overrides_to_pipeline_tab: patched {len(patched)} project(s)")
    return {"patched": patched, "cells_updated": len(updates)}


@app.post("/cashflow/populate-overrides")
async def cashflow_populate_overrides():
    """
    Sync all pipeline projects into the Overrides tab as inactive rows so the user
    can see every deal at a glance and check the Active box on the ones they need to adjust.
    Rows already marked Active=TRUE are preserved exactly.
    """
    try:
        svc = _build_sheets_service()
        if not svc:
            return {"status": "failed", "reason": "could not build Sheets service"}
        _ensure_overrides_tab(svc)
        result = _populate_overrides_from_pipeline(svc)
        return result
    except Exception as e:
        logger.exception("cashflow_populate_overrides failed")
        return {"status": "error", "detail": str(e)}


@app.post("/cashflow/apply-overrides")
async def cashflow_apply_overrides():
    """
    Re-read the Overrides tab and patch payment dates in the current Pipeline tab,
    then regenerate Weekly Payments and refresh Cash Flow formulas.
    Does NOT re-pull from Zoho or Aurora — runs in a few seconds.
    """
    try:
        svc = _build_sheets_service()
        if not svc:
            return {"status": "failed", "reason": "could not build Sheets service"}

        tab_name = _find_current_pipeline_tab(svc)
        if not tab_name:
            return {"status": "failed", "reason": "no Pipeline tab found — run /cashflow/run first"}

        overrides = _read_payment_overrides(svc)
        if not overrides:
            return {"status": "ok", "tab": tab_name, "message": "no overrides found in Overrides tab"}

        patch_result = _apply_overrides_to_pipeline_tab(svc, tab_name, overrides)

        # Rebuild Weekly Payments from the now-patched Pipeline tab data
        # Read the full pipeline tab and reconstruct row dicts for _write_weekly_payments_tab
        sheets = svc.spreadsheets()
        raw = sheets.values().get(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{tab_name}'!A1:AI200",
            valueRenderOption="FORMATTED_VALUE",
        ).execute().get("values", [])

        if len(raw) < 2:
            return {"status": "ok", "tab": tab_name, "patch": patch_result, "weekly_payments": "no data"}

        headers = raw[0]
        def col(name):
            try:
                return headers.index(name)
            except ValueError:
                return None

        ci = {
            "customer":     col("Customer"),
            "project_id":   col("Project ID"),
            "finance_type": col("Finance Type"),
            "stage":        col("Stage"),
            "sc":           col("SC / Projected SC"),
            "pay1_date":    col("Payment 1 Date"),
            "pay1_amt":     col("Payment 1 Amt"),
            "pay2_date":    col("Payment 2 Date"),
            "pay2_amt":     col("Payment 2 Amt"),
            "pay3_date":    col("Payment 3 Date"),
            "pay3_amt":     col("Payment 3 Amt"),
            "comm1_date":   col("Comm Payout 1 Date"),
            "comm1_amt":    col("Comm Payout 1 Amt"),
            "comm2_date":   col("Comm Payout 2 Date"),
            "comm2_amt":    col("Comm Payout 2 Amt"),
            "comm3_date":   col("Comm Payout 3 Date"),
            "comm3_amt":    col("Comm Payout 3 Amt"),
            "zoho_link":    col("Zoho Link"),
            "ct_green_date":       col("CT Green Date"),
            "ct_green_amt":        col("CT Green Amt"),
            "cash_mat_date":       col("Cash Materials Date"),
            "cash_mat_amt":        col("Cash Materials Amt"),
            "solarinsure_amt":     col("SolarInsure Amt"),
            "created_date":        col("Created Date"),
            "holdback_date":       col("LR Holdback Date"),
            "holdback_amt":        col("LR Holdback Amt"),
        }

        def cell(row, key):
            idx = ci.get(key)
            if idx is None or idx >= len(row):
                return ""
            return row[idx]

        def week_of(date_str):
            try:
                d = datetime.date.fromisoformat(date_str)
                return (d - datetime.timedelta(days=d.weekday())).isoformat()
            except (ValueError, TypeError):
                return ""

        PAYMENT_TYPE_MAP = {
            ("LR",   "pay1"): "LR 80% Draw",
            ("LR",   "pay2"): "LR 20% Final",
            ("CASH", "pay1"): "Cash 20% Deposit",
            ("CASH", "pay2"): "Cash 60% Progress",
            ("CASH", "pay3"): "Cash 20% Final",
            ("SE",   "pay1"): "SE Payment 1 (33%)",
            ("SE",   "pay2"): "SE Payment 2 (33%)",
            ("SE",   "pay3"): "SE Payment 3 (34%)",
        }

        event_rows = []
        for row in raw[1:]:
            if not any(row):
                continue
            ft = cell(row, "finance_type")
            customer = cell(row, "customer")
            stage = cell(row, "stage")
            sc_display = cell(row, "sc")
            proj_id = cell(row, "project_id")
            zoho_link = cell(row, "zoho_link")

            for slot, pay_key, comm_key in [
                ("pay1", "pay1_date", "comm1_date"),
                ("pay2", "pay2_date", "comm2_date"),
                ("pay3", "pay3_date", "comm3_date"),
            ]:
                pay_date = cell(row, pay_key)
                pay_amt_raw = cell(row, pay_key.replace("_date", "_amt"))
                comm_date = cell(row, comm_key)
                comm_amt_raw = cell(row, comm_key.replace("_date", "_amt"))
                pay_type = PAYMENT_TYPE_MAP.get((ft, slot), "Loan / Full Payment")
                if not pay_date:
                    # Revenue cleared but commission may still be pending
                    try:
                        if comm_date and comm_amt_raw and float(str(comm_amt_raw).replace("$", "").replace(",", "")) > 0:
                            event_rows.append([
                                week_of(comm_date), comm_date, customer, ft, pay_type,
                                "", comm_date, float(str(comm_amt_raw).replace("$", "").replace(",", "")),
                                stage, sc_display, proj_id, zoho_link,
                            ])
                    except (ValueError, TypeError):
                        pass
                    continue
                try:
                    pay_amt = float(str(pay_amt_raw).replace("$", "").replace(",", "")) if pay_amt_raw else ""
                except ValueError:
                    pay_amt = pay_amt_raw
                try:
                    comm_amt = float(str(comm_amt_raw).replace("$", "").replace(",", "")) if comm_amt_raw else ""
                except ValueError:
                    comm_amt = comm_amt_raw

                event_rows.append([
                    week_of(pay_date), pay_date, customer, ft, pay_type,
                    pay_amt, comm_date, comm_amt, stage, sc_display, proj_id, zoho_link,
                ])

            # CT Green Estates cost
            ct_green_date = cell(row, "ct_green_date")
            ct_green_amt_raw = cell(row, "ct_green_amt")
            if ct_green_date and ct_green_amt_raw:
                try:
                    ct_green_amt = float(str(ct_green_amt_raw).replace("$", "").replace(",", ""))
                except ValueError:
                    ct_green_amt = ct_green_amt_raw
                event_rows.append([
                    week_of(ct_green_date), ct_green_date, customer, ft, "CT Green Estates",
                    ct_green_amt, "", "", stage, sc_display, proj_id, zoho_link,
                ])

            # Cash/SE Materials cost
            cash_mat_date = cell(row, "cash_mat_date")
            cash_mat_amt_raw = cell(row, "cash_mat_amt")
            if cash_mat_date and cash_mat_amt_raw:
                try:
                    cash_mat_amt = float(str(cash_mat_amt_raw).replace("$", "").replace(",", ""))
                except ValueError:
                    cash_mat_amt = cash_mat_amt_raw
                event_rows.append([
                    week_of(cash_mat_date), cash_mat_date, customer, ft, "Cash Materials",
                    cash_mat_amt, "", "", stage, sc_display, proj_id, zoho_link,
                ])

            # SolarInsure: at final payment date for non-LR/non-SG projects
            si_amt_raw = cell(row, "solarinsure_amt")
            if ft not in ("LR", "SG") and si_amt_raw:
                si_date = cell(row, "pay3_date") or cell(row, "pay2_date") or cell(row, "pay1_date")
                if si_date:
                    try:
                        si_amt = float(str(si_amt_raw).replace("$", "").replace(",", ""))
                    except ValueError:
                        si_amt = si_amt_raw
                    event_rows.append([
                        week_of(si_date), si_date, customer, ft, "SolarInsure",
                        si_amt, "", "", stage, sc_display, proj_id, zoho_link,
                    ])

            # LR DC Holdback
            hb_date = cell(row, "holdback_date")
            hb_amt_raw = cell(row, "holdback_amt")
            if hb_date and hb_amt_raw:
                try:
                    hb_amt = float(str(hb_amt_raw).replace("$", "").replace(",", ""))
                except ValueError:
                    hb_amt = hb_amt_raw
                event_rows.append([
                    week_of(hb_date), hb_date, customer, ft, "LR DC Holdback",
                    hb_amt, "", "", stage, sc_display, proj_id, zoho_link,
                ])

        event_rows.sort(key=lambda r: r[1] if r[1] else "9999")

        weekly_tab = CASHFLOW_WEEKLY_TAB
        existing = sheets.get(spreadsheetId=CASHFLOW_SHEET_ID).execute()
        weekly_sheet_id = None
        for s in existing.get("sheets", []):
            if s["properties"]["title"] == weekly_tab:
                weekly_sheet_id = s["properties"]["sheetId"]
                break

        if weekly_sheet_id is None:
            resp = sheets.batchUpdate(
                spreadsheetId=CASHFLOW_SHEET_ID,
                body={"requests": [{"addSheet": {"properties": {"title": weekly_tab}}}]}
            ).execute()
            weekly_sheet_id = resp["replies"][0]["addSheet"]["properties"]["sheetId"]

        weekly_headers = [
            "Week Of", "Payment Date", "Customer", "Finance Type", "Payment Type",
            "Amount", "Commission Date", "Commission Amt",
            "Stage", "SC / Projected SC", "Project ID", "Zoho Link",
        ]
        sheets.values().update(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{weekly_tab}'!A1",
            valueInputOption="USER_ENTERED",
            body={"values": [weekly_headers] + event_rows},
        ).execute()

        formula_result = _update_cashflow_formulas(svc, tab_name)

        # Refresh Expenses tab commission/project rows so overridden amounts are reflected
        _write_dashboard_project_expenses(svc, event_rows)

        return {
            "status": "ok",
            "tab": tab_name,
            "overrides_applied": len(patch_result["patched"]),
            "projects_patched": patch_result["patched"],
            "weekly_payment_rows": len(event_rows),
            "formulas": formula_result,
        }
    except Exception as e:
        import traceback
        return {"error": str(e), "traceback": traceback.format_exc()}


# ── Bank reconciliation (Chase via SimpleFIN, computed in CI) ──────────────
# See CLAUDE.md "Chase bank reconciliation" for the full design. SimpleFIN
# credentials never touch this service -- a GitHub Actions script
# (scripts/bank_reconciliation_propose.py) pulls Chase transactions and
# POSTs computed match proposals here; this service only ever reads/writes
# Google Sheets, which it already has credentials for.

def _make_reconciliation_match_key(kind: str, week_serial, category: str, name: str) -> str:
    return f"{kind}|{week_serial}|{category}|{name}"


def _parse_reconciliation_match_key(key: str):
    """Returns (kind, week_serial_int, category, name) or None if unparseable."""
    if not key:
        return None
    parts = key.split("|", 3)
    if len(parts) != 4:
        return None
    kind, week_serial, category, name = parts
    try:
        week_serial = int(week_serial)
    except ValueError:
        return None
    if kind not in ("EXP", "REV"):
        return None
    return kind, week_serial, category, name


@app.get("/internal/cashflow-snapshot")
async def cashflow_snapshot():
    """
    Read-only. Returns current Revenue rows not yet Received and Expenses
    rows with Status=Active, as match candidates for the bank-reconciliation
    CI script. No bank credentials involved on this side.
    """
    try:
        svc = _build_sheets_service()
        if not svc:
            return {"status": "failed", "reason": "could not build Sheets service"}
        sheets = svc.spreadsheets()

        _ensure_vendor_map_tab(svc)
        vendor_map = _read_vendor_map(svc)

        revenue_candidates = []
        rev_raw = sheets.values().get(
            spreadsheetId=DASHBOARD_SHEET_ID,
            range="Revenue!A2:G",
            valueRenderOption="UNFORMATTED_VALUE",
        ).execute().get("values", [])
        for row in rev_raw:
            if len(row) < 4:
                continue
            if len(row) > 5 and row[5]:  # already Received
                continue
            week_serial = row[0] if isinstance(row[0], (int, float)) else None
            if week_serial is None:
                continue
            category, amount, customer = row[1], row[2], row[3]
            if not isinstance(amount, (int, float)) or amount == 0:
                continue
            week_monday = (datetime.date(1899, 12, 30) + datetime.timedelta(days=int(week_serial))).isoformat()
            revenue_candidates.append({
                "week_serial": int(week_serial), "week_monday": week_monday,
                "category": str(category).strip(), "name": str(customer).strip(),
                "amount": round(float(amount), 2),
                "match_key": _make_reconciliation_match_key("REV", int(week_serial), str(category).strip(), str(customer).strip()),
            })

        expense_candidates = []
        exp_raw = sheets.values().get(
            spreadsheetId=DASHBOARD_SHEET_ID,
            range="Expenses!A2:H",
            valueRenderOption="UNFORMATTED_VALUE",
        ).execute().get("values", [])
        for row in exp_raw:
            if len(row) < 6:
                continue
            if str(row[5]).strip().lower() != "active":
                continue
            week_serial = row[0] if isinstance(row[0], (int, float)) else None
            if week_serial is None:
                continue
            category, description, amount = row[1], row[2], row[3]
            if not isinstance(amount, (int, float)) or amount == 0:
                continue
            week_monday = (datetime.date(1899, 12, 30) + datetime.timedelta(days=int(week_serial))).isoformat()
            expense_candidates.append({
                "week_serial": int(week_serial), "week_monday": week_monday,
                "category": str(category).strip(), "name": str(description).strip(),
                "amount": round(float(amount), 2),
                "match_key": _make_reconciliation_match_key("EXP", int(week_serial), str(category).strip(), str(description).strip()),
            })

        return {
            "status": "ok",
            "revenue_candidates": revenue_candidates,
            "expense_candidates": expense_candidates,
            "vendor_map": vendor_map,
        }
    except Exception as e:
        logger.exception("cashflow_snapshot failed")
        return {"status": "error", "detail": str(e)}


@app.post("/internal/cashflow-reconcile-write-proposals")
async def cashflow_reconcile_write_proposals(request: Request):
    """
    Accepts computed match proposals for a batch of Chase transactions and
    writes/updates the Reconciliation tab. Re-run-safe: a transaction seen
    before (same date+amount+account) gets its Proposed Match/Basis/Key
    columns refreshed but Approved/Applied/Manual Category/Notes are left
    untouched; a row already Applied=TRUE is never touched at all.
    """
    try:
        body = await request.json()
        transactions = body.get("transactions") or []
        if not transactions:
            return {"status": "ok", "written": 0, "updated": 0, "message": "no transactions in request"}

        svc = _build_sheets_service()
        if not svc:
            return {"status": "failed", "reason": "could not build Sheets service"}
        _ensure_reconciliation_tab(svc)
        sheets = svc.spreadsheets()

        existing = sheets.values().get(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{CASHFLOW_RECONCILIATION_TAB}'!A2:M",
            valueRenderOption="UNFORMATTED_VALUE",
        ).execute().get("values", [])

        def txn_key(date_str, amount, account):
            # A Date cell written with valueInputOption=USER_ENTERED gets
            # auto-parsed by Sheets into a date serial number, so reading it
            # back (even UNFORMATTED_VALUE) yields a float like 46995, not
            # the "2026-09-17" string this function is also called with for
            # incoming proposals. Normalize both shapes to the same ISO
            # string, or every re-run treats existing rows as brand new and
            # duplicates them (confirmed 2026-09-22: 0 "updated" on a run
            # that should have overlapped heavily with the prior day's).
            if isinstance(date_str, (int, float)):
                date_norm = (datetime.date(1899, 12, 30) + datetime.timedelta(days=int(date_str))).isoformat()
            else:
                s = str(date_str).strip()
                try:
                    date_norm = (datetime.date(1899, 12, 30) + datetime.timedelta(days=int(float(s)))).isoformat() if s.replace(".", "", 1).isdigit() else s
                except (ValueError, TypeError):
                    date_norm = s
            return (date_norm, round(float(amount), 2), str(account).strip())

        c = RECON_COL  # short alias, this function reads/writes a lot of columns by name
        existing_by_key = {}
        for i, row in enumerate(existing):
            if len(row) <= max(c["date"], c["amount"], c["account"]):
                continue
            try:
                k = txn_key(row[c["date"]], row[c["amount"]], row[c["account"]])
            except (ValueError, TypeError):
                continue
            existing_by_key[k] = (i + 2, row)  # sheet row number, row data

        cell_updates = []
        new_rows = []
        updated = 0
        skipped_applied = 0
        for txn in transactions:
            k = txn_key(txn["date"], txn["amount"], txn["account"])
            proposed = txn.get("proposed_match", "UNMATCHED")
            basis = txn.get("match_basis", "")
            match_key = txn.get("match_key", "")
            if k in existing_by_key:
                row_num, row_data = existing_by_key[k]
                applied = len(row_data) > c["applied"] and str(row_data[c["applied"]]).strip().upper() == "TRUE"
                if applied:
                    skipped_applied += 1
                    continue
                # Proposed Match / Match Basis / Match Key aren't contiguous in
                # this column layout (D, F, M) -- three separate range entries
                # in the same batchUpdate call, still one API round trip.
                tab = CASHFLOW_RECONCILIATION_TAB
                cell_updates.append({"range": f"'{tab}'!{_col_letter(c['proposed_match'])}{row_num}",
                                      "values": [[proposed]]})
                cell_updates.append({"range": f"'{tab}'!{_col_letter(c['match_basis'])}{row_num}",
                                      "values": [[basis]]})
                cell_updates.append({"range": f"'{tab}'!{_col_letter(c['match_key'])}{row_num}",
                                      "values": [[match_key]]})
                updated += 1
            else:
                row = [""] * len(RECONCILIATION_HEADERS)
                row[c["date"]] = txn["date"]
                row[c["amount"]] = txn["amount"]
                row[c["payee"]] = txn.get("payee", "")
                row[c["proposed_match"]] = proposed
                row[c["approved"]] = "FALSE"
                row[c["match_basis"]] = basis
                row[c["manual_category"]] = txn.get("manual_category", "")
                row[c["account"]] = txn["account"]
                row[c["direction"]] = txn.get("direction", "")
                row[c["applied"]] = "FALSE"
                row[c["match_key"]] = match_key
                new_rows.append(row)

        if cell_updates:
            sheets.values().batchUpdate(
                spreadsheetId=CASHFLOW_SHEET_ID,
                body={"valueInputOption": "USER_ENTERED", "data": cell_updates},
            ).execute()
        if new_rows:
            # values().append() decides where "the table" ends by scanning for
            # the last non-empty row -- but a checkbox column with data
            # validation applied (Approved/Applied, see
            # _reconciliation_ui_requests) renders as FALSE even on a truly
            # blank/cleared row, so append() sees thousands of "non-empty"
            # rows below any real data and appends far past the visible
            # table. Confirmed 2026-09-21: real rows landed around row 1600+
            # in a sheet with only ~305 actual data rows. Sidestep the
            # ambiguity entirely -- compute the exact next row from the
            # Date column (never touched by checkbox validation, so a
            # genuinely blank cell reads as "" reliably) and write there
            # with an explicit range instead of letting Sheets guess.
            last_real_idx = -1
            for i, r in enumerate(existing):
                if r and len(r) > c["date"] and str(r[c["date"]]).strip() != "":
                    last_real_idx = i
            next_row = (last_real_idx + 2 + 1) if last_real_idx >= 0 else 2
            end_row = next_row + len(new_rows) - 1
            sheets.values().update(
                spreadsheetId=CASHFLOW_SHEET_ID,
                range=f"'{CASHFLOW_RECONCILIATION_TAB}'!A{next_row}:M{end_row}",
                valueInputOption="USER_ENTERED",
                body={"values": new_rows},
            ).execute()

        logger.info(f"cashflow_reconcile_write_proposals: {len(new_rows)} new, {updated} updated, "
                    f"{skipped_applied} skipped (already applied)")
        return {"status": "ok", "new": len(new_rows), "updated": updated, "skipped_applied": skipped_applied}
    except Exception as e:
        logger.exception("cashflow_reconcile_write_proposals failed")
        return {"status": "error", "detail": str(e)}


@app.post("/cashflow/reconcile-apply")
async def cashflow_reconcile_apply():
    """
    Reads the Reconciliation tab; for every row where Approved=TRUE and
    Applied is not TRUE, applies the match: stamps Paid/Received on the
    matched Expenses/Revenue row (by Match Key), or -- if there's no Match
    Key but Manual Category is filled in -- appends a brand-new manual row
    to Expenses or Revenue. No bank credentials needed; safe to trigger
    anytime (e.g. from the Cashflow sheet's own "Apply Approved Matches Now"
    menu item).
    """
    try:
        svc = _build_sheets_service()
        if not svc:
            return {"status": "failed", "reason": "could not build Sheets service"}
        sheets = svc.spreadsheets()

        recon_rows = sheets.values().get(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{CASHFLOW_RECONCILIATION_TAB}'!A2:M",
            valueRenderOption="UNFORMATTED_VALUE",
        ).execute().get("values", [])

        # Index current Expenses/Revenue rows by their (week_serial, category, name) key
        exp_raw = sheets.values().get(
            spreadsheetId=DASHBOARD_SHEET_ID, range="Expenses!A2:H",
            valueRenderOption="UNFORMATTED_VALUE",
        ).execute().get("values", [])
        exp_by_key = {}
        for i, row in enumerate(exp_raw):
            if len(row) < 3 or not isinstance(row[0], (int, float)):
                continue
            exp_by_key[(int(row[0]), str(row[1]).strip(), str(row[2]).strip())] = i + 2

        rev_raw = sheets.values().get(
            spreadsheetId=DASHBOARD_SHEET_ID, range="Revenue!A2:G",
            valueRenderOption="UNFORMATTED_VALUE",
        ).execute().get("values", [])
        rev_by_key = {}
        for i, row in enumerate(rev_raw):
            if len(row) < 4 or not isinstance(row[0], (int, float)):
                continue
            rev_by_key[(int(row[0]), str(row[1]).strip(), str(row[3]).strip())] = i + 2

        today = datetime.date.today().isoformat()
        exp_updates, rev_updates, recon_updates = [], [], []
        new_exp_rows, new_rev_rows = [], []
        applied = skipped = new_manual = 0

        c = RECON_COL
        for i, row in enumerate(recon_rows):
            if len(row) <= c["match_key"]:
                continue
            approved = str(row[c["approved"]]).strip().upper() == "TRUE"
            already_applied = str(row[c["applied"]]).strip().upper() == "TRUE"
            if not approved or already_applied:
                continue

            recon_row_num = i + 2
            match_key = row[c["match_key"]]
            manual_category = row[c["manual_category"]]
            parsed = _parse_reconciliation_match_key(match_key)

            if parsed:
                kind, week_serial, category, name = parsed
                if kind == "EXP" and (week_serial, category, name) in exp_by_key:
                    exp_updates.append({"range": f"Expenses!F{exp_by_key[(week_serial, category, name)]}",
                                         "values": [["Paid"]]})
                    applied += 1
                elif kind == "REV" and (week_serial, category, name) in rev_by_key:
                    r = rev_by_key[(week_serial, category, name)]
                    rev_updates.append({"range": f"Revenue!F{r}:G{r}", "values": [["TRUE", today]]})
                    applied += 1
                else:
                    skipped += 1
                    continue  # matched row no longer exists -- don't mark Applied, needs review
            elif manual_category:
                # Direction (In/Out, already captured separately) decides
                # Expense vs Revenue; Manual Category is the actual category
                # label the new row files under -- e.g. a Vendor Map hit like
                # "Engineering Costs (Plansets)" is preserved as the real
                # category instead of collapsing to a generic "Manual" (the
                # earlier version threw this away, using manual_category only
                # as an Expense/Revenue flag and hardcoding "Manual" as the
                # category on every new row).
                date_str, amount, payee = row[c["date"]], row[c["amount"]], row[c["payee"]]
                direction = row[c["direction"]] if len(row) > c["direction"] else ""
                try:
                    d = datetime.date.fromisoformat(str(date_str)) if isinstance(date_str, str) \
                        else (datetime.date(1899, 12, 30) + datetime.timedelta(days=int(date_str)))
                except (ValueError, TypeError):
                    d = datetime.date.today()
                serial = _sheets_serial(d - datetime.timedelta(days=d.weekday()))
                category = str(manual_category).strip()
                if str(direction).strip().lower() == "out" or (not direction and amount < 0):
                    new_exp_rows.append([serial, category, payee, abs(amount), "No", "Paid", "", ""])
                else:
                    new_rev_rows.append([serial, category, amount, payee, "Bank reconciliation", "TRUE", today])
                new_manual += 1
            else:
                skipped += 1
                continue

            applied_col, applied_date_col = _col_letter(c["applied"]), _col_letter(c["applied_date"])
            recon_updates.append({
                "range": f"'{CASHFLOW_RECONCILIATION_TAB}'!{applied_col}{recon_row_num}:{applied_date_col}{recon_row_num}",
                "values": [["TRUE", today]],
            })

        if exp_updates:
            sheets.values().batchUpdate(spreadsheetId=DASHBOARD_SHEET_ID,
                                         body={"valueInputOption": "USER_ENTERED", "data": exp_updates}).execute()
        if rev_updates:
            sheets.values().batchUpdate(spreadsheetId=DASHBOARD_SHEET_ID,
                                         body={"valueInputOption": "USER_ENTERED", "data": rev_updates}).execute()
        if new_exp_rows:
            sheets.values().append(spreadsheetId=DASHBOARD_SHEET_ID, range="Expenses!A:H",
                                    valueInputOption="USER_ENTERED", insertDataOption="INSERT_ROWS",
                                    body={"values": new_exp_rows}).execute()
        if new_rev_rows:
            sheets.values().append(spreadsheetId=DASHBOARD_SHEET_ID, range="Revenue!A:G",
                                    valueInputOption="USER_ENTERED", insertDataOption="INSERT_ROWS",
                                    body={"values": new_rev_rows}).execute()
        if recon_updates:
            sheets.values().batchUpdate(spreadsheetId=CASHFLOW_SHEET_ID,
                                         body={"valueInputOption": "USER_ENTERED", "data": recon_updates}).execute()

        logger.info(f"cashflow_reconcile_apply: {applied} applied, {new_manual} new manual rows, {skipped} skipped")
        return {"status": "ok", "applied": applied, "new_manual_rows": new_manual, "skipped": skipped}
    except Exception as e:
        logger.exception("cashflow_reconcile_apply failed")
        return {"status": "error", "detail": str(e)}


@app.post("/dashboard/apply-overrides")
async def dashboard_apply_overrides():
    """
    Fast override refresh for the dashboard only.
    Reads overrides from the original sheet, re-reads the current Pipeline tab,
    rebuilds weekly_events, then rewrites only the Revenue tab on the dashboard.
    Does NOT re-fetch from Zoho or Aurora. Runs in ~10-15 seconds.
    """
    try:
        svc = _build_sheets_service()
        sheets = svc.spreadsheets()

        tab_name = _find_current_pipeline_tab(svc)
        if not tab_name:
            return {"status": "failed", "reason": "no Pipeline tab found — run cashflow/run first"}

        # Apply overrides to original pipeline tab
        overrides = _read_payment_overrides(svc)
        if overrides:
            _apply_overrides_to_pipeline_tab(svc, tab_name, overrides)

        # Read patched pipeline tab
        raw = sheets.values().get(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{tab_name}'!A1:AI200",
            valueRenderOption="FORMATTED_VALUE",
        ).execute().get("values", [])

        if len(raw) < 2:
            return {"status": "ok", "message": "pipeline tab empty"}

        headers = raw[0]
        def col(name):
            try: return headers.index(name)
            except ValueError: return None

        ci = {k: col(v) for k, v in {
            "customer": "Customer", "project_id": "Project ID",
            "finance_type": "Finance Type", "stage": "Stage",
            "sc": "SC / Projected SC",
            "kw": "kW",
            "pay1_date": "Payment 1 Date", "pay1_amt": "Payment 1 Amt",
            "pay2_date": "Payment 2 Date", "pay2_amt": "Payment 2 Amt",
            "pay3_date": "Payment 3 Date", "pay3_amt": "Payment 3 Amt",
            "comm1_date": "Comm Payout 1 Date", "comm1_amt": "Comm Payout 1 Amt",
            "comm2_date": "Comm Payout 2 Date", "comm2_amt": "Comm Payout 2 Amt",
            "comm3_date": "Comm Payout 3 Date", "comm3_amt": "Comm Payout 3 Amt",
            "zoho_link": "Zoho Link",
            "created_date": "Created Date",
            "ct_green_date": "CT Green Date",
            "ct_green_amt": "CT Green Amt",
            "cash_mat_date": "Cash Materials Date",
            "cash_mat_amt": "Cash Materials Amt",
            "solarinsure_amt": "SolarInsure Amt",
            "holdback_date": "LR Holdback Date",
            "holdback_amt": "LR Holdback Amt",
        }.items()}

        def cell(row, key):
            idx = ci.get(key)
            return row[idx] if idx is not None and idx < len(row) else ""

        def week_of(date_str):
            try:
                d = datetime.date.fromisoformat(date_str)
                return (d - datetime.timedelta(days=d.weekday())).isoformat()
            except (ValueError, TypeError):
                return ""

        _PTYPE_MAP = {
            ("LR",   "pay1"): "LR/SG M1", ("LR",   "pay2"): "LR/SG M2",
            ("SG",   "pay1"): "LR/SG M1", ("SG",   "pay2"): "LR/SG M2",
            ("CF",   "pay1"): "CF M1",    ("CF",   "pay2"): "CF M2",
            ("SE",   "pay1"): "SE M1",    ("SE",   "pay2"): "SE M2", ("SE", "pay3"): "SE M3",
            ("CASH", "pay1"): "Cash Deposit", ("CASH", "pay2"): "Cash Progress", ("CASH", "pay3"): "Cash Final",
        }

        weekly_events = []
        for row in raw[1:]:
            if not any(row):
                continue
            ft = cell(row, "finance_type")
            customer = cell(row, "customer")
            stage = cell(row, "stage")
            sc_display = cell(row, "sc")
            proj_id = cell(row, "project_id")
            zoho_link = cell(row, "zoho_link")

            for slot, pay_key, comm_key in [
                ("pay1", "pay1_date", "comm1_date"),
                ("pay2", "pay2_date", "comm2_date"),
                ("pay3", "pay3_date", "comm3_date"),
            ]:
                pay_date = cell(row, pay_key)
                pay_amt_raw = cell(row, pay_key.replace("_date", "_amt"))
                comm_date = cell(row, comm_key)
                comm_amt_raw = cell(row, comm_key.replace("_date", "_amt"))
                pay_type = _PTYPE_MAP.get((ft, slot), "Loan / Full Payment")
                if not pay_date:
                    # Revenue cleared; emit commission-only event if commission is still pending
                    try:
                        if comm_date and comm_amt_raw and float(str(comm_amt_raw).replace("$", "").replace(",", "")) > 0:
                            weekly_events.append([
                                week_of(comm_date), comm_date, customer, ft, pay_type,
                                "", comm_date, float(str(comm_amt_raw).replace("$", "").replace(",", "")),
                                stage, sc_display, proj_id, zoho_link,
                            ])
                    except (ValueError, TypeError):
                        pass
                    continue
                try:
                    pay_amt = float(str(pay_amt_raw).replace("$", "").replace(",", "")) if pay_amt_raw else ""
                except ValueError:
                    pay_amt = pay_amt_raw
                try:
                    comm_amt = float(str(comm_amt_raw).replace("$", "").replace(",", "")) if comm_amt_raw else ""
                except ValueError:
                    comm_amt = comm_amt_raw

                weekly_events.append([
                    week_of(pay_date), pay_date, customer, ft, pay_type,
                    pay_amt, comm_date, comm_amt, stage, sc_display, proj_id, zoho_link,
                ])

            # CT Green Estates cost
            ct_green_date = cell(row, "ct_green_date")
            ct_green_amt_raw = cell(row, "ct_green_amt")
            if ct_green_date and ct_green_amt_raw:
                try:
                    ct_green_amt = float(str(ct_green_amt_raw).replace("$", "").replace(",", ""))
                except ValueError:
                    ct_green_amt = ct_green_amt_raw
                weekly_events.append([
                    week_of(ct_green_date), ct_green_date, customer, ft, "CT Green Estates",
                    ct_green_amt, "", "", stage, sc_display, proj_id, zoho_link,
                ])

            # Cash/SE Materials cost
            cash_mat_date = cell(row, "cash_mat_date")
            cash_mat_amt_raw = cell(row, "cash_mat_amt")
            if cash_mat_date and cash_mat_amt_raw:
                try:
                    cash_mat_amt = float(str(cash_mat_amt_raw).replace("$", "").replace(",", ""))
                except ValueError:
                    cash_mat_amt = cash_mat_amt_raw
                weekly_events.append([
                    week_of(cash_mat_date), cash_mat_date, customer, ft, "Cash Materials",
                    cash_mat_amt, "", "", stage, sc_display, proj_id, zoho_link,
                ])

            # SolarInsure: at final payment date for non-LR/non-SG projects
            si_amt_raw = cell(row, "solarinsure_amt")
            if ft not in ("LR", "SG") and si_amt_raw:
                si_date = cell(row, "pay3_date") or cell(row, "pay2_date") or cell(row, "pay1_date")
                if si_date:
                    try:
                        si_amt = float(str(si_amt_raw).replace("$", "").replace(",", ""))
                    except ValueError:
                        si_amt = si_amt_raw
                    weekly_events.append([
                        week_of(si_date), si_date, customer, ft, "SolarInsure",
                        si_amt, "", "", stage, sc_display, proj_id, zoho_link,
                    ])

            # LR DC Holdback — read from stored pipeline columns (already pov-applied from last full run)
            hb_date = cell(row, "holdback_date")
            hb_amt_raw = cell(row, "holdback_amt")
            if hb_date and hb_amt_raw:
                try:
                    hb_amt = float(str(hb_amt_raw).replace("$", "").replace(",", ""))
                except ValueError:
                    hb_amt = hb_amt_raw
                weekly_events.append([
                    week_of(hb_date), hb_date, customer, ft, "LR DC Holdback",
                    hb_amt, "", "", stage, sc_display, proj_id, zoho_link,
                ])

        weekly_events.sort(key=lambda r: r[1] if r[1] else "9999")
        _write_dashboard_revenue_tab(svc, weekly_events)
        _write_weekly_payments_from_events(svc, weekly_events)
        _write_dashboard_project_expenses(svc, weekly_events)

        return {"status": "ok", "overrides_applied": len(overrides), "revenue_rows": len(weekly_events)}

    except Exception as e:
        import traceback as _tb
        return {"error": str(e), "traceback": _tb.format_exc()}


@app.post("/cashflow/fix-total-cash-out")
async def cashflow_fix_total_cash_out():
    """
    Insert a missing Total Cash Out row between the last expense row (Misc)
    and Net Cash Flow, then fix Net Cash Flow to reference it.
    """
    try:
        svc = _build_sheets_service()
        if not svc:
            return {"error": "could not build sheets service"}
        sheets = svc.spreadsheets()

        # Read col A to find key rows
        col_a = sheets.values().get(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{CASHFLOW_MAIN_TAB}'!A1:A80",
            valueRenderOption="FORMATTED_VALUE",
        ).execute().get("values", [])
        labels = [r[0].strip() if r else "" for r in col_a]

        def find_row_1idx(fragment):
            for i, v in enumerate(labels):
                if fragment.lower() in v.lower():
                    return i + 1  # 1-indexed
            return None

        misc_row   = find_row_1idx("Misc")
        net_cf_row = find_row_1idx("Net Cash Flow")

        if not misc_row or not net_cf_row:
            return {"error": f"Could not locate Misc ({misc_row}) or Net Cash Flow ({net_cf_row})"}

        # If Total Cash Out already exists between Misc and Net Cash Flow, skip
        total_co_row = find_row_1idx("Total Cash Out")
        if total_co_row and misc_row < total_co_row < net_cf_row:
            return {"status": "already ok", "total_cash_out_row": total_co_row}

        # Get Cash Flow sheet ID
        meta = sheets.get(spreadsheetId=CASHFLOW_SHEET_ID).execute()
        cf_sheet_id = None
        for s in meta.get("sheets", []):
            if s["properties"]["title"] == CASHFLOW_MAIN_TAB:
                cf_sheet_id = s["properties"]["sheetId"]
                break
        if cf_sheet_id is None:
            return {"error": "Cash Flow sheet not found"}

        # Insert a blank row at net_cf_row (0-indexed = net_cf_row - 1)
        insert_idx = net_cf_row - 1  # 0-indexed
        sheets.batchUpdate(
            spreadsheetId=CASHFLOW_SHEET_ID,
            body={"requests": [{
                "insertDimension": {
                    "range": {"sheetId": cf_sheet_id, "dimension": "ROWS",
                               "startIndex": insert_idx, "endIndex": insert_idx + 1},
                    "inheritFromBefore": False,
                }
            }]}
        ).execute()

        # New row numbers after insert
        total_co_row = net_cf_row      # the newly inserted row
        new_net_cf_row = net_cf_row + 1

        # Read row 2 to discover week columns
        row2 = sheets.values().get(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{CASHFLOW_MAIN_TAB}'!2:2",
            valueRenderOption="FORMATTED_VALUE",
        ).execute().get("values", [[]])[0]
        start_col = 3
        end_col = start_col
        for i in range(start_col, len(row2)):
            if row2[i]:
                end_col = i
        num_weeks = end_col - start_col + 1

        total_in_row = find_row_1idx("Total Cash In")
        if not total_in_row:
            return {"error": "Cannot find Total Cash In row"}

        # Write Total Cash Out row
        tco_values = [["Total Cash Out", "", ""]]
        for w in range(num_weeks):
            c = _col_letter(start_col + w)
            # SUM from payroll (row 13) through Misc row (misc_row)
            tco_values[0].append(f"=SUM({c}13:{c}{misc_row})")
        sheets.values().update(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{CASHFLOW_MAIN_TAB}'!A{total_co_row}",
            valueInputOption="USER_ENTERED",
            body={"values": tco_values},
        ).execute()

        # Fix Net Cash Flow formula: =Total Cash In - Total Cash Out
        ncf_values = [["Net Cash Flow", "", ""]]
        for w in range(num_weeks):
            c = _col_letter(start_col + w)
            ncf_values[0].append(f"={c}{total_in_row}-{c}{total_co_row}")
        sheets.values().update(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{CASHFLOW_MAIN_TAB}'!A{new_net_cf_row}",
            valueInputOption="USER_ENTERED",
            body={"values": ncf_values},
        ).execute()

        # Bold + light yellow formatting for Total Cash Out row
        sheets.batchUpdate(
            spreadsheetId=CASHFLOW_SHEET_ID,
            body={"requests": [{
                "repeatCell": {
                    "range": {"sheetId": cf_sheet_id,
                               "startRowIndex": total_co_row - 1,
                               "endRowIndex": total_co_row},
                    "cell": {"userEnteredFormat": {
                        "textFormat": {"bold": True},
                        "backgroundColor": {"red": 1.0, "green": 0.95, "blue": 0.8},
                    }},
                    "fields": "userEnteredFormat.textFormat.bold,userEnteredFormat.backgroundColor",
                }
            }]}
        ).execute()

        return {
            "status": "ok",
            "total_cash_out_row": total_co_row,
            "net_cash_flow_row": new_net_cf_row,
            "weeks_written": num_weeks,
        }

    except Exception as e:
        import traceback
        return {"error": str(e), "traceback": traceback.format_exc()}


@app.post("/cashflow/extend-weeks")
async def cashflow_extend_weeks(request: Request):
    """
    Extend the Cash Flow tab by adding more week columns.
    Body: {"weeks_to_add": 8}  (default 8)
    Adds Monday dates after the last existing week column in row 2,
    then re-runs _update_cashflow_formulas so auto rows get populated.
    Does not touch existing columns.
    """
    try:
        body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    except Exception:
        body = {}
    weeks_to_add = int(body.get("weeks_to_add", 8))

    try:
        svc = _build_sheets_service()
        if not svc:
            return {"error": "could not build sheets service"}
        sheets = svc.spreadsheets()

        # Read row 2 as raw values (dates are stored as serial numbers)
        row2_raw = sheets.values().get(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{CASHFLOW_MAIN_TAB}'!2:2",
            valueRenderOption="UNFORMATTED_VALUE",
        ).execute().get("values", [[]])[0]

        start_col = 3  # col D (0-indexed)
        last_col = start_col
        for i in range(start_col, len(row2_raw)):
            if row2_raw[i] not in ("", None):
                last_col = i

        last_val = row2_raw[last_col] if last_col < len(row2_raw) else None
        if not last_val:
            return {"error": "Could not find last week date in row 2"}

        # Google Sheets date serial: days since Dec 30, 1899
        if isinstance(last_val, (int, float)):
            last_date = datetime.date(1899, 12, 30) + datetime.timedelta(days=int(last_val))
        else:
            # Fallback: try string parsing
            import re as _re
            s = str(last_val)
            m = _re.match(r"(\d{1,2})/(\d{1,2})/(\d{4})", s)
            if m:
                last_date = datetime.date(int(m.group(3)), int(m.group(1)), int(m.group(2)))
            else:
                last_date = datetime.date.fromisoformat(s)

        # Build new Monday dates
        new_dates = []
        d = last_date
        for _ in range(weeks_to_add):
            d += datetime.timedelta(weeks=1)
            new_dates.append(d.strftime("%-m/%-d/%Y"))

        # Write new dates to row 2 starting one column after last_col
        write_col_start = last_col + 1
        write_range = f"'{CASHFLOW_MAIN_TAB}'!{_col_letter(write_col_start)}2:{_col_letter(write_col_start + weeks_to_add - 1)}2"
        sheets.values().update(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=write_range,
            valueInputOption="USER_ENTERED",
            body={"values": [new_dates]},
        ).execute()

        # Date format for new header cells
        sheet_meta = sheets.get(spreadsheetId=CASHFLOW_SHEET_ID).execute()
        cf_sheet_id = next(
            (s["properties"]["sheetId"] for s in sheet_meta.get("sheets", [])
             if s["properties"]["title"] == CASHFLOW_MAIN_TAB), None
        )

        # Re-run formulas to populate new columns
        tab_name = next(
            (s["properties"]["title"] for s in sheet_meta.get("sheets", [])
             if s["properties"]["title"].startswith("Pipeline ")), None
        )
        formula_result = _update_cashflow_formulas(svc, tab_name) if tab_name else {"skipped": "no Pipeline tab"}

        return {
            "status": "ok",
            "weeks_added": weeks_to_add,
            "new_dates": new_dates,
            "formulas": formula_result,
        }

    except Exception as e:
        import traceback
        return {"error": str(e), "traceback": traceback.format_exc()}


@app.post("/cashflow/reorganize-expenses")
async def cashflow_reorganize_expenses():
    """
    Reorganize the Cash Flow tab expense rows (CASH OUT section) into
    categorized groups with header rows. Safe to run multiple times —
    reads existing values and rewrites the section in place.
    """
    try:
        svc = _build_sheets_service()
        if not svc:
            return {"error": "could not build sheets service"}
        sheets = svc.spreadsheets()

        # Read full Cash Flow tab to find structure
        raw = sheets.values().get(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{CASHFLOW_MAIN_TAB}'!A1:ZZ200",
            valueRenderOption="UNFORMATTED_VALUE",
        ).execute().get("values", [])

        # Find key structural rows
        def find_row_idx(fragment):
            for i, r in enumerate(raw):
                if r and fragment.lower() in str(r[0]).lower():
                    return i  # 0-indexed
            return None

        cash_out_idx = find_row_idx("CASH OUT")
        total_cash_out_idx = find_row_idx("Total Cash Out")

        if cash_out_idx is None or total_cash_out_idx is None:
            return {"error": "Could not find CASH OUT or Total Cash Out rows"}

        # Determine week columns by reading row 2 (0-indexed row 1)
        row2 = raw[1] if len(raw) > 1 else []
        start_col = 3  # column D (0-indexed)
        end_col = start_col
        for i in range(start_col, len(row2)):
            if row2[i]:
                end_col = i
        num_cols = end_col - start_col + 1  # number of week columns

        # Build a lookup: label → list of week values
        def get_vals(label_fragment):
            idx = find_row_idx(label_fragment)
            if idx is None:
                return [""] * num_cols
            r = raw[idx]
            vals = []
            for c in range(start_col, start_col + num_cols):
                vals.append(r[c] if c < len(r) else "")
            return vals

        # Collect existing expense values by label
        expense_data = {
            "Payroll":             get_vals("Payroll"),
            "Amex":                get_vals("Amex"),
            "Lowest Credit Card":  get_vals("Lowest Credit Card"),
            "Ink Card":            get_vals("Ink Card"),
            "Mulligan":            get_vals("Mulligan"),
            "SBA Loan":            get_vals("SBA Loan"),
            "QuickBooks Loan":     get_vals("QuickBooks Loan"),
            "QuickBooks 2nd Loan": get_vals("QuickBooks 2nd Loan"),
            "Auto Loans":          get_vals("Auto Loans"),
            "Soligent":            get_vals("Soligent"),
            "Greentech":           get_vals("Greentech"),
            "US Renewables":       get_vals("US Renewables"),
            "EW":                  get_vals("\tEW"),  # exact match via tab char fallback
            "F&M":                 get_vals("F&M"),
            "TK Properties":       get_vals("TK Properties"),
            "Aurora":              get_vals("Aurora"),
            "Zoho One":            get_vals("Zoho One"),
            "Squarespace":         get_vals("Squarespace"),
            "Google Workspace":    get_vals("Google Workspace"),
            "BBB":                 get_vals("BBB"),
            "Office365 Business":  get_vals("Office365"),
            "Sirius Radio":        get_vals("Sirius Radio"),
            "Site Capture":        get_vals("Site Capture"),
            "Adobe Services":      get_vals("Adobe Services"),
            "Energytoolbase.com":  get_vals("Energytoolbase"),
            "duns and bradstreet": get_vals("duns and bradstreet"),
            "Nav.com":             get_vals("Nav.com"),
            "zappier":             get_vals("zappier"),
            "Loom.com":            get_vals("Loom.com"),
            "chatgpt":             get_vals("chatgpt"),
            "Anthropic":           get_vals("Anthropic"),
            "50 Merritt Drive (Rent)": get_vals("50 Merritt"),
            "Virtual Mailboxes":   get_vals("Virtual Mailbox"),
            "AT&T":                get_vals("AT&T"),
            "Canon Printer":       get_vals("Canon Printer"),
            "SolarInsure":         get_vals("SolarInsure"),
            "Misc":                get_vals("Misc"),
        }

        # Also get EW without tab char fallback
        ew_idx = None
        for i, r in enumerate(raw):
            if r and str(r[0]).strip().upper() == "EW":
                ew_idx = i
                break
        if ew_idx is not None:
            r = raw[ew_idx]
            expense_data["EW"] = [r[c] if c < len(r) else "" for c in range(start_col, start_col + num_cols)]
        else:
            expense_data["EW"] = [""] * num_cols

        # Build new expense section rows
        # Each row: [label, "", "", (week values...)]
        # Header rows: [label] with empty data cols
        empty = [""] * num_cols

        def data_row(label, vals=None):
            return [label, "", ""] + (vals if vals else empty)

        def header_row(label):
            return [label, "", ""] + empty

        new_rows = []

        # 1. Payroll
        new_rows.append(data_row("Payroll", expense_data["Payroll"]))

        # 2. Debt Payments
        new_rows.append(header_row("  Debt Payments"))
        for label in ["Amex", "Lowest Credit Card", "Ink Card", "Mulligan", "SBA Loan",
                       "QuickBooks Loan", "QuickBooks 2nd Loan", "Auto Loans",
                       "Soligent", "Greentech", "US Renewables", "EW", "F&M", "TK Properties"]:
            new_rows.append(data_row(label, expense_data[label]))

        # 3. Subscriptions
        new_rows.append(header_row("  Subscriptions"))
        for label in ["Aurora", "Zoho One", "Squarespace", "Google Workspace", "BBB",
                       "Office365 Business", "Sirius Radio", "Site Capture", "Adobe Services",
                       "Energytoolbase.com", "duns and bradstreet", "Nav.com", "zappier",
                       "Loom.com", "chatgpt", "Anthropic"]:
            new_rows.append(data_row(label, expense_data[label]))

        # 4. Office Expenses
        new_rows.append(header_row("  Office Expenses"))
        for label in ["50 Merritt Drive (Rent)", "Virtual Mailboxes", "AT&T", "Canon Printer"]:
            new_rows.append(data_row(label, expense_data[label]))

        # 5. Project Expenses
        new_rows.append(header_row("  Project Expenses"))
        new_rows.append(data_row("CT Green Estates", empty))       # auto (formula)
        new_rows.append(data_row("SolarInsure", expense_data["SolarInsure"]))
        new_rows.append(data_row("Subcontractor + Referral", empty))  # auto (formula)
        new_rows.append(data_row("Materials (Cash Deals)", empty))  # auto (formula)

        # 6. Commissions
        new_rows.append(header_row("  Commissions"))
        new_rows.append(data_row("Commissions (Payout 1)", empty))  # auto (formula)
        new_rows.append(data_row("Commissions (Payout 2)", empty))  # auto (formula)

        # 7. Misc
        new_rows.append(data_row("Misc", expense_data["Misc"]))

        # Find where Payroll currently lives to know the write start
        payroll_idx = find_row_idx("Payroll")
        write_start_idx = payroll_idx if payroll_idx is not None else cash_out_idx + 2
        write_start_row = write_start_idx + 1  # 1-indexed

        # Get sheet ID and metadata before writing
        sheet_meta = sheets.get(spreadsheetId=CASHFLOW_SHEET_ID).execute()
        cf_sheet_id = None
        for s in sheet_meta.get("sheets", []):
            if s["properties"]["title"] == CASHFLOW_MAIN_TAB:
                cf_sheet_id = s["properties"]["sheetId"]
                break

        # If new rows exceed space before Total Cash Out, insert extra rows first
        write_end_row = total_cash_out_idx  # 0-indexed; 1-indexed = total_cash_out_idx+1
        rows_available = write_end_row - write_start_idx  # rows available in sheet
        extra_needed = len(new_rows) - rows_available
        if extra_needed > 0 and cf_sheet_id is not None:
            sheets.batchUpdate(
                spreadsheetId=CASHFLOW_SHEET_ID,
                body={"requests": [{
                    "insertDimension": {
                        "range": {"sheetId": cf_sheet_id, "dimension": "ROWS",
                                   "startIndex": write_end_row, "endIndex": write_end_row + extra_needed},
                        "inheritFromBefore": True,
                    }
                }]}
            ).execute()

        # Write expense rows
        col_letter_end = _col_letter(start_col + num_cols)
        write_range = f"'{CASHFLOW_MAIN_TAB}'!A{write_start_row}:{col_letter_end}{write_start_row + len(new_rows) - 1}"
        sheets.values().update(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=write_range,
            valueInputOption="USER_ENTERED",
            body={"values": new_rows},
        ).execute()

        # Per-category colors (bold + distinct background)
        HEADER_COLORS = {
            "  Debt Payments":    {"red": 0.78, "green": 0.87, "blue": 0.97},  # light blue
            "  Subscriptions":    {"red": 0.78, "green": 0.96, "blue": 0.82},  # light green
            "  Office Expenses":  {"red": 1.00, "green": 0.90, "blue": 0.74},  # light orange
            "  Project Expenses": {"red": 0.90, "green": 0.80, "blue": 0.97},  # light purple
            "  Commissions":      {"red": 1.00, "green": 0.95, "blue": 0.70},  # light yellow
        }

        fmt_requests = []
        if cf_sheet_id is not None:
            for i, row in enumerate(new_rows):
                label = row[0] if row else ""
                if label in HEADER_COLORS:
                    sheet_row_0 = write_start_row - 1 + i  # 0-indexed
                    fmt_requests.append({
                        "repeatCell": {
                            "range": {
                                "sheetId": cf_sheet_id,
                                "startRowIndex": sheet_row_0,
                                "endRowIndex": sheet_row_0 + 1,
                            },
                            "cell": {"userEnteredFormat": {
                                "textFormat": {"bold": True},
                                "backgroundColor": HEADER_COLORS[label],
                            }},
                            "fields": "userEnteredFormat.textFormat.bold,userEnteredFormat.backgroundColor",
                        }
                    })

        if fmt_requests:
            sheets.batchUpdate(
                spreadsheetId=CASHFLOW_SHEET_ID,
                body={"requests": fmt_requests},
            ).execute()

        # Re-run formulas to populate auto rows
        tab_name = None
        for s in sheet_meta.get("sheets", []):
            t = s["properties"]["title"]
            if t.startswith("Pipeline "):
                tab_name = t
        formula_result = _update_cashflow_formulas(svc, tab_name) if tab_name else {"skipped": "no Pipeline tab found"}

        return {
            "status": "ok",
            "rows_written": len(new_rows),
            "write_range": write_range,
            "formulas": formula_result,
        }

    except Exception as e:
        import traceback
        return {"error": str(e), "traceback": traceback.format_exc()}


# ============================================================================
# Dashboard — New Cash Flow Sheet
# ============================================================================

@app.post("/dashboard/create")
async def dashboard_create(request: Request):
    try:
        body_in = await request.json()
        ss_id = (body_in.get("spreadsheet_id") or "").strip()
        if not ss_id:
            raise HTTPException(status_code=400, detail="spreadsheet_id required — create a blank Google Sheet, then pass its ID here")

        service = _build_sheets_service()

        # ------------------------------------------------------------------ #
        # 1. Set up tabs on the provided spreadsheet
        # ------------------------------------------------------------------ #
        meta = service.spreadsheets().get(spreadsheetId=ss_id).execute()
        existing_titles = {s["properties"]["title"]: s["properties"]["sheetId"]
                           for s in meta.get("sheets", [])}

        tab_requests = []
        needed = ["Cash Flow", "Expenses", "Revenue", "Inputs", "Submissions", "Config", "Charts"]
        for i, title in enumerate(needed):
            if title not in existing_titles:
                tab_requests.append({"addSheet": {"properties": {"title": title, "index": i}}})

        if tab_requests:
            resp = service.spreadsheets().batchUpdate(
                spreadsheetId=ss_id, body={"requests": tab_requests}
            ).execute()

        # Refresh metadata
        meta = service.spreadsheets().get(spreadsheetId=ss_id).execute()
        sheets = {s["properties"]["title"]: s["properties"]["sheetId"]
                  for s in meta.get("sheets", [])}

        # ------------------------------------------------------------------ #
        # Helper: date math
        # ------------------------------------------------------------------ #
        today = datetime.date.today()
        # Start from the Monday of the current week (not next Monday)
        this_monday = today - datetime.timedelta(days=today.weekday())
        num_weeks = 17
        week_dates = [this_monday + datetime.timedelta(weeks=i) for i in range(num_weeks)]

        def sheets_serial(d):
            return (d - datetime.date(1899, 12, 30)).days

        def currency_format():
            return {
                "numberFormat": {
                    "type": "CURRENCY",
                    "pattern": '"$"#,##0.00'
                }
            }

        def date_format():
            return {
                "numberFormat": {
                    "type": "DATE",
                    "pattern": "M/D"
                }
            }

        # ------------------------------------------------------------------ #
        # 2. Write VALUES — batchUpdate
        # ------------------------------------------------------------------ #
        value_data = []

        # ---- Inputs tab ---------------------------------------------------
        # Preserve existing user values (balance, balance date) — only use
        # defaults for cells that are genuinely empty.
        existing_inputs = service.spreadsheets().values().get(
            spreadsheetId=ss_id,
            range="Inputs!B2:B5",
            valueRenderOption="UNFORMATTED_VALUE",
        ).execute().get("values", [])
        def _inp(row_idx, default):
            try:
                v = existing_inputs[row_idx][0]
                return v if v not in (None, "", 0, "0") else default
            except (IndexError, TypeError):
                return default
        value_data.append({
            "range": "Inputs!A1:B5",
            "values": [
                ["Label", "Value"],
                ["Today's Balance", _inp(0, 0)],
                ["Balance Date",    _inp(1, str(today))],
                ["Minimum Safe Balance", _inp(2, 50000)],
                ["Last Updated",    str(today)],
            ],
        })

        # ---- Config tab -------------------------------------------------------
        # Only write defaults if the Config tab is empty — never overwrite user data.
        existing_config = service.spreadsheets().values().get(
            spreadsheetId=ss_id,
            range="Config!A2:A3",
            valueRenderOption="FORMATTED_VALUE",
        ).execute().get("values", [])
        config_has_data = bool(existing_config and existing_config[0] and existing_config[0][0])

        config_headers = ["Name", "Category", "Amount", "Frequency", "Billing Day", "Status", "Skip Weeks"]
        config_rows = [
            config_headers,
            # Payroll
            ["Payroll",                "Payroll & Benefits",  12000,  "Weekly",  "",  "Active"],
            ["Payroll Health Insurance","Payroll & Benefits",  9000,  "Monthly",  1,  "Active"],
            # Weekly debt
            ["Mulligan",               "Debt Service",         4524,  "Weekly",  "",  "Active"],
            ["SBA Loan",               "Debt Service",         1500,  "Weekly",  "",  "Active"],
            ["Soligent",               "Debt Service",          500,  "Weekly",  "",  "Active"],
            ["Greentech",              "Debt Service",          500,  "Weekly",  "",  "Active"],
            ["US Renewables",          "Debt Service",           "",  "Weekly",  "",  "Active"],
            ["EW",                     "Debt Service",           "",  "Weekly",  "",  "Active"],
            ["F&M",                    "Debt Service",           "",  "Weekly",  "",  "Active"],
            ["TK Properties",          "Debt Service",           "",  "Weekly",  "",  "Active"],
            # Monthly debt
            ["QuickBooks Loan",        "Debt Service",         4929,  "Monthly", 29,  "Active"],
            ["QuickBooks 2nd Loan",    "Debt Service",         3169,  "Monthly", 29,  "Active"],
            ["Amex",                   "Debt Service",           "",  "Monthly", 29,  "Active"],
            ["Lowest Credit Card",     "Debt Service",           "",  "Monthly", 29,  "Active"],
            ["Ink Card",               "Debt Service",           "",  "Monthly", 29,  "Active"],
            # OpEx
            ["Virtual Mailboxes",      "Office & Operating",   120,  "Monthly",  5,  "Active"],
            ["ATT Bill",               "Office & Operating",   650,  "Monthly", 12,  "Active"],
            ["Quickbooks",             "Subscriptions",         690,  "Monthly", 19,  "Active"],
            ["Canon Printer",          "Office & Operating",   350,  "Monthly", 21,  "Active"],
            ["BBB",                    "Subscriptions",          59,  "Monthly", 20,  "Active"],
            ["Aurora Solar",           "Subscriptions",        4713,  "Monthly",  1,  "Active"],
            ["Office365 Business",     "Subscriptions",         115,  "Monthly",  8,  "Active"],
            ["Zoho One",               "Subscriptions",        1045,  "Monthly",  1,  "Active"],
            ["Google Workspace",       "Subscriptions",        1100,  "Monthly", 31,  "Active"],
            ["Sirius Radio",           "Subscriptions",          27,  "Monthly", 25,  "Active"],
            ["Site Capture",           "Subscriptions",         565,  "Monthly", 25,  "Active"],
            ["Adobe Services",         "Subscriptions",         395,  "Monthly", 19,  "Active"],
            ["Energytoolbase",         "Subscriptions",         249,  "Monthly", 18,  "Active"],
            ["Duns and Bradstreet",    "Subscriptions",          42,  "Monthly", 14,  "Active"],
            ["Nav.com",                "Subscriptions",         128,  "Monthly", 11,  "Active"],
            ["Zapier",                 "Subscriptions",          31,  "Monthly",  6,  "Active"],
            ["Loom.com",               "Subscriptions",          54,  "Monthly",  3,  "Active"],
            ["ChatGPT",                "Subscriptions",          82,  "Monthly",  5,  "Active"],
            ["Anthropic",              "Subscriptions",         228,  "Monthly",  2,  "Active"],
            # Fleet
            ["GMC Sierra 2020",        "Fleet",               712.54, "Monthly", 24,  "Active"],
            ["Chevy Silverado 2016",   "Fleet",               521.38, "Monthly", 15,  "Active"],
            ["GMC Savana 2020",        "Fleet",               881.82, "Monthly", 15,  "Active"],
            ["Ford Transit 2023",      "Fleet",              1230.12, "Monthly", 14,  "Active"],
            ["Ford Transit 2021",      "Fleet",               873.88, "Monthly", 15,  "Active"],
            ["Ford Ranger 2024",       "Fleet",               846.45, "Monthly", 12,  "Active"],
            ["Ford Transit 2024",      "Fleet",              1124.00, "Monthly", 12,  "Active"],
            ["Ford F-350 2024",        "Fleet",              1557.31, "Monthly",  7,  "Active"],
            ["Ford Escape 2019",       "Fleet",               507.59, "Monthly", 10,  "Active"],
            ["Forklift",               "Fleet",               901.00, "Monthly", 30,  "Active"],
        ]
        if config_has_data:
            # Tab already has user data — only ensure headers are correct
            value_data.append({"range": "Config!A1:G1", "values": [config_headers]})
        else:
            value_data.append({"range": "Config!A1", "values": config_rows})

        # ---- Expenses tab — pre-populate from existing Cash Flow sheet -------
        exp_headers = ["Week", "Category", "Description", "Amount",
                       "Recurring", "Status", "Approved By", "Notes"]

        # Read existing Cash Flow tab: column A (labels) + columns D-F (first 3 week amounts)
        existing_cf = service.spreadsheets().values().get(
            spreadsheetId=CASHFLOW_SHEET_ID,
            range=f"'{CASHFLOW_MAIN_TAB}'!A13:G59",
            valueRenderOption="UNFORMATTED_VALUE",
        ).execute().get("values", [])

        # Section header → category mapping
        SECTION_TO_CAT = {
            "debt": "Debt Service",
            "subscription": "Subscriptions",
            "office": "Office & Operating",
            "project": "Misc",
            "commission": "Commissions",
            "payroll": "Payroll & Benefits",
        }
        AUTO_ROWS = {
            "lr 80%", "lr 20%", "cash 60%", "cash 20%", "se payment",
            "commissions (payout", "ct green", "materials (cash",
            "subcontractor", "total", "net cash", "opening", "closing",
        }

        current_cat = "Misc"
        exp_rows = []
        for row in existing_cf:
            label = (row[0] if row else "").strip()
            if not label:
                continue
            label_lower = label.lower()

            # Detect section header rows (no indented amount, just a category label)
            for key, cat in SECTION_TO_CAT.items():
                val = row[3] if len(row) > 3 else None
                if key in label_lower and not isinstance(val, (int, float)):
                    current_cat = cat
                    break

            # Skip auto-formula rows and section headers
            if any(kw in label_lower for kw in AUTO_ROWS):
                continue
            if label_lower in [k for k in SECTION_TO_CAT]:
                continue

            # Find first non-zero amount in columns D-G (indices 3-6 relative to A13)
            amt = 0
            for i in range(3, min(len(row), 7)):
                try:
                    v = float(row[i])
                    if v != 0:
                        amt = v
                        break
                except (ValueError, TypeError):
                    pass

            if amt == 0 and label_lower.startswith("  "):
                # Skip rows that look like section sub-headers with no value
                continue

            exp_rows.append(["", current_cat, label, amt, "Yes", "Active", "", ""])

        # Fallback if read failed
        if not exp_rows:
            exp_rows = [
                ["", "Payroll & Benefits", "Weekly Payroll",   0, "Yes", "Active", "", ""],
                ["", "Debt Service",       "Loan Payment",     0, "Yes", "Active", "", ""],
                ["", "Subscriptions",      "Software & Tools", 0, "Yes", "Active", "", ""],
                ["", "Office & Operating", "Office Expenses",  0, "Yes", "Active", "", ""],
            ]

        value_data.append({"range": "Expenses!A1:H1", "values": [exp_headers]})
        if exp_rows:
            end_row = 1 + len(exp_rows)
            value_data.append({
                "range": f"Expenses!A2:H{end_row}",
                "values": exp_rows,
            })

        # ---- Revenue tab --------------------------------------------------
        rev_headers = ["Week", "Category", "Amount", "Project", "Notes"]
        value_data.append({
            "range": "Revenue!A1:E1",
            "values": [rev_headers],
        })
        value_data.append({
            "range": "Revenue!A2",
            "values": [["Auto-populated by sync job"]],
        })

        # ---- Submissions tab ----------------------------------------------
        sub_headers = ["Timestamp", "Name", "Week Needed", "Category",
                       "Description", "Amount", "Justification", "Status"]
        value_data.append({
            "range": "Submissions!A1:H1",
            "values": [sub_headers],
        })
        value_data.append({
            "range": "Submissions!A2",
            "values": [["Google Form responses auto-populate here. Change Status to 'Approved' to add to Expenses tab."]],
        })

        # ---- Cash Flow tab — clear first to remove stale rows ---------------
        service.spreadsheets().values().clear(
            spreadsheetId=ss_id,
            range="'Cash Flow'!A1:R50",
        ).execute()

        # ---- Cash Flow tab — row 1 title ----------------------------------
        value_data.append({
            "range": "Cash Flow!A1",
            "values": [["Helio Solar — Weekly Cash Flow"]],
        })

        # Row 2: "Week of" + date serial numbers
        row2 = ["Week of"] + [sheets_serial(d) for d in week_dates]
        value_data.append({
            "range": "Cash Flow!A2:R2",
            "values": [row2],
        })

        # Row labels (col A)
        # Revenue: rows 4-16 | Expenses: rows 18-29 | Net/Balance: rows 31-34
        label_rows = {
            4:  "💰 MONEY IN",
            5:  "  LR/SG M1",
            6:  "  LR/SG M2",
            7:  "  CF M1",
            8:  "  CF M2",
            9:  "  SE M1",
            10: "  SE M2",
            11: "  SE M3",
            12: "  Cash Deposit",
            13: "  Cash Progress",
            14: "  Cash Final",
            15: "  Manual Revenue",
            16: "  LR DC Holdback",
            17: "TOTAL MONEY IN",
            18: "💸 MONEY OUT",
            19: "  Payroll & Benefits",
            20: "  Subcontractor Payments",
            21: "  Materials",
            22: "  Commissions",
            23: "  SolarInsure / Warranty",
            24: "  Debt Service",
            25: "  Subscriptions",
            26: "  Office & Operating",
            27: "  Fleet",
            28: "  Misc",
            29: "  CT Green Estates",
            30: "TOTAL MONEY OUT",
            31: "NET CASH FLOW",
            32: "  Paid This Week",
            33: "Opening Balance",
            34: "CLOSING BALANCE",
        }
        for row_1idx, label in label_rows.items():
            value_data.append({
                "range": f"Cash Flow!A{row_1idx}",
                "values": [[label]],
            })

        # Formulas for each week column (B=col index 1, …, R=col index 17)
        expense_categories = {
            19: "Payroll & Benefits",
            20: "Subcontractor",
            21: "Materials",
            22: "Commissions",
            23: "SolarInsure/Warranty",
            24: "Debt Service",
            25: "Subscriptions",
            26: "Office & Operating",
            27: "Fleet",
            28: "Misc",
        }

        def rev_sumif(col, cat):
            return f'=SUMIFS(Revenue!$C:$C,Revenue!$A:$A,{col}$2,Revenue!$B:$B,"{cat}")'

        def exp_sumif(col, cat):
            return (f'=SUMIFS(Expenses!$D:$D,Expenses!$A:$A,{col}$2,'
                    f'Expenses!$B:$B,"{cat}",Expenses!$F:$F,"Active")')

        def paid_sumif(col):
            return f'=SUMIFS(Expenses!$D:$D,Expenses!$A:$A,{col}$2,Expenses!$F:$F,"Paid")'

        for col_idx in range(num_weeks):  # 0-based; col B = index 1 in sheet
            col_letter = _col_letter(col_idx + 1)  # +1 because A is labels

            formulas = {}

            # Revenue rows 5-15
            formulas[5]  = rev_sumif(col_letter, "LR/SG M1")
            formulas[6]  = rev_sumif(col_letter, "LR/SG M2")
            formulas[7]  = rev_sumif(col_letter, "CF M1")
            formulas[8]  = rev_sumif(col_letter, "CF M2")
            formulas[9]  = rev_sumif(col_letter, "SE M1")
            formulas[10] = rev_sumif(col_letter, "SE M2")
            formulas[11] = rev_sumif(col_letter, "SE M3")
            formulas[12] = rev_sumif(col_letter, "Cash Deposit")
            formulas[13] = rev_sumif(col_letter, "Cash Progress")
            formulas[14] = rev_sumif(col_letter, "Cash Final")
            formulas[15] = rev_sumif(col_letter, "Manual")
            formulas[16] = rev_sumif(col_letter, "LR DC Holdback")
            formulas[17] = f'=SUM({col_letter}5:{col_letter}16)'

            # Expense rows 19-29
            for row_num, cat in expense_categories.items():
                formulas[row_num] = exp_sumif(col_letter, cat)
            formulas[29] = exp_sumif(col_letter, "CT Green Estates")
            formulas[30] = f'=SUM({col_letter}19:{col_letter}29)'
            formulas[32] = paid_sumif(col_letter)

            # Net / Opening / Closing
            formulas[31] = f'={col_letter}17-{col_letter}30'

            # Opening balance: apply Inputs balance to the week containing the balance date;
            # earlier weeks show 0, later weeks cascade from the previous closing balance.
            if col_idx == 0:
                formulas[33] = f'=IF(AND(B$2<=Inputs!$B$3,Inputs!$B$3<B$2+7),Inputs!$B$2,0)'
            else:
                prev_col = _col_letter(col_idx)
                formulas[33] = f'=IF(AND({col_letter}$2<=Inputs!$B$3,Inputs!$B$3<{col_letter}$2+7),Inputs!$B$2,{prev_col}34)'

            formulas[34] = f'={col_letter}33+{col_letter}31'

            for row_num, formula in formulas.items():
                value_data.append({
                    "range": f"Cash Flow!{col_letter}{row_num}",
                    "values": [[formula]],
                })

        service.spreadsheets().values().batchUpdate(
            spreadsheetId=ss_id,
            body={"valueInputOption": "USER_ENTERED", "data": value_data},
        ).execute()

        # ------------------------------------------------------------------ #
        # 3. Formatting — batchUpdate
        # ------------------------------------------------------------------ #
        cf_sid  = sheets["Cash Flow"]
        exp_sid = sheets["Expenses"]
        rev_sid = sheets["Revenue"]
        inp_sid = sheets["Inputs"]
        sub_sid = sheets["Submissions"]

        # colour helpers
        def rgb(r, g, b):
            return {"red": r / 255, "green": g / 255, "blue": b / 255}

        light_green  = rgb(183, 225, 205)   # money-in rows
        light_red    = rgb(244, 199, 195)   # money-out rows
        light_blue   = rgb(197, 218, 240)   # expenses header
        light_yellow = rgb(255, 253, 231)   # inputs balance cell
        light_purple = rgb(225, 210, 240)   # submissions header
        green_total  = rgb(140, 200, 160)
        red_total    = rgb(220, 150, 145)
        closing_bg   = rgb(255, 242, 204)   # neutral closing row bg

        def cell_range(sheet_id, start_row, end_row, start_col, end_col):
            """0-indexed, end is exclusive."""
            return {
                "sheetId": sheet_id,
                "startRowIndex": start_row,
                "endRowIndex": end_row,
                "startColumnIndex": start_col,
                "endColumnIndex": end_col,
            }

        def repeat_cell_req(sheet_id, row, col, fmt):
            return {
                "repeatCell": {
                    "range": cell_range(sheet_id, row, row + 1, col, col + 1),
                    "cell": {"userEnteredFormat": fmt},
                    "fields": "userEnteredFormat(" + ",".join(fmt.keys()) + ")",
                }
            }

        def row_bg_bold(sheet_id, row_0idx, end_col_excl, color, bold=True):
            """Apply background + bold to an entire row section."""
            fmt = {
                "backgroundColor": color,
                "textFormat": {"bold": bold},
            }
            return {
                "repeatCell": {
                    "range": cell_range(sheet_id, row_0idx, row_0idx + 1, 0, end_col_excl),
                    "cell": {"userEnteredFormat": fmt},
                    "fields": "userEnteredFormat(backgroundColor,textFormat)",
                }
            }

        requests = []

        # ---- Cash Flow: title row bold + merge ---------------------------
        requests.append({
            "mergeCells": {
                "range": cell_range(cf_sid, 0, 1, 0, 18),
                "mergeType": "MERGE_ALL",
            }
        })
        requests.append({
            "repeatCell": {
                "range": cell_range(cf_sid, 0, 1, 0, 18),
                "cell": {"userEnteredFormat": {
                    "textFormat": {"bold": True, "fontSize": 14},
                    "horizontalAlignment": "CENTER",
                }},
                "fields": "userEnteredFormat(textFormat,horizontalAlignment)",
            }
        })

        # Row 2 date format
        requests.append({
            "repeatCell": {
                "range": cell_range(cf_sid, 1, 2, 1, 18),
                "cell": {"userEnteredFormat": date_format()},
                "fields": "userEnteredFormat(numberFormat)",
            }
        })
        # Row 2 bold
        requests.append({
            "repeatCell": {
                "range": cell_range(cf_sid, 1, 2, 0, 18),
                "cell": {"userEnteredFormat": {"textFormat": {"bold": True}}},
                "fields": "userEnteredFormat(textFormat)",
            }
        })

        # Section header rows (0-indexed: row N → idx N-1)
        requests.append(row_bg_bold(cf_sid,  3, 18, light_green))   # row 4:  MONEY IN header
        requests.append(row_bg_bold(cf_sid, 16, 18, green_total))   # row 17: TOTAL MONEY IN
        requests.append(row_bg_bold(cf_sid, 17, 18, light_red))     # row 18: MONEY OUT header
        requests.append(row_bg_bold(cf_sid, 29, 18, red_total))     # row 30: TOTAL MONEY OUT
        requests.append(row_bg_bold(cf_sid, 30, 18, closing_bg))    # row 31: NET CASH FLOW
        requests.append(row_bg_bold(cf_sid, 33, 18, closing_bg))    # row 34: CLOSING BALANCE

        # Currency format for revenue (rows 5-16=idx4-15), expenses (rows 19-29=idx18-28),
        # net/balance (rows 31,32,33,34 = idx 30,31,32,33) — row 32 = "Paid This Week"
        currency_rows = list(range(4, 16)) + list(range(18, 29)) + [30, 31, 32, 33]
        for r in currency_rows:
            requests.append({
                "repeatCell": {
                    "range": cell_range(cf_sid, r, r + 1, 1, 18),
                    "cell": {"userEnteredFormat": currency_format()},
                    "fields": "userEnteredFormat(numberFormat)",
                }
            })

        # Freeze rows 1+2 on Cash Flow (can't freeze col A — conflicts with merged title row)
        requests.append({
            "updateSheetProperties": {
                "properties": {
                    "sheetId": cf_sid,
                    "gridProperties": {"frozenRowCount": 2},
                },
                "fields": "gridProperties(frozenRowCount)",
            }
        })

        # Column widths — Cash Flow
        requests.append({
            "updateDimensionProperties": {
                "range": {"sheetId": cf_sid, "dimension": "COLUMNS",
                           "startIndex": 0, "endIndex": 1},
                "properties": {"pixelSize": 200},
                "fields": "pixelSize",
            }
        })
        requests.append({
            "updateDimensionProperties": {
                "range": {"sheetId": cf_sid, "dimension": "COLUMNS",
                           "startIndex": 1, "endIndex": 18},
                "properties": {"pixelSize": 90},
                "fields": "pixelSize",
            }
        })

        # Note: conditional formatting with cross-sheet references (Inputs!$B$3)
        # is not supported via the Sheets API — set up manually in the sheet if needed.

        # ---- Expenses tab formatting --------------------------------------
        # Header row bold + light blue
        requests.append(row_bg_bold(exp_sid, 0, 8, light_blue))

        # Column widths: A=100,B=180,C=250,D=100,E=90,F=100,G=130,H=200
        exp_col_widths = [100, 180, 250, 100, 90, 100, 130, 200]
        for ci, pw in enumerate(exp_col_widths):
            requests.append({
                "updateDimensionProperties": {
                    "range": {"sheetId": exp_sid, "dimension": "COLUMNS",
                               "startIndex": ci, "endIndex": ci + 1},
                    "properties": {"pixelSize": pw},
                    "fields": "pixelSize",
                }
            })

        # Freeze row 1
        requests.append({
            "updateSheetProperties": {
                "properties": {
                    "sheetId": exp_sid,
                    "gridProperties": {"frozenRowCount": 1},
                },
                "fields": "gridProperties(frozenRowCount)",
            }
        })

        # Data validation — Category column B (index 1), rows 2-1000
        cat_options = ["Payroll & Benefits", "Subcontractor", "Materials",
                       "Commissions", "SolarInsure/Warranty", "Debt Service",
                       "Subscriptions", "Office & Operating", "Fleet", "Misc"]
        requests.append({
            "setDataValidation": {
                "range": cell_range(exp_sid, 1, 1000, 1, 2),
                "rule": {
                    "condition": {
                        "type": "ONE_OF_LIST",
                        "values": [{"userEnteredValue": v} for v in cat_options],
                    },
                    "showCustomUi": True,
                    "strict": False,
                },
            }
        })

        # Data validation — Status column F (index 5)
        status_options = ["Active", "Pending", "Approved", "Rejected"]
        requests.append({
            "setDataValidation": {
                "range": cell_range(exp_sid, 1, 1000, 5, 6),
                "rule": {
                    "condition": {
                        "type": "ONE_OF_LIST",
                        "values": [{"userEnteredValue": v} for v in status_options],
                    },
                    "showCustomUi": True,
                    "strict": False,
                },
            }
        })

        # ---- Revenue tab formatting ---------------------------------------
        requests.append(row_bg_bold(rev_sid, 0, 5, light_green))
        requests.append({
            "updateSheetProperties": {
                "properties": {
                    "sheetId": rev_sid,
                    "gridProperties": {"frozenRowCount": 1},
                },
                "fields": "gridProperties(frozenRowCount)",
            }
        })

        # ---- Inputs tab formatting ----------------------------------------
        # Header row bold
        requests.append({
            "repeatCell": {
                "range": cell_range(inp_sid, 0, 1, 0, 2),
                "cell": {"userEnteredFormat": {"textFormat": {"bold": True}}},
                "fields": "userEnteredFormat(textFormat)",
            }
        })
        # B2 (idx row 1, col 1) light yellow background
        requests.append({
            "repeatCell": {
                "range": cell_range(inp_sid, 1, 2, 1, 2),
                "cell": {"userEnteredFormat": {"backgroundColor": light_yellow}},
                "fields": "userEnteredFormat(backgroundColor)",
            }
        })

        # ---- Submissions tab formatting -----------------------------------
        requests.append(row_bg_bold(sub_sid, 0, 8, light_purple))
        requests.append({
            "updateSheetProperties": {
                "properties": {
                    "sheetId": sub_sid,
                    "gridProperties": {"frozenRowCount": 1},
                },
                "fields": "gridProperties(frozenRowCount)",
            }
        })

        # ---- Charts tab — combo chart (bars=in/out, line=closing balance) --
        chart_sid = sheets.get("Charts")
        if chart_sid is not None:
            num_cols = num_weeks  # number of week columns (B through R = 17)
            # Rows are 0-indexed in the API:
            # Row 1 (idx 1) = week headers, Row 15 (idx 15) = Total Money In,
            # Row 28 (idx 28) = Total Money Out, Row 33 (idx 33) = Closing Balance
            requests.append({
                "addChart": {
                    "chart": {
                        "spec": {
                            "title": "Weekly Cash Flow",
                            "basicChart": {
                                "chartType": "COMBO",
                                "legendPosition": "BOTTOM_LEGEND",
                                "axis": [
                                    {"position": "BOTTOM_AXIS", "title": "Week"},
                                    {"position": "LEFT_AXIS",   "title": "Amount ($)"},
                                ],
                                "domains": [{
                                    "domain": {
                                        "sourceRange": {
                                            "sources": [{
                                                "sheetId": cf_sid,
                                                "startRowIndex": 1, "endRowIndex": 2,
                                                "startColumnIndex": 1, "endColumnIndex": 1 + num_cols,
                                            }]
                                        }
                                    }
                                }],
                                "series": [
                                    {
                                        "series": {
                                            "sourceRange": {
                                                "sources": [{
                                                    "sheetId": cf_sid,
                                                    "startRowIndex": 16, "endRowIndex": 17,
                                                    "startColumnIndex": 0, "endColumnIndex": 1 + num_cols,
                                                }]
                                            }
                                        },
                                        "targetAxis": "LEFT_AXIS",
                                        "type": "COLUMN",
                                        "color": {"red": 0.2, "green": 0.6, "blue": 0.2},
                                    },
                                    {
                                        "series": {
                                            "sourceRange": {
                                                "sources": [{
                                                    "sheetId": cf_sid,
                                                    "startRowIndex": 29, "endRowIndex": 30,
                                                    "startColumnIndex": 0, "endColumnIndex": 1 + num_cols,
                                                }]
                                            }
                                        },
                                        "targetAxis": "LEFT_AXIS",
                                        "type": "COLUMN",
                                        "color": {"red": 0.8, "green": 0.2, "blue": 0.2},
                                    },
                                    {
                                        "series": {
                                            "sourceRange": {
                                                "sources": [{
                                                    "sheetId": cf_sid,
                                                    "startRowIndex": 33, "endRowIndex": 34,
                                                    "startColumnIndex": 0, "endColumnIndex": 1 + num_cols,
                                                }]
                                            }
                                        },
                                        "targetAxis": "LEFT_AXIS",
                                        "type": "LINE",
                                        "color": {"red": 0.1, "green": 0.3, "blue": 0.8},
                                    },
                                ],
                                "headerCount": 1,
                            },
                        },
                        "position": {
                            "overlayPosition": {
                                "anchorCell": {"sheetId": chart_sid, "rowIndex": 0, "columnIndex": 0},
                                "offsetXPixels": 0, "offsetYPixels": 0,
                                "widthPixels": 900, "heightPixels": 450,
                            },
                        },
                    }
                }
            })

        service.spreadsheets().batchUpdate(
            spreadsheetId=ss_id,
            body={"requests": requests},
        ).execute()

        return {
            "status": "ok",
            "spreadsheet_id": ss_id,
            "url": f"https://docs.google.com/spreadsheets/d/{ss_id}",
        }

    except Exception as e:
        import traceback as _tb
        return {"error": str(e), "traceback": _tb.format_exc()}


@app.post("/dashboard/sync-expenses")
async def dashboard_sync_expenses():
    """Regenerate Expenses tab rows from OpEx + Fleet + Payroll schedules."""
    try:
        svc = _build_sheets_service()
        n = _write_dashboard_expenses(svc)
        gc.collect()
        return {"status": "ok", "rows_written": n}
    except Exception as e:
        import traceback as _tb
        gc.collect()
        return {"error": str(e), "traceback": _tb.format_exc()}


@app.post("/dashboard/sync-submissions")
async def dashboard_sync_submissions():
    """
    Read Submissions tab, find rows with Status='Approved', write them to
    Expenses tab as Recurring='No', then mark them 'Synced'.

    Submissions tab columns (from Google Form):
      A: Timestamp, B: Date, C: Category, D: Vendor, E: Amount,
      F: Notes, G: Requestor, H: Status (Approved / Denied / Synced)
    """
    try:
        svc = _build_sheets_service()
        sheets = svc.spreadsheets()

        # Read all submission rows
        # Columns: A=Timestamp, B=Email, C=Cash Flow Date, D=Category, E=Vendor, F=Amount, G=Notes, H=Status
        raw = sheets.values().get(
            spreadsheetId=DASHBOARD_SHEET_ID,
            range="Submissions!A2:H200",
            valueRenderOption="FORMATTED_VALUE",
        ).execute().get("values", [])

        expense_rows = []
        status_updates = []

        for i, row in enumerate(raw):
            sheet_row = i + 2  # 1-indexed, row 1 is header
            status = row[7].strip() if len(row) > 7 else ""
            if status != "Approved":
                continue

            # Parse fields
            email     = row[1].strip() if len(row) > 1 else ""
            date_str  = row[2].strip() if len(row) > 2 else ""
            category  = row[3].strip() if len(row) > 3 else ""
            vendor    = row[4].strip() if len(row) > 4 else ""
            amount    = row[5].strip() if len(row) > 5 else ""
            notes     = row[6].strip() if len(row) > 6 else ""

            # Parse Cash Flow Date (M/D/YYYY or YYYY-MM-DD)
            import re as _re
            d = None
            try:
                d = datetime.date.fromisoformat(date_str)
            except ValueError:
                m = _re.match(r"(\d+)/(\d+)/(\d+)", date_str)
                if m:
                    try:
                        mo, dy, yr = int(m.group(1)), int(m.group(2)), int(m.group(3))
                        d = datetime.date(yr, mo, dy)
                    except Exception:
                        pass
            if d is None:
                continue

            week_monday = d - datetime.timedelta(days=d.weekday())
            week_serial = _sheets_serial(week_monday)

            try:
                amt = float(str(amount).replace("$", "").replace(",", ""))
            except ValueError:
                amt = amount

            note_str = f"{notes} | Submitted by: {email}".strip(" |")
            expense_rows.append([week_serial, category, vendor, amt, "No", "Active", email, note_str])
            status_updates.append((sheet_row, "Synced"))

        if expense_rows:
            sheets.values().append(
                spreadsheetId=DASHBOARD_SHEET_ID,
                range="Expenses!A:H",
                valueInputOption="USER_ENTERED",
                insertDataOption="INSERT_ROWS",
                body={"values": expense_rows},
            ).execute()

        # Mark processed rows as Synced
        for sheet_row, new_status in status_updates:
            sheets.values().update(
                spreadsheetId=DASHBOARD_SHEET_ID,
                range=f"Submissions!H{sheet_row}",
                valueInputOption="RAW",
                body={"values": [[new_status]]},
            ).execute()

        return {"status": "ok", "synced": len(expense_rows)}

    except Exception as e:
        import traceback as _tb
        return {"error": str(e), "traceback": _tb.format_exc()}


# ------------------------
# Property Lookup (Enformion)
# ------------------------

ENFORMION_URL = "https://devapi.enformion.com/PropertyV2Search"
ENFORMION_NAME = "a83bcbebb55947dab820216f748ecc22"
ENFORMION_PASSWORD = "40501a8f5d71479bbe9d0e1b952bce1d"

def _lookup_property(address_line1: str, address_line2: str) -> dict:
    resp = requests.post(
        ENFORMION_URL,
        headers={
            "galaxy-ap-name": ENFORMION_NAME,
            "galaxy-ap-password": ENFORMION_PASSWORD,
            "galaxy-search-type": "PropertyV2",
            "Content-Type": "application/json",
        },
        json={"AddressLine1": address_line1, "AddressLine2": address_line2, "Page": 1, "ResultsPerPage": 1},
        timeout=15,
    )
    resp.raise_for_status()
    data = resp.json()
    records = data.get("propertyV2Records", [])
    if not records:
        return {}
    summary = records[0].get("property", {}).get("summary", {})
    details = summary.get("propertyDetails", {})
    value = summary.get("propertyValue", {})
    addr = summary.get("address", {})
    owners = summary.get("currentOwners", [])
    meta = summary.get("currentOwnerMetaData", {})
    price_histories = summary.get("priceHistories", [])
    purchase = summary.get("purchasePrice", {})

    owner_names = ", ".join(o.get("name", {}).get("fullName", "") for o in owners if o.get("name", {}).get("fullName"))

    last_sale_price = purchase.get("price")
    last_sale_date = purchase.get("date")
    if price_histories:
        ph = sorted(price_histories, key=lambda x: x.get("date") or "", reverse=True)
        last_sale_price = last_sale_price or ph[0].get("price")
        last_sale_date = last_sale_date or ph[0].get("date")

    # Parse date to YYYY-MM-DD for Zoho
    zoho_date = None
    if last_sale_date:
        try:
            zoho_date = datetime.datetime.strptime(last_sale_date, "%m/%d/%Y").strftime("%Y-%m-%d")
        except Exception:
            zoho_date = None

    return {
        "Property_Type": details.get("type", ""),
        "Year_Built": int(details["yearBuilt"]) if details.get("yearBuilt") and details["yearBuilt"].isdigit() else None,
        "Bedrooms": int(details["beds"]) if details.get("beds") and str(details["beds"]).isdigit() else None,
        "Bathrooms": float(details["baths"]) if details.get("baths") else None,
        "Square_Footage": int(details["livingArea"]) if details.get("livingArea") and str(details["livingArea"]).isdigit() else None,
        "Lot_Size_sqft": int(details["lotSize"]) if details.get("lotSize") and str(details["lotSize"]).isdigit() else None,
        "County": addr.get("county", ""),
        "Current_Owners": owner_names,
        "Owner_Occupied": meta.get("ownerOccupancyCode") == "O",
        "Last_Sale_Price": last_sale_price,
        "Last_Sale_Date": zoho_date,
    }


@app.post("/property/lookup")
async def property_lookup(request: Request):
    """Look up property data for a Zoho Install record and write it back."""
    try:
        body = await request.json()
        zoho_id = body.get("zoho_id")
        if not zoho_id:
            return {"error": "zoho_id required"}

        token = get_zoho_access_token()
        api_domain = os.getenv("ZOHO_API_DOMAIN")
        zoho_headers = {"Authorization": f"Zoho-oauthtoken {token}", "Content-Type": "application/json"}

        # Allow address override in request body
        if body.get("address_line1"):
            address_line1 = body["address_line1"]
            address_line2 = body.get("address_line2", "")
        else:
            # Fetch the Install record to get the address
            r = requests.get(f"{api_domain}/crm/v7/Installs/{zoho_id}", headers=zoho_headers)
            r.raise_for_status()
            record = r.json().get("data", [{}])[0]

            site_location = record.get("Site_Location", "") or ""
            if not site_location:
                return {"error": "No Site_Location found on Install record"}

            # Normalize: replace newlines with commas, collapse whitespace
            site_location = re.sub(r'[\r\n]+', ', ', site_location).strip()
            site_location = re.sub(r',\s*,', ',', site_location)

            # Split on first comma: "123 Main St" / "City, ST 12345"
            parts = site_location.split(",", 1)
            address_line1 = parts[0].strip()
            address_line2 = parts[1].strip() if len(parts) > 1 else ""

        prop = _lookup_property(address_line1, address_line2)
        if not prop:
            return {"error": "No property match found", "address": f"{address_line1}, {address_line2}"}

        # Write back to Zoho
        payload = {"data": [{k: v for k, v in prop.items() if v is not None}]}
        update = requests.put(f"{api_domain}/crm/v7/Installs/{zoho_id}", headers=zoho_headers, json=payload)
        update.raise_for_status()

        return {"status": "ok", "zoho_id": zoho_id, "address": f"{address_line1}, {address_line2}", "data": prop}

    except Exception as e:
        import traceback as _tb
        return {"error": str(e), "traceback": _tb.format_exc()}



# ─────────────────────────────────────────────────────────────
# Jenna Override Tracker
# ─────────────────────────────────────────────────────────────
JENNA_OVERRIDE_SHEET_ID = "1kxOGEtUhDIiOp5WAwlVogB5zppw_Cy0UsociDgDO7CA"
JENNA_OVERRIDE_RATE = 0.02  # $/watt
JENNA_CUTOFF_DATE = "2025-09-22T00:00:00-04:00"  # projects created on or after this date

# Lending statuses that mean the customer has fully paid
_JENNA_FULLY_PAID_STATUSES = {
    "Cash - paid in full",
    "Cash - Pd In Full",
    "Cash-Pd In Full",
    "LR - Fully Paid",
    "LR - Activation Package Paid",
    "CF - Phase 2 Funded",
    "SG - PTO Package Paid",
    "SE- Final 1/3 Payment Funded",
    "SE - Final 1/3 Payment Funded",
}


def _zoho_fetch_all_installs_for_jenna(access_token: str, api_domain: str) -> list:
    """Fetch Install records created on/after 2025-09-22 for Jenna override calculations."""
    all_records = []
    page = 1
    headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}
    criteria = "(Project_Created_Date:greater_equal:2025-09-22)"
    fields = "id,Name,System_kW_DC,Project_Created_Date,Substantial_Completion,Lending_Status,Project_Stage,Active_Snapshot"
    while True:
        url = (
            f"{api_domain}/crm/v7/Installs/search"
            f"?criteria={criteria}&fields={fields}&page={page}&per_page=200"
        )
        resp = requests.get(url, headers=headers)
        if resp.status_code != 200:
            logger.error(f"_zoho_fetch_all_installs_for_jenna: page {page} failed status={resp.status_code} body={resp.text[:200]}")
            break
        data = resp.json().get("data") or []
        if not data:
            break
        all_records.extend(data)
        info = resp.json().get("info") or {}
        if not info.get("more_records"):
            break
        page += 1
        if page > 50:
            break
    return all_records


def _fetch_jenna_snapshot_sizes(snapshot_ids: list, access_token: str, api_domain: str) -> dict:
    """
    Fetch System_Size_STC_Watts from Aurora_Design_Snapshots for a list of snapshot IDs.
    Returns {snapshot_id: kw_float}. Uses a thread pool for concurrency.
    """
    import concurrent.futures

    headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}

    def fetch_one(snap_id):
        url = f"{api_domain}/crm/v2/Aurora_Design_Snapshots/{snap_id}?fields=id,System_Size_STC_Watts"
        try:
            resp = requests.get(url, headers=headers, timeout=15)
            if resp.status_code == 200:
                data = resp.json().get("data") or []
                if data:
                    watts = data[0].get("System_Size_STC_Watts") or 0
                    return snap_id, round(watts / 1000, 3) if watts else 0
        except Exception:
            pass
        return snap_id, 0

    result = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        for snap_id, kw in pool.map(fetch_one, snapshot_ids):
            result[snap_id] = kw
    return result


@app.post("/jenna-overrides/refresh")
async def jenna_overrides_refresh():
    """
    Pull all Installs created on/after 2025-09-22 from Zoho, classify by
    fully-paid status, and write to the Jenna Override Tracker Google Sheet.
    Preserves the Payments tab and any Override Paid Date entries in Projects.
    """
    try:
        access_token = get_zoho_access_token()
        api_domain = os.getenv("ZOHO_API_DOMAIN", "https://www.zohoapis.com")
        svc = _build_sheets_service()

        # Save existing Paid Out On dates (col K) keyed by Zoho ID (col H) before clearing
        # Layout: H=Zoho ID, I=Zoho Link, J=Stage, K=Paid Out On → read H2:K, offset 3
        paid_out_on: dict = {}
        try:
            existing = svc.spreadsheets().values().get(
                spreadsheetId=JENNA_OVERRIDE_SHEET_ID,
                range="Projects!H2:K",
                valueRenderOption="FORMATTED_VALUE",
            ).execute().get("values", [])
            for row in existing:
                if len(row) >= 4 and row[0] and row[3]:
                    paid_out_on[row[0]] = row[3]
        except Exception:
            pass

        all_installs = _zoho_fetch_all_installs_for_jenna(access_token, api_domain)
        logger.info(f"jenna_overrides_refresh: fetched {len(all_installs)} Zoho records")

        _CANCELLED_STAGES = {"Cancelled", "Canceled", "cancelled", "canceled", "Lost", "lost"}

        records = [r for r in all_installs if (r.get("Project_Stage") or "") not in _CANCELLED_STAGES]
        records.sort(key=lambda r: r.get("Project_Created_Date") or "")
        logger.info(f"jenna_overrides_refresh: {len(records)} records after filtering cancelled/lost")

        # Resolve system size from Active Snapshot (Aurora-derived), fall back to Zoho kW_DC
        snapshot_ids = []
        snap_to_record = {}  # snapshot_id -> record
        for r in records:
            snap = r.get("Active_Snapshot")
            snap_id = snap.get("id") if isinstance(snap, dict) else None
            if snap_id:
                snapshot_ids.append(snap_id)
                snap_to_record[snap_id] = r.get("id")
        snapshot_kw_map = {}  # zoho_install_id -> kw
        if snapshot_ids:
            snap_sizes = _fetch_jenna_snapshot_sizes(snapshot_ids, access_token, api_domain)
            for snap_id, kw_val in snap_sizes.items():
                install_id = snap_to_record.get(snap_id)
                if install_id:
                    snapshot_kw_map[install_id] = kw_val
        logger.info(f"jenna_overrides_refresh: resolved kW from snapshots for {len(snapshot_kw_map)} records")

        _CANVAS_ID = "5264387000040853100"
        # Columns A-K: Name | kW | Created | SC Date | Lending Status | Customer Paid? | Override Amount | Zoho ID | Zoho Link | Stage | Paid Out On
        rows = [["Project Name", "System kW", "Created Date", "SC Date", "Lending Status", "Customer Paid?", "Override Amount", "Zoho ID", "Zoho Link", "Stage", "Paid Out On"]]
        fully_paid_total_kw = 0.0
        pipeline_total_kw = 0.0
        for r in records:
            name = r.get("Name") or ""
            zoho_id = r.get("id") or ""
            # Aurora snapshot kW is authoritative; fall back to Zoho System_kW_DC
            kw = snapshot_kw_map.get(zoho_id) or r.get("System_kW_DC") or 0
            created_date = r.get("Project_Created_Date") or ""
            sc_date = r.get("Substantial_Completion") or ""
            status = (r.get("Lending_Status") or "").strip()
            stage = (r.get("Project_Stage") or "").strip()
            fully_paid = "Yes" if status in _JENNA_FULLY_PAID_STATUSES else "No"
            override_amt = round(kw * 1000 * JENNA_OVERRIDE_RATE, 2)
            pipeline_total_kw += kw
            if fully_paid == "Yes":
                fully_paid_total_kw += kw
            zoho_url = f"https://crm.zoho.com/crm/heliosolar/tab/CustomModule6/{zoho_id}/canvas/{_CANVAS_ID}"
            zoho_link = f'=HYPERLINK("{zoho_url}", "View")'
            rows.append([name, kw, created_date, sc_date, status, fully_paid, override_amt, zoho_id, zoho_link, stage, paid_out_on.get(zoho_id, "")])

        # Clear and rewrite Projects tab (A:K)
        svc.spreadsheets().values().clear(
            spreadsheetId=JENNA_OVERRIDE_SHEET_ID, range="Projects!A:K"
        ).execute()
        svc.spreadsheets().values().update(
            spreadsheetId=JENNA_OVERRIDE_SHEET_ID,
            range="Projects!A1",
            valueInputOption="USER_ENTERED",
            body={"values": rows},
        ).execute()

        # Update Summary tab: last-refreshed timestamp + pipeline total
        import datetime as _dt
        now_str = _dt.datetime.now().strftime("%Y-%m-%d %H:%M")
        pipeline_total_amt = round(pipeline_total_kw * 1000 * JENNA_OVERRIDE_RATE, 2)
        svc.spreadsheets().values().update(
            spreadsheetId=JENNA_OVERRIDE_SHEET_ID,
            range="Summary!B9",
            valueInputOption="USER_ENTERED",
            body={"values": [[f"Last refreshed {now_str}"]]},
        ).execute()

        fully_paid_count = sum(1 for r in rows[1:] if r[5] == "Yes")
        return {
            "status": "ok",
            "total_records": len(records),
            "fully_paid_projects": fully_paid_count,
            "fully_paid_kw": round(fully_paid_total_kw, 2),
            "estimated_total_owed": round(fully_paid_total_kw * 1000 * JENNA_OVERRIDE_RATE, 2),
            "pipeline_total_kw": round(pipeline_total_kw, 2),
            "pipeline_total_override": pipeline_total_amt,
        }
    except Exception as e:
        import traceback as _tb
        logger.error(f"jenna_overrides_refresh error: {e}")
        return {"error": str(e), "traceback": _tb.format_exc()}


@app.get("/jenna-overrides/debug")
async def jenna_overrides_debug():
    """Debug: show raw Zoho response for first page of Installs."""
    access_token = get_zoho_access_token()
    api_domain = os.getenv("ZOHO_API_DOMAIN", "https://www.zohoapis.com")
    headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}
    url = (
        f"{api_domain}/crm/v2/Installs"
        f"?fields=id,Name,System_kW_DC,Created_Time,Substantial_Completion,Lending_Status"
        f"&page=1&per_page=3"
    )
    resp = requests.get(url, headers=headers)
    return {
        "status_code": resp.status_code,
        "api_domain": api_domain,
        "url": url,
        "response": resp.json(),
    }


@app.get("/debug/read-tab")
async def debug_read_tab(sheet_id: str, tab: str, range_: str = "A1:Z200"):
    """Read raw values from any tab of any sheet the service account can access."""
    try:
        svc = _build_sheets_service()
        values = svc.spreadsheets().values().get(
            spreadsheetId=sheet_id,
            range=f"'{tab}'!{range_}",
            valueRenderOption="FORMATTED_VALUE",
        ).execute().get("values", [])
        return {"tab": tab, "rows": len(values), "values": values}
    except Exception as e:
        import traceback as _tb
        return {"error": str(e), "traceback": _tb.format_exc()}


# ------------------------
# Canvass map (canvass.py): rep-facing install map at /canvass
# ------------------------
import canvass  # noqa: E402  (needs the Zoho/Sheets helpers defined above)
canvass.register(app, scheduler, get_zoho_access_token, _build_sheets_service)
