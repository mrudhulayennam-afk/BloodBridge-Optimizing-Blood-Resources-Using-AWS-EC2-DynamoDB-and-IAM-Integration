"""
BloodBridge: Optimizing Blood Resources Using AWS EC2, DynamoDB, IAM, and SNS.

Single-file Flask backend supporting:
  - AWS Mode: Amazon DynamoDB (CRUD via Boto3), Amazon SNS notifications,
              IAM Role / EC2 Instance Profile authentication (default credential chain).
  - Local Demo Mode: Persistent thread-safe JSON storage under instance/demo_data.json
                     with realistic blood bank sample data and simulated SNS notifications.

Security note:
  - Never hardcode AWS access keys or secret keys.
  - Only non-secret configuration (region, table names, SNS topic ARN) is read from env.
"""

from __future__ import annotations

import csv
import io
import json
import logging
import os
import re
import secrets
import tempfile
import threading
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps
from pathlib import Path
from typing import Any

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError, PartialCredentialsError
from flask import (
    Flask,
    Response,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash


# ---------------------------------------------------------------------------
# Environment Configuration (Non-Secret Only)
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
LOCAL_DATA_PATH = INSTANCE_DIR / "demo_data.json"


def _load_non_secret_env_file() -> None:
    """Optionally load non-secret config from .env if present (never AWS credentials)."""
    env_file = BASE_DIR / ".env"
    if not env_file.exists():
        return
    blocked_prefixes = ("AWS_ACCESS_KEY", "AWS_SECRET_", "AWS_SESSION_TOKEN")
    try:
        for raw_line in env_file.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            if any(key.upper().startswith(prefix) for prefix in blocked_prefixes):
                continue
            os.environ.setdefault(key, value)
    except OSError:
        pass


_load_non_secret_env_file()

APP_MODE_REQUESTED = os.environ.get("APP_MODE", "auto").strip().lower()
AWS_REGION = os.environ.get("AWS_REGION", os.environ.get("AWS_DEFAULT_REGION", "ap-south-1")).strip()
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()
LOW_STOCK_THRESHOLD = int(os.environ.get("LOW_STOCK_THRESHOLD", "4"))

TABLES = {
    "users": os.environ.get("DYNAMODB_TABLE_USERS", "bloodbridge_users").strip(),
    "donors": os.environ.get("DYNAMODB_TABLE_DONORS", "bloodbridge_donors").strip(),
    "inventory": os.environ.get("DYNAMODB_TABLE_INVENTORY", "bloodbridge_inventory").strip(),
    "requests": os.environ.get("DYNAMODB_TABLE_REQUESTS", "bloodbridge_requests").strip(),
    "donations": os.environ.get("DYNAMODB_TABLE_DONATIONS", "bloodbridge_donations").strip(),
    "notifications": os.environ.get("DYNAMODB_TABLE_NOTIFICATIONS", "bloodbridge_notifications").strip(),
}

PRIMARY_KEYS = {
    "users": "email",
    "donors": "donor_id",
    "inventory": "unit_id",
    "requests": "request_id",
    "donations": "donation_id",
    "notifications": "notification_id",
}

BLOOD_GROUPS = ["A+", "A-", "B+", "B-", "AB+", "AB-", "O+", "O-"]
COMPONENTS = ["Whole Blood", "Packed RBC", "Platelets", "Plasma"]
URGENCY_LEVELS = ["critical", "urgent", "standard"]
REQUEST_STATUSES = ["pending", "approved", "fulfilled", "rejected", "cancelled"]
INVENTORY_STATUSES = ["available", "reserved", "dispatched", "expired"]
DONOR_STATUSES = ["available", "deferred", "unavailable"]
DONATION_STATUSES = ["scheduled", "completed", "deferred"]

# Red Blood Cell / Whole Blood donor -> compatible recipients
DONATES_TO: dict[str, list[str]] = {
    "O-": ["O-", "O+", "A-", "A+", "B-", "B+", "AB-", "AB+"],
    "O+": ["O+", "A+", "B+", "AB+"],
    "A-": ["A-", "A+", "AB-", "AB+"],
    "A+": ["A+", "AB+"],
    "B-": ["B-", "B+", "AB-", "AB+"],
    "B+": ["B+", "AB+"],
    "AB-": ["AB-", "AB+"],
    "AB+": ["AB+"],
}

# Recipient <- compatible donor blood groups
CAN_RECEIVE_FROM: dict[str, list[str]] = {
    recipient: [donor for donor, targets in DONATES_TO.items() if recipient in targets]
    for recipient in BLOOD_GROUPS
}

# Shelf life defaults in days per component
COMPONENT_SHELF_LIFE_DAYS = {
    "Whole Blood": 35,
    "Packed RBC": 42,
    "Platelets": 5,
    "Plasma": 365,
}

WHOLE_BLOOD_INTERVAL_DAYS = 56


# ---------------------------------------------------------------------------
# Logging & Flask App Initialization
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("bloodbridge")

app = Flask(__name__, template_folder="templates", static_folder="static")
app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY") or secrets.token_hex(32)
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["JSON_SORT_KEYS"] = False


# ---------------------------------------------------------------------------
# Helpers & Domain Logic
# ---------------------------------------------------------------------------

def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso_now() -> str:
    return utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")


def date_offset(days: int) -> str:
    return (utc_now() + timedelta(days=days)).strftime("%Y-%m-%d")


def parse_date(date_str: str | None) -> datetime | None:
    if not date_str:
        return None
    for fmt in ("%Y-%m-%d", "%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(date_str[:19], fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    return None


def make_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8].upper()}"


def is_valid_email(email: str) -> bool:
    return bool(re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", email or ""))


def to_dynamodb_safe(obj: Any) -> Any:
    """Recursively convert floats to Decimal for DynamoDB compatibility."""
    if isinstance(obj, float):
        return Decimal(str(round(obj, 4)))
    if isinstance(obj, dict):
        return {k: to_dynamodb_safe(v) for k, v in obj.items() if v is not None}
    if isinstance(obj, list):
        return [to_dynamodb_safe(v) for v in obj]
    return obj


def from_dynamodb_safe(obj: Any) -> Any:
    """Recursively convert DynamoDB Decimal values back to int/float."""
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    if isinstance(obj, dict):
        return {k: from_dynamodb_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [from_dynamodb_safe(v) for v in obj]
    return obj


def compute_donor_eligibility(donor: dict[str, Any]) -> dict[str, Any]:
    """Calculate whether a donor is currently eligible to donate whole blood."""
    reasons: list[str] = []
    age = int(donor.get("age") or 0)
    weight = float(donor.get("weight_kg") or 0)
    status = donor.get("availability_status", "available")
    last_donation = parse_date(donor.get("last_donation_date"))
    days_remaining = 0

    if age < 18 or age > 65:
        reasons.append("Age must be between 18 and 65 years.")
    if weight < 50:
        reasons.append("Minimum weight requirement is 50 kg.")
    if status == "deferred":
        reasons.append("Donor is currently medically deferred.")
    elif status == "unavailable":
        reasons.append("Donor marked themselves unavailable.")

    next_eligible_date = date_offset(0)
    if last_donation:
        elapsed = (utc_now() - last_donation).days
        if elapsed < WHOLE_BLOOD_INTERVAL_DAYS:
            days_remaining = WHOLE_BLOOD_INTERVAL_DAYS - elapsed
            next_eligible_date = (last_donation + timedelta(days=WHOLE_BLOOD_INTERVAL_DAYS)).strftime("%Y-%m-%d")
            reasons.append(f"Resting interval active ({days_remaining} days remaining).")

    return {
        "eligible": len(reasons) == 0,
        "days_until_eligible": days_remaining,
        "next_eligible_date": next_eligible_date,
        "reasons": reasons,
    }


def enrich_inventory_item(item: dict[str, Any]) -> dict[str, Any]:
    """Attach computed expiry metadata without mutating stored data."""
    out = dict(item)
    exp = parse_date(out.get("expiry_date"))
    if exp:
        days_left = (exp.date() - utc_now().date()).days
        out["days_to_expiry"] = days_left
        out["is_expired"] = days_left < 0
        out["expiring_soon"] = 0 <= days_left <= 7
    else:
        out["days_to_expiry"] = None
        out["is_expired"] = False
        out["expiring_soon"] = False
    return out


def enrich_donor(item: dict[str, Any]) -> dict[str, Any]:
    out = dict(item)
    out["eligibility"] = compute_donor_eligibility(out)
    out["can_donate_to"] = DONATES_TO.get(out.get("blood_group", ""), [])
    return out


def sanitize_user(user: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in user.items() if k != "password_hash"}


def safe_csv_cell(value: Any) -> str:
    """Protect CSV exports against formula injection."""
    text = str(value if value is not None else "")
    if text and text[0] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + text
    return text


# ---------------------------------------------------------------------------
# Realistic Seed Data for Local Demo Mode
# ---------------------------------------------------------------------------

def build_seed_data() -> dict[str, list[dict[str, Any]]]:
    """Generate rich, realistic blood bank & hospital sample data."""
    now = iso_now()

    users = [
        {
            "user_id": "USR-ADMIN01",
            "full_name": "Dr. Ananya Rao",
            "email": "admin@bloodbridge.org",
            "password_hash": generate_password_hash("Admin@123"),
            "role": "admin",
            "phone": "+91 98450 11223",
            "organization": "BloodBridge Central Command Bank",
            "city": "Bengaluru",
            "blood_group": "O+",
            "created_at": date_offset(-120) + "T08:30:00Z",
        },
        {
            "user_id": "USR-DONOR01",
            "full_name": "Arjun Mehta",
            "email": "donor@bloodbridge.org",
            "password_hash": generate_password_hash("Donor@123"),
            "role": "donor",
            "phone": "+91 98801 44556",
            "organization": "Individual Volunteer Donor",
            "city": "Bengaluru",
            "blood_group": "O-",
            "created_at": date_offset(-95) + "T10:15:00Z",
        },
        {
            "user_id": "USR-RECIP01",
            "full_name": "Dr. Karthik Nair",
            "email": "hospital@bloodbridge.org",
            "password_hash": generate_password_hash("Hospital@123"),
            "role": "recipient",
            "phone": "+91 99002 77889",
            "organization": "St. Jude Multispecialty Hospital",
            "city": "Bengaluru",
            "blood_group": "A+",
            "created_at": date_offset(-80) + "T12:00:00Z",
        },
    ]

    donors = [
        {
            "donor_id": "DNR-1001",
            "user_email": "donor@bloodbridge.org",
            "full_name": "Arjun Mehta",
            "blood_group": "O-",
            "age": 29,
            "weight_kg": 72,
            "phone": "+91 98801 44556",
            "email": "donor@bloodbridge.org",
            "city": "Bengaluru",
            "address": "Indiranagar 100ft Road, Bengaluru",
            "last_donation_date": date_offset(-74),
            "total_donations": 9,
            "availability_status": "available",
            "verified": True,
            "medical_notes": "Universal donor; cleared rapid screening.",
            "created_at": date_offset(-95) + "T10:15:00Z",
            "updated_at": now,
        },
        {
            "donor_id": "DNR-1002",
            "user_email": "priya.sharma@example.com",
            "full_name": "Priya Sharma",
            "blood_group": "A+",
            "age": 26,
            "weight_kg": 58,
            "phone": "+91 98111 23456",
            "email": "priya.sharma@example.com",
            "city": "Mumbai",
            "address": "Bandra West, Mumbai",
            "last_donation_date": date_offset(-88),
            "total_donations": 5,
            "availability_status": "available",
            "verified": True,
            "medical_notes": "Prefers weekend morning appointments.",
            "created_at": date_offset(-110) + "T09:00:00Z",
            "updated_at": now,
        },
        {
            "donor_id": "DNR-1003",
            "user_email": "rohan.desai@example.com",
            "full_name": "Rohan Desai",
            "blood_group": "B+",
            "age": 34,
            "weight_kg": 78,
            "phone": "+91 98220 67890",
            "email": "rohan.desai@example.com",
            "city": "Pune",
            "address": "Kothrud, Pune",
            "last_donation_date": date_offset(-20),
            "total_donations": 11,
            "availability_status": "available",
            "verified": True,
            "medical_notes": "Recently donated whole blood; in 56-day rest period.",
            "created_at": date_offset(-140) + "T11:20:00Z",
            "updated_at": now,
        },
        {
            "donor_id": "DNR-1004",
            "user_email": "meera.iyer@example.com",
            "full_name": "Meera Iyer",
            "blood_group": "AB-",
            "age": 31,
            "weight_kg": 61,
            "phone": "+91 94440 11882",
            "email": "meera.iyer@example.com",
            "city": "Chennai",
            "address": "Adyar, Chennai",
            "last_donation_date": date_offset(-105),
            "total_donations": 6,
            "availability_status": "available",
            "verified": True,
            "medical_notes": "Rare AB- plasma & whole blood donor.",
            "created_at": date_offset(-180) + "T14:00:00Z",
            "updated_at": now,
        },
        {
            "donor_id": "DNR-1005",
            "user_email": "vikram.reddy@example.com",
            "full_name": "Vikram Reddy",
            "blood_group": "O+",
            "age": 24,
            "weight_kg": 69,
            "phone": "+91 97010 55443",
            "email": "vikram.reddy@example.com",
            "city": "Hyderabad",
            "address": "Jubilee Hills, Hyderabad",
            "last_donation_date": date_offset(-64),
            "total_donations": 4,
            "availability_status": "available",
            "verified": True,
            "medical_notes": "Available for emergency trauma alerts.",
            "created_at": date_offset(-90) + "T07:45:00Z",
            "updated_at": now,
        },
        {
            "donor_id": "DNR-1006",
            "user_email": "sneha.kulkarni@example.com",
            "full_name": "Sneha Kulkarni",
            "blood_group": "A-",
            "age": 28,
            "weight_kg": 55,
            "phone": "+91 98455 90901",
            "email": "sneha.kulkarni@example.com",
            "city": "Bengaluru",
            "address": "Jayanagar 4th Block, Bengaluru",
            "last_donation_date": date_offset(-92),
            "total_donations": 3,
            "availability_status": "available",
            "verified": False,
            "medical_notes": "Pending lab verification certificate upload.",
            "created_at": date_offset(-12) + "T16:10:00Z",
            "updated_at": now,
        },
        {
            "donor_id": "DNR-1007",
            "user_email": "dev.kapoor@example.com",
            "full_name": "Dev Kapoor",
            "blood_group": "B-",
            "age": 37,
            "weight_kg": 81,
            "phone": "+91 98100 33221",
            "email": "dev.kapoor@example.com",
            "city": "Delhi",
            "address": "Vasant Kunj, New Delhi",
            "last_donation_date": date_offset(-130),
            "total_donations": 7,
            "availability_status": "available",
            "verified": True,
            "medical_notes": "On call for rare B- requests in NCR.",
            "created_at": date_offset(-200) + "T10:00:00Z",
            "updated_at": now,
        },
        {
            "donor_id": "DNR-1008",
            "user_email": "fatima.khan@example.com",
            "full_name": "Fatima Khan",
            "blood_group": "AB+",
            "age": 27,
            "weight_kg": 56,
            "phone": "+91 99670 88224",
            "email": "fatima.khan@example.com",
            "city": "Hyderabad",
            "address": "Banjara Hills, Hyderabad",
            "last_donation_date": date_offset(-80),
            "total_donations": 2,
            "availability_status": "deferred",
            "verified": True,
            "medical_notes": "Temporary deferral due to recent travel; recheck next month.",
            "created_at": date_offset(-85) + "T13:30:00Z",
            "updated_at": now,
        },
    ]

    inventory = [
        {"unit_id": "INV-2401", "blood_group": "O+", "component": "Whole Blood", "units": 8, "volume_ml": 3600, "collection_date": date_offset(-10), "expiry_date": date_offset(25), "storage_location": "Cold Vault A-1 (Bengaluru)", "donor_id": "DNR-1005", "status": "available", "batch_number": "BB-26-OP01", "updated_at": now},
        {"unit_id": "INV-2402", "blood_group": "O-", "component": "Packed RBC", "units": 2, "volume_ml": 600, "collection_date": date_offset(-18), "expiry_date": date_offset(24), "storage_location": "ICU Reserve Unit B-2", "donor_id": "DNR-1001", "status": "available", "batch_number": "BB-26-ON04", "updated_at": now},
        {"unit_id": "INV-2403", "blood_group": "A+", "component": "Whole Blood", "units": 6, "volume_ml": 2700, "collection_date": date_offset(-7), "expiry_date": date_offset(28), "storage_location": "Cold Vault A-2 (Mumbai)", "donor_id": "DNR-1002", "status": "available", "batch_number": "BB-26-AP09", "updated_at": now},
        {"unit_id": "INV-2404", "blood_group": "A-", "component": "Packed RBC", "units": 3, "volume_ml": 900, "collection_date": date_offset(-37), "expiry_date": date_offset(5), "storage_location": "Cold Vault A-3 (Bengaluru)", "donor_id": "DNR-1006", "status": "available", "batch_number": "BB-26-AN02", "updated_at": now},
        {"unit_id": "INV-2405", "blood_group": "B+", "component": "Whole Blood", "units": 7, "volume_ml": 3150, "collection_date": date_offset(-14), "expiry_date": date_offset(21), "storage_location": "Cold Vault C-1 (Pune)", "donor_id": "DNR-1003", "status": "available", "batch_number": "BB-26-BP07", "updated_at": now},
        {"unit_id": "INV-2406", "blood_group": "B-", "component": "Packed RBC", "units": 2, "volume_ml": 600, "collection_date": date_offset(-12), "expiry_date": date_offset(30), "storage_location": "Cold Vault C-2 (Delhi)", "donor_id": "DNR-1007", "status": "available", "batch_number": "BB-26-BN03", "updated_at": now},
        {"unit_id": "INV-2407", "blood_group": "AB+", "component": "Plasma", "units": 5, "volume_ml": 1250, "collection_date": date_offset(-22), "expiry_date": date_offset(343), "storage_location": "Cryo Freezer F-1 (Hyderabad)", "donor_id": "DNR-1008", "status": "available", "batch_number": "BB-26-ABP5", "updated_at": now},
        {"unit_id": "INV-2408", "blood_group": "AB-", "component": "Whole Blood", "units": 1, "volume_ml": 450, "collection_date": date_offset(-31), "expiry_date": date_offset(4), "storage_location": "Cold Vault D-1 (Chennai)", "donor_id": "DNR-1004", "status": "available", "batch_number": "BB-26-ABN1", "updated_at": now},
        {"unit_id": "INV-2409", "blood_group": "A+", "component": "Platelets", "units": 3, "volume_ml": 900, "collection_date": date_offset(-2), "expiry_date": date_offset(3), "storage_location": "Agitator Shelf P-1 (Bengaluru)", "donor_id": "DNR-1002", "status": "available", "batch_number": "BB-26-APPL", "updated_at": now},
        {"unit_id": "INV-2410", "blood_group": "O+", "component": "Plasma", "units": 4, "volume_ml": 1000, "collection_date": date_offset(-40), "expiry_date": date_offset(325), "storage_location": "Cryo Freezer F-2 (Bengaluru)", "donor_id": "DNR-1005", "status": "reserved", "batch_number": "BB-26-OPPL", "updated_at": now},
        {"unit_id": "INV-2411", "blood_group": "B+", "component": "Packed RBC", "units": 2, "volume_ml": 600, "collection_date": date_offset(-45), "expiry_date": date_offset(-3), "storage_location": "Quarantine Tray Q-1", "donor_id": "DNR-1003", "status": "expired", "batch_number": "BB-26-BPEX", "updated_at": now},
    ]

    requests_list = [
        {
            "request_id": "REQ-5001",
            "requester_email": "hospital@bloodbridge.org",
            "patient_name": "Raghavendra Rao",
            "hospital_name": "St. Jude Multispecialty Hospital",
            "city": "Bengaluru",
            "blood_group": "O-",
            "component": "Packed RBC",
            "units_requested": 2,
            "units_fulfilled": 0,
            "urgency": "critical",
            "contact_phone": "+91 99002 77889",
            "required_by": date_offset(0),
            "notes": "Emergency trauma surgery in OT-3. Universal donor compatible RBCs needed urgently.",
            "status": "pending",
            "matched_unit_ids": [],
            "assigned_donor_ids": [],
            "reviewed_by": "",
            "created_at": date_offset(0) + "T05:12:00Z",
            "updated_at": now,
        },
        {
            "request_id": "REQ-5002",
            "requester_email": "hospital@bloodbridge.org",
            "patient_name": "Lakshmi Narayanan",
            "hospital_name": "St. Jude Multispecialty Hospital",
            "city": "Bengaluru",
            "blood_group": "A+",
            "component": "Platelets",
            "units_requested": 2,
            "units_fulfilled": 0,
            "urgency": "urgent",
            "contact_phone": "+91 99002 77889",
            "required_by": date_offset(1),
            "notes": "Dengue thrombocytopenia management, platelet count 18k.",
            "status": "approved",
            "matched_unit_ids": ["INV-2409"],
            "assigned_donor_ids": ["DNR-1002"],
            "reviewed_by": "admin@bloodbridge.org",
            "created_at": date_offset(-1) + "T14:40:00Z",
            "updated_at": now,
        },
        {
            "request_id": "REQ-5003",
            "requester_email": "citycare@example.com",
            "patient_name": "Kavita Joshi",
            "hospital_name": "CityCare Heart Institute",
            "city": "Chennai",
            "blood_group": "AB-",
            "component": "Whole Blood",
            "units_requested": 1,
            "units_fulfilled": 0,
            "urgency": "critical",
            "contact_phone": "+91 98401 33445",
            "required_by": date_offset(0),
            "notes": "Rare AB- standby required for cardiac bypass procedure.",
            "status": "pending",
            "matched_unit_ids": [],
            "assigned_donor_ids": [],
            "reviewed_by": "",
            "created_at": date_offset(0) + "T06:05:00Z",
            "updated_at": now,
        },
        {
            "request_id": "REQ-5004",
            "requester_email": "hospital@bloodbridge.org",
            "patient_name": "Suresh Babu",
            "hospital_name": "St. Jude Multispecialty Hospital",
            "city": "Bengaluru",
            "blood_group": "B+",
            "component": "Whole Blood",
            "units_requested": 2,
            "units_fulfilled": 2,
            "urgency": "standard",
            "contact_phone": "+91 99002 77889",
            "required_by": date_offset(-3),
            "notes": "Orthopedic post-op recovery transfusion completed.",
            "status": "fulfilled",
            "matched_unit_ids": ["INV-2405"],
            "assigned_donor_ids": ["DNR-1003"],
            "reviewed_by": "admin@bloodbridge.org",
            "created_at": date_offset(-5) + "T09:30:00Z",
            "updated_at": date_offset(-3) + "T16:20:00Z",
        },
        {
            "request_id": "REQ-5005",
            "requester_email": "metro@example.com",
            "patient_name": "Neha Verma",
            "hospital_name": "Metro General Hospital",
            "city": "Delhi",
            "blood_group": "B-",
            "component": "Packed RBC",
            "units_requested": 2,
            "units_fulfilled": 0,
            "urgency": "urgent",
            "contact_phone": "+91 98119 66778",
            "required_by": date_offset(2),
            "notes": "Scheduled maternity standby blood units.",
            "status": "pending",
            "matched_unit_ids": [],
            "assigned_donor_ids": [],
            "reviewed_by": "",
            "created_at": date_offset(-1) + "T18:15:00Z",
            "updated_at": now,
        },
    ]

    donations = [
        {
            "donation_id": "DON-3001",
            "donor_id": "DNR-1001",
            "donor_name": "Arjun Mehta",
            "blood_group": "O-",
            "component": "Whole Blood",
            "units_ml": 450,
            "donation_date": date_offset(-74),
            "center_name": "BloodBridge Central Command Bank",
            "city": "Bengaluru",
            "status": "completed",
            "notes": "Hemoglobin 14.8 g/dL, smooth donation.",
            "created_at": date_offset(-74) + "T09:00:00Z",
        },
        {
            "donation_id": "DON-3002",
            "donor_id": "DNR-1003",
            "donor_name": "Rohan Desai",
            "blood_group": "B+",
            "component": "Whole Blood",
            "units_ml": 450,
            "donation_date": date_offset(-20),
            "center_name": "Deccan Regional Blood Center",
            "city": "Pune",
            "status": "completed",
            "notes": "Directed to regional trauma reserve.",
            "created_at": date_offset(-20) + "T11:30:00Z",
        },
        {
            "donation_id": "DON-3003",
            "donor_id": "DNR-1005",
            "donor_name": "Vikram Reddy",
            "blood_group": "O+",
            "component": "Plasma",
            "units_ml": 500,
            "donation_date": date_offset(3),
            "center_name": "Hyderabad Metro Blood Hub",
            "city": "Hyderabad",
            "status": "scheduled",
            "notes": "Donor confirmed morning slot.",
            "created_at": date_offset(-1) + "T15:00:00Z",
        },
    ]

    notifications = [
        {
            "notification_id": "NTF-9001",
            "event_type": "EMERGENCY_REQUEST_CREATED",
            "subject": "[CRITICAL] O- Packed RBC Needed — St. Jude Multispecialty Hospital",
            "message": "Request REQ-5001 requires 2 unit(s) of O- Packed RBC in Bengaluru today. Compatible donors please respond via BloodBridge.",
            "target_blood_group": "O-",
            "urgency": "critical",
            "recipient_email": "all-compatible-donors",
            "channel": "local_simulated",
            "topic_arn": SNS_TOPIC_ARN or "local://simulated-bloodbridge-alerts",
            "sns_message_id": "sim-" + uuid.uuid4().hex[:12],
            "delivery_status": "simulated",
            "created_at": date_offset(0) + "T05:12:05Z",
        },
        {
            "notification_id": "NTF-9002",
            "event_type": "LOW_INVENTORY_ALERT",
            "subject": "[LOW STOCK] AB- & O- Inventory Below Safety Threshold",
            "message": "AB- has 1 available unit and O- has 2 available units (threshold: 4). Immediate replenishment campaign recommended.",
            "target_blood_group": "AB-",
            "urgency": "urgent",
            "recipient_email": "admin@bloodbridge.org",
            "channel": "local_simulated",
            "topic_arn": SNS_TOPIC_ARN or "local://simulated-bloodbridge-alerts",
            "sns_message_id": "sim-" + uuid.uuid4().hex[:12],
            "delivery_status": "simulated",
            "created_at": date_offset(0) + "T06:30:00Z",
        },
        {
            "notification_id": "NTF-9003",
            "event_type": "EXPIRY_WARNING",
            "subject": "[EXPIRY ALERT] 3 Blood Batches Expiring Within 7 Days",
            "message": "Batches BB-26-APPL (A+ Platelets, 3d), BB-26-ABN1 (AB- Whole Blood, 4d), and BB-26-AN02 (A- Packed RBC, 5d) require prioritization.",
            "target_blood_group": "ALL",
            "urgency": "urgent",
            "recipient_email": "admin@bloodbridge.org",
            "channel": "local_simulated",
            "topic_arn": SNS_TOPIC_ARN or "local://simulated-bloodbridge-alerts",
            "sns_message_id": "sim-" + uuid.uuid4().hex[:12],
            "delivery_status": "simulated",
            "created_at": date_offset(0) + "T07:00:00Z",
        },
    ]

    return {
        "users": users,
        "donors": donors,
        "inventory": inventory,
        "requests": requests_list,
        "donations": donations,
        "notifications": notifications,
    }


# ---------------------------------------------------------------------------
# Unified Data Store: AWS DynamoDB + SNS  vs  Local Persistent JSON
# ---------------------------------------------------------------------------

class BloodBridgeStore:
    """Abstraction layer separating AWS DynamoDB/SNS mode from Local Demo mode."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.mode = "local"
        self.iam_identity: str | None = None
        self.init_reason = ""
        self.aws_error: str | None = None
        self._dynamodb = None
        self._sns = None
        self._tables: dict[str, Any] = {}
        self._initialize()

    def _initialize(self) -> None:
        if APP_MODE_REQUESTED == "local":
            self.mode = "local"
            self.init_reason = "APP_MODE=local explicitly configured."
            self._ensure_local_file()
            return

        boto_cfg = BotoConfig(connect_timeout=2, read_timeout=3, retries={"max_attempts": 1})
        try:
            # Uses Boto3 default credential provider chain (EC2 IAM instance profile on EC2).
            sts = boto3.client("sts", region_name=AWS_REGION, config=boto_cfg)
            identity = sts.get_caller_identity()
            self.iam_identity = identity.get("Arn")

            dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION, config=boto_cfg)
            ddb_client = boto3.client("dynamodb", region_name=AWS_REGION, config=boto_cfg)

            missing_tables: list[str] = []
            for logical_name, table_name in TABLES.items():
                try:
                    ddb_client.describe_table(TableName=table_name)
                    self._tables[logical_name] = dynamodb.Table(table_name)
                except ClientError as exc:
                    code = exc.response.get("Error", {}).get("Code", "")
                    if code == "ResourceNotFoundException":
                        missing_tables.append(table_name)
                    else:
                        raise

            if missing_tables:
                msg = f"DynamoDB tables not found in {AWS_REGION}: {', '.join(missing_tables)}"
                if APP_MODE_REQUESTED == "aws":
                    self.mode = "aws"
                    self.aws_error = msg
                    logger.error(msg)
                    return
                self.mode = "local"
                self.init_reason = f"{msg}. Falling back to persistent local demo mode."
                self._ensure_local_file()
                return

            self._dynamodb = dynamodb
            self._sns = boto3.client("sns", region_name=AWS_REGION, config=boto_cfg)
            self.mode = "aws"
            self.init_reason = f"Connected to Amazon DynamoDB in {AWS_REGION} via IAM."
            logger.info("BloodBridge running in AWS mode (IAM: %s)", self.iam_identity)
        except (NoCredentialsError, PartialCredentialsError):
            if APP_MODE_REQUESTED == "aws":
                self.mode = "aws"
                self.aws_error = "No AWS credentials found via default provider chain / IAM role."
                logger.error(self.aws_error)
            else:
                self.mode = "local"
                self.init_reason = "No IAM role/AWS credentials detected. Using persistent local demo mode."
                self._ensure_local_file()
        except (ClientError, BotoCoreError) as exc:
            err_msg = str(exc)
            if APP_MODE_REQUESTED == "aws":
                self.mode = "aws"
                self.aws_error = f"AWS initialization error: {err_msg}"
                logger.error(self.aws_error)
            else:
                self.mode = "local"
                self.init_reason = f"AWS unavailable ({exc.__class__.__name__}). Using persistent local demo mode."
                self._ensure_local_file()

    def _ensure_local_file(self) -> None:
        with self._lock:
            INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
            if not LOCAL_DATA_PATH.exists():
                seed = build_seed_data()
                self._write_local(seed)
                logger.info("Seeded local demo database at %s", LOCAL_DATA_PATH)
            else:
                # Ensure all expected collections exist
                data = self._read_local()
                changed = False
                for col in TABLES:
                    if col not in data or not isinstance(data[col], list):
                        data[col] = []
                        changed = True
                if changed:
                    self._write_local(data)

    def _read_local(self) -> dict[str, list[dict[str, Any]]]:
        try:
            return json.loads(LOCAL_DATA_PATH.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            seed = build_seed_data()
            self._write_local(seed)
            return seed

    def _write_local(self, data: dict[str, list[dict[str, Any]]]) -> None:
        INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
        fd, tmp_path = tempfile.mkstemp(dir=str(INSTANCE_DIR), prefix="bb_", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(data, handle, indent=2, ensure_ascii=False)
            os.replace(tmp_path, LOCAL_DATA_PATH)
        except Exception:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise

    def _check_aws_ready(self) -> None:
        if self.mode == "aws" and self.aws_error:
            raise RuntimeError(self.aws_error)

    def list_items(self, collection: str) -> list[dict[str, Any]]:
        self._check_aws_ready()
        if self.mode == "aws":
            table = self._tables[collection]
            items: list[dict[str, Any]] = []
            resp = table.scan()
            items.extend(resp.get("Items", []))
            while "LastEvaluatedKey" in resp:
                resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
                items.extend(resp.get("Items", []))
            return [from_dynamodb_safe(i) for i in items]

        with self._lock:
            return list(self._read_local().get(collection, []))

    def get_item(self, collection: str, key_value: str) -> dict[str, Any] | None:
        self._check_aws_ready()
        pk = PRIMARY_KEYS[collection]
        if self.mode == "aws":
            table = self._tables[collection]
            resp = table.get_item(Key={pk: key_value})
            item = resp.get("Item")
            return from_dynamodb_safe(item) if item else None

        with self._lock:
            for item in self._read_local().get(collection, []):
                if item.get(pk) == key_value:
                    return dict(item)
            return None

    def put_item(self, collection: str, item: dict[str, Any]) -> dict[str, Any]:
        self._check_aws_ready()
        pk = PRIMARY_KEYS[collection]
        if self.mode == "aws":
            table = self._tables[collection]
            table.put_item(Item=to_dynamodb_safe(item))
            return item

        with self._lock:
            data = self._read_local()
            rows = data.setdefault(collection, [])
            replaced = False
            for idx, existing in enumerate(rows):
                if existing.get(pk) == item.get(pk):
                    rows[idx] = item
                    replaced = True
                    break
            if not replaced:
                rows.append(item)
            self._write_local(data)
            return item

    def delete_item(self, collection: str, key_value: str) -> bool:
        self._check_aws_ready()
        pk = PRIMARY_KEYS[collection]
        if self.mode == "aws":
            existing = self.get_item(collection, key_value)
            if not existing:
                return False
            self._tables[collection].delete_item(Key={pk: key_value})
            return True

        with self._lock:
            data = self._read_local()
            rows = data.get(collection, [])
            new_rows = [r for r in rows if r.get(pk) != key_value]
            if len(new_rows) == len(rows):
                return False
            data[collection] = new_rows
            self._write_local(data)
            return True

    def publish_notification(
        self,
        event_type: str,
        subject: str,
        message: str,
        target_blood_group: str = "ALL",
        urgency: str = "standard",
        recipient_email: str = "all",
    ) -> dict[str, Any]:
        """Send an Amazon SNS notification in AWS mode, or simulate & persist locally."""
        channel = "local_simulated"
        topic_arn = SNS_TOPIC_ARN or "local://simulated-bloodbridge-alerts"
        sns_message_id = f"sim-{uuid.uuid4().hex[:12]}"
        delivery_status = "simulated"

        if self.mode == "aws" and self._sns and SNS_TOPIC_ARN:
            try:
                resp = self._sns.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=subject[:100],
                    Message=message,
                    MessageAttributes={
                        "event_type": {"DataType": "String", "StringValue": event_type},
                        "blood_group": {"DataType": "String", "StringValue": target_blood_group},
                        "urgency": {"DataType": "String", "StringValue": urgency},
                    },
                )
                channel = "sns"
                topic_arn = SNS_TOPIC_ARN
                sns_message_id = resp.get("MessageId", "sns-unknown")
                delivery_status = "delivered"
            except (ClientError, BotoCoreError) as exc:
                logger.warning("SNS publish failed: %s", exc)
                channel = "sns"
                delivery_status = f"failed: {exc.__class__.__name__}"

        record = {
            "notification_id": make_id("NTF"),
            "event_type": event_type,
            "subject": subject,
            "message": message,
            "target_blood_group": target_blood_group,
            "urgency": urgency,
            "recipient_email": recipient_email,
            "channel": channel,
            "topic_arn": topic_arn,
            "sns_message_id": sns_message_id,
            "delivery_status": delivery_status,
            "created_at": iso_now(),
        }
        try:
            self.put_item("notifications", record)
        except Exception as exc:
            logger.warning("Failed persisting notification log: %s", exc)
        return record

    def status_snapshot(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "requested_mode": APP_MODE_REQUESTED,
            "region": AWS_REGION,
            "auth_method": "IAM Role / Default Credential Chain" if self.mode == "aws" else "Local Demo (No AWS Credentials Used)",
            "iam_identity": self.iam_identity or "Not connected (Local Mode)",
            "tables": TABLES,
            "sns_configured": bool(SNS_TOPIC_ARN),
            "sns_topic_arn": SNS_TOPIC_ARN if SNS_TOPIC_ARN else "Local Simulation Mode",
            "local_storage_path": str(LOCAL_DATA_PATH.relative_to(BASE_DIR)) if self.mode == "local" else None,
            "init_reason": self.init_reason,
            "aws_error": self.aws_error,
            "low_stock_threshold": LOW_STOCK_THRESHOLD,
        }


store = BloodBridgeStore()


# ---------------------------------------------------------------------------
# Inventory Analytics & Alert Checks
# ---------------------------------------------------------------------------

def compute_inventory_summary(items: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    raw_items = items if items is not None else store.list_items("inventory")
    enriched = [enrich_inventory_item(i) for i in raw_items]

    by_group: dict[str, dict[str, Any]] = {
        bg: {
            "blood_group": bg,
            "available_units": 0,
            "reserved_units": 0,
            "expiring_soon_units": 0,
            "expired_units": 0,
            "components": {c: 0 for c in COMPONENTS},
            "status": "critical",
        }
        for bg in BLOOD_GROUPS
    }

    total_available = 0
    total_reserved = 0
    total_dispatched = 0
    expiring_batches: list[dict[str, Any]] = []
    expired_batches: list[dict[str, Any]] = []

    for item in enriched:
        bg = item.get("blood_group")
        units = int(item.get("units") or 0)
        comp = item.get("component", "Whole Blood")
        st = item.get("status", "available")
        if bg not in by_group:
            continue

        if st == "available" and not item["is_expired"]:
            by_group[bg]["available_units"] += units
            by_group[bg]["components"][comp] = by_group[bg]["components"].get(comp, 0) + units
            total_available += units
            if item["expiring_soon"]:
                by_group[bg]["expiring_soon_units"] += units
                expiring_batches.append(item)
        elif st == "reserved":
            by_group[bg]["reserved_units"] += units
            total_reserved += units
        elif st == "dispatched":
            total_dispatched += units
        elif st == "expired" or item["is_expired"]:
            by_group[bg]["expired_units"] += units
            expired_batches.append(item)

    low_stock_groups: list[str] = []
    for bg, info in by_group.items():
        avail = info["available_units"]
        if avail <= 2:
            info["status"] = "critical"
            low_stock_groups.append(bg)
        elif avail <= LOW_STOCK_THRESHOLD:
            info["status"] = "low"
            low_stock_groups.append(bg)
        else:
            info["status"] = "healthy"

    return {
        "by_group": by_group,
        "groups_list": [by_group[bg] for bg in BLOOD_GROUPS],
        "total_available": total_available,
        "total_reserved": total_reserved,
        "total_dispatched": total_dispatched,
        "low_stock_groups": low_stock_groups,
        "expiring_batches": expiring_batches,
        "expired_batches": expired_batches,
        "threshold": LOW_STOCK_THRESHOLD,
    }


def maybe_trigger_low_stock_alert(blood_group: str) -> dict[str, Any] | None:
    summary = compute_inventory_summary()
    info = summary["by_group"].get(blood_group)
    if not info:
        return None
    if info["available_units"] <= LOW_STOCK_THRESHOLD:
        urgency = "critical" if info["available_units"] <= 2 else "urgent"
        return store.publish_notification(
            event_type="LOW_INVENTORY_ALERT",
            subject=f"[{urgency.upper()}] Low Stock Alert: {blood_group} ({info['available_units']} units left)",
            message=(
                f"Available inventory for blood group {blood_group} is now {info['available_units']} unit(s), "
                f"below the safety threshold of {LOW_STOCK_THRESHOLD}. Please notify compatible donors."
            ),
            target_blood_group=blood_group,
            urgency=urgency,
            recipient_email="admin@bloodbridge.org",
        )
    return None


# ---------------------------------------------------------------------------
# Auth Decorators & Helpers
# ---------------------------------------------------------------------------

def current_user() -> dict[str, Any] | None:
    email = session.get("user_email")
    if not email:
        return None
    user = store.get_item("users", email)
    if not user:
        session.clear()
        return None
    return sanitize_user(user)


def login_required_api(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = current_user()
        if not user:
            return jsonify({"error": "Authentication required."}), 401
        return fn(user, *args, **kwargs)
    return wrapper


def role_required_api(*roles: str):
    def decorator(fn):
        @wraps(fn)
        def wrapper(*args, **kwargs):
            user = current_user()
            if not user:
                return jsonify({"error": "Authentication required."}), 401
            if user.get("role") not in roles:
                return jsonify({"error": "Forbidden: insufficient role permissions."}), 403
            return fn(user, *args, **kwargs)
        return wrapper
    return decorator


def login_required_page(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not current_user():
            return redirect(url_for("login_page", next=request.path))
        return fn(*args, **kwargs)
    return wrapper


@app.context_processor
def inject_template_globals():
    user = current_user()
    active_critical = 0
    try:
        reqs = store.list_items("requests")
        active_critical = sum(
            1 for r in reqs if r.get("urgency") == "critical" and r.get("status") in ("pending", "approved")
        )
    except Exception:
        pass
    return {
        "current_user": user,
        "system_mode": store.mode,
        "aws_region": AWS_REGION,
        "active_critical_count": active_critical,
        "blood_groups": BLOOD_GROUPS,
        "components": COMPONENTS,
    }


@app.errorhandler(RuntimeError)
def handle_runtime_error(exc: RuntimeError):
    if request.path.startswith("/api/"):
        return jsonify({"error": str(exc)}), 503
    return render_template("index.html", error_message=str(exc)), 503


@app.errorhandler(ClientError)
def handle_aws_client_error(exc: ClientError):
    code = exc.response.get("Error", {}).get("Code", "AWSClientError")
    msg = f"AWS {code}: unable to complete operation. Check IAM policy and table configuration."
    logger.error("AWS ClientError on %s: %s", request.path, exc)
    if request.path.startswith("/api/"):
        return jsonify({"error": msg}), 502
    return render_template("index.html", error_message=msg), 502


@app.errorhandler(404)
def handle_not_found(_exc):
    if request.path.startswith("/api/"):
        return jsonify({"error": "Resource not found."}), 404
    return redirect(url_for("index"))


# ---------------------------------------------------------------------------
# HTML Page Routes
# ---------------------------------------------------------------------------

@app.route("/")
def index():
    return render_template("index.html")


@app.route("/login")
def login_page():
    if current_user():
        return redirect(url_for("dashboard_page"))
    return render_template("login.html", initial_mode="login")


@app.route("/register")
def register_page():
    if current_user():
        return redirect(url_for("dashboard_page"))
    return render_template("login.html", initial_mode="register")


@app.route("/logout")
def logout_page():
    session.clear()
    return redirect(url_for("index"))


@app.route("/dashboard")
@login_required_page
def dashboard_page():
    return render_template("dashboard.html")


@app.route("/donors")
@login_required_page
def donors_page():
    return render_template("donors.html")


@app.route("/inventory")
def inventory_page():
    return render_template("inventory.html")


@app.route("/requests")
@login_required_page
def requests_page():
    return render_template("requests.html")


@app.route("/notifications")
@login_required_page
def notifications_page():
    return render_template("notifications.html")


# ---------------------------------------------------------------------------
# Health & System Status APIs
# ---------------------------------------------------------------------------

@app.route("/api/health", methods=["GET"])
def api_health():
    return jsonify({
        "status": "ok",
        "service": "BloodBridge",
        "mode": store.mode,
        "timestamp": iso_now(),
    })


@app.route("/api/system/status", methods=["GET"])
def api_system_status():
    return jsonify(store.status_snapshot())


@app.route("/api/public/overview", methods=["GET"])
def api_public_overview():
    inv_summary = compute_inventory_summary()
    donors = store.list_items("donors")
    reqs = store.list_items("requests")

    urgency_rank = {"critical": 0, "urgent": 1, "standard": 2}
    active_requests = [
        {
            "request_id": r["request_id"],
            "hospital_name": r["hospital_name"],
            "city": r["city"],
            "blood_group": r["blood_group"],
            "component": r["component"],
            "units_requested": r["units_requested"],
            "urgency": r["urgency"],
            "status": r["status"],
            "required_by": r["required_by"],
            "created_at": r["created_at"],
        }
        for r in reqs
        if r.get("status") in ("pending", "approved")
    ]
    active_requests.sort(key=lambda x: (urgency_rank.get(x["urgency"], 9), x["created_at"]))

    return jsonify({
        "mode": store.mode,
        "stats": {
            "total_available_units": inv_summary["total_available"],
            "registered_donors": len(donors),
            "verified_donors": sum(1 for d in donors if d.get("verified")),
            "active_emergencies": sum(1 for r in active_requests if r["urgency"] == "critical"),
            "fulfilled_requests": sum(1 for r in reqs if r.get("status") == "fulfilled"),
        },
        "inventory_groups": inv_summary["groups_list"],
        "low_stock_groups": inv_summary["low_stock_groups"],
        "active_requests": active_requests[:6],
    })


# ---------------------------------------------------------------------------
# Authentication APIs
# ---------------------------------------------------------------------------

@app.route("/api/auth/me", methods=["GET"])
def api_auth_me():
    user = current_user()
    if not user:
        return jsonify({"authenticated": False, "user": None}), 200
    return jsonify({"authenticated": True, "user": user})


@app.route("/api/auth/register", methods=["POST"])
def api_auth_register():
    payload = request.get_json(silent=True) or {}
    full_name = (payload.get("full_name") or "").strip()
    email = (payload.get("email") or "").strip().lower()
    password = payload.get("password") or ""
    role = (payload.get("role") or "donor").strip().lower()
    phone = (payload.get("phone") or "").strip()
    city = (payload.get("city") or "").strip()
    organization = (payload.get("organization") or "").strip()
    blood_group = (payload.get("blood_group") or "O+").strip().upper()

    if len(full_name) < 2:
        return jsonify({"error": "Full name must be at least 2 characters."}), 400
    if not is_valid_email(email):
        return jsonify({"error": "Please enter a valid email address."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters."}), 400
    # Prevent self-registration as admin
    if role not in ("donor", "recipient"):
        return jsonify({"error": "Role must be either donor or recipient."}), 400
    if blood_group not in BLOOD_GROUPS:
        return jsonify({"error": "Invalid blood group selected."}), 400
    if store.get_item("users", email):
        return jsonify({"error": "An account with this email already exists."}), 409

    user_doc = {
        "user_id": make_id("USR"),
        "full_name": full_name,
        "email": email,
        "password_hash": generate_password_hash(password),
        "role": role,
        "phone": phone,
        "organization": organization or ("Individual Volunteer Donor" if role == "donor" else "Hospital / Patient"),
        "city": city or "Bengaluru",
        "blood_group": blood_group,
        "created_at": iso_now(),
    }
    store.put_item("users", user_doc)

    # Automatically create a donor registry entry for donor accounts
    if role == "donor":
        age = int(payload.get("age") or 25)
        weight_kg = float(payload.get("weight_kg") or 65)
        donor_doc = {
            "donor_id": make_id("DNR"),
            "user_email": email,
            "full_name": full_name,
            "blood_group": blood_group,
            "age": max(18, min(65, age)),
            "weight_kg": max(40.0, weight_kg),
            "phone": phone,
            "email": email,
            "city": city or "Bengaluru",
            "address": payload.get("address") or city or "Bengaluru",
            "last_donation_date": "",
            "total_donations": 0,
            "availability_status": "available",
            "verified": False,
            "medical_notes": "Self-registered via BloodBridge portal.",
            "created_at": iso_now(),
            "updated_at": iso_now(),
        }
        store.put_item("donors", donor_doc)
        store.publish_notification(
            event_type="DONOR_REGISTERED",
            subject=f"New Donor Registered: {full_name} ({blood_group})",
            message=f"{full_name} ({blood_group}) registered in {donor_doc['city']} and is awaiting admin verification.",
            target_blood_group=blood_group,
            urgency="standard",
            recipient_email="admin@bloodbridge.org",
        )

    session["user_email"] = email
    return jsonify({"message": "Account created successfully.", "user": sanitize_user(user_doc)}), 201


@app.route("/api/auth/login", methods=["POST"])
def api_auth_login():
    payload = request.get_json(silent=True) or {}
    email = (payload.get("email") or "").strip().lower()
    password = payload.get("password") or ""

    if not email or not password:
        return jsonify({"error": "Email and password are required."}), 400

    user = store.get_item("users", email)
    if not user or not check_password_hash(user.get("password_hash", ""), password):
        return jsonify({"error": "Invalid email or password."}), 401

    session["user_email"] = email
    return jsonify({"message": "Signed in successfully.", "user": sanitize_user(user)})


@app.route("/api/auth/logout", methods=["POST"])
def api_auth_logout():
    session.clear()
    return jsonify({"message": "Signed out."})


# ---------------------------------------------------------------------------
# Dashboard Summary API
# ---------------------------------------------------------------------------

@app.route("/api/dashboard/summary", methods=["GET"])
@login_required_api
def api_dashboard_summary(user: dict[str, Any]):
    inv_summary = compute_inventory_summary()
    donors = [enrich_donor(d) for d in store.list_items("donors")]
    reqs = store.list_items("requests")
    donations = store.list_items("donations")
    notifications = store.list_items("notifications")
    notifications.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    reqs.sort(key=lambda x: x.get("created_at", ""), reverse=True)

    role = user.get("role")
    data: dict[str, Any] = {
        "user": user,
        "system": store.status_snapshot(),
        "inventory_summary": inv_summary,
        "recent_notifications": notifications[:6],
        "counts": {
            "total_available_units": inv_summary["total_available"],
            "total_reserved_units": inv_summary["total_reserved"],
            "total_donors": len(donors),
            "eligible_donors": sum(1 for d in donors if d["eligibility"]["eligible"]),
            "pending_requests": sum(1 for r in reqs if r.get("status") == "pending"),
            "critical_requests": sum(
                1 for r in reqs if r.get("urgency") == "critical" and r.get("status") in ("pending", "approved")
            ),
            "fulfilled_requests": sum(1 for r in reqs if r.get("status") == "fulfilled"),
            "expiring_batches": len(inv_summary["expiring_batches"]),
            "total_donations": len(donations),
            "total_notifications": len(notifications),
        },
        "recent_requests": reqs[:6],
    }

    if role == "donor":
        my_donor = next((d for d in donors if d.get("user_email") == user["email"] or d.get("email") == user["email"]), None)
        my_group = my_donor["blood_group"] if my_donor else user.get("blood_group", "O+")
        compatible_targets = DONATES_TO.get(my_group, [my_group])
        matching_emergencies = [
            r for r in reqs
            if r.get("status") in ("pending", "approved") and r.get("blood_group") in compatible_targets
        ]
        my_donations = [d for d in donations if my_donor and d.get("donor_id") == my_donor["donor_id"]]
        my_donations.sort(key=lambda x: x.get("donation_date", ""), reverse=True)
        data["donor_profile"] = my_donor
        data["matching_emergencies"] = matching_emergencies[:6]
        data["my_donations"] = my_donations[:6]
    elif role == "recipient":
        my_requests = [r for r in reqs if r.get("requester_email") == user["email"]]
        data["my_requests"] = my_requests

    return jsonify(data)


# ---------------------------------------------------------------------------
# Donor Registry & Donation APIs
# ---------------------------------------------------------------------------

@app.route("/api/donors", methods=["GET"])
@login_required_api
def api_list_donors(user: dict[str, Any]):
    donors = [enrich_donor(d) for d in store.list_items("donors")]
    blood_group = (request.args.get("blood_group") or "").strip().upper()
    city = (request.args.get("city") or "").strip().lower()
    status = (request.args.get("status") or "").strip().lower()
    eligible_only = request.args.get("eligible") == "true"
    search = (request.args.get("search") or "").strip().lower()

    if blood_group in BLOOD_GROUPS:
        donors = [d for d in donors if d.get("blood_group") == blood_group]
    if city:
        donors = [d for d in donors if city in (d.get("city") or "").lower()]
    if status in DONOR_STATUSES:
        donors = [d for d in donors if d.get("availability_status") == status]
    if eligible_only:
        donors = [d for d in donors if d["eligibility"]["eligible"]]
    if search:
        donors = [
            d for d in donors
            if search in (d.get("full_name") or "").lower()
            or search in (d.get("donor_id") or "").lower()
            or search in (d.get("city") or "").lower()
            or search in (d.get("blood_group") or "").lower()
        ]

    # Hide sensitive donor contact info from other non-admin users except own profile
    if user["role"] != "admin":
        masked = []
        for d in donors:
            copy = dict(d)
            if copy.get("user_email") != user["email"] and copy.get("email") != user["email"]:
                copy["phone"] = "Protected (Admin Dispatch)"
                copy["address"] = copy.get("city", "")
                copy["email"] = "Protected"
            masked.append(copy)
        donors = masked

    donors.sort(key=lambda x: x.get("updated_at", ""), reverse=True)
    return jsonify({"donors": donors, "count": len(donors)})


@app.route("/api/donors", methods=["POST"])
@login_required_api
def api_create_donor(user: dict[str, Any]):
    payload = request.get_json(silent=True) or {}
    if user["role"] not in ("admin", "donor"):
        return jsonify({"error": "Only administrators or donors can add donor profiles."}), 403

    full_name = (payload.get("full_name") or "").strip()
    blood_group = (payload.get("blood_group") or "").strip().upper()
    email = (payload.get("email") or user["email"]).strip().lower()
    phone = (payload.get("phone") or "").strip()
    city = (payload.get("city") or "").strip()

    if len(full_name) < 2:
        return jsonify({"error": "Donor full name is required."}), 400
    if blood_group not in BLOOD_GROUPS:
        return jsonify({"error": "Invalid blood group."}), 400
    if not is_valid_email(email):
        return jsonify({"error": "Valid email is required."}), 400
    if not phone or not city:
        return jsonify({"error": "Phone number and city are required."}), 400

    try:
        age = int(payload.get("age", 25))
        weight_kg = float(payload.get("weight_kg", 60))
    except (ValueError, TypeError):
        return jsonify({"error": "Age and weight must be valid numbers."}), 400

    if age < 18 or age > 65:
        return jsonify({"error": "Donor age must be between 18 and 65."}), 400
    if weight_kg < 50:
        return jsonify({"error": "Donor weight must be at least 50 kg."}), 400

    availability_status = (payload.get("availability_status") or "available").strip().lower()
    if availability_status not in DONOR_STATUSES:
        availability_status = "available"

    donor = {
        "donor_id": make_id("DNR"),
        "user_email": user["email"] if user["role"] == "donor" else email,
        "full_name": full_name,
        "blood_group": blood_group,
        "age": age,
        "weight_kg": weight_kg,
        "phone": phone,
        "email": email,
        "city": city,
        "address": (payload.get("address") or city).strip(),
        "last_donation_date": (payload.get("last_donation_date") or "").strip(),
        "total_donations": max(0, int(payload.get("total_donations") or 0)),
        "availability_status": availability_status,
        "verified": bool(payload.get("verified", False)) if user["role"] == "admin" else False,
        "medical_notes": (payload.get("medical_notes") or "").strip(),
        "created_at": iso_now(),
        "updated_at": iso_now(),
    }
    store.put_item("donors", donor)
    return jsonify({"message": "Donor record created.", "donor": enrich_donor(donor)}), 201


@app.route("/api/donors/<donor_id>", methods=["PUT"])
@login_required_api
def api_update_donor(user: dict[str, Any], donor_id: str):
    donor = store.get_item("donors", donor_id)
    if not donor:
        return jsonify({"error": "Donor not found."}), 404

    is_owner = donor.get("user_email") == user["email"] or donor.get("email") == user["email"]
    if user["role"] != "admin" and not is_owner:
        return jsonify({"error": "Forbidden: you can only update your own donor profile."}), 403

    payload = request.get_json(silent=True) or {}
    for field in ("full_name", "phone", "city", "address", "last_donation_date", "medical_notes"):
        if field in payload and payload[field] is not None:
            donor[field] = str(payload[field]).strip()
    if "blood_group" in payload:
        bg = str(payload["blood_group"]).strip().upper()
        if bg not in BLOOD_GROUPS:
            return jsonify({"error": "Invalid blood group."}), 400
        donor["blood_group"] = bg
    if "age" in payload:
        age = int(payload["age"])
        if age < 18 or age > 65:
            return jsonify({"error": "Age must be between 18 and 65."}), 400
        donor["age"] = age
    if "weight_kg" in payload:
        wt = float(payload["weight_kg"])
        if wt < 50:
            return jsonify({"error": "Weight must be at least 50 kg."}), 400
        donor["weight_kg"] = wt
    if "availability_status" in payload:
        st = str(payload["availability_status"]).strip().lower()
        if st in DONOR_STATUSES:
            donor["availability_status"] = st
    if user["role"] == "admin":
        if "verified" in payload:
            donor["verified"] = bool(payload["verified"])
        if "total_donations" in payload:
            donor["total_donations"] = max(0, int(payload["total_donations"]))

    donor["updated_at"] = iso_now()
    store.put_item("donors", donor)
    return jsonify({"message": "Donor updated.", "donor": enrich_donor(donor)})


@app.route("/api/donors/<donor_id>", methods=["DELETE"])
@role_required_api("admin")
def api_delete_donor(_user: dict[str, Any], donor_id: str):
    if not store.delete_item("donors", donor_id):
        return jsonify({"error": "Donor not found."}), 404
    return jsonify({"message": "Donor deleted."})


@app.route("/api/donors/<donor_id>/verify", methods=["POST"])
@role_required_api("admin")
def api_verify_donor(_user: dict[str, Any], donor_id: str):
    donor = store.get_item("donors", donor_id)
    if not donor:
        return jsonify({"error": "Donor not found."}), 404
    payload = request.get_json(silent=True) or {}
    donor["verified"] = bool(payload.get("verified", True))
    donor["updated_at"] = iso_now()
    store.put_item("donors", donor)
    if donor["verified"]:
        store.publish_notification(
            event_type="DONOR_VERIFIED",
            subject=f"Donor Verified: {donor['full_name']} ({donor['blood_group']})",
            message=f"Your BloodBridge donor profile ({donor['donor_id']}) is now verified and active for emergency appeals.",
            target_blood_group=donor["blood_group"],
            urgency="standard",
            recipient_email=donor["email"],
        )
    return jsonify({"message": "Verification status updated.", "donor": enrich_donor(donor)})


@app.route("/api/donations", methods=["GET"])
@login_required_api
def api_list_donations(user: dict[str, Any]):
    donations = store.list_items("donations")
    if user["role"] == "donor":
        donors = store.list_items("donors")
        my_ids = {d["donor_id"] for d in donors if d.get("user_email") == user["email"] or d.get("email") == user["email"]}
        donations = [dn for dn in donations if dn.get("donor_id") in my_ids]
    donations.sort(key=lambda x: x.get("donation_date", ""), reverse=True)
    return jsonify({"donations": donations})


@app.route("/api/donations", methods=["POST"])
@login_required_api
def api_create_donation(user: dict[str, Any]):
    if user["role"] not in ("admin", "donor"):
        return jsonify({"error": "Only donors or administrators can log donations."}), 403
    payload = request.get_json(silent=True) or {}
    donor_id = (payload.get("donor_id") or "").strip()

    if not donor_id and user["role"] == "donor":
        donors = store.list_items("donors")
        match = next((d for d in donors if d.get("user_email") == user["email"] or d.get("email") == user["email"]), None)
        if match:
            donor_id = match["donor_id"]

    donor = store.get_item("donors", donor_id)
    if not donor:
        return jsonify({"error": "Valid donor profile not found."}), 404

    if user["role"] == "donor" and donor.get("user_email") != user["email"] and donor.get("email") != user["email"]:
        return jsonify({"error": "Forbidden: you can only schedule donations for your own profile."}), 403

    component = (payload.get("component") or "Whole Blood").strip()
    if component not in COMPONENTS:
        return jsonify({"error": "Invalid blood component."}), 400

    donation_date = (payload.get("donation_date") or date_offset(0)).strip()
    status = (payload.get("status") or "scheduled").strip().lower()
    if user["role"] != "admin":
        status = "scheduled"
    if status not in DONATION_STATUSES:
        status = "scheduled"

    units_ml = max(200, min(600, int(payload.get("units_ml") or 450)))
    donation = {
        "donation_id": make_id("DON"),
        "donor_id": donor["donor_id"],
        "donor_name": donor["full_name"],
        "blood_group": donor["blood_group"],
        "component": component,
        "units_ml": units_ml,
        "donation_date": donation_date,
        "center_name": (payload.get("center_name") or "BloodBridge Central Command Bank").strip(),
        "city": (payload.get("city") or donor.get("city") or "Bengaluru").strip(),
        "status": status,
        "notes": (payload.get("notes") or "").strip(),
        "created_at": iso_now(),
    }
    store.put_item("donations", donation)

    created_unit = None
    if status == "completed":
        donor["last_donation_date"] = donation_date
        donor["total_donations"] = int(donor.get("total_donations") or 0) + 1
        donor["updated_at"] = iso_now()
        store.put_item("donors", donor)
        if payload.get("add_to_inventory", True):
            shelf_days = COMPONENT_SHELF_LIFE_DAYS.get(component, 35)
            created_unit = {
                "unit_id": make_id("INV"),
                "blood_group": donor["blood_group"],
                "component": component,
                "units": 1,
                "volume_ml": units_ml,
                "collection_date": donation_date,
                "expiry_date": (parse_date(donation_date) or utc_now()).__add__(timedelta(days=shelf_days)).strftime("%Y-%m-%d"),
                "storage_location": donation["center_name"],
                "donor_id": donor["donor_id"],
                "status": "available",
                "batch_number": f"BB-{donor['blood_group'].replace('+', 'P').replace('-', 'N')}-{uuid.uuid4().hex[:4].upper()}",
                "updated_at": iso_now(),
            }
            store.put_item("inventory", created_unit)

    store.publish_notification(
        event_type="DONATION_RECORDED" if status == "completed" else "DONOR_PLEDGE_CONFIRMED",
        subject=f"Donation {status.title()}: {donor['full_name']} ({donor['blood_group']})",
        message=(
            f"Donation {donation['donation_id']} ({component}, {units_ml} mL) for {donor['full_name']} "
            f"is {status} at {donation['center_name']} on {donation_date}."
        ),
        target_blood_group=donor["blood_group"],
        urgency="standard",
        recipient_email=donor["email"],
    )

    return jsonify({
        "message": f"Donation {status} successfully.",
        "donation": donation,
        "inventory_unit": created_unit,
    }), 201


# ---------------------------------------------------------------------------
# Blood Inventory APIs
# ---------------------------------------------------------------------------

@app.route("/api/inventory", methods=["GET"])
def api_list_inventory():
    items = [enrich_inventory_item(i) for i in store.list_items("inventory")]
    blood_group = (request.args.get("blood_group") or "").strip().upper()
    component = (request.args.get("component") or "").strip()
    status = (request.args.get("status") or "").strip().lower()
    expiring = request.args.get("expiring") == "true"

    if blood_group in BLOOD_GROUPS:
        items = [i for i in items if i.get("blood_group") == blood_group]
    if component in COMPONENTS:
        items = [i for i in items if i.get("component") == component]
    if status in INVENTORY_STATUSES:
        items = [i for i in items if i.get("status") == status]
    if expiring:
        items = [i for i in items if i.get("expiring_soon") and i.get("status") == "available"]

    items.sort(key=lambda x: x.get("expiry_date") or "9999-12-31")
    return jsonify({
        "inventory": items,
        "summary": compute_inventory_summary(),
    })


@app.route("/api/inventory/summary", methods=["GET"])
def api_inventory_summary():
    return jsonify(compute_inventory_summary())


@app.route("/api/inventory/compatibility", methods=["GET"])
def api_compatibility_matrix():
    return jsonify({
        "blood_groups": BLOOD_GROUPS,
        "donates_to": DONATES_TO,
        "can_receive_from": CAN_RECEIVE_FROM,
    })


@app.route("/api/inventory", methods=["POST"])
@role_required_api("admin")
def api_create_inventory(_user: dict[str, Any]):
    payload = request.get_json(silent=True) or {}
    blood_group = (payload.get("blood_group") or "").strip().upper()
    component = (payload.get("component") or "Whole Blood").strip()
    storage_location = (payload.get("storage_location") or "").strip()

    if blood_group not in BLOOD_GROUPS:
        return jsonify({"error": "Invalid blood group."}), 400
    if component not in COMPONENTS:
        return jsonify({"error": "Invalid component."}), 400
    if not storage_location:
        return jsonify({"error": "Storage location is required."}), 400

    try:
        units = int(payload.get("units", 1))
        volume_ml = int(payload.get("volume_ml", units * 450))
    except (ValueError, TypeError):
        return jsonify({"error": "Units and volume must be integers."}), 400

    if units < 1 or units > 500:
        return jsonify({"error": "Units must be between 1 and 500."}), 400

    collection_date = (payload.get("collection_date") or date_offset(0)).strip()
    default_expiry = (parse_date(collection_date) or utc_now()) + timedelta(days=COMPONENT_SHELF_LIFE_DAYS.get(component, 35))
    expiry_date = (payload.get("expiry_date") or default_expiry.strftime("%Y-%m-%d")).strip()

    status = (payload.get("status") or "available").strip().lower()
    if status not in INVENTORY_STATUSES:
        status = "available"

    unit = {
        "unit_id": make_id("INV"),
        "blood_group": blood_group,
        "component": component,
        "units": units,
        "volume_ml": max(50, volume_ml),
        "collection_date": collection_date,
        "expiry_date": expiry_date,
        "storage_location": storage_location,
        "donor_id": (payload.get("donor_id") or "").strip(),
        "status": status,
        "batch_number": (payload.get("batch_number") or f"BB-{blood_group.replace('+','P').replace('-','N')}-{uuid.uuid4().hex[:4].upper()}").strip(),
        "updated_at": iso_now(),
    }
    store.put_item("inventory", unit)
    return jsonify({"message": "Inventory batch added.", "unit": enrich_inventory_item(unit)}), 201


@app.route("/api/inventory/<unit_id>", methods=["PUT"])
@role_required_api("admin")
def api_update_inventory(_user: dict[str, Any], unit_id: str):
    unit = store.get_item("inventory", unit_id)
    if not unit:
        return jsonify({"error": "Inventory unit not found."}), 404

    payload = request.get_json(silent=True) or {}
    if "blood_group" in payload:
        bg = str(payload["blood_group"]).strip().upper()
        if bg not in BLOOD_GROUPS:
            return jsonify({"error": "Invalid blood group."}), 400
        unit["blood_group"] = bg
    if "component" in payload and payload["component"] in COMPONENTS:
        unit["component"] = payload["component"]
    if "units" in payload:
        units = int(payload["units"])
        if units < 0 or units > 500:
            return jsonify({"error": "Units must be between 0 and 500."}), 400
        unit["units"] = units
    if "volume_ml" in payload:
        unit["volume_ml"] = max(0, int(payload["volume_ml"]))
    if "status" in payload:
        st = str(payload["status"]).strip().lower()
        if st not in INVENTORY_STATUSES:
            return jsonify({"error": "Invalid inventory status."}), 400
        unit["status"] = st
    for field in ("storage_location", "collection_date", "expiry_date", "batch_number", "donor_id"):
        if field in payload and payload[field] is not None:
            unit[field] = str(payload[field]).strip()

    unit["updated_at"] = iso_now()
    store.put_item("inventory", unit)
    alert = maybe_trigger_low_stock_alert(unit["blood_group"])
    return jsonify({
        "message": "Inventory unit updated.",
        "unit": enrich_inventory_item(unit),
        "alert_triggered": alert,
    })


@app.route("/api/inventory/<unit_id>", methods=["DELETE"])
@role_required_api("admin")
def api_delete_inventory(_user: dict[str, Any], unit_id: str):
    unit = store.get_item("inventory", unit_id)
    if not unit:
        return jsonify({"error": "Inventory unit not found."}), 404
    store.delete_item("inventory", unit_id)
    return jsonify({"message": "Inventory unit deleted."})


# ---------------------------------------------------------------------------
# Blood Requests & Smart Matching APIs
# ---------------------------------------------------------------------------

@app.route("/api/requests", methods=["GET"])
@login_required_api
def api_list_requests(user: dict[str, Any]):
    reqs = store.list_items("requests")
    role = user.get("role")
    if role == "recipient":
        reqs = [r for r in reqs if r.get("requester_email") == user["email"]]
    elif role == "donor":
        donors = store.list_items("donors")
        my_donor = next((d for d in donors if d.get("user_email") == user["email"] or d.get("email") == user["email"]), None)
        my_group = my_donor["blood_group"] if my_donor else user.get("blood_group", "O+")
        compatible = DONATES_TO.get(my_group, [my_group])
        reqs = [r for r in reqs if r.get("status") in ("pending", "approved") and r.get("blood_group") in compatible]

    status = (request.args.get("status") or "").strip().lower()
    urgency = (request.args.get("urgency") or "").strip().lower()
    blood_group = (request.args.get("blood_group") or "").strip().upper()

    if status in REQUEST_STATUSES:
        reqs = [r for r in reqs if r.get("status") == status]
    if urgency in URGENCY_LEVELS:
        reqs = [r for r in reqs if r.get("urgency") == urgency]
    if blood_group in BLOOD_GROUPS:
        reqs = [r for r in reqs if r.get("blood_group") == blood_group]

    urgency_rank = {"critical": 0, "urgent": 1, "standard": 2}
    reqs.sort(key=lambda x: (
        0 if x.get("status") in ("pending", "approved") else 1,
        urgency_rank.get(x.get("urgency", "standard"), 9),
        x.get("created_at", ""),
    ))
    return jsonify({"requests": reqs, "count": len(reqs)})


@app.route("/api/requests", methods=["POST"])
@login_required_api
def api_create_request(user: dict[str, Any]):
    if user["role"] not in ("admin", "recipient"):
        return jsonify({"error": "Only recipients/hospitals or administrators can create blood requests."}), 403

    payload = request.get_json(silent=True) or {}
    patient_name = (payload.get("patient_name") or "").strip()
    hospital_name = (payload.get("hospital_name") or user.get("organization") or "").strip()
    city = (payload.get("city") or user.get("city") or "").strip()
    blood_group = (payload.get("blood_group") or "").strip().upper()
    component = (payload.get("component") or "Whole Blood").strip()
    urgency = (payload.get("urgency") or "standard").strip().lower()
    contact_phone = (payload.get("contact_phone") or user.get("phone") or "").strip()
    required_by = (payload.get("required_by") or date_offset(0)).strip()

    if len(patient_name) < 2:
        return jsonify({"error": "Patient name is required."}), 400
    if not hospital_name or not city:
        return jsonify({"error": "Hospital name and city are required."}), 400
    if blood_group not in BLOOD_GROUPS:
        return jsonify({"error": "Invalid blood group."}), 400
    if component not in COMPONENTS:
        return jsonify({"error": "Invalid component."}), 400
    if urgency not in URGENCY_LEVELS:
        urgency = "standard"

    try:
        units_requested = int(payload.get("units_requested", 1))
    except (ValueError, TypeError):
        return jsonify({"error": "Units requested must be an integer."}), 400
    if units_requested < 1 or units_requested > 50:
        return jsonify({"error": "Units requested must be between 1 and 50."}), 400

    req_doc = {
        "request_id": make_id("REQ"),
        "requester_email": user["email"],
        "patient_name": patient_name,
        "hospital_name": hospital_name,
        "city": city,
        "blood_group": blood_group,
        "component": component,
        "units_requested": units_requested,
        "units_fulfilled": 0,
        "urgency": urgency,
        "contact_phone": contact_phone,
        "required_by": required_by,
        "notes": (payload.get("notes") or "").strip(),
        "status": "pending",
        "matched_unit_ids": [],
        "assigned_donor_ids": [],
        "reviewed_by": "",
        "created_at": iso_now(),
        "updated_at": iso_now(),
    }
    store.put_item("requests", req_doc)

    # Notify via SNS for critical/urgent requests immediately
    notif = None
    if urgency in ("critical", "urgent"):
        notif = store.publish_notification(
            event_type="EMERGENCY_REQUEST_CREATED",
            subject=f"[{urgency.upper()}] {blood_group} {component} Needed — {hospital_name}",
            message=(
                f"Request {req_doc['request_id']} needs {units_requested} unit(s) of {blood_group} {component} "
                f"for {patient_name} at {hospital_name}, {city} (required by {required_by})."
            ),
            target_blood_group=blood_group,
            urgency=urgency,
            recipient_email="all-compatible-donors",
        )
    else:
        notif = store.publish_notification(
            event_type="REQUEST_CREATED",
            subject=f"New Blood Request {req_doc['request_id']} ({blood_group})",
            message=f"{hospital_name} requested {units_requested} unit(s) of {blood_group} {component}.",
            target_blood_group=blood_group,
            urgency="standard",
            recipient_email="admin@bloodbridge.org",
        )

    return jsonify({
        "message": "Blood request submitted successfully.",
        "request": req_doc,
        "notification": notif,
    }), 201


@app.route("/api/requests/<request_id>/matches", methods=["GET"])
@login_required_api
def api_request_matches(user: dict[str, Any], request_id: str):
    req_doc = store.get_item("requests", request_id)
    if not req_doc:
        return jsonify({"error": "Request not found."}), 404
    if user["role"] == "recipient" and req_doc.get("requester_email") != user["email"]:
        return jsonify({"error": "Forbidden."}), 403

    compatible_groups = CAN_RECEIVE_FROM.get(req_doc["blood_group"], [req_doc["blood_group"]])
    inventory = [enrich_inventory_item(i) for i in store.list_items("inventory")]
    compatible_units = [
        i for i in inventory
        if i.get("status") == "available"
        and not i["is_expired"]
        and i.get("blood_group") in compatible_groups
        and (i.get("component") == req_doc["component"] or req_doc["component"] == "Whole Blood")
    ]
    # Sort exact match first, then soonest expiry (FIFO)
    compatible_units.sort(key=lambda x: (
        0 if x.get("blood_group") == req_doc["blood_group"] else 1,
        x.get("expiry_date") or "9999-12-31",
    ))

    donors = [enrich_donor(d) for d in store.list_items("donors")]
    compatible_donors = [
        d for d in donors
        if d.get("blood_group") in compatible_groups and d["eligibility"]["eligible"]
    ]
    compatible_donors.sort(key=lambda x: (
        0 if x.get("city", "").lower() == req_doc.get("city", "").lower() else 1,
        0 if x.get("blood_group") == req_doc["blood_group"] else 1,
    ))

    if user["role"] != "admin":
        compatible_donors = [
            {"donor_id": d["donor_id"], "full_name": d["full_name"], "blood_group": d["blood_group"], "city": d["city"], "verified": d["verified"]}
            for d in compatible_donors
        ]

    return jsonify({
        "request_id": request_id,
        "target_blood_group": req_doc["blood_group"],
        "compatible_groups": compatible_groups,
        "compatible_units": compatible_units,
        "compatible_donors": compatible_donors,
    })


@app.route("/api/requests/<request_id>/action", methods=["POST"])
@login_required_api
def api_request_action(user: dict[str, Any], request_id: str):
    req_doc = store.get_item("requests", request_id)
    if not req_doc:
        return jsonify({"error": "Request not found."}), 404

    payload = request.get_json(silent=True) or {}
    action = (payload.get("action") or "").strip().lower()

    # Donor volunteering to help fulfill an emergency request
    if action == "volunteer":
        if user["role"] != "donor":
            return jsonify({"error": "Only donor accounts can volunteer for appeals."}), 403
        donors = store.list_items("donors")
        my_donor = next((d for d in donors if d.get("user_email") == user["email"] or d.get("email") == user["email"]), None)
        if not my_donor:
            return jsonify({"error": "Please complete your donor profile first."}), 400
        assigned = list(req_doc.get("assigned_donor_ids") or [])
        if my_donor["donor_id"] not in assigned:
            assigned.append(my_donor["donor_id"])
            req_doc["assigned_donor_ids"] = assigned
            req_doc["updated_at"] = iso_now()
            store.put_item("requests", req_doc)
            store.publish_notification(
                event_type="DONOR_VOLUNTEERED",
                subject=f"Donor Responded to {request_id}: {my_donor['full_name']} ({my_donor['blood_group']})",
                message=(
                    f"Verified donor {my_donor['full_name']} ({my_donor['blood_group']}, {my_donor['city']}) "
                    f"volunteered to assist request {request_id} at {req_doc['hospital_name']}."
                ),
                target_blood_group=req_doc["blood_group"],
                urgency=req_doc["urgency"],
                recipient_email=req_doc["requester_email"],
            )
        return jsonify({"message": "Thank you! You have been linked to this emergency request.", "request": req_doc})

    # Recipient cancelling own pending request
    if action == "cancel":
        if user["role"] != "admin" and req_doc.get("requester_email") != user["email"]:
            return jsonify({"error": "Forbidden."}), 403
        if req_doc.get("status") not in ("pending", "approved"):
            return jsonify({"error": "Only pending or approved requests can be cancelled."}), 400
        req_doc["status"] = "cancelled"
        req_doc["updated_at"] = iso_now()
        store.put_item("requests", req_doc)
        return jsonify({"message": "Request cancelled.", "request": req_doc})

    # Admin actions
    if user["role"] != "admin":
        return jsonify({"error": "Admin privileges required for this workflow action."}), 403

    if action == "approve":
        if req_doc["status"] != "pending":
            return jsonify({"error": "Only pending requests can be approved."}), 400
        req_doc["status"] = "approved"
        req_doc["reviewed_by"] = user["email"]
        unit_id = (payload.get("unit_id") or "").strip()
        if unit_id:
            unit = store.get_item("inventory", unit_id)
            if unit and unit.get("status") == "available":
                matched = list(req_doc.get("matched_unit_ids") or [])
                if unit_id not in matched:
                    matched.append(unit_id)
                req_doc["matched_unit_ids"] = matched
        req_doc["updated_at"] = iso_now()
        store.put_item("requests", req_doc)
        notif = store.publish_notification(
            event_type="REQUEST_APPROVED",
            subject=f"Request Approved: {request_id} ({req_doc['blood_group']})",
            message=f"Your request for {req_doc['units_requested']} unit(s) of {req_doc['blood_group']} {req_doc['component']} has been approved by BloodBridge.",
            target_blood_group=req_doc["blood_group"],
            urgency=req_doc["urgency"],
            recipient_email=req_doc["requester_email"],
        )
        return jsonify({"message": "Request approved.", "request": req_doc, "notification": notif})

    if action == "fulfill":
        if req_doc["status"] not in ("pending", "approved"):
            return jsonify({"error": "Request is already closed."}), 400

        selected_unit_id = (payload.get("unit_id") or "").strip()
        matched_ids = list(req_doc.get("matched_unit_ids") or [])
        needed = int(req_doc["units_requested"]) - int(req_doc.get("units_fulfilled") or 0)
        deducted_from: str | None = None

        if selected_unit_id:
            unit = store.get_item("inventory", selected_unit_id)
            if not unit or unit.get("status") != "available":
                return jsonify({"error": "Selected inventory batch is not available."}), 400
            avail_units = int(unit.get("units") or 0)
            used = min(avail_units, max(1, needed))
            remaining = avail_units - used
            unit["units"] = remaining
            if remaining == 0:
                unit["status"] = "dispatched"
            unit["updated_at"] = iso_now()
            store.put_item("inventory", unit)
            if selected_unit_id not in matched_ids:
                matched_ids.append(selected_unit_id)
            req_doc["units_fulfilled"] = int(req_doc.get("units_fulfilled") or 0) + used
            deducted_from = unit["blood_group"]
        else:
            req_doc["units_fulfilled"] = req_doc["units_requested"]

        req_doc["matched_unit_ids"] = matched_ids
        req_doc["status"] = "fulfilled"
        req_doc["reviewed_by"] = user["email"]
        req_doc["updated_at"] = iso_now()
        store.put_item("requests", req_doc)

        notif = store.publish_notification(
            event_type="REQUEST_FULFILLED",
            subject=f"Request Fulfilled: {request_id} — {req_doc['hospital_name']}",
            message=(
                f"Request {request_id} for {req_doc['patient_name']} ({req_doc['blood_group']} {req_doc['component']}) "
                f"has been fulfilled and dispatched."
            ),
            target_blood_group=req_doc["blood_group"],
            urgency="standard",
            recipient_email=req_doc["requester_email"],
        )
        stock_alert = maybe_trigger_low_stock_alert(deducted_from) if deducted_from else None
        return jsonify({
            "message": "Request fulfilled and inventory updated.",
            "request": req_doc,
            "notification": notif,
            "low_stock_alert": stock_alert,
        })

    if action == "reject":
        if req_doc["status"] not in ("pending", "approved"):
            return jsonify({"error": "Only open requests can be rejected."}), 400
        req_doc["status"] = "rejected"
        req_doc["reviewed_by"] = user["email"]
        reason = (payload.get("reason") or "Unable to fulfill with current allocation.").strip()
        req_doc["notes"] = f"{req_doc.get('notes', '')} [Rejection reason: {reason}]".strip()
        req_doc["updated_at"] = iso_now()
        store.put_item("requests", req_doc)
        notif = store.publish_notification(
            event_type="REQUEST_REJECTED",
            subject=f"Request Update: {request_id} Could Not Be Fulfilled",
            message=f"Request {request_id} ({req_doc['blood_group']}) was marked rejected. Reason: {reason}",
            target_blood_group=req_doc["blood_group"],
            urgency="urgent",
            recipient_email=req_doc["requester_email"],
        )
        return jsonify({"message": "Request rejected.", "request": req_doc, "notification": notif})

    return jsonify({"error": f"Unsupported action '{action}'."}), 400


@app.route("/api/requests/<request_id>", methods=["DELETE"])
@role_required_api("admin")
def api_delete_request(_user: dict[str, Any], request_id: str):
    if not store.delete_item("requests", request_id):
        return jsonify({"error": "Request not found."}), 404
    return jsonify({"message": "Request deleted."})


# ---------------------------------------------------------------------------
# Notifications (Amazon SNS / Local Simulation) APIs
# ---------------------------------------------------------------------------

@app.route("/api/notifications", methods=["GET"])
@login_required_api
def api_list_notifications(user: dict[str, Any]):
    items = store.list_items("notifications")
    if user["role"] != "admin":
        items = [
            n for n in items
            if n.get("recipient_email") in ("all", "all-compatible-donors", user["email"])
            or (user["role"] == "donor" and n.get("event_type") in ("EMERGENCY_REQUEST_CREATED", "EMERGENCY_DONOR_APPEAL"))
        ]
    items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    return jsonify({
        "notifications": items,
        "count": len(items),
        "channel_mode": "sns" if (store.mode == "aws" and SNS_TOPIC_ARN) else "local_simulated",
        "sns_topic_arn": SNS_TOPIC_ARN or "local://simulated-bloodbridge-alerts",
    })


@app.route("/api/notifications/alert", methods=["POST"])
@role_required_api("admin")
def api_dispatch_alert(_user: dict[str, Any]):
    payload = request.get_json(silent=True) or {}
    subject = (payload.get("subject") or "").strip()
    message = (payload.get("message") or "").strip()
    target_blood_group = (payload.get("target_blood_group") or "ALL").strip().upper()
    urgency = (payload.get("urgency") or "urgent").strip().lower()

    if len(subject) < 4 or len(message) < 10:
        return jsonify({"error": "Subject and detailed alert message are required."}), 400
    if target_blood_group != "ALL" and target_blood_group not in BLOOD_GROUPS:
        return jsonify({"error": "Target blood group must be ALL or a valid blood group."}), 400
    if urgency not in URGENCY_LEVELS:
        urgency = "urgent"

    record = store.publish_notification(
        event_type="EMERGENCY_DONOR_APPEAL",
        subject=subject,
        message=message,
        target_blood_group=target_blood_group,
        urgency=urgency,
        recipient_email="all-compatible-donors",
    )
    return jsonify({"message": "Alert dispatched successfully.", "notification": record}), 201


@app.route("/api/notifications/check-alerts", methods=["POST"])
@role_required_api("admin")
def api_check_system_alerts(_user: dict[str, Any]):
    summary = compute_inventory_summary()
    generated: list[dict[str, Any]] = []

    if summary["low_stock_groups"]:
        details = ", ".join(
            f"{bg} ({summary['by_group'][bg]['available_units']}u)"
            for bg in summary["low_stock_groups"]
        )
        generated.append(
            store.publish_notification(
                event_type="LOW_INVENTORY_ALERT",
                subject=f"[INVENTORY SCAN] {len(summary['low_stock_groups'])} Blood Groups Below Threshold",
                message=f"Low/critical inventory detected (threshold {LOW_STOCK_THRESHOLD} units): {details}.",
                target_blood_group="ALL",
                urgency="urgent",
                recipient_email="admin@bloodbridge.org",
            )
        )

    if summary["expiring_batches"]:
        batches = ", ".join(
            f"{b['batch_number']} ({b['blood_group']} {b['component']}, {b['days_to_expiry']}d)"
            for b in summary["expiring_batches"][:6]
        )
        generated.append(
            store.publish_notification(
                event_type="EXPIRY_WARNING",
                subject=f"[EXPIRY SCAN] {len(summary['expiring_batches'])} Batches Expiring Soon",
                message=f"Prioritize dispatch for expiring units: {batches}.",
                target_blood_group="ALL",
                urgency="urgent",
                recipient_email="admin@bloodbridge.org",
            )
        )

    return jsonify({
        "message": f"Health scan completed. {len(generated)} alert(s) published.",
        "alerts_generated": generated,
    })


# ---------------------------------------------------------------------------
# CSV Export API (Admin)
# ---------------------------------------------------------------------------

@app.route("/api/export/<resource>", methods=["GET"])
@role_required_api("admin")
def api_export_csv(_user: dict[str, Any], resource: str):
    if resource not in ("inventory", "donors", "requests"):
        return jsonify({"error": "Invalid export resource."}), 400

    rows = store.list_items(resource)
    output = io.StringIO()
    writer = csv.writer(output)

    if resource == "inventory":
        headers = ["unit_id", "batch_number", "blood_group", "component", "units", "volume_ml", "collection_date", "expiry_date", "storage_location", "status"]
    elif resource == "donors":
        headers = ["donor_id", "full_name", "blood_group", "age", "weight_kg", "phone", "email", "city", "last_donation_date", "total_donations", "availability_status", "verified"]
    else:
        headers = ["request_id", "patient_name", "hospital_name", "city", "blood_group", "component", "units_requested", "units_fulfilled", "urgency", "status", "required_by", "created_at"]

    writer.writerow(headers)
    for row in rows:
        writer.writerow([safe_csv_cell(row.get(h, "")) for h in headers])

    return Response(
        output.getvalue(),
        mimetype="text/csv",
        headers={"Content-Disposition": f"attachment; filename=bloodbridge_{resource}.csv"},
    )


# ---------------------------------------------------------------------------
# Entry Point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "5000"))
    debug = os.environ.get("FLASK_DEBUG", "false").strip().lower() == "true"
    logger.info("Starting BloodBridge on http://127.0.0.1:%d (mode=%s)", port, store.mode)
    app.run(host="0.0.0.0", port=port, debug=debug, threaded=True)
