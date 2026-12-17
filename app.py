"""
TalentAI - Event-Driven Talent Extraction Pipeline
Single-file Flask application integrating Amazon S3, Amazon DynamoDB, and Amazon SNS.
"""

from __future__ import annotations

import csv
import hmac
import io
import json
import logging
import os
import re
import secrets
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from functools import wraps
from typing import Any, Dict, List, Optional, Tuple

import boto3
import click
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError
from docx import Document
from dotenv import load_dotenv
from flask import (
    Flask,
    Response,
    abort,
    flash,
    redirect,
    render_template,
    request,
    send_file,
    session,
    url_for,
)
from PyPDF2 import PdfReader
from werkzeug.exceptions import RequestEntityTooLarge
from werkzeug.security import check_password_hash, generate_password_hash
from werkzeug.utils import secure_filename

# Load environment variables from .env if present (useful for local dev;
# in production on EC2, systemd EnvironmentFile also injects variables).
load_dotenv()

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("talentai")

app = Flask(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
_secret_key = os.environ.get("FLASK_SECRET_KEY", "").strip()
if not _secret_key:
    _secret_key = secrets.token_hex(32)
    logger.warning(
        "FLASK_SECRET_KEY is not set; generated an ephemeral key for this process. "
        "Set FLASK_SECRET_KEY in .env for persistent sessions."
    )

MAX_SINGLE_FILE_BYTES = int(os.environ.get("MAX_UPLOAD_MB", "5")) * 1024 * 1024
app.config["SECRET_KEY"] = _secret_key
app.config["MAX_CONTENT_LENGTH"] = MAX_SINGLE_FILE_BYTES * 5
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["SESSION_COOKIE_SECURE"] = (
    os.environ.get("SESSION_COOKIE_SECURE", "false").strip().lower() == "true"
)

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1").strip() or "us-east-1"
S3_BUCKET_NAME = os.environ.get("S3_BUCKET_NAME", "").strip()
DYNAMODB_USERS_TABLE = os.environ.get("DYNAMODB_USERS_TABLE", "TalentAI_Users").strip()
DYNAMODB_RESUMES_TABLE = os.environ.get("DYNAMODB_RESUMES_TABLE", "TalentAI_Resumes").strip()
DYNAMODB_EVENTS_TABLE = os.environ.get("DYNAMODB_EVENTS_TABLE", "TalentAI_PipelineEvents").strip()
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()
HIGH_SCORE_THRESHOLD = int(os.environ.get("HIGH_SCORE_THRESHOLD", "75"))

ALLOWED_EXTENSIONS = {"pdf", "docx", "txt"}

# ---------------------------------------------------------------------------
# 24-Skill Technical Vocabulary & Regex NLP Definitions
# ---------------------------------------------------------------------------
SKILL_VOCABULARY: List[Tuple[str, str]] = [
    ("Python", r"\bpython\b"),
    ("Java", r"\bjava\b(?!script)"),
    ("JavaScript", r"\b(?:javascript|js)\b"),
    ("TypeScript", r"\b(?:typescript|ts)\b"),
    ("C++", r"(?<![\w])c\+\+(?![\w])"),
    ("SQL", r"\b(?:sql|postgresql|mysql|sqlite|tsql|pl/sql)\b"),
    ("NoSQL", r"\b(?:nosql|dynamodb|mongodb|cassandra|redis)\b"),
    ("AWS", r"\b(?:aws|amazon web services|ec2|s3|lambda|sns)\b"),
    ("Docker", r"\b(?:docker|dockerfile|containers?)\b"),
    ("Kubernetes", r"\b(?:kubernetes|k8s)\b"),
    ("Flask", r"\bflask\b"),
    ("Django", r"\bdjango\b"),
    ("React", r"\b(?:react|reactjs|react\.js)\b"),
    ("Node.js", r"\b(?:node\.js|nodejs|express\.js)\b"),
    ("HTML/CSS", r"\b(?:html5?|css3?|html/css|tailwind)\b"),
    ("Git", r"\b(?:git|github|gitlab)\b"),
    ("Linux", r"\b(?:linux|ubuntu|bash|shell scripting)\b"),
    ("Terraform", r"\bterraform\b"),
    ("CI/CD", r"\b(?:ci/cd|cicd|github actions|jenkins|gitlab ci)\b"),
    ("REST API", r"\b(?:rest\s*apis?|restful|openapi|swagger)\b"),
    ("Machine Learning", r"\b(?:machine learning|ml|scikit-learn|tensorflow|pytorch)\b"),
    ("Pandas", r"\bpandas\b"),
    ("Power BI", r"\b(?:power\s*bi|tableau)\b"),
    ("Agile", r"\b(?:agile|scrum|kanban|jira)\b"),
]

ACTION_VERBS = {
    "achieved", "architected", "automated", "built", "created", "decreased",
    "delivered", "designed", "developed", "drove", "engineered", "enhanced",
    "established", "executed", "generated", "implemented", "improved",
    "increased", "launched", "led", "managed", "migrated", "optimized",
    "orchestrated", "pioneered", "reduced", "refactored", "resolved",
    "scaled", "spearheaded", "streamlined", "transformed",
}

SOFT_SKILL_PATTERNS: Dict[str, str] = {
    "Leadership": r"\b(?:leadership|led a team|mentored|coaching|supervised|managed team)\b",
    "Communication": r"\b(?:communication|presented|stakeholder|documentation|written|verbal)\b",
    "Teamwork": r"\b(?:collaboration|collaborated|cross-functional|teamwork|paired|partnered)\b",
    "Problem Solving": r"\b(?:problem[- ]solving|troubleshoot(?:ing)?|root cause|analytical|debugging)\b",
    "Adaptability": r"\b(?:adaptability|adaptable|fast-paced|flexible|self-starter|quick learner)\b",
    "Ownership": r"\b(?:ownership|initiative|accountability|proactive|end-to-end)\b",
    "Time Management": r"\b(?:time management|prioritized|deadlines|organized|multitasking)\b",
    "Customer Focus": r"\b(?:client-facing|customer focus|user-centric|empathy|requirements gathering)\b",
}

SECTION_PATTERNS: Dict[str, str] = {
    "Summary": r"\b(?:summary|objective|profile|about me)\b",
    "Experience": r"\b(?:experience|employment|work history|career)\b",
    "Education": r"\b(?:education|academic|university|bachelor|master|degree)\b",
    "Skills": r"\b(?:skills|technologies|technical skills|competencies)\b",
}

EMAIL_REGEX = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
PHONE_REGEX = re.compile(
    r"(?<!\d)(?:\+?\d{1,3}[\s.-]?)?(?:\(?\d{3}\)?[\s.-]?\d{3}[\s.-]?\d{4})(?!\d)"
)
METRIC_REGEX = re.compile(
    r"(?:\b\d+(?:\.\d+)?%|\$\s?\d[\d,]*(?:\.\d+)?[kKmMbB]?|\b\d+(?:\+|x)\b|"
    r"\b\d+\s+(?:users|customers|clients|requests|ms|seconds|hours|days|projects|engineers|microservices|endpoints)\b)",
    re.IGNORECASE,
)

# ---------------------------------------------------------------------------
# AWS Client Helpers
# ---------------------------------------------------------------------------
def get_aws_session() -> boto3.session.Session:
    """Create a boto3 session using IAM instance profile or standard AWS credential chain."""
    return boto3.session.Session(region_name=AWS_REGION)


def get_dynamodb_resource():
    return get_aws_session().resource("dynamodb")


def get_s3_client():
    return get_aws_session().client("s3")


def get_sns_client():
    return get_aws_session().client("sns")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def from_decimal(obj: Any) -> Any:
    """Recursively convert DynamoDB Decimal values into int or float for templates/JSON."""
    if isinstance(obj, list):
        return [from_decimal(v) for v in obj]
    if isinstance(obj, dict):
        return {k: from_decimal(v) for k, v in obj.items()}
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    return obj


def dynamodb_query_all(table, **kwargs) -> List[Dict[str, Any]]:
    """Query DynamoDB handling LastEvaluatedKey pagination."""
    items: List[Dict[str, Any]] = []
    response = table.query(**kwargs)
    items.extend(response.get("Items", []))
    while "LastEvaluatedKey" in response:
        kwargs["ExclusiveStartKey"] = response["LastEvaluatedKey"]
        response = table.query(**kwargs)
        items.extend(response.get("Items", []))
    return [from_decimal(item) for item in items]


def dynamodb_scan_all(table, **kwargs) -> List[Dict[str, Any]]:
    """Scan DynamoDB handling LastEvaluatedKey pagination."""
    items: List[Dict[str, Any]] = []
    response = table.scan(**kwargs)
    items.extend(response.get("Items", []))
    while "LastEvaluatedKey" in response:
        kwargs["ExclusiveStartKey"] = response["LastEvaluatedKey"]
        response = table.scan(**kwargs)
        items.extend(response.get("Items", []))
    return [from_decimal(item) for item in items]


# ---------------------------------------------------------------------------
# Security: CSRF, Auth Decorators, CSV Sanitization
# ---------------------------------------------------------------------------
def get_csrf_token() -> str:
    token = session.get("_csrf_token")
    if not token:
        token = secrets.token_urlsafe(32)
        session["_csrf_token"] = token
    return token


@app.context_processor
def inject_template_globals() -> Dict[str, Any]:
    return {
        "csrf_token": get_csrf_token,
        "current_user": {
            "user_id": session.get("user_id"),
            "email": session.get("email"),
            "full_name": session.get("full_name"),
            "role": session.get("role"),
        },
        "skill_vocabulary": [skill for skill, _ in SKILL_VOCABULARY],
        "aws_region": AWS_REGION,
        "high_score_threshold": HIGH_SCORE_THRESHOLD,
    }


def validate_csrf() -> None:
    expected = session.get("_csrf_token", "")
    provided = request.form.get("csrf_token", "")
    if not expected or not provided or not hmac.compare_digest(expected, provided):
        abort(400, description="Invalid or missing CSRF token. Please refresh the page and try again.")


def login_required(view_func):
    @wraps(view_func)
    def wrapped(*args, **kwargs):
        if not session.get("user_id"):
            flash("Please log in to access that page.", "warning")
            return redirect(url_for("login", next=request.path))
        return view_func(*args, **kwargs)

    return wrapped


def admin_required(view_func):
    @wraps(view_func)
    def wrapped(*args, **kwargs):
        if not session.get("user_id"):
            flash("Please log in to access the HR Admin dashboard.", "warning")
            return redirect(url_for("login", next=request.path))
        if session.get("role") != "hr_admin":
            abort(403, description="HR Admin privileges are required to view the full pipeline.")
        return view_func(*args, **kwargs)

    return wrapped


def sanitize_csv_cell(value: Any) -> str:
    """Prevent spreadsheet formula injection when exporting CSV files."""
    text = str(value if value is not None else "")
    if text.startswith(("=", "+", "-", "@", "\t", "\r")):
        return "'" + text
    return text


# ---------------------------------------------------------------------------
# User Data Access Helpers (DynamoDB)
# ---------------------------------------------------------------------------
def get_user_by_email(email: str) -> Optional[Dict[str, Any]]:
    table = get_dynamodb_resource().Table(DYNAMODB_USERS_TABLE)
    items = dynamodb_query_all(
        table,
        IndexName="EmailIndex",
        KeyConditionExpression=Key("email").eq(email.lower().strip()),
        Limit=1,
    )
    return items[0] if items else None


def create_user_record(full_name: str, email: str, password: str, role: str = "user") -> Dict[str, Any]:
    if role not in {"user", "hr_admin"}:
        raise ValueError("Invalid role specified.")
    normalized_email = email.lower().strip()
    if get_user_by_email(normalized_email):
        raise ValueError("An account with this email address already exists.")

    user_item = {
        "user_id": f"usr_{uuid.uuid4().hex[:12]}",
        "email": normalized_email,
        "full_name": full_name.strip(),
        "password_hash": generate_password_hash(password),
        "role": role,
        "created_at": utc_now_iso(),
    }
    table = get_dynamodb_resource().Table(DYNAMODB_USERS_TABLE)
    table.put_item(
        Item=user_item,
        ConditionExpression="attribute_not_exists(user_id)",
    )
    return user_item


# ---------------------------------------------------------------------------
# Resume Validation, Text Extraction, Regex NLP & Dynamic Scoring Engine
# ---------------------------------------------------------------------------
def allowed_file(filename: str) -> bool:
    return "." in filename and filename.rsplit(".", 1)[1].lower() in ALLOWED_EXTENSIONS


def validate_file_signature(ext: str, raw_bytes: bytes) -> Tuple[bool, str]:
    if not raw_bytes:
        return False, "The uploaded file is empty."
    if ext == "pdf":
        if not raw_bytes.lstrip().startswith(b"%PDF"):
            return False, "Invalid PDF signature. Ensure the file is a real PDF document."
    elif ext == "docx":
        if not raw_bytes.startswith(b"PK"):
            return False, "Invalid DOCX archive signature. Ensure the file is a valid .docx file."
    elif ext == "txt":
        if b"\x00" in raw_bytes[:1024]:
            return False, "Invalid plain-text file (binary null bytes detected)."
    return True, ""


def extract_resume_text(ext: str, raw_bytes: bytes) -> str:
    """Extract clean text from PDF, DOCX, or plain-text resumes."""
    if ext == "pdf":
        reader = PdfReader(io.BytesIO(raw_bytes))
        pages_text = []
        for page in reader.pages:
            page_content = page.extract_text() or ""
            if page_content.strip():
                pages_text.append(page_content)
        text = "\n".join(pages_text)
    elif ext == "docx":
        doc = Document(io.BytesIO(raw_bytes))
        paragraphs = [p.text for p in doc.paragraphs if p.text and p.text.strip()]
        table_cells = []
        for table in doc.tables:
            for row in table.rows:
                row_text = " | ".join(cell.text.strip() for cell in row.cells if cell.text.strip())
                if row_text:
                    table_cells.append(row_text)
        text = "\n".join(paragraphs + table_cells)
    elif ext == "txt":
        try:
            text = raw_bytes.decode("utf-8")
        except UnicodeDecodeError:
            text = raw_bytes.decode("latin-1", errors="replace")
    else:
        raise ValueError(f"Unsupported file extension: .{ext}")

    # Normalize excessive whitespace while preserving line breaks for header name heuristics
    lines = [re.sub(r"[ \t]+", " ", ln).strip() for ln in text.splitlines()]
    cleaned = "\n".join(ln for ln in lines if ln)
    return cleaned


def extract_candidate_name(text: str, filename_fallback: str) -> str:
    """Identify candidate name from top resume lines using regex heuristics."""
    skip_words = {
        "resume", "curriculum", "vitae", "cv", "profile", "summary",
        "contact", "experience", "education", "skills", "objective",
    }
    top_lines = [ln.strip() for ln in text.splitlines()[:10] if ln.strip()]
    for line in top_lines:
        if "@" in line or "http" in line.lower() or re.search(r"\d{4,}", line):
            continue
        cleaned = re.sub(r"[^A-Za-z\s.'-]", " ", line).strip()
        words = [w for w in cleaned.split() if len(w) >= 2]
        if 2 <= len(words) <= 4:
            lowered = {w.lower() for w in words}
            if not lowered.intersection(skip_words):
                # Prefer title-cased or uppercase name headers
                if all(w[0].isupper() for w in words if w[0].isalpha()):
                    return " ".join(w.title() for w in words)

    email_match = EMAIL_REGEX.search(text)
    if email_match:
        local_part = email_match.group(0).split("@")[0]
        parts = [p for p in re.split(r"[._-]+", local_part) if p.isalpha() and len(p) > 1]
        if parts:
            return " ".join(p.title() for p in parts[:3])

    stem = os.path.splitext(filename_fallback)[0]
    stem_clean = re.sub(r"[_-]+", " ", stem).strip()
    return stem_clean.title() if stem_clean else "Unknown Candidate"


def parse_resume_entities(text: str, filename_fallback: str) -> Dict[str, Any]:
    """Run regex-based NLP extraction for contact info and 24-skill vocabulary."""
    emails = EMAIL_REGEX.findall(text)
    phones = PHONE_REGEX.findall(text)
    candidate_name = extract_candidate_name(text, filename_fallback)

    matched_skills: List[str] = []
    for canonical_name, pattern in SKILL_VOCABULARY:
        if re.search(pattern, text, re.IGNORECASE):
            matched_skills.append(canonical_name)

    matched_soft_skills: List[str] = []
    for soft_name, pattern in SOFT_SKILL_PATTERNS.items():
        if re.search(pattern, text, re.IGNORECASE):
            matched_soft_skills.append(soft_name)

    matched_sections: List[str] = []
    for sec_name, pattern in SECTION_PATTERNS.items():
        if re.search(pattern, text, re.IGNORECASE):
            matched_sections.append(sec_name)

    return {
        "candidate_name": candidate_name,
        "candidate_email": emails[0] if emails else "Not detected",
        "candidate_phone": phones[0].strip() if phones else "Not detected",
        "skills": matched_skills,
        "soft_skills_detected": matched_soft_skills,
        "sections_detected": matched_sections,
    }


def score_resume(text: str, entities: Dict[str, Any]) -> Dict[str, Any]:
    """
    Dynamic 4-dimension scoring model (0-25 per dimension, 0-100 overall):
      1. Impact (0-25): Action verbs + quantified metrics
      2. Brevity (0-25): Optimal word count & concise line/sentence density
      3. Style (0-25): Essential sections, complete contact info, formatting discipline
      4. Soft Skills (0-25): Leadership, communication, collaboration, ownership signals
    """
    words = re.findall(r"\b[\w'/-]+\b", text)
    word_count = len(words)
    lower_words = [w.lower() for w in words]
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]

    # 1. Impact (0-25)
    action_hits = sum(1 for w in lower_words if w in ACTION_VERBS)
    unique_action_hits = len({w for w in lower_words if w in ACTION_VERBS})
    metric_hits = len(METRIC_REGEX.findall(text))
    impact_raw = min(13, unique_action_hits * 2 + min(3, action_hits // 4)) + min(12, metric_hits * 3)
    impact_score = max(0, min(25, impact_raw))

    # 2. Brevity (0-25)
    if 220 <= word_count <= 650:
        length_pts = 16
    elif 150 <= word_count < 220 or 650 < word_count <= 900:
        length_pts = 12
    elif 80 <= word_count < 150 or 900 < word_count <= 1300:
        length_pts = 7
    else:
        length_pts = 3

    avg_line_words = (word_count / len(lines)) if lines else 0
    if 5 <= avg_line_words <= 18:
        density_pts = 9
    elif 3 <= avg_line_words < 5 or 18 < avg_line_words <= 26:
        density_pts = 6
    else:
        density_pts = 3
    brevity_score = max(0, min(25, length_pts + density_pts))

    # 3. Style (0-25)
    section_pts = min(12, len(entities["sections_detected"]) * 3)
    contact_pts = 0
    if entities["candidate_email"] != "Not detected":
        contact_pts += 3
    if entities["candidate_phone"] != "Not detected":
        contact_pts += 3
    bullet_lines = sum(1 for ln in lines if ln.startswith(("-", "*", "•", "–")))
    bullet_pts = 4 if bullet_lines >= 3 else (2 if bullet_lines >= 1 else 1)
    first_person_count = sum(1 for w in lower_words if w in {"i", "me", "my", "myself"})
    pronoun_pts = 3 if first_person_count <= 2 else (1 if first_person_count <= 5 else 0)
    style_score = max(0, min(25, section_pts + contact_pts + bullet_pts + pronoun_pts))

    # 4. Soft Skills (0-25)
    soft_count = len(entities["soft_skills_detected"])
    soft_skills_score = max(0, min(25, 5 + soft_count * 4)) if soft_count > 0 else 4

    overall_score = impact_score + brevity_score + style_score + soft_skills_score

    # Dynamic recommendations
    recommendations: List[str] = []
    if metric_hits < 2:
        recommendations.append("Add quantified results (%, $, latency, user counts) to boost Impact.")
    if unique_action_hits < 4:
        recommendations.append("Start bullet points with strong action verbs (e.g., Built, Automated, Reduced).")
    if word_count < 180:
        recommendations.append("Expand project and experience details toward 250-600 words for stronger context.")
    elif word_count > 850:
        recommendations.append("Trim verbose paragraphs into concise bullets to improve Brevity.")
    if len(entities["sections_detected"]) < 3:
        recommendations.append("Include clear headings for Summary, Experience, Education, and Skills.")
    if entities["candidate_email"] == "Not detected" or entities["candidate_phone"] == "Not detected":
        recommendations.append("Ensure both a valid email address and phone number appear clearly at the top.")
    if soft_count < 3:
        recommendations.append("Highlight soft skills such as leadership, cross-functional collaboration, and ownership.")
    if not recommendations:
        recommendations.append("Strong, well-balanced resume across impact, brevity, structure, and soft skills.")

    return {
        "overall_score": overall_score,
        "impact_score": impact_score,
        "brevity_score": brevity_score,
        "style_score": style_score,
        "soft_skills_score": soft_skills_score,
        "word_count": word_count,
        "metric_count": metric_hits,
        "action_verb_count": action_hits,
        "recommendations": recommendations,
    }


# ---------------------------------------------------------------------------
# Event-Driven Pipeline Orchestrator (S3 -> Extract -> NLP -> Score -> DynamoDB -> SNS)
# ---------------------------------------------------------------------------
def record_pipeline_event(
    resume_id: str,
    stage: str,
    status: str,
    detail: str,
    actor_user_id: str,
) -> Dict[str, Any]:
    """Persist an immutable pipeline event record in DynamoDB."""
    now = utc_now_iso()
    event_item = {
        "resume_id": resume_id,
        "event_timestamp_id": f"{now}#{uuid.uuid4().hex[:8]}",
        "event_id": f"evt_{uuid.uuid4().hex[:10]}",
        "stage": stage,
        "status": status,
        "detail": detail[:500],
        "actor_user_id": actor_user_id,
        "created_at": now,
    }
    table = get_dynamodb_resource().Table(DYNAMODB_EVENTS_TABLE)
    table.put_item(Item=event_item)
    return event_item


def run_event_driven_pipeline(
    file_storage,
    owner_user: Dict[str, Any],
) -> Tuple[Dict[str, Any], List[str]]:
    """
    Execute the event-driven extraction pipeline for a single uploaded resume.
    Returns (saved_resume_item, warning_messages).
    """
    if not S3_BUCKET_NAME:
        raise RuntimeError("S3_BUCKET_NAME environment variable is not configured.")

    original_filename = secure_filename(file_storage.filename or "")
    if not original_filename or not allowed_file(original_filename):
        raise ValueError("Unsupported file type. Please upload a PDF, DOCX, or TXT resume.")

    ext = original_filename.rsplit(".", 1)[1].lower()
    raw_bytes = file_storage.read()
    if len(raw_bytes) > MAX_SINGLE_FILE_BYTES:
        max_mb = MAX_SINGLE_FILE_BYTES // (1024 * 1024)
        raise ValueError(f"{original_filename} exceeds the {max_mb} MB per-file limit.")
    valid_sig, sig_err = validate_file_signature(ext, raw_bytes)
    if not valid_sig:
        raise ValueError(sig_err)

    resume_id = f"res_{uuid.uuid4().hex[:12]}"
    s3_key = f"resumes/{owner_user['user_id']}/{resume_id}_{original_filename}"
    warnings: List[str] = []

    content_types = {
        "pdf": "application/pdf",
        "docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "txt": "text/plain; charset=utf-8",
    }

    # Event 1: Upload raw artifact to Amazon S3
    s3 = get_s3_client()
    s3.put_object(
        Bucket=S3_BUCKET_NAME,
        Key=s3_key,
        Body=raw_bytes,
        ContentType=content_types[ext],
        ServerSideEncryption="AES256",
        Metadata={
            "resume_id": resume_id,
            "owner_user_id": owner_user["user_id"],
        },
    )
    record_pipeline_event(
        resume_id,
        "S3_OBJECT_STORED",
        "COMPLETED",
        f"Uploaded {original_filename} ({len(raw_bytes)} bytes) to s3://{S3_BUCKET_NAME}/{s3_key}",
        owner_user["user_id"],
    )

    # Event 2: Extract text using PyPDF2 / python-docx / UTF-8
    extracted_text = extract_resume_text(ext, raw_bytes)
    if len(extracted_text.strip()) < 20:
        record_pipeline_event(
            resume_id,
            "TEXT_EXTRACTED",
            "WARNING",
            "Extracted very little text; file may be scanned or image-only PDF.",
            owner_user["user_id"],
        )
        warnings.append(
            "Very little readable text was extracted. Scanned image-only PDFs are not OCR-parsed."
        )
    else:
        record_pipeline_event(
            resume_id,
            "TEXT_EXTRACTED",
            "COMPLETED",
            f"Extracted {len(extracted_text)} characters from .{ext.upper()} resume.",
            owner_user["user_id"],
        )

    # Event 3: Regex NLP entity & 24-skill extraction
    entities = parse_resume_entities(extracted_text, original_filename)
    record_pipeline_event(
        resume_id,
        "NLP_ENTITIES_PARSED",
        "COMPLETED",
        f"Parsed candidate profile and matched {len(entities['skills'])}/24 technical skills.",
        owner_user["user_id"],
    )

    # Event 4: Dynamic 4-dimension scoring
    scores = score_resume(extracted_text, entities)
    now = utc_now_iso()
    pipeline_status = "SCORED"

    resume_item: Dict[str, Any] = {
        "resume_id": resume_id,
        "owner_user_id": owner_user["user_id"],
        "uploaded_by_email": owner_user["email"],
        "uploaded_by_name": owner_user.get("full_name") or owner_user["email"],
        "original_filename": original_filename,
        "file_type": ext.upper(),
        "file_size_bytes": len(raw_bytes),
        "s3_bucket": S3_BUCKET_NAME,
        "s3_key": s3_key,
        "candidate_name": entities["candidate_name"],
        "candidate_email": entities["candidate_email"],
        "candidate_phone": entities["candidate_phone"],
        "skills": entities["skills"],
        "skill_count": len(entities["skills"]),
        "soft_skills_detected": entities["soft_skills_detected"],
        "sections_detected": entities["sections_detected"],
        "overall_score": scores["overall_score"],
        "impact_score": scores["impact_score"],
        "brevity_score": scores["brevity_score"],
        "style_score": scores["style_score"],
        "soft_skills_score": scores["soft_skills_score"],
        "word_count": scores["word_count"],
        "metric_count": scores["metric_count"],
        "action_verb_count": scores["action_verb_count"],
        "recommendations": scores["recommendations"],
        "text_preview": extracted_text[:1200],
        "pipeline_status": pipeline_status,
        "sns_status": "SKIPPED",
        "created_at": now,
        "updated_at": now,
    }

    resumes_table = get_dynamodb_resource().Table(DYNAMODB_RESUMES_TABLE)
    resumes_table.put_item(
        Item=resume_item,
        ConditionExpression="attribute_not_exists(resume_id)",
    )
    record_pipeline_event(
        resume_id,
        "TALENT_SCORED",
        "COMPLETED",
        f"Computed Talent Score {scores['overall_score']}/100 "
        f"(Impact {scores['impact_score']}, Brevity {scores['brevity_score']}, "
        f"Style {scores['style_score']}, Soft Skills {scores['soft_skills_score']}).",
        owner_user["user_id"],
    )

    # Event 5: Publish sanitized summary event to Amazon SNS (fan-out to subscribed HR Admins)
    if SNS_TOPIC_ARN:
        tier = "HIGH_PRIORITY" if scores["overall_score"] >= HIGH_SCORE_THRESHOLD else "STANDARD"
        sns_payload = {
            "event_type": "TALENT_RESUME_SCORED",
            "resume_id": resume_id,
            "tier": tier,
            "overall_score": scores["overall_score"],
            "skill_count": len(entities["skills"]),
            "top_skills": entities["skills"][:6],
            "file_type": ext.upper(),
            "timestamp": now,
        }
        try:
            sns = get_sns_client()
            resp = sns.publish(
                TopicArn=SNS_TOPIC_ARN,
                Subject=f"[TalentAI] Resume Scored ({scores['overall_score']}/100 - {tier})",
                Message=(
                    f"TalentAI Pipeline Event\n"
                    f"Event Type: TALENT_RESUME_SCORED\n"
                    f"Resume ID: {resume_id}\n"
                    f"Score Tier: {tier} ({scores['overall_score']}/100)\n"
                    f"Matched Skills ({len(entities['skills'])}/24): "
                    f"{', '.join(entities['skills']) if entities['skills'] else 'None'}\n"
                    f"Timestamp: {now}\n\n"
                    f"Log in to the TalentAI HR Admin Dashboard to review candidate details.\n\n"
                    f"JSON Summary:\n{json.dumps(sns_payload, indent=2)}"
                ),
                MessageAttributes={
                    "overall_score": {
                        "DataType": "Number",
                        "StringValue": str(scores["overall_score"]),
                    },
                    "tier": {
                        "DataType": "String",
                        "StringValue": tier,
                    },
                },
            )
            msg_id = resp.get("MessageId", "unknown")
            resumes_table.update_item(
                Key={"resume_id": resume_id},
                UpdateExpression="SET sns_status = :s, sns_message_id = :m, updated_at = :u",
                ExpressionAttributeValues={
                    ":s": "PUBLISHED",
                    ":m": msg_id,
                    ":u": utc_now_iso(),
                },
            )
            resume_item["sns_status"] = "PUBLISHED"
            resume_item["sns_message_id"] = msg_id
            record_pipeline_event(
                resume_id,
                "SNS_EVENT_PUBLISHED",
                "COMPLETED",
                f"Published sanitized scoring event to SNS (MessageId: {msg_id}).",
                owner_user["user_id"],
            )
        except (ClientError, BotoCoreError) as exc:
            logger.warning("SNS publish failed for resume %s: %s", resume_id, exc)
            resumes_table.update_item(
                Key={"resume_id": resume_id},
                UpdateExpression="SET sns_status = :s, updated_at = :u",
                ExpressionAttributeValues={":s": "FAILED", ":u": utc_now_iso()},
            )
            resume_item["sns_status"] = "FAILED"
            record_pipeline_event(
                resume_id,
                "SNS_EVENT_PUBLISHED",
                "FAILED",
                "SNS publish failed; check SNS_TOPIC_ARN and IAM sns:Publish permissions.",
                owner_user["user_id"],
            )
            warnings.append(
                "Resume was parsed and saved, but the SNS notification could not be published."
            )
    else:
        record_pipeline_event(
            resume_id,
            "SNS_EVENT_PUBLISHED",
            "SKIPPED",
            "SNS_TOPIC_ARN not set; skipped notification broadcast.",
            owner_user["user_id"],
        )

    return resume_item, warnings


# ---------------------------------------------------------------------------
# Resume Query & Ownership Helpers
# ---------------------------------------------------------------------------
def get_resume_or_404(resume_id: str) -> Dict[str, Any]:
    table = get_dynamodb_resource().Table(DYNAMODB_RESUMES_TABLE)
    resp = table.get_item(Key={"resume_id": resume_id})
    item = resp.get("Item")
    if not item:
        abort(404, description="Resume record not found.")
    return from_decimal(item)


def check_resume_access(resume_item: Dict[str, Any]) -> None:
    if session.get("role") == "hr_admin":
        return
    if resume_item.get("owner_user_id") != session.get("user_id"):
        abort(403, description="You do not have permission to access another user's resume.")


def get_resumes_for_user(user_id: str) -> List[Dict[str, Any]]:
    table = get_dynamodb_resource().Table(DYNAMODB_RESUMES_TABLE)
    items = dynamodb_query_all(
        table,
        IndexName="OwnerIndex",
        KeyConditionExpression=Key("owner_user_id").eq(user_id),
        ScanIndexForward=False,
    )
    items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    return items


def get_all_resumes() -> List[Dict[str, Any]]:
    table = get_dynamodb_resource().Table(DYNAMODB_RESUMES_TABLE)
    items = dynamodb_scan_all(table)
    items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    return items


def get_events_for_resume(resume_id: str) -> List[Dict[str, Any]]:
    table = get_dynamodb_resource().Table(DYNAMODB_EVENTS_TABLE)
    items = dynamodb_query_all(
        table,
        KeyConditionExpression=Key("resume_id").eq(resume_id),
        ScanIndexForward=True,
    )
    return items


# ---------------------------------------------------------------------------
# Error Handlers
# ---------------------------------------------------------------------------
@app.errorhandler(RequestEntityTooLarge)
def handle_file_too_large(_err):
    flash("Uploaded file exceeds the maximum allowed size limit.", "danger")
    return redirect(url_for("upload_resume"))


@app.errorhandler(400)
@app.errorhandler(403)
@app.errorhandler(404)
def handle_http_error(err):
    return (
        render_template(
            "index.html",
            error_code=err.code,
            error_message=err.description,
        ),
        err.code,
    )


# ---------------------------------------------------------------------------
# Web Routes
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    if session.get("user_id"):
        if session.get("role") == "hr_admin":
            return redirect(url_for("admin_dashboard"))
        return redirect(url_for("dashboard"))
    return render_template("index.html")


@app.route("/health")
def health():
    return {
        "status": "ok",
        "service": "TalentAI",
        "region": AWS_REGION,
        "s3_configured": bool(S3_BUCKET_NAME),
        "sns_configured": bool(SNS_TOPIC_ARN),
    }, 200


@app.route("/register", methods=["GET", "POST"])
def register():
    if session.get("user_id"):
        return redirect(url_for("dashboard"))

    if request.method == "POST":
        validate_csrf()
        full_name = request.form.get("full_name", "").strip()
        email = request.form.get("email", "").strip()
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")

        if len(full_name) < 2:
            flash("Please enter your full name (at least 2 characters).", "danger")
            return render_template("register.html", full_name=full_name, email=email)
        if not EMAIL_REGEX.fullmatch(email):
            flash("Please enter a valid email address.", "danger")
            return render_template("register.html", full_name=full_name, email=email)
        if len(password) < 8:
            flash("Password must be at least 8 characters long.", "danger")
            return render_template("register.html", full_name=full_name, email=email)
        if password != confirm_password:
            flash("Passwords do not match.", "danger")
            return render_template("register.html", full_name=full_name, email=email)

        try:
            create_user_record(full_name=full_name, email=email, password=password, role="user")
            flash("Account created successfully! Please log in.", "success")
            return redirect(url_for("login"))
        except ValueError as exc:
            flash(str(exc), "danger")
        except (ClientError, BotoCoreError) as exc:
            logger.error("DynamoDB registration error: %s", exc)
            flash("Unable to create account due to an AWS DynamoDB connection error.", "danger")

    return render_template("register.html")


@app.route("/login", methods=["GET", "POST"])
def login():
    if session.get("user_id"):
        return redirect(url_for("admin_dashboard" if session.get("role") == "hr_admin" else "dashboard"))

    if request.method == "POST":
        validate_csrf()
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")

        if not email or not password:
            flash("Email and password are required.", "danger")
            return render_template("login.html", email=email)

        try:
            user = get_user_by_email(email)
        except (ClientError, BotoCoreError) as exc:
            logger.error("DynamoDB login error: %s", exc)
            flash("Unable to sign in right now. Verify DynamoDB table and IAM permissions.", "danger")
            return render_template("login.html", email=email)

        if not user or not check_password_hash(user["password_hash"], password):
            flash("Invalid email or password.", "danger")
            return render_template("login.html", email=email)

        session.clear()
        session["user_id"] = user["user_id"]
        session["email"] = user["email"]
        session["full_name"] = user.get("full_name", user["email"])
        session["role"] = user.get("role", "user")
        get_csrf_token()

        flash(f"Welcome back, {session['full_name']}!", "success")
        next_url = request.args.get("next", "")
        if next_url.startswith("/") and not next_url.startswith("//"):
            return redirect(next_url)
        if session["role"] == "hr_admin":
            return redirect(url_for("admin_dashboard"))
        return redirect(url_for("dashboard"))

    return render_template("login.html")


@app.route("/logout", methods=["POST"])
@login_required
def logout():
    validate_csrf()
    session.clear()
    flash("You have been logged out.", "info")
    return redirect(url_for("login"))


@app.route("/dashboard")
@login_required
def dashboard():
    try:
        resumes = get_resumes_for_user(session["user_id"])
    except (ClientError, BotoCoreError) as exc:
        logger.error("Failed to query user resumes: %s", exc)
        flash("Could not load your resumes from DynamoDB. Check AWS configuration.", "danger")
        resumes = []

    avg_score = round(sum(r.get("overall_score", 0) for r in resumes) / len(resumes), 1) if resumes else 0
    top_score = max((r.get("overall_score", 0) for r in resumes), default=0)
    return render_template(
        "dashboard.html",
        resumes=resumes,
        avg_score=avg_score,
        top_score=top_score,
    )


@app.route("/upload", methods=["GET", "POST"])
@login_required
def upload_resume():
    if request.method == "POST":
        validate_csrf()
        files = [f for f in request.files.getlist("resume_file") if f and f.filename]
        if not files:
            flash("Please choose one or more PDF, DOCX, or TXT resume files to upload.", "danger")
            return render_template("upload.html")

        owner_user = {
            "user_id": session["user_id"],
            "email": session["email"],
            "full_name": session.get("full_name", session["email"]),
        }

        succeeded: List[Dict[str, Any]] = []
        for file_storage in files:
            display_name = secure_filename(file_storage.filename or "") or "resume"
            try:
                saved_item, warnings = run_event_driven_pipeline(file_storage, owner_user)
                succeeded.append(saved_item)
                for warn in warnings:
                    flash(f"{display_name}: {warn}", "warning")
            except (ValueError, RuntimeError) as exc:
                flash(f"{display_name}: {exc}", "danger")
            except (ClientError, BotoCoreError) as exc:
                logger.error("AWS pipeline execution error for %s: %s", display_name, exc)
                flash(
                    f"{display_name}: AWS pipeline error while storing or indexing the resume. "
                    "Verify S3 bucket, DynamoDB tables, and IAM permissions.",
                    "danger",
                )
            except Exception as exc:
                logger.exception("Unexpected parsing error for %s: %s", display_name, exc)
                flash(
                    f"{display_name}: Could not parse the uploaded resume file. Ensure it is not corrupted or encrypted.",
                    "danger",
                )

        if len(files) == 1 and len(succeeded) == 1:
            saved_item = succeeded[0]
            flash(
                f"Pipeline complete for {saved_item['candidate_name']} — "
                f"Talent Score: {saved_item['overall_score']}/100.",
                "success",
            )
            return redirect(url_for("resume_detail", resume_id=saved_item["resume_id"]))

        if succeeded:
            flash(
                f"Processed {len(succeeded)} of {len(files)} resume(s) successfully.",
                "success",
            )
            if session.get("role") == "hr_admin":
                return redirect(url_for("admin_dashboard"))
            return redirect(url_for("dashboard"))

    return render_template("upload.html")


@app.route("/resumes/<resume_id>")
@login_required
def resume_detail(resume_id: str):
    try:
        resume = get_resume_or_404(resume_id)
        check_resume_access(resume)
        events = get_events_for_resume(resume_id)
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error fetching resume detail %s: %s", resume_id, exc)
        flash("Unable to load resume details from DynamoDB.", "danger")
        return redirect(url_for("dashboard"))

    return render_template("resume_detail.html", resume=resume, events=events)


@app.route("/resumes/<resume_id>/download")
@login_required
def download_resume(resume_id: str):
    try:
        resume = get_resume_or_404(resume_id)
        check_resume_access(resume)
        s3 = get_s3_client()
        obj = s3.get_object(Bucket=resume["s3_bucket"], Key=resume["s3_key"])
        data = obj["Body"].read()
        return send_file(
            io.BytesIO(data),
            as_attachment=True,
            download_name=resume.get("original_filename", f"{resume_id}.bin"),
            mimetype=obj.get("ContentType", "application/octet-stream"),
        )
    except (ClientError, BotoCoreError) as exc:
        logger.error("Failed S3 download for %s: %s", resume_id, exc)
        flash("Unable to retrieve the original resume from Amazon S3.", "danger")
        return redirect(url_for("resume_detail", resume_id=resume_id))


@app.route("/resumes/<resume_id>/delete", methods=["POST"])
@login_required
def delete_resume(resume_id: str):
    validate_csrf()
    try:
        resume = get_resume_or_404(resume_id)
        check_resume_access(resume)

        # Delete S3 object first
        if resume.get("s3_bucket") and resume.get("s3_key"):
            get_s3_client().delete_object(Bucket=resume["s3_bucket"], Key=resume["s3_key"])

        # Delete DynamoDB resume record
        get_dynamodb_resource().Table(DYNAMODB_RESUMES_TABLE).delete_item(
            Key={"resume_id": resume_id}
        )

        record_pipeline_event(
            resume_id,
            "RESUME_DELETED",
            "COMPLETED",
            f"Deleted resume artifact and record by {session.get('email')}.",
            session["user_id"],
        )
        flash("Resume and S3 artifact deleted successfully.", "info")
    except (ClientError, BotoCoreError) as exc:
        logger.error("Delete failed for %s: %s", resume_id, exc)
        flash("Failed to delete resume from AWS storage.", "danger")

    if session.get("role") == "hr_admin":
        return redirect(url_for("admin_dashboard"))
    return redirect(url_for("dashboard"))


# ---------------------------------------------------------------------------
# HR Admin Pipeline Dashboard & CSV Export
# ---------------------------------------------------------------------------
def filter_admin_resumes(resumes: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], Dict[str, str]]:
    query_text = request.args.get("q", "").strip().lower()
    skill_filter = request.args.get("skill", "").strip()
    file_type_filter = request.args.get("file_type", "").strip().upper()
    min_score_raw = request.args.get("min_score", "").strip()

    min_score = 0
    if min_score_raw.isdigit():
        min_score = max(0, min(100, int(min_score_raw)))

    filtered: List[Dict[str, Any]] = []
    for r in resumes:
        if min_score and r.get("overall_score", 0) < min_score:
            continue
        if file_type_filter and r.get("file_type", "").upper() != file_type_filter:
            continue
        if skill_filter and skill_filter not in r.get("skills", []):
            continue
        if query_text:
            haystack = " ".join(
                [
                    str(r.get("candidate_name", "")),
                    str(r.get("candidate_email", "")),
                    str(r.get("uploaded_by_email", "")),
                    str(r.get("original_filename", "")),
                    " ".join(r.get("skills", [])),
                ]
            ).lower()
            if query_text not in haystack:
                continue
        filtered.append(r)

    filters = {
        "q": request.args.get("q", "").strip(),
        "skill": skill_filter,
        "file_type": file_type_filter,
        "min_score": min_score_raw,
    }
    return filtered, filters


@app.route("/admin")
@admin_required
def admin_dashboard():
    try:
        all_resumes = get_all_resumes()
    except (ClientError, BotoCoreError) as exc:
        logger.error("HR Admin scan error: %s", exc)
        flash("Unable to load full pipeline data from DynamoDB.", "danger")
        all_resumes = []

    filtered_resumes, filters = filter_admin_resumes(all_resumes)

    total_count = len(all_resumes)
    avg_score = (
        round(sum(r.get("overall_score", 0) for r in all_resumes) / total_count, 1)
        if total_count
        else 0
    )
    high_score_count = sum(1 for r in all_resumes if r.get("overall_score", 0) >= HIGH_SCORE_THRESHOLD)

    skill_counts: Dict[str, int] = {}
    for r in all_resumes:
        for sk in r.get("skills", []):
            skill_counts[sk] = skill_counts.get(sk, 0) + 1
    top_skills = sorted(skill_counts.items(), key=lambda kv: (-kv[1], kv[0]))[:8]

    return render_template(
        "admin_dashboard.html",
        resumes=filtered_resumes,
        filters=filters,
        total_count=total_count,
        filtered_count=len(filtered_resumes),
        avg_score=avg_score,
        high_score_count=high_score_count,
        top_skills=top_skills,
    )


@app.route("/admin/export.csv")
@admin_required
def export_pipeline_csv():
    try:
        all_resumes = get_all_resumes()
    except (ClientError, BotoCoreError) as exc:
        logger.error("CSV export scan error: %s", exc)
        flash("Unable to export CSV due to DynamoDB error.", "danger")
        return redirect(url_for("admin_dashboard"))

    filtered_resumes, _ = filter_admin_resumes(all_resumes)

    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(
        [
            "Resume ID",
            "Candidate Name",
            "Candidate Email",
            "Candidate Phone",
            "Overall Score",
            "Impact (0-25)",
            "Brevity (0-25)",
            "Style (0-25)",
            "Soft Skills (0-25)",
            "Matched Skills Count",
            "Matched Skills",
            "Soft Skills Detected",
            "File Type",
            "Original Filename",
            "Uploaded By",
            "SNS Status",
            "Created At (UTC)",
        ]
    )

    for r in filtered_resumes:
        writer.writerow(
            [
                sanitize_csv_cell(r.get("resume_id")),
                sanitize_csv_cell(r.get("candidate_name")),
                sanitize_csv_cell(r.get("candidate_email")),
                sanitize_csv_cell(r.get("candidate_phone")),
                sanitize_csv_cell(r.get("overall_score")),
                sanitize_csv_cell(r.get("impact_score")),
                sanitize_csv_cell(r.get("brevity_score")),
                sanitize_csv_cell(r.get("style_score")),
                sanitize_csv_cell(r.get("soft_skills_score")),
                sanitize_csv_cell(r.get("skill_count")),
                sanitize_csv_cell("; ".join(r.get("skills", []))),
                sanitize_csv_cell("; ".join(r.get("soft_skills_detected", []))),
                sanitize_csv_cell(r.get("file_type")),
                sanitize_csv_cell(r.get("original_filename")),
                sanitize_csv_cell(r.get("uploaded_by_email")),
                sanitize_csv_cell(r.get("sns_status")),
                sanitize_csv_cell(r.get("created_at")),
            ]
        )

    csv_bytes = output.getvalue().encode("utf-8-sig")
    filename = f"talentai_pipeline_export_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.csv"
    return Response(
        csv_bytes,
        mimetype="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"},
    )


# ---------------------------------------------------------------------------
# Secure Flask CLI Commands (HR Admin Provisioning & AWS Verification)
# ---------------------------------------------------------------------------
@app.cli.command("create-admin")
@click.option("--email", prompt="HR Admin Email", help="Email address for the HR Admin account.")
@click.option("--name", prompt="Full Name", help="Display name for the HR Admin.")
@click.option(
    "--password",
    prompt=True,
    hide_input=True,
    confirmation_prompt=True,
    help="Password (minimum 8 characters).",
)
def create_admin_command(email: str, name: str, password: str) -> None:
    """Provision an HR Admin account securely from the server CLI."""
    if len(password) < 8:
        raise click.ClickException("Password must be at least 8 characters long.")
    if not EMAIL_REGEX.fullmatch(email.strip()):
        raise click.ClickException("Invalid email format.")
    try:
        user = create_user_record(full_name=name, email=email, password=password, role="hr_admin")
        click.echo(f"Created HR Admin account: {user['email']} (user_id={user['user_id']})")
    except ValueError as exc:
        raise click.ClickException(str(exc))
    except (ClientError, BotoCoreError) as exc:
        raise click.ClickException(f"AWS DynamoDB error: {exc}")


@app.cli.command("check-aws")
def check_aws_command() -> None:
    """Verify connectivity to S3, DynamoDB tables, and SNS topic."""
    click.echo(f"Checking AWS resources in region {AWS_REGION}...")
    try:
        s3 = get_s3_client()
        if S3_BUCKET_NAME:
            s3.head_bucket(Bucket=S3_BUCKET_NAME)
            click.echo(f"[OK] S3 bucket reachable: {S3_BUCKET_NAME}")
        else:
            click.echo("[WARN] S3_BUCKET_NAME is not set.")

        ddb = get_aws_session().client("dynamodb")
        for tbl in (DYNAMODB_USERS_TABLE, DYNAMODB_RESUMES_TABLE, DYNAMODB_EVENTS_TABLE):
            desc = ddb.describe_table(TableName=tbl)
            status = desc["Table"]["TableStatus"]
            click.echo(f"[OK] DynamoDB table {tbl}: {status}")

        if SNS_TOPIC_ARN:
            sns = get_sns_client()
            sns.get_topic_attributes(TopicArn=SNS_TOPIC_ARN)
            click.echo(f"[OK] SNS topic reachable: {SNS_TOPIC_ARN}")
        else:
            click.echo("[WARN] SNS_TOPIC_ARN is not set (notifications disabled).")
    except (ClientError, BotoCoreError) as exc:
        raise click.ClickException(f"AWS verification failed: {exc}")


if __name__ == "__main__":
    debug_mode = os.environ.get("FLASK_DEBUG", "false").strip().lower() == "true"
    port = int(os.environ.get("PORT", "5000"))
    app.run(host="0.0.0.0", port=port, debug=debug_mode)
