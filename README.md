# TalentAI — Event-Driven Talent Extraction Pipeline

TalentAI is a beginner-friendly, cloud-native Flask web application deployed on AWS that automatically parses uploaded resumes (`.pdf`, `.docx`, `.txt`), extracts candidate contact details and technical skills from a 24-skill vocabulary using regex-based NLP, calculates a dynamic 4-dimension Talent Score (`Impact`, `Brevity`, `Style`, `Soft Skills`), and provides role-based dashboards for Standard Users and HR Admins.

## Architecture & AWS Services

| Service | Purpose |
|---|---|
| **Amazon EC2** | Hosts the single-file Flask application (`app.py`) via Gunicorn and `systemd` |
| **AWS IAM (Instance Profile)** | Provides least-privilege temporary credentials to EC2 without hardcoded keys |
| **Amazon S3** | Durably stores uploaded PDF, DOCX, and TXT resume artifacts with SSE-S3 (`AES256`) encryption |
| **Amazon DynamoDB** | Stores user accounts (`TalentAI_Users`), parsed candidate scores (`TalentAI_Resumes`), and pipeline stage events (`TalentAI_PipelineEvents`) |
| **Amazon SNS** | Publishes sanitized real-time scoring notifications to subscribed HR Admins |

## Repository Structure

```text
TalentAI/
├── templates/
│   ├── base.html
│   ├── index.html
│   ├── login.html
│   ├── register.html
│   ├── dashboard.html
│   ├── upload.html
│   ├── resume_detail.html
│   └── admin_dashboard.html
├── app.py
├── requirements.txt
├── iam-policy.json
├── .env.example
├── .gitignore
└── README.md
```

## Prerequisites

- AWS Account with permissions to create IAM roles/policies, S3 buckets, DynamoDB tables, SNS topics, and EC2 instances (`us-east-1` recommended default).
- Python 3.10+ (for local testing or on EC2).
- Git and GitHub account.

## Configuration

Copy `.env.example` to `.env` for local runs, or `/etc/talentai.env` on EC2 (`chmod 600`):

```ini
FLASK_SECRET_KEY=<generate-with-python-secrets-token-hex-32>
FLASK_DEBUG=false
PORT=5000
SESSION_COOKIE_SECURE=false
LOG_LEVEL=INFO

AWS_REGION=us-east-1
S3_BUCKET_NAME=talentai-resumes-<your-unique-suffix>
DYNAMODB_USERS_TABLE=TalentAI_Users
DYNAMODB_RESUMES_TABLE=TalentAI_Resumes
DYNAMODB_EVENTS_TABLE=TalentAI_PipelineEvents
SNS_TOPIC_ARN=arn:aws:sns:us-east-1:<your-account-id>:TalentAI-Pipeline-Events

MAX_UPLOAD_MB=5
HIGH_SCORE_THRESHOLD=75
```

> **Important:** Neither Flask nor Gunicorn automatically loads `.env.example`. Load variables via `.env` (`python-dotenv` in `app.py`) or `EnvironmentFile=/etc/talentai.env` in `systemd`. Never commit `.env` to Git.

## DynamoDB Schema

1. **`TalentAI_Users`**
   - Partition Key: `user_id` (`String`)
   - Global Secondary Index: `EmailIndex` — Partition Key: `email` (`String`)
2. **`TalentAI_Resumes`**
   - Partition Key: `resume_id` (`String`)
   - Global Secondary Index: `OwnerIndex` — Partition Key: `owner_user_id` (`String`), Sort Key: `created_at` (`String`)
3. **`TalentAI_PipelineEvents`**
   - Partition Key: `resume_id` (`String`), Sort Key: `event_timestamp_id` (`String`)

## Quick Start (EC2 / Linux)

```bash
git clone https://github.com/<your-username>/TalentAI.git
cd TalentAI
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

Create `/etc/talentai.env` with your real resource names and a generated `FLASK_SECRET_KEY`, then verify AWS connectivity and provision the first HR Admin:

```bash
set -a && source /etc/talentai.env && set +a
flask --app app check-aws
flask --app app create-admin
```

Run with Gunicorn:

```bash
gunicorn --workers 2 --bind 0.0.0.0:5000 app:app
```

## Testing & Troubleshooting

- **Syntax / Import Check:** `python3 -m py_compile app.py`
- **Health Endpoint:** `curl http://localhost:5000/health`
- **AccessDeniedException (DynamoDB / S3 / SNS):** Confirm the EC2 IAM Instance Profile attaches the policy in `iam-policy.json` with your exact `<YOUR_AWS_ACCOUNT_ID>` and `<YOUR_UNIQUE_SUFFIX>` replaced.
- **SNS Emails Not Arriving:** Check your email spam folder and click **Confirm subscription** in the AWS SNS confirmation email.
- **Port 5000 Unreachable:** Verify EC2 Security Group inbound rule allows TCP `5000` from your IP address (`My IP`) and `sudo systemctl status talentai` is `active (running)`.
