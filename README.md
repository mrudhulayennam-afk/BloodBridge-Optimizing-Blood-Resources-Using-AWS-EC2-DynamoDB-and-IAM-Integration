# BloodBridge: Optimizing Blood Resources Using AWS EC2, DynamoDB, IAM & SNS

**BloodBridge** is a centralized, role-based web application for blood banks, hospitals, and volunteer donors to coordinate blood inventory, donor eligibility, emergency requests, and real-time alert notifications. Built with **Python (Flask)**, **Boto3**, **Amazon EC2**, **Amazon DynamoDB**, **AWS IAM Roles / Instance Profiles**, and **Amazon SNS**, it runs seamlessly both on AWS and in a persistent **Local Demo Mode** when AWS resources are unavailable.

---

## 1. Problem Statement

Blood banks and hospitals frequently rely on manual calls and disconnected spreadsheets to track blood donors, monitor available blood units, and respond to emergency requests. Delays in matching compatible blood groups and inaccurate inventory counts can put critical patients at risk. BloodBridge provides a single secure cloud platform with real-time ABO/Rh matching, FIFO expiry prioritization, donor eligibility tracking, and automated SNS alerts.

---

## 2. Key Features

- **Role-Based Portals (`admin`, `donor`, `recipient`):**
  - **Administrators:** Manage inventory batches, verify donors, record completed donations (optionally auto-creating inventory units), approve/fulfill/reject blood requests, dispatch targeted SNS appeals, trigger stock/expiry health scans, and export CSV reports.
  - **Volunteer Donors:** Automatic 56-day whole-blood eligibility tracker, view compatible emergency requests, volunteer for urgent appeals, update profile, and schedule donation pledges.
  - **Hospitals / Recipients:** Submit critical, urgent, or standard blood requests, inspect real-time compatible inventory matches, and track request fulfillment updates.
- **ABO / Rh Compatibility Engine:** Accurate RBC/Whole Blood compatibility matrix used live when matching inventory batches and donors to requests.
- **Expiry & Low-Stock Intelligence:** Flags units expiring within 7 days, prioritizes soonest-expiry batches (FIFO) during fulfillment, and automatically triggers `LOW_INVENTORY_ALERT` SNS events when stock drops below the threshold (`LOW_STOCK_THRESHOLD=4`).
- **Dual Persistence Modes:**
  - **AWS Mode:** Amazon DynamoDB (6 tables) + Amazon SNS via Boto3 using the **EC2 IAM Instance Profile** (default credential provider chain — zero hardcoded keys).
  - **Local Demo Mode:** Thread-safe persistent JSON store at `instance/demo_data.json` pre-seeded with realistic blood bank records and simulated SNS logs.
- **Security Hardening:** Password hashing via `werkzeug.security`, `HttpOnly` / `SameSite=Lax` sessions, RBAC decorators, CSV formula-injection neutralization, input validation, and strict no-hardcoded-credentials enforcement.

---

## 3. Technology Stack

| Layer | Technology |
| --- | --- |
| Backend | Python 3.10+, Flask 3.1, Gunicorn |
| AWS SDK | Boto3, Botocore |
| Frontend | HTML5, CSS3, Vanilla JavaScript, Canvas charts |
| Database | Amazon DynamoDB (AWS Mode) / Persistent JSON (Local Demo Mode) |
| Hosting | Amazon EC2 (Ubuntu / Amazon Linux 2023) |
| Access Management | AWS IAM Roles & EC2 Instance Profiles (least privilege) |
| Notifications | Amazon SNS (AWS Mode) / Simulated Audit Log (Local Demo Mode) |

---

## 4. Project Structure

```text
Cloud Titans/
├── app.py                     # Complete single-file Flask backend + AWS/Local DataStore
├── requirements.txt           # Python dependencies
├── iam_policy.json            # Least-privilege IAM policy template
├── .env.example               # Non-secret environment configuration template
├── .gitignore                 # Excludes .venv, instance/, .env, __pycache__
├── README.md                  # Full architecture & AWS deployment guide
├── templates/
│   ├── base.html              # Shared navigation, mode chip, footer & toast container
│   ├── index.html             # Public landing page, live stock grid & emergency ticker
│   ├── login.html             # Login/Register with role selector & demo autofill cards
│   ├── dashboard.html         # Role-aware command center with Canvas stock chart
│   ├── donors.html            # Donor registry, 56-day eligibility checker & donation logs
│   ├── inventory.html         # Inventory vault, expiry alerts & ABO/Rh matrix
│   ├── requests.html          # Emergency requests & smart FIFO matching hub
│   └── notifications.html     # SNS alert audit log & admin emergency dispatch
├── static/
│   ├── css/
│   │   └── style.css          # Responsive clinical-modern design system
│   ├── js/
│   │   └── script.js          # API client, modals, toasts, badges & Canvas charts
│   └── images/
│       └── hero-bloodbridge.jpg
└── instance/
    └── demo_data.json         # Auto-created persistent local demo database
```

---

## 5. Application Architecture

```mermaid
flowchart LR
    Users["Admins, Donors & Hospitals"] -->|"HTTPS / HTTP"| Nginx["Nginx Reverse Proxy (EC2)"]
    Nginx --> Gunicorn["Gunicorn + Flask (app.py)"]
    Gunicorn -->|"IAM Instance Profile (No Keys)"| Boto3["Boto3 SDK"]
    Boto3 -->|"CRUD (Put/Get/Scan/Delete)"| DDB["Amazon DynamoDB (6 Tables)"]
    Boto3 -->|"Publish Alerts"| SNS["Amazon SNS Topic"]
    SNS -->|"Email / SMS Subscribers"| Subs["Blood Banks & Compatible Donors"]
    Gunicorn -.->|"Fallback / APP_MODE=local"| Local["instance/demo_data.json"]
```

---

## 6. DynamoDB Table Design

All table names are configurable via non-secret environment variables (`DYNAMODB_TABLE_*`).

| Table Name (Default) | Partition Key | Key Attributes |
| --- | --- | --- |
| `bloodbridge_users` | `email` (`S`) | `user_id`, `full_name`, `password_hash`, `role`, `phone`, `organization`, `city`, `blood_group`, `created_at` |
| `bloodbridge_donors` | `donor_id` (`S`) | `user_email`, `full_name`, `blood_group`, `age`, `weight_kg`, `phone`, `email`, `city`, `last_donation_date`, `total_donations`, `availability_status`, `verified` |
| `bloodbridge_inventory` | `unit_id` (`S`) | `batch_number`, `blood_group`, `component`, `units`, `volume_ml`, `collection_date`, `expiry_date`, `storage_location`, `donor_id`, `status` |
| `bloodbridge_requests` | `request_id` (`S`) | `requester_email`, `patient_name`, `hospital_name`, `city`, `blood_group`, `component`, `units_requested`, `units_fulfilled`, `urgency`, `status`, `matched_unit_ids`, `assigned_donor_ids` |
| `bloodbridge_donations` | `donation_id` (`S`) | `donor_id`, `donor_name`, `blood_group`, `component`, `units_ml`, `donation_date`, `center_name`, `city`, `status` |
| `bloodbridge_notifications` | `notification_id` (`S`) | `event_type`, `subject`, `message`, `target_blood_group`, `urgency`, `channel`, `sns_message_id`, `delivery_status`, `created_at` |

### AWS CLI Table Creation Commands

```bash
export AWS_REGION=ap-south-1

for spec in \
  "bloodbridge_users:email" \
  "bloodbridge_donors:donor_id" \
  "bloodbridge_inventory:unit_id" \
  "bloodbridge_requests:request_id" \
  "bloodbridge_donations:donation_id" \
  "bloodbridge_notifications:notification_id"
do
  TABLE="${spec%%:*}"
  PK="${spec##*:}"
  aws dynamodb create-table \
    --region "$AWS_REGION" \
    --table-name "$TABLE" \
    --attribute-definitions AttributeName="$PK",AttributeType=S \
    --key-schema AttributeName="$PK",KeyType=HASH \
    --billing-mode PAY_PER_REQUEST
done
```

---

## 7. IAM Role & Least-Privilege Policy

1. Open **AWS Console → IAM → Policies → Create policy → JSON**.
2. Paste the contents of [`iam_policy.json`](./iam_policy.json), replacing `YOUR_REGION` and `YOUR_ACCOUNT_ID`.
3. Name the policy `BloodBridgeEC2LeastPrivilegePolicy`.
4. Create an **IAM Role** for **AWS service → EC2**, attach `BloodBridgeEC2LeastPrivilegePolicy`, and name it `BloodBridgeEC2Role`.
5. Attach `BloodBridgeEC2Role` to your EC2 instance (**Actions → Security → Modify IAM role**).

> **Security Guarantee:** Never put `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` in `app.py`, `.env`, or frontend code. Boto3 automatically uses the EC2 instance metadata service via the attached IAM instance profile.

---

## 8. Amazon SNS Topic Configuration

```bash
# 1. Create the SNS topic
aws sns create-topic --region ap-south-1 --name bloodbridge-alerts

# 2. Subscribe an admin email endpoint
aws sns subscribe \
  --region ap-south-1 \
  --topic-arn arn:aws:sns:ap-south-1:YOUR_ACCOUNT_ID:bloodbridge-alerts \
  --protocol email \
  --notification-endpoint your-email@example.com
```

Confirm the subscription from your email inbox, then set `SNS_TOPIC_ARN` in `.env` or your systemd service file.

**Implemented SNS Events:**
- `EMERGENCY_REQUEST_CREATED` / `REQUEST_CREATED`
- `REQUEST_APPROVED` / `REQUEST_FULFILLED` / `REQUEST_REJECTED`
- `LOW_INVENTORY_ALERT` (automatic when stock drops ≤ `LOW_STOCK_THRESHOLD`)
- `EXPIRY_WARNING` (via Stock/Expiry Scan)
- `DONOR_REGISTERED` / `DONOR_VERIFIED` / `DONOR_VOLUNTEERED`
- `DONOR_PLEDGE_CONFIRMED` / `DONATION_RECORDED`
- `EMERGENCY_DONOR_APPEAL` (manual targeted admin broadcast)

---

## 9. Local Installation & Running

```powershell
# Windows PowerShell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python app.py
```

Open **http://127.0.0.1:5000** in your browser.

### Demo Accounts (Local Demo Mode)

| Role | Email | Password |
| --- | --- | --- |
| **Admin (Blood Bank)** | `admin@bloodbridge.org` | `Admin@123` |
| **Donor (O- Universal)** | `donor@bloodbridge.org` | `Donor@123` |
| **Hospital / Recipient** | `hospital@bloodbridge.org` | `Hospital@123` |

---

## 10. Environment Variables (Non-Secret Only)

See [`.env.example`](./.env.example):

| Variable | Default | Purpose |
| --- | --- | --- |
| `APP_MODE` | `auto` | `auto` (uses AWS if IAM + tables exist, else local demo), `aws`, or `local` |
| `AWS_REGION` | `ap-south-1` | AWS region for DynamoDB & SNS |
| `SECRET_KEY` | random dev key | Flask session signing key (**set a strong value in production**) |
| `PORT` | `5000` | HTTP server port |
| `DYNAMODB_TABLE_*` | `bloodbridge_*` | DynamoDB table names |
| `SNS_TOPIC_ARN` | *(empty)* | Amazon SNS Topic ARN for live alerts |
| `LOW_STOCK_THRESHOLD` | `4` | Units per blood group below which low-stock alerts trigger |

---

## 11. Amazon EC2 Deployment Steps

1. **Launch EC2 Instance:** Ubuntu 22.04/24.04 LTS or Amazon Linux 2023 (`t3.micro` or `t3.small`).
2. **Security Group:** Allow inbound `22` (SSH from your IP) and `80`/`443` (HTTP/HTTPS). Keep port `5000` internal.
3. **Attach IAM Role:** Attach `BloodBridgeEC2Role` to the instance.
4. **Install App & Dependencies:**
   ```bash
   sudo apt update && sudo apt install -y python3-venv python3-pip nginx git
   git clone <your-repo-url> /opt/bloodbridge
   cd /opt/bloodbridge
   python3 -m venv .venv
   .venv/bin/pip install -r requirements.txt
   cp .env.example .env
   # Edit .env: set APP_MODE=aws, SECRET_KEY, AWS_REGION, and SNS_TOPIC_ARN
   ```
5. **Run with systemd + Gunicorn (`/etc/systemd/system/bloodbridge.service`):**
   ```ini
   [Unit]
   Description=BloodBridge Flask Application
   After=network.target

   [Service]
   User=ubuntu
   WorkingDirectory=/opt/bloodbridge
   EnvironmentFile=/opt/bloodbridge/.env
   ExecStart=/opt/bloodbridge/.venv/bin/gunicorn -w 3 -b 127.0.0.1:5000 app:app
   Restart=always

   [Install]
   WantedBy=multi-user.target
   ```
   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now bloodbridge
   ```
6. **Configure Nginx Reverse Proxy:**
   ```nginx
   server {
       listen 80;
       server_name _;
       location / {
           proxy_pass http://127.0.0.1:5000;
           proxy_set_header Host $host;
           proxy_set_header X-Real-IP $remote_addr;
           proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
           proxy_set_header X-Forwarded-Proto $scheme;
       }
   }
   ```
   ```bash
   sudo nginx -t && sudo systemctl reload nginx
   ```
7. **Seed Initial Admin on AWS Mode:** Run once via Python on EC2 or insert the admin user item into `bloodbridge_users` using `werkzeug.security.generate_password_hash`.
8. **Verify:** Visit `http://<EC2_PUBLIC_IP>/api/system/status` to confirm `"mode": "aws"` and the attached IAM role ARN.

---

## 12. Testing Instructions

- **Health & Status:** `GET /api/health`, `GET /api/system/status`
- **Public Overview:** Open `/` and verify live 8-group blood stock tiles and active emergency requests load.
- **Role Workflows:**
  1. Sign in as **Admin** (`admin@bloodbridge.org` / `Admin@123`), add/edit/delete inventory batches, verify a donor, record a donation (confirming auto-inventory add), match & fulfill an emergency request, and dispatch an SNS alert.
  2. Sign in as **Donor** (`donor@bloodbridge.org` / `Donor@123`), verify 56-day eligibility indicator, volunteer for a compatible emergency request, and schedule a donation pledge.
  3. Sign in as **Hospital** (`hospital@bloodbridge.org` / `Hospital@123`), submit a new critical request, inspect compatible matches, and verify SNS alert generation.
- **Persistence:** Restart `python app.py` and confirm created records remain intact in `instance/demo_data.json`.
