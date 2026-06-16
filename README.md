# Kinetic EV IoT Pipeline — Documentation

## Table of Contents
1. [Architecture Overview](#architecture-overview)
2. [Repository Structure](#repository-structure)
3. [Infrastructure Setup](#infrastructure-setup)
4. [AWS IoT Core Setup](#aws-iot-core-setup)
5. [Kinesis Data Stream](#kinesis-data-stream)
6. [Lambda — Kinesis to TimescaleDB](#lambda--kinesis-to-timescaledb)
7. [Lambda — Kinesis to Firehose (S3/Parquet)](#lambda--kinesis-to-firehose-s3parquet)
8. [Kinesis Firehose Setup](#kinesis-firehose-setup)
9. [TimescaleDB on EC2 (Native)](#timescaledb-on-ec2-native)
10. [Dashboard on ECS Fargate](#dashboard-on-ecs-fargate)
11. [GitHub Actions CI/CD](#github-actions-cicd)
12. [Device Simulator](#device-simulator)
13. [Environment Variables Reference](#environment-variables-reference)
14. [IAM Permissions Reference](#iam-permissions-reference)

---

## Architecture Overview

```
Kinetic EV Device
      │
      │  MQTT (Device SDK)
      ▼
┌─────────────────┐
│   AWS IoT Core  │──── IoT Defender (security monitoring)
└────────┬────────┘
         │ IoT Rule (SQL: SELECT * FROM 'sensors/+/telemetry')
         ▼
┌─────────────────────┐
│ Kinesis Data Stream │  (iot-telemetry, 1 shard)
└──────────┬──────────┘
           │
     ┌─────┴──────┐
     │            │
     ▼            ▼
┌─────────┐  ┌──────────────────┐
│ Lambda  │  │     Lambda       │
│ (TS DB) │  │   (Firehose)     │
└────┬────┘  └────────┬─────────┘
     │                │
     ▼                ▼
┌──────────────┐  ┌──────────────────┐
│ TimescaleDB  │  │ Kinesis Firehose  │
│ (EC2 Native) │  └────────┬─────────┘
└──────┬───────┘           │
       │                   ▼
       │           ┌───────────────┐
       │           │  S3 (Parquet) │──── DuckDB Analysis
       │           └───────────────┘
       │
       ▼
┌─────────────────────────┐
│  Dashboard (ECS Fargate)│
│  Flask + Gunicorn        │
│  → ECR image             │
└─────────────────────────┘
       ▲
       │ CI/CD
┌──────────────┐
│ GitHub Actions│
│ Push → Build │
│ → ECR → ECS  │
└──────────────┘
```

---

## Repository Structure

```
kinetic-iot/
├── .env.example                         # Environment variable template
├── .github/
│   └── workflows/
│       └── deploy.yml                   # GitHub Actions CI/CD pipeline
├── docker-compose.yml                   # Local dev: TimescaleDB + Dashboard
├── dashboard/
│   ├── Dockerfile                       # Container definition
│   ├── app.py                           # Flask application
│   ├── requirements.txt
│   └── templates/
│       └── index.html                   # Dashboard UI
├── device-simulator/
│   ├── simulator.py                     # Simulates 5 Kinetic EV devices
│   └── requirements.txt
├── infrastructure/
│   ├── init.sql                         # TimescaleDB schema
│   └── ec2-setup.sh                     # EC2 bootstrap script
└── lambda/
    ├── lambda_function.py               # Kinesis → TimescaleDB
    ├── firehose_lambda_function.py      # Kinesis → Firehose → S3
    └── requirements.txt                 # psycopg2-binary
```

---

## Infrastructure Setup

### EC2 Instance (TimescaleDB + Backend)
| Setting | Value |
|---------|-------|
| AMI | Ubuntu 22.04 LTS |
| Instance Type | t3.medium minimum |
| Storage | 30 GB gp3 |
| Public IP | Not required (private DB) |

**Security Group (`sg-timescaledb`):**
| Port | Source | Purpose |
|------|--------|---------|
| 22 | Your IP | SSH |
| 5432 | `sg-ecs-dashboard` | TimescaleDB from ECS |
| 5432 | Lambda SG | TimescaleDB from Lambda |

---

## AWS IoT Core Setup

1. **Create a Thing** — IoT Core → Manage → Things → Create thing
2. **Create Certificate** — download 3 files into `certs/`:
   - `device.cert.pem`
   - `device.private.key`
   - `root-CA.crt`
3. **Attach IoT Policy:**
```json
{
  "Statement": [{
    "Effect": "Allow",
    "Action": ["iot:Connect", "iot:Publish"],
    "Resource": [
      "arn:aws:iot:REGION:ACCOUNT:client/*",
      "arn:aws:iot:REGION:ACCOUNT:topic/sensors/*"
    ]
  }]
}
```
4. **Create IoT Rule:**
   - SQL: `SELECT * FROM 'sensors/+/telemetry'`
   - Action: Send to Kinesis stream → `iot-telemetry`

---

## Kinesis Data Stream

- **Name:** `iot-telemetry`
- **Shards:** 1
- Both Lambda functions (TimescaleDB + Firehose) consume from this same stream independently

---

## Lambda — Kinesis to TimescaleDB

**File:** `lambda/lambda_function.py`

**What it does:**
- Triggered by Kinesis stream `iot-telemetry`
- Decodes base64 Kinesis records → parses JSON
- Batch inserts into TimescaleDB `sensor_readings` hypertable using `execute_values` (up to 500 rows per SQL call)
- Reuses DB connection across warm invocations (`_conn` global)

**Deployment:**
1. Build zip with psycopg2 using Lambda-compatible Docker:
```bash
docker run --rm -v "$PWD":/var/task public.ecr.aws/lambda/python:3.12 \
  pip install psycopg2-binary -t /var/task/package
cp lambda/lambda_function.py package/
cd package && zip -r ../lambda.zip . && cd ..
```
2. Upload zip to Lambda console
3. Handler: `lambda_function.lambda_handler`
4. Add Kinesis trigger: stream `iot-telemetry`, Starting position: Latest

**Environment Variables:**
| Key | Value |
|-----|-------|
| `DB_HOST` | EC2 private IP |
| `DB_PORT` | `5432` |
| `DB_NAME` | `iot_data` |
| `DB_USER` | `iot_user` |
| `DB_PASSWORD` | your password |

> **Note:** `sslmode` is set to `prefer` — the Docker TimescaleDB container does not have SSL enabled by default.

---

## Lambda — Kinesis to Firehose (S3/Parquet)

**File:** `lambda/firehose_lambda_function.py`

**What it does:**
- Second independent consumer on the same Kinesis stream
- Validates JSON, appends newline delimiter per record
- Sends to Kinesis Firehose via `put_record_batch` (up to 500 records per call)
- Retries failed records once automatically
- Firehose handles Parquet conversion and S3 delivery

**Deployment:**
- No dependencies beyond boto3 (built into Lambda runtime)
- Upload `firehose_lambda_function.py` directly as a zip
- Handler: `lambda_function.lambda_handler`
- Add same Kinesis trigger: stream `iot-telemetry`

**Environment Variables:**
| Key | Value |
|-----|-------|
| `FIREHOSE_STREAM_NAME` | `iot-telemetry-to-s3` |

---

## Kinesis Firehose Setup

1. **Console:** Kinesis → Firehose → Create delivery stream
   - Source: Direct PUT
   - Destination: Amazon S3
   - Bucket: `iot-telemetry-archive`

2. **Record format conversion:** Enable → Apache Parquet
   - Requires Glue table (schema below)

3. **Glue Schema** (`iot_db.sensor_readings`):
```json
[
  { "Name": "time",             "Type": "timestamp" },
  { "Name": "device_id",        "Type": "string" },
  { "Name": "device_type",      "Type": "string" },
  { "Name": "temperature_c",    "Type": "double" },
  { "Name": "humidity_pct",     "Type": "double" },
  { "Name": "pressure_hpa",     "Type": "double" },
  { "Name": "vibration_ms2",    "Type": "double" },
  { "Name": "power_watts",      "Type": "double" },
  { "Name": "battery_pct",      "Type": "double" },
  { "Name": "latitude",         "Type": "double" },
  { "Name": "longitude",        "Type": "double" },
  { "Name": "firmware_version", "Type": "string" },
  { "Name": "status",           "Type": "string" }
]
```

4. **Buffer hints:** 5 MB / 300 seconds — Firehose batches before writing (data appears in S3 after buffer interval, not per record)

5. **Firehose IAM role needs:**
   - `s3:PutObject`, `s3:GetBucketLocation`, `s3:AbortMultipartUpload` on the bucket
   - `glue:GetTable`, `glue:GetTableVersion`, `glue:GetTableVersions`

**Query with DuckDB:**
```sql
SELECT * FROM read_parquet('s3://iot-telemetry-archive/**/*.parquet') LIMIT 10;
```

---

## TimescaleDB on EC2 (Native)

### Installation
```bash
# Run the bootstrap script
sudo bash infrastructure/ec2-setup.sh
```

The script installs PostgreSQL 16 + TimescaleDB, runs `timescaledb-tune`, configures `pg_hba.conf` for VPC access, and runs `init.sql`.

### Manual schema setup
```bash
sudo -u postgres psql -d iot_data < infrastructure/init.sql
```

### Schema created by `init.sql`
| Object | Type | Purpose |
|--------|------|---------|
| `sensor_readings` | Hypertable | Raw telemetry, 1-day chunks |
| `idx_device_time` | Index | Fast per-device time-range queries |
| `idx_status_time` | Partial index | Fast alert queries (status != OK) |
| `sensor_readings_5min` | Continuous aggregate | Pre-computed 5-min rollups for dashboard |
| Retention policy | Policy | Auto-drops raw data older than 30 days |

### PostgreSQL config changes required
**`postgresql.conf`:**
```
listen_addresses = '*'
```

**`pg_hba.conf`** (add for VPC CIDR):
```
host  iot_data  iot_user  10.0.0.0/8  scram-sha-256
```

---

## Dashboard on ECS Fargate

### ECR — Push image
```bash
# Authenticate
aws ecr get-login-password --region ap-south-1 \
  | docker login --username AWS --password-stdin \
    ACCOUNT_ID.dkr.ecr.ap-south-1.amazonaws.com

# Build for amd64 (required for Fargate)
docker buildx build \
  --platform linux/amd64 \
  --provenance=false \
  --push \
  -t ACCOUNT_ID.dkr.ecr.ap-south-1.amazonaws.com/iot-dashboard:main-latest \
  ./dashboard
```

### ECS Setup

**Cluster:** `iot-cluster` — Fargate only

**Task Definition (`iot-dashboard-task`):**
| Setting | Value |
|---------|-------|
| Launch type | Fargate |
| CPU | 0.5 vCPU |
| Memory | 1 GB |
| Task role | None |
| Execution role | `ecsTaskExecutionRole` |
| Container port | 5000 |
| Image | ECR URI with tag |

**Environment variables on task:**
| Key | Value |
|-----|-------|
| `DB_HOST` | EC2 private IP |
| `DB_PORT` | `5432` |
| `DB_NAME` | `iot_data` |
| `DB_USER` | `iot_user` |
| `DB_PASSWORD` | your password |

**Services (one per branch):**
| Branch | Service Name |
|--------|-------------|
| main | `iot-dashboard-main` |
| dev | `iot-dashboard-dev` |
| staging | `iot-dashboard-staging` |

**ECS Service settings:**
- VPC: same as EC2
- Subnet: public
- Security group: `sg-ecs-dashboard` (port 5000 open)
- Public IP: Enabled

**Access dashboard:**
```
http://<ECS-TASK-PUBLIC-IP>:5000
http://<ECS-TASK-PUBLIC-IP>:5000/health
http://<ECS-TASK-PUBLIC-IP>:5000/api/devices
```

### Dashboard API Endpoints
| Endpoint | Description |
|----------|-------------|
| `GET /` | Dashboard UI |
| `GET /health` | Health check |
| `GET /api/devices` | All devices, latest reading per device |
| `GET /api/summary` | KPIs: avg temp, humidity, power, alert count |
| `GET /api/timeseries/<id>` | Per-device time-bucketed chart data |
| `GET /api/alerts` | Recent LOW_BATTERY / non-OK events |
| `GET /api/heatmap` | Device GPS coordinates |

---

## GitHub Actions CI/CD

**File:** `.github/workflows/deploy.yml`

### Flow
```
git push origin <branch>
        ↓
Build image (linux/amd64, --provenance=false)
        ↓
Tag as <branch>-<7-char-SHA>   → push to ECR
Re-tag as latest-<branch>      → push to ECR (via imagetools, no overwrite)
        ↓
Delete old images — keep last 2 per branch + delete all untagged
        ↓
Download task definition → strip invalid fields → inject new image URI
        ↓
Register new task definition revision
        ↓
Update iot-dashboard-<branch> ECS service (force-new-deployment: true)
        ↓
Wait for service stability → print summary
```

### Image tagging strategy
| Tag | Example | Purpose |
|-----|---------|---------|
| `<branch>-<sha>` | `main-a1b2c3d` | Unique per commit, used by ECS |
| `latest-<branch>` | `latest-main` | Build cache for next run |

### GitHub Secrets required
| Secret | Example Value |
|--------|--------------|
| `AWS_ACCESS_KEY_ID` | IAM access key |
| `AWS_SECRET_ACCESS_KEY` | IAM secret key |
| `AWS_REGION` | `ap-south-1` |
| `ECR_REPOSITORY` | `iot-dashboard` |
| `ECS_CLUSTER` | `iot-cluster` |
| `TASK_DEFINITION_FAMILY` | `iot-dashboard-task` |
| `CONTAINER_NAME` | `iot-dashboard` |

---

## Device Simulator

**File:** `device-simulator/simulator.py`

Simulates 5 Kinetic EV devices publishing telemetry every N seconds.

### Install
```bash
cd device-simulator
pip install -r requirements.txt

mkdir certs
cp /path/to/device.cert.pem   certs/
cp /path/to/device.private.key certs/
cp /path/to/root-CA.crt        certs/
```

### Run
```bash
python simulator.py \
  --endpoint xxxxxxx.iot.ap-south-1.amazonaws.com \
  --interval 5
```

### Dry-run (no certs, prints to console)
```bash
python simulator.py --endpoint dummy --interval 5
```

### What each device publishes
```json
{
  "device_id": "device-001",
  "device_type": "temperature_humidity",
  "timestamp": "2026-06-15T10:00:00+00:00",
  "temperature_c": 24.5,
  "humidity_pct": 62.3,
  "pressure_hpa": 1013.2,
  "vibration_ms2": 0.12,
  "power_watts": 145.6,
  "battery_pct": 87.4,
  "latitude": 18.5204,
  "longitude": 73.8567,
  "firmware_version": "1.4.2",
  "status": "OK"
}
```

MQTT topic format: `sensors/<device_id>/telemetry`

---

## Environment Variables Reference

| Variable | Used by | Description |
|----------|---------|-------------|
| `DB_HOST` | Lambda, Dashboard | TimescaleDB host IP |
| `DB_PORT` | Lambda, Dashboard | PostgreSQL port (default: 5432) |
| `DB_NAME` | Lambda, Dashboard | Database name (default: iot_data) |
| `DB_USER` | Lambda, Dashboard | Database user (default: iot_user) |
| `DB_PASSWORD` | Lambda, Dashboard | Database password |
| `FIREHOSE_STREAM_NAME` | Firehose Lambda | Firehose delivery stream name |
| `FLASK_DEBUG` | Dashboard | Set to `1` for debug mode |

---

## IAM Permissions Reference

### GitHub Actions IAM User (`Kinetic-CICD`)
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ECRPushPull",
      "Effect": "Allow",
      "Action": [
        "ecr:GetAuthorizationToken",
        "ecr:BatchCheckLayerAvailability",
        "ecr:PutImage",
        "ecr:InitiateLayerUpload",
        "ecr:UploadLayerPart",
        "ecr:CompleteLayerUpload",
        "ecr:BatchGetImage",
        "ecr:GetDownloadUrlForLayer",
        "ecr:BatchDeleteImage",
        "ecr:ListImages"
      ],
      "Resource": "*"
    },
    {
      "Sid": "ECSDeploy",
      "Effect": "Allow",
      "Action": [
        "ecs:DescribeTaskDefinition",
        "ecs:RegisterTaskDefinition",
        "ecs:UpdateService",
        "ecs:DescribeServices",
        "ecs:DescribeClusters"
      ],
      "Resource": "*"
    },
    {
      "Sid": "PassOnlyECSTaskRoles",
      "Effect": "Allow",
      "Action": "iam:PassRole",
      "Resource": [
        "arn:aws:iam::ACCOUNT_ID:role/ecsTaskExecutionRole",
        "arn:aws:iam::ACCOUNT_ID:role/ecsTaskRole"
      ],
      "Condition": {
        "StringEquals": {
          "iam:PassedToService": "ecs-tasks.amazonaws.com"
        }
      }
    }
  ]
}
```

### Firehose IAM Role
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:AbortMultipartUpload",
        "s3:GetBucketLocation",
        "s3:GetObject",
        "s3:ListBucket",
        "s3:ListBucketMultipartUploads",
        "s3:PutObject"
      ],
      "Resource": [
        "arn:aws:s3:::iot-telemetry-archive",
        "arn:aws:s3:::iot-telemetry-archive/*"
      ]
    },
    {
      "Effect": "Allow",
      "Action": [
        "glue:GetTable",
        "glue:GetTableVersion",
        "glue:GetTableVersions"
      ],
      "Resource": "*"
    }
  ]
}
```
