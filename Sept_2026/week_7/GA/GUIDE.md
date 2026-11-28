# Week 7 Graded Assignment 6: Event-Driven Architecture on GCP

## Overview & Architecture

```mermaid
flowchart TD
    User["User Uploads input.txt"] -->|Upload| GCS_In["GCS Input Bucket<br>(e.g., gs://project-ibd-input)"]
    GCS_In -->|Object Finalized Trigger| CF_Pub["Publisher Cloud Function<br>(gcs_trigger_publisher)"]
    CF_Pub -->|Publish Metadata JSON| PubSub["Cloud Pub/Sub Topic<br>(file-processing-topic)"]
    
    subgraph Fan-Out Subscribers
        PubSub -->|Push / Eventarc Trigger| Sub1["1. Cloud Function Subscriber<br>(pubsub_subscriber_cf)"]
        PubSub -->|Pull Subscription: vm-sub| Sub2["2. Compute Engine VM Subscriber<br>(subscriber_vm.py)"]
        PubSub -->|Pull Subscription: local-sub| Sub3["3. Local Machine Subscriber<br>(subscriber_local.py)"]
    end
    
    Sub1 -->|Download & Find Longest Line| GCS_In
    Sub2 -->|Download & Find Longest Line| GCS_In
    Sub3 -->|Download & Find Longest Line| GCS_In
    
    Sub1 -->|Save Result: output_cf_input.txt| GCS_Out["GCS Output Bucket<br>(e.g., gs://project-ibd-output)"]
    Sub2 -->|Save Result: output_vm_input.txt| GCS_Out
    Sub3 -->|Save Result: output_local_input.txt| GCS_Out
```

---

## Folder Structure

```
d:\gokul_repos\iitm\Intro-to-big-data\Sept_2026\week_7\GA\
├── input.txt                      # Test file containing tied longest lines
├── publisher/
│   ├── main.py                    # GCS trigger -> Publishes metadata to Pub/Sub
│   └── requirements.txt
├── subscriber_cf/
│   ├── main.py                    # Cloud Function Pub/Sub Subscriber
│   └── requirements.txt
├── subscriber_vm/
│   ├── subscriber_vm.py           # Compute Engine VM Pull Subscriber
│   └── requirements.txt
└── subscriber_local/
    ├── subscriber_local.py        # Local Machine Pull Subscriber
    └── requirements.txt
```

---

## Step-by-Step Setup & Deployment Commands

Replace `YOUR_PROJECT_ID` with your actual GCP project ID:
```powershell
$env:PROJECT_ID = "YOUR_PROJECT_ID"
$env:REGION = "us-central1"
$env:INPUT_BUCKET = "$($env:PROJECT_ID)-ibd-input"
$env:OUTPUT_BUCKET = "$($env:PROJECT_ID)-ibd-output"
$env:TOPIC = "file-processing-topic"
```

### 1. Enable Required GCP APIs
```bash
gcloud services enable \
    storage.googleapis.com \
    pubsub.googleapis.com \
    cloudfunctions.googleapis.com \
    cloudbuild.googleapis.com \
    compute.googleapis.com \
    run.googleapis.com \
    eventarc.googleapis.com \
    --project=$PROJECT_ID
```

### 2. Create Storage Buckets
Use two separate buckets to prevent infinite trigger loops:
```bash
# Create Input and Output Buckets
gcloud storage buckets create gs://$INPUT_BUCKET --location=$REGION --project=$PROJECT_ID
gcloud storage buckets create gs://$OUTPUT_BUCKET --location=$REGION --project=$PROJECT_ID
```

### 3. Create Pub/Sub Topic and Subscriptions
Create 1 topic and **3 separate subscriptions** (one for each subscriber):
```bash
# 1. Create Topic
gcloud pubsub topics create $TOPIC --project=$PROJECT_ID

# 2. Subscription for Compute Engine VM
gcloud pubsub subscriptions create vm-subscriber-sub --topic=$TOPIC --project=$PROJECT_ID

# 3. Subscription for Local Machine
gcloud pubsub subscriptions create local-subscriber-sub --topic=$TOPIC --project=$PROJECT_ID
```

---

### 4. Deploy Publisher Cloud Function (GCS Trigger)
From directory `publisher/`:
```bash
cd publisher
gcloud functions deploy gcs-trigger-publisher \
    --gen2 \
    --runtime=python310 \
    --region=$REGION \
    --source=. \
    --entry-point=gcs_trigger_publisher \
    --trigger-event-filters="type=google.cloud.storage.object.v1.finalized" \
    --trigger-event-filters="bucket=$INPUT_BUCKET" \
    --set-env-vars=TOPIC_ID=$TOPIC,PROJECT_ID=$PROJECT_ID \
    --project=$PROJECT_ID
```

---

### 5. Deploy Subscriber Cloud Function (Pub/Sub Trigger)
From directory `subscriber_cf/`:
```bash
cd ../subscriber_cf
gcloud functions deploy pubsub-subscriber-cf \
    --gen2 \
    --runtime=python310 \
    --region=$REGION \
    --source=. \
    --entry-point=pubsub_subscriber_cf \
    --trigger-topic=$TOPIC \
    --set-env-vars=OUTPUT_BUCKET=$OUTPUT_BUCKET \
    --project=$PROJECT_ID
```

---

### 6. Set Up and Run Compute Engine VM Subscriber

1. **Create VM Instance** with Cloud Storage and Pub/Sub permissions:
```bash
gcloud compute instances create ibd-subscriber-vm \
    --zone=us-central1-a \
    --machine-type=e2-micro \
    --scopes=https://www.googleapis.com/auth/cloud-platform \
    --project=$PROJECT_ID
```

2. **Copy code to VM and run**:
```bash
# Upload code to VM
gcloud compute scp subscriber_vm/subscriber_vm.py subscriber_vm/requirements.txt ibd-subscriber-vm:~/ --zone=us-central1-a --project=$PROJECT_ID

# SSH into VM
gcloud compute ssh ibd-subscriber-vm --zone=us-central1-a --project=$PROJECT_ID
```

3. **Inside the VM shell**:
```bash
sudo apt update && sudo apt install -y python3-pip python3-venv
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# Start VM Subscriber
python3 subscriber_vm.py \
    --project-id=YOUR_PROJECT_ID \
    --subscription-id=vm-subscriber-sub \
    --output-bucket=YOUR_PROJECT_ID-ibd-output
```
*(Keep this terminal open to show logs)*

---

### 7. Run Local Machine Subscriber

On your local workstation:
1. Ensure application default credentials:
```powershell
gcloud auth application-default login
```
2. Navigate to `subscriber_local/` and run:
```powershell
cd subscriber_local
pip install -r requirements.txt
python subscriber_local.py --project-id YOUR_PROJECT_ID --subscription-id local-subscriber-sub --output-bucket YOUR_PROJECT_ID-ibd-output
```
*(Keep this terminal open to show logs)*

---

## 8. Test the Entire Workflow

While both **VM Subscriber** and **Local Subscriber** terminals are actively running:

Upload `input.txt` to the input bucket:
```powershell
gcloud storage cp ..\input.txt gs://$env:INPUT_BUCKET/input.txt
```

### What Happens Automatically:
1. **GCS** triggers `gcs-trigger-publisher`.
2. **Publisher** posts message to `file-processing-topic`.
3. **All 3 Subscribers** receive the message simultaneously:
   - **Cloud Function Subscriber**: Logs to Cloud Logging & writes `gs://...-output/output_cf_input.txt`
   - **VM Subscriber**: Logs to VM terminal & writes `gs://...-output/output_vm_input.txt`
   - **Local Subscriber**: Logs to local terminal & writes `gs://...-output/output_local_input.txt`

---

## 9. Submission Checklist

- [ ] **Code Files (.py)**:
  - Publisher Cloud Function (`publisher/main.py`)
  - Subscriber Cloud Function (`subscriber_cf/main.py`)
  - VM subscriber script (`subscriber_vm/subscriber_vm.py`)
  - Local subscriber script (`subscriber_local/subscriber_local.py`)
- [ ] **Input & Output Files**:
  - `input.txt` (with tied maximum length lines)
  - `output_cf_input.txt`, `output_vm_input.txt`, `output_local_input.txt` downloaded from GCS
- [ ] **Screenshots**:
  1. Pub/Sub Topic and Subscriptions list in GCP Console
  2. Cloud Functions list showing both functions deployed and healthy
  3. VM terminal displaying subscriber output
  4. Local terminal displaying subscriber output
  5. Cloud Function logs in Cloud Logging displaying subscriber output
  6. GCS before and after showing input bucket and generated files in output bucket
- [ ] **Screencast**:
  - Upload `input.txt` to GCS.
  - Show real-time execution across local terminal, VM terminal, Cloud Function logs, and the resulting files appearing in the output bucket.
