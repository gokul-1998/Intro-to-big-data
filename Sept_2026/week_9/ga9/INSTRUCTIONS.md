# Week 9 GA9 — Complete GCP Execution Guide

## 1. Files Created in `Sept_2026/week_9/ga9/`
- `prepare_data.py` — Generates `data/train.csv` (1,500 rows), `data/test_sample.csv` (10 unlabeled rows), and `data/test_sample_expected.csv` (10 rows with expected labels).
- `train_dt.py` — PySpark Decision Tree training + 3-fold `CrossValidator` hyperparameter tuning, prints best hyperparameters, retrains a fresh `DecisionTreeClassifier` pipeline with those best parameters, and saves the `PipelineModel` to GCS.
- `predict_dt.py` — PySpark inference script that loads the saved `PipelineModel` from GCS, predicts on the uploaded test CSV, prints predictions to Dataproc driver logs, and saves predictions CSV to GCS.
- `cloud_function/main.py` & `cloud_function/requirements.txt` — Cloud Function (Gen 2) triggered on GCS uploads under `week_9/test_inputs/*.csv` that submits `predict_dt.py` to Dataproc.

---

## 2. Verified GCP Project & Bucket Configuration
`gcloud` is authenticated as `sawhneyridhi308@gmail.com` with active project **`project-c38127c2-5130-4284-af3`** (Project Number: `1017928298781`) and bucket **`gokul_ibd_bucket`** (location: `US-EAST1`).

Set these variables in **PowerShell** (or adapt to Bash if using Cloud Shell):

```powershell
$PROJECT_ID = "project-c38127c2-5130-4284-af3"
$PROJECT_NUMBER = "1017928298781"
$BUCKET = "gokul_ibd_bucket"
$TRIGGER_BUCKET = "gokul_ibd_week9_test_inputs"  # Dedicated bucket for test CSV uploads (avoids triggering older functions on gokul_ibd_bucket)
$BUCKET_LOCATION = "us-east1"    # Matches gokul_ibd_bucket location (US-EAST1)
$REGION = "us-east1"             # Co-located Dataproc region (avoids cross-region GCS latency/egress)
$GCF_REGION = "us-east1"         # Cloud Function Gen 2 region
$CLUSTER = "gokul-s-dataproc-cluster"
```

Create the dedicated test-upload trigger bucket (in `us-east1`):

```powershell
gcloud storage buckets create "gs://${TRIGGER_BUCKET}" --project=$PROJECT_ID --location=$BUCKET_LOCATION
```

---

## 3. Enable APIs & Grant IAM Permissions

```powershell
gcloud config set project $PROJECT_ID

gcloud services enable `
  dataproc.googleapis.com `
  cloudfunctions.googleapis.com `
  cloudbuild.googleapis.com `
  eventarc.googleapis.com `
  run.googleapis.com `
  storage.googleapis.com

# Allow the default Compute Engine / Cloud Function service account to submit Dataproc jobs & read/write GCS
gcloud projects add-iam-policy-binding $PROJECT_ID `
  --member="serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" `
  --role="roles/dataproc.editor"

gcloud projects add-iam-policy-binding $PROJECT_ID `
  --member="serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" `
  --role="roles/eventarc.eventReceiver"

# Ensure Cloud Storage service agent can publish Eventarc events
$GCS_SA = gcloud storage service-agent --project=$PROJECT_ID
gcloud projects add-iam-policy-binding $PROJECT_ID `
  --member="serviceAccount:$GCS_SA" `
  --role="roles/pubsub.publisher"
```

---

## 4. Upload Scripts & Training Data to GCS

From `d:\gokul_repos\iitm\Intro-to-big-data\Sept_2026\week_9\ga9`:

```powershell
gcloud storage cp data/train.csv "gs://${BUCKET}/week_9/data/train.csv"
gcloud storage cp train_dt.py "gs://${BUCKET}/week_9/scripts/train_dt.py"
gcloud storage cp predict_dt.py "gs://${BUCKET}/week_9/scripts/predict_dt.py"
```

---

## 5. Create Dataproc Cluster & Run Training + CrossValidator Job

```powershell
gcloud dataproc clusters create $CLUSTER `
  --project=$PROJECT_ID `
  --region=$REGION `
  --single-node `
  --master-machine-type=e2-standard-2 `
  --master-boot-disk-size=50GB `
  --master-boot-disk-type=pd-standard `
  --max-idle=60m

gcloud dataproc jobs submit pyspark "gs://${BUCKET}/week_9/scripts/train_dt.py" `
  --project=$PROJECT_ID `
  --region=$REGION `
  --cluster=$CLUSTER `
  '--' `
  "gs://${BUCKET}/week_9/data/train.csv" `
  "gs://${BUCKET}/week_9/models/dt_model"
```

Verify in the job output:
- `CROSS-VALIDATION BEST MODEL REPORT` (best CV accuracy, validation accuracy, best `maxDepth`, `maxBins`, `impurity`)
- `Retrained tree depth=...`
- `Model successfully saved to GCS.`

---

## 6. Deploy the Google Cloud Function (Gen 2)

```powershell
gcloud functions deploy trigger-dt-inference `
  --gen2 `
  --project=$PROJECT_ID `
  --runtime=python312 `
  --region=$GCF_REGION `
  --source=.\cloud_function `
  --entry-point=trigger_dataproc_inference `
  --trigger-location=$BUCKET_LOCATION `
  --trigger-event-filters="type=google.cloud.storage.object.v1.finalized" `
  --trigger-event-filters="bucket=${TRIGGER_BUCKET}" `
  --set-env-vars="PROJECT_ID=${PROJECT_ID},REGION=${REGION},CLUSTER_NAME=${CLUSTER},MODEL_GCS_PATH=gs://${BUCKET}/week_9/models/dt_model,SCRIPT_GCS_PATH=gs://${BUCKET}/week_9/scripts/predict_dt.py,OUTPUT_BUCKET=${BUCKET},OUTPUT_PREFIX=week_9/predictions/" `
  --timeout=300s
```

---

## 7. Trigger End-to-End Inference & Capture Logs

Upload the 10-row test CSV to the trigger bucket:

```powershell
gcloud storage cp data/test_sample.csv "gs://${TRIGGER_BUCKET}/test_sample.csv"
```

Wait ~30–60 seconds, then check the Cloud Function logs (take a screenshot here for submission):

```powershell
gcloud functions logs read trigger-dt-inference `
  --gen2 `
  --project=$PROJECT_ID `
  --region=$GCF_REGION `
  --limit=50
```

Check the Dataproc inference job output and saved predictions CSV in GCS:

```powershell
gcloud dataproc jobs list --project=$PROJECT_ID --region=$REGION --limit=5
gcloud storage ls "gs://${BUCKET}/week_9/predictions/test_sample_predictions/"
gcloud storage cat "gs://${BUCKET}/week_9/predictions/test_sample_predictions/*.csv"
```

Compare against `data/test_sample_expected.csv`!

---

## 8. Clean Up Cluster When Done (to Save Credits)

```powershell
gcloud dataproc clusters delete $CLUSTER --project=$PROJECT_ID --region=$REGION --quiet
```
