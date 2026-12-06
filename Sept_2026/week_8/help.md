- create a cluster
```
# Delete existing cluster
gcloud dataproc clusters delete gokul-s-dataproc-cluster \
  --region=asia-south1 --quiet

# Create new one in us-central1 (same region as Kafka VM)
gcloud dataproc clusters create gokul-s-dataproc-cluster \
  --project project-c38127c2-5130-4284-af3 \
  --region us-central1 \
  --single-node \
  --master-machine-type e2-standard-2 \
  --master-boot-disk-size 32GB \
  --master-boot-disk-type pd-standard \
  --max-idle 60m \
  --optional-components JUPYTER \
  --enable-component-gateway
```
- ssh into the cluster 
```
gcloud compute ssh --project=project-c38127c2-5130-4284-af3 --zone=asia-south1-a gokul-s-dataproc-cluster-m
```

- with 2 worker nodes
```
# Delete existing cluster
gcloud dataproc clusters delete gokul-s-dataproc-cluster \
  --region=asia-south1 --quiet

# Create new one in us-central1 (same region as Kafka VM)
gcloud dataproc clusters create gokul-s-dataproc-cluster \
  --project project-c38127c2-5130-4284-af3 \
  --region us-central1 \
  --single-node \
  --master-machine-type e2-standard-2 \
  --master-boot-disk-size 32GB \
  --master-boot-disk-type pd-standard \
  --max-idle 60m
```