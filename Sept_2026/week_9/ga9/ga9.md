- Convert the Spark MLlib code shown at https://docs.databricks.com/_extras/notebooks/source/decision-trees.html to use the CrossValidator autotuner. 
- Note that the given code is in Scala, but we expect the solution in PySpark.

-  Report on the best performing model parameters.

- Retrain the Decision Tree model in PySpark using the best hyperparameters found by CrossValidator.

- Save the final trained model artifact into a GCS bucket.
- Create a Google Cloud Function (GCF) that triggers when a test CSV is uploaded to a bucket.

The GCF should:

- Submit a PySpark job on Google Cloud Dataproc, passing:
- the GCS path of the saved model, and
- the GCS path of the uploaded test CSV (≈10 rows).
- This Dataproc job must load the saved Spark ML model from GCS, run predictions on the uploaded test file, and log or write out the predictions.
- Training and hyperparameter tuning must run on Google Cloud Dataproc, with inputs/outputs stored in GCS.

- The inference job triggered by GCF must also run on Dataproc and use the same saved model from GCS.

Submission Requirements
- PySpark training/tuning code (.py or notebook)
- GCF source code and a screenshot of GCF logs.
- Important Note for All Assignments
- All assignments must be implemented and executed on Google Cloud Platform (GCP) using the specified services Local execution will not be accepted.
- Along with the code and output files, students must submit a screencast video (5–10 minutes) for each assignment. The video should cover:
- Explanation of the code logic.
- Pipeline/architecture explanation if applicable.
- Live demonstration of execution and the outputs/results.
- Resource setup in GCP
- Screencasts must be clear enough to verify that the work was completed by the student on GCP. Videos without audio will not be considered for evaluation
- Submissions past the deadline will not be evaluated.