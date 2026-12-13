"""PySpark batch inference job for Dataproc triggered by Cloud Function.

Arguments:
1. model_gcs_path: GCS path to the saved Spark PipelineModel.
2. test_csv_gcs_path: GCS path to the uploaded test CSV (~10 rows).
3. output_gcs_path (optional): GCS directory path to write prediction CSVs.
"""

import os
import sys
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession


VECTOR_COLS = ["rawFeatures", "indexedFeatures", "rawPrediction", "probability"]


def derive_output_path(test_csv_gcs_path: str) -> str:
    """Build a default predictions output path in the same GCS bucket."""
    without_scheme = test_csv_gcs_path.replace("gs://", "", 1)
    bucket = without_scheme.split("/", 1)[0]
    base_name = os.path.splitext(os.path.basename(without_scheme))[0]
    return f"gs://{bucket}/week_9/predictions/{base_name}_predictions"


def main() -> None:
    if len(sys.argv) < 3:
        raise SystemExit(
            "Usage: predict_dt.py <model_gcs_path> <test_csv_gcs_path> [output_gcs_path]"
        )

    model_gcs_path = sys.argv[1]
    test_csv_gcs_path = sys.argv[2]
    output_gcs_path = sys.argv[3] if len(sys.argv) > 3 else derive_output_path(test_csv_gcs_path)

    spark = SparkSession.builder.appName("DecisionTreeGCSInference").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    print(f"Loading saved Spark ML model from: {model_gcs_path}")
    model = PipelineModel.load(model_gcs_path)

    print(f"Loading test CSV from: {test_csv_gcs_path}")
    test_df = spark.read.csv(test_csv_gcs_path, header=True, inferSchema=True)

    predictions = model.transform(test_df)

    # Drop vector columns so output can be cleanly logged and exported to CSV
    export_df = predictions.drop(*[c for c in VECTOR_COLS if c in predictions.columns])

    print("\n" + "=" * 60)
    print(f"PREDICTIONS FOR: {test_csv_gcs_path}")
    print("=" * 60)
    export_df.show(50, truncate=False)

    print(f"Writing prediction CSV to: {output_gcs_path}")
    export_df.coalesce(1).write.mode("overwrite").csv(output_gcs_path, header=True)
    print("Inference job completed successfully.")

    spark.stop()


if __name__ == "__main__":
    main()
