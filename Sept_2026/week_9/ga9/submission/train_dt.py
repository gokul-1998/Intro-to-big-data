"""PySpark Decision Tree training with CrossValidator hyperparameter tuning.

Converted from the Databricks Scala Decision Trees notebook pattern to PySpark:
1. Load training data from GCS.
2. Fit StringIndexer on labels, assemble/index features with VectorAssembler & VectorIndexer.
3. Tune DecisionTreeClassifier using CrossValidator + ParamGridBuilder.
4. Report best hyperparameters and evaluation metrics.
5. Retrain a fresh DecisionTreeClassifier pipeline using the best hyperparameters.
6. Save the final PipelineModel to GCS.
"""

import sys
from pyspark.ml import Pipeline
from pyspark.ml.classification import DecisionTreeClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import IndexToString, StringIndexer, VectorAssembler, VectorIndexer
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import SparkSession


NON_FEATURE_COLS = {"row_id", "label", "indexedLabel"}


def build_pipeline(feature_cols: list[str], labels: list[str], dt: DecisionTreeClassifier) -> Pipeline:
    """Create the feature + DecisionTree + label-converter pipeline.

    Fitting StringIndexer outside the Pipeline keeps inference compatible with
    unlabeled test CSVs while preserving IndexToString label decoding.
    """
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="rawFeatures")
    feature_indexer = VectorIndexer(
        inputCol="rawFeatures",
        outputCol="indexedFeatures",
        maxCategories=4,
    )
    label_converter = IndexToString(
        inputCol="prediction",
        outputCol="predictedLabel",
        labels=labels,
    )
    return Pipeline(stages=[assembler, feature_indexer, dt, label_converter])


def main() -> None:
    if len(sys.argv) < 3:
        raise SystemExit("Usage: train_dt.py <train_csv_gcs_path> <model_output_gcs_path>")

    train_csv_path = sys.argv[1]
    model_output_path = sys.argv[2]

    spark = SparkSession.builder.appName("DecisionTreeCrossValidatorTraining").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    print(f"Loading training dataset from: {train_csv_path}")
    raw_df = spark.read.csv(train_csv_path, header=True, inferSchema=True)

    feature_cols = [c for c in raw_df.columns if c not in NON_FEATURE_COLS]
    print(f"Detected feature columns ({len(feature_cols)}): {feature_cols}")

    label_indexer = StringIndexer(inputCol="label", outputCol="indexedLabel").fit(raw_df)
    indexed_df = label_indexer.transform(raw_df)

    train_df, val_df = indexed_df.randomSplit([0.8, 0.2], seed=42)
    print(f"Training rows: {train_df.count()}, Validation rows: {val_df.count()}")

    dt = DecisionTreeClassifier(
        labelCol="indexedLabel",
        featuresCol="indexedFeatures",
        seed=42,
    )
    pipeline = build_pipeline(feature_cols, label_indexer.labels, dt)

    param_grid = (
        ParamGridBuilder()
        .addGrid(dt.maxDepth, [3, 5, 8, 12])
        .addGrid(dt.maxBins, [16, 32, 64])
        .addGrid(dt.impurity, ["gini", "entropy"])
        .build()
    )

    evaluator = MulticlassClassificationEvaluator(
        labelCol="indexedLabel",
        predictionCol="prediction",
        metricName="accuracy",
    )

    cv = CrossValidator(
        estimator=pipeline,
        estimatorParamMaps=param_grid,
        evaluator=evaluator,
        numFolds=3,
        seed=42,
    )

    print(f"Running 3-fold CrossValidator over {len(param_grid)} parameter combinations...")
    cv_model = cv.fit(train_df)

    # Report CV grid results and best parameters
    best_idx = max(range(len(cv_model.avgMetrics)), key=lambda i: cv_model.avgMetrics[i])
    best_cv_acc = cv_model.avgMetrics[best_idx]
    best_param_map = cv_model.getEstimatorParamMaps()[best_idx]

    best_max_depth = best_param_map[dt.maxDepth]
    best_max_bins = best_param_map[dt.maxBins]
    best_impurity = best_param_map[dt.impurity]

    val_predictions = cv_model.transform(val_df)
    val_accuracy = evaluator.evaluate(val_predictions)

    print("\n" + "=" * 60)
    print("CROSS-VALIDATION BEST MODEL REPORT")
    print("=" * 60)
    print(f"Best CV Accuracy:         {best_cv_acc:.4f}")
    print(f"Validation Accuracy:      {val_accuracy:.4f}")
    print(f"Best maxDepth:            {best_max_depth}")
    print(f"Best maxBins:             {best_max_bins}")
    print(f"Best impurity:            {best_impurity}")
    print("=" * 60 + "\n")

    # Retrain Decision Tree model using the best hyperparameters on the full dataset
    print("Retraining final Decision Tree model with best hyperparameters...")
    best_dt = DecisionTreeClassifier(
        labelCol="indexedLabel",
        featuresCol="indexedFeatures",
        maxDepth=best_max_depth,
        maxBins=best_max_bins,
        impurity=best_impurity,
        seed=42,
    )
    final_pipeline = build_pipeline(feature_cols, label_indexer.labels, best_dt)
    final_model = final_pipeline.fit(indexed_df)

    retrained_tree = final_model.stages[2]
    print(f"Retrained tree depth={retrained_tree.depth}, numNodes={retrained_tree.numNodes}")
    print(retrained_tree.toDebugString)

    print(f"Saving final PipelineModel to: {model_output_path}")
    final_model.write().overwrite().save(model_output_path)
    print("Model successfully saved to GCS.")

    spark.stop()


if __name__ == "__main__":
    main()
