# Instructions
Dataset : https://www.kaggle.com/datasets/smeet888/global-air-quality-data15-days-hourly-50-cities

Global Air Quality Data (15 Days, Hourly, 50 Cities) on Kaggle

This dataset contains air quality observations at hourly granularity for 50 cities worldwide over a 15-day observation window.

## Problem Statement
    - You are working as part of the UN Sustainable Development Goals – Urban Health Index initiative, which evaluates environmental liveability across major global cities using real-time pollution indicators.

One of your primary datasets contains hourly air quality measurements across multiple pollutant types for 50 cities worldwide. Your goal is to design and implement an end-to-end, real-time streaming pipeline that publishes a continuous ranking of cities based on air quality stability and pollutant exposure.

Required Metrics
You must compute and track the following metrics over 8-hour sliding windows that slide every hour:

V1: Average Air Quality Index (AQI) over the last 8 hours.
V2: Maximum pollutant spike over the last 8 hours, defined as the highest value observed among pm25, pm10, no2, so2, o3, and co within the window.
For every hour in the dataset, your pipeline must emit a rank-ordered list containing all 50 cities with the following fields:

City name
V1 (Average AQI)
V2 (Maximum pollutant spike)
Ranking Rules
A city ranks higher (better air quality) if it has a lower V1 value.
Tie-breaker: If two or more cities have an identical V1, rank the city with the lower V2 value higher.
All 50 cities must appear in the final ranking for every valid window.
Implementation Constraints
You must implement the pipeline using the following Big Data streaming architecture on Google Cloud Platform (GCP):

1. Dataproc Cluster
PySpark batch job: Prepares, cleans, and validates raw data, then acts as a Kafka producer.
Spark Structured Streaming job: Consumes records from Kafka, computes the 8-hour sliding windows, and outputs the final city rankings.
2. Kafka Virtual Machine
Deploy Apache Kafka on a dedicated Compute Engine VM (using either the "Kafka on Ubuntu" Google Cloud Marketplace image or a manual installation from scratch).
Kafka must run exclusively on this standalone VM, not on the Dataproc cluster nodes.
3. Streaming Pipeline Execution
The PySpark batch job on Dataproc must:

Read raw batch data directly from Google Cloud Storage (GCS).
Resolve data quality issues:
Fill missing hourly records per city by copying the data from the immediately preceding hour for that city.
Filter out or clean corrupt and malformed rows.
Handle unsorted inputs without assuming the source files follow chronological order.
Publish cleaned records sequentially to the designated Kafka topic on the Kafka VM.
The Spark Structured Streaming job on Dataproc must:

Ingest the incoming data stream from the Kafka topic.
Apply appropriate streaming windowing constructs to compute V1 and V2 over 8-hour windows sliding every hour.
Calculate and emit the ranked list of all 50 cities for each hourly window according to the ranking rules.
Data Assumptions
Do not assume:Data files are sorted chronologically.
Data has continuous timestamps without hourly gaps.
All incoming rows are clean or valid.
Assume:Input files contain both missing hours and corrupt rows that require handling.
Submission Requirements - Form to Submit
Submit your work using the official submission form with the following artifacts:

Complete source code for both the batch producer job and the streaming consumer job.
Screenshots and an uninterrupted screen recording with audio explanation demonstrating the complete pipeline flow: Producer → Kafka → Structured Streaming → console output.
Clear evidence that each stage runs on separate infrastructure: Producer and Consumer on Dataproc, and the Kafka broker on a distinct VM. Executing the entire pipeline on a single machine is strictly prohibited.
Completed IBD OPPE LLM Reference Documentation template.
A live demonstration showing at least 3 consecutive streaming window outputs.
Demonstration Note: You may temporarily reduce the window duration during the live demo to ensure outputs generate within the time limit. However, your submitted code must support the specified 8-hour window.
All work must be completed independently. Do not discuss the exam or share solutions with others.

Evaluation Rubric (100 Marks)
Evaluation Component	Marks
Live demonstration of working pipeline (demonstrating and explaining data flow across stages)	40
Consumer implementation (Spark Structured Streaming job)	20
Producer implementation (PySpark batch data cleaning job)	15
Dedicated Kafka setup and configuration	15
Explanation of data transformations and output results	10
Important Note: Marks for explaining component logic are integrated directly into the respective sections above. If the entire pipeline runs on a single machine without proper architectural separation, the total grade is capped at a maximum of 40/100 marks, regardless of functionality.
Video Recording & Live Execution Instructions
Begin the recording by initiating a live execution run of the entire pipeline.
Demonstrate the active data flow across all distinct components (Batch Producer, Kafka Broker, and Spark Structured Streaming Consumer).
Display the operational output at each intermediate stage before showing the final ranked output.
Verbally explain the pipeline logic and how records propagate through each stage.
Execute everything live. Pre-recorded runs, static logs, and pre-generated output files are not accepted.
Ensure the screen recording is clear, legible, and continuous without skipped steps or cutoffs.

