Question
Week 8 Graded Assignment 7
Submission Form

Build a streaming pipeline on GCP using Kafka and Spark Structured Streaming, with each component running on a separate resource.

Setup
Kafka Broker: Dedicated VM (Marketplace image or manual install).
Producer : Runs on a VM.
Consumer: Spark Structured Streaming on Dataproc.
Tasks
Create any input file ( ≥1000 rows) and upload to the bucket.
Implement a producer that publish to the Kafka topic:
Producer : emits batches of 10 records with 10 seconds between batches.
Producer stops after publishing 1000 records each.
Implement a Spark Streaming consumer that:
Read from the topic every 5 seconds.
Prints the count of rows seen in the last 10 seconds to console.
Run all two (both producers + consumer) simultaneously in separate windows and resources.
Ensure it’s clear in the consumer output or kafka testing console(default consumer.sh file) that both producers are being ingested
Submission
Python files for Producer and the Consumer.
Screenshots: Kafka broker running; both producers running; consumer console showing 10-sec window counts visible.
A short screencast of live demo, set up of resources, kafka testing, explanation of codes and pipeline
Notes
Kafka VM, Producer and Consumer must all be on separate resources.
Late submissions will not be evaluated.