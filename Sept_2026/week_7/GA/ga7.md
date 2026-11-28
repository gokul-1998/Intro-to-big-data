Week 7 Graded Assignment 6
Submission form

- Design and demonstrate an event-driven workflow on Google Cloud Platform (GCP) that reacts automatically when a text file is uploaded to a Cloud Storage bucket and processes that file through multiple independent subscribers connected to a common Pub/Sub topic.

- A file upload must trigger a Cloud Function that publishes file metadata to Pub/Sub.

- The same message must then be consumed and processed by three subscribers implemented on:

- a Cloud Function,
- a Compute Engine VM,
- your local machine.
Each subscriber should perform identical logic and operate independently.

- Processing Requirement
-   Subscribers read the file info from pub/sub topic and get the file content from GCS.
- Determine the longest line or lines by character length.
0 If several lines share the same maximum length, all must appear in the output.
Produce an output file showing
the input file name,
the maximum line length
the longest line contents.
Submission Requirements
.py files of publisher Cloud Function, subscriber Cloud Function, VM subscriber script and local subscriber script
Input file and the corresponding output from GCS.
Screenshots demonstrating Pub/Sub setup, Cloud Functions, VM run, local run, and GCS before / after.
Screencast showing the complete workflow from file upload to result generation.
Note
The input text file must contain more than one line of identical maximum length to verify correct handling of ties.
All tasks must be executed on GCP (except local subscriber script) using GCS for input and output.
All the outputs should be printed/logged in console also
Submissions past the deadline will not be evaluated.