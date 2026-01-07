#!/bin/bash

# Define color variables
RED=$(tput setaf 1)
GREEN=$(tput setaf 2)
YELLOW=$(tput setaf 3)
BLUE=$(tput setaf 4)
MAGENTA=$(tput setaf 5)
CYAN=$(tput setaf 6)
BOLD=$(tput bold)
RESET=$(tput sgr0)

clear

echo "${CYAN}${BOLD}==================================================================${RESET}"
echo "${CYAN}${BOLD}     GSP323 CHALLENGE LAB - AUTOMATED EXECUTION                  ${RESET}"
echo "${CYAN}${BOLD}==================================================================${RESET}"
echo

# Set default region as requested
export REGION="us-central1"
export PROJECT_ID=$(gcloud config get-value project)
export PROJECT_NUMBER=$(gcloud projects describe "$PROJECT_ID" --format="json" | jq -r '.projectNumber')

# Function to get input
get_input() {
    local prompt="$1"
    local var_name="$2"
    echo -n -e "${BOLD}${YELLOW}${prompt}${RESET} "
    read input
    export "$var_name"="$input"
}

# Gather inputs from your specific lab details
get_input "Enter Dataset Name (e.g., lab_862):" "DATASET"
get_input "Enter Table Name (e.g., customers_624):" "TABLE"
get_input "Enter Marking Bucket Name (qwiklabs-gcp-04...):" "BUCKET"
get_input "Enter Result Path for Task 3 (gs://BUCKET/task3...result):" "BUCKET_URL_1"
get_input "Enter Result Path for Task 4 (gs://BUCKET/task4...result):" "BUCKET_URL_2"

echo

# --- TASK 1: DATAFLOW & BIGQUERY ---
echo "${BLUE}${BOLD}[TASK 1] Creating BigQuery Dataset and Table...${RESET}"
bq mk $DATASET

echo '[
    {"type":"STRING","name":"guid"},
    {"type":"BOOLEAN","name":"isActive"},
    {"type":"STRING","name":"firstname"},
    {"type":"STRING","name":"surname"},
    {"type":"STRING","name":"company"},
    {"type":"STRING","name":"email"},
    {"type":"STRING","name":"phone"},
    {"type":"STRING","name":"address"},
    {"type":"STRING","name":"about"},
    {"type":"TIMESTAMP","name":"registered"},
    {"type":"FLOAT","name":"latitude"},
    {"type":"FLOAT","name":"longitude"}
]' > schema.json

bq mk --table $DATASET.$TABLE schema.json

echo "${MAGENTA}${BOLD}[TASK 1] Creating Storage Bucket and Running Dataflow...${RESET}"
gsutil mb gs://$BUCKET

gcloud dataflow jobs run challenge-job \
    --gcs-location gs://dataflow-templates-$REGION/latest/GCS_Text_to_BigQuery \
    --region $REGION \
    --worker-machine-type e2-standard-2 \
    --staging-location gs://$BUCKET/temp \
    --parameters \
inputFilePattern=gs://spls/gsp323/lab.csv,\
JSONPath=gs://spls/gsp323/lab.schema,\
outputTable=$PROJECT_ID:$DATASET.$TABLE,\
bigQueryLoadingTemporaryDirectory=gs://$BUCKET/bigquery_temp,\
javascriptTextTransformGcsPath=gs://spls/gsp323/lab.js,\
javascriptTextTransformFunctionName=transform

# --- TASK 2: DATAPROC ---
echo "${CYAN}${BOLD}[TASK 2] Creating Dataproc Cluster...${RESET}"
gcloud dataproc clusters create challenge-cluster \
    --region $REGION \
    --master-machine-type e2-standard-2 \
    --worker-machine-type e2-standard-2 \
    --num-workers 2 \
    --image-version 2.2-debian12 \
    --project $PROJECT_ID

echo "${YELLOW}${BOLD}[TASK 2] Copying data to HDFS...${RESET}"
# Running a shell job on the master node to handle HDFS copy
gcloud dataproc jobs submit shell \
    --cluster=challenge-cluster \
    --region=$REGION \
    --command="hdfs dfs -cp gs://spls/gsp323/data.txt /data.txt"

echo "${GREEN}${BOLD}[TASK 2] Submitting Spark Job...${RESET}"
gcloud dataproc jobs submit spark \
    --cluster=challenge-cluster \
    --region=$REGION \
    --class=org.apache.spark.examples.SparkPageRank \
    --jars=file:///usr/lib/spark/examples/jars/spark-examples.jar \
    -- /data.txt

# --- TASK 3: SPEECH-TO-TEXT ---
echo "${RED}${BOLD}[TASK 3] Processing Speech-to-Text...${RESET}"
# Enable API and create key if not exists
gcloud services enable speech.googleapis.com apikeys.googleapis.com

cat <<EOF > task3_request.json
{
  "config": {
      "encoding":"FLAC",
      "languageCode": "en-US"
  },
  "audio": {
      "uri":"gs://spls/gsp323/task3.flac"
  }
}
EOF

# Using access token for auth instead of API key for better reliability in labs
curl -s -X POST -H "Content-Type: application/json" \
    -H "Authorization: Bearer $(gcloud auth print-access-token)" \
    https://speech.googleapis.com/v1/speech:recognize \
    -d @task3_request.json > task3_result.json

gsutil cp task3_result.json $BUCKET_URL_1

# --- TASK 4: NATURAL LANGUAGE ---
echo "${BLUE}${BOLD}[TASK 4] Processing Natural Language API...${RESET}"
gcloud services enable language.googleapis.com

cat <<EOF > task4_request.json
{
  "document":{
    "type":"PLAIN_TEXT",
    "content":"Old Norse texts portray Odin as one-eyed and long-bearded, frequently wielding a spear named Gungnir and wearing a cloak and a broad hat."
  },
  "encodingType":"UTF8"
}
EOF

curl -s -X POST -H "Content-Type: application/json" \
    -H "Authorization: Bearer $(gcloud auth print-access-token)" \
    https://language.googleapis.com/v1/documents:analyzeEntities \
    -d @task4_request.json > task4_result.json

gsutil cp task4_result.json $BUCKET_URL_2

# --- CLEANUP & FINISH ---
echo
echo "${GREEN}${BOLD}=======================================================${RESET}"
echo "${GREEN}${BOLD}        CHALLENGE TASKS SUBMITTED SUCCESSFULLY!        ${RESET}"
echo "${GREEN}${BOLD}=======================================================${RESET}"
echo "${YELLOW}Please wait for Dataflow and Dataproc jobs to finish before checking progress.${RESET}"
