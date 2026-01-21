from flask import Flask, request, jsonify
import boto3
import json
import os
from datetime import datetime, timezone

with open("s3_bucket_secrets.json", "r") as f:
    amazon_s3_secrets = json.load(f)

# S3 client using root credentials (or IAM user credentials)
# Create S3 client with root user credentials
s3_client = boto3.client(
    's3',
    aws_access_key_id=amazon_s3_secrets["aws_access_key_id"],
    aws_secret_access_key=amazon_s3_secrets["aws_secret_access_key"],
    region_name='eu-central-1'  # Change if needed
)
BUCKET = "hcp-8b40cf9e-4ef4-4eb6-8da8-32f9f911183e"
def save_to_s3(question, answer):
    timestamp = datetime.now(timezone.utc).isoformat()
    record = {
        "question": question,
        "answer": answer,
        "timestamp": timestamp
    }

    key = f"question_answer/{timestamp}.json"
    s3_client.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=json.dumps(record),
        ContentType="application/json"
    )
    return key