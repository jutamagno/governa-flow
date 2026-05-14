#!/bin/bash
set -e

echo "Creating S3 buckets..."
awslocal s3 mb s3://governa-schemas
awslocal s3 mb s3://governa-samples
echo "S3 buckets created."
