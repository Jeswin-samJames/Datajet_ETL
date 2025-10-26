import os
import boto3
import json
import logging
import sys
from datetime import datetime, date
from dotenv import load_dotenv
import fsspec
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import lit
from concurrent.futures import ThreadPoolExecutor, as_completed
import tempfile
import re

# Config file paths
l0_config_file = "config/l0_table_config.json"

# Environment setup
env = 'local'

if env == 'local':
    load_dotenv()
    session = boto3.Session(
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        aws_session_token=os.getenv("AWS_SESSION_TOKEN")
    )
    region_name = os.getenv("AWS_REGION", "us-east-1")    
    s3 = session.client('s3', region_name='us-east-1')
    cloudwatch = session.client('cloudwatch', region_name='us-east-1')
    bedrock_client = session.client("bedrock-runtime", region_name=region_name)
else:
    s3 = boto3.client('s3', region_name='us-east-1')
    cloudwatch = boto3.client('cloudwatch', region_name='us-east-1')
    bedrock_client = boto3.client("bedrock-runtime", region_name='us-east-1')

# common tables info
ddl_folder = "ddls"
job_run_table = "job_run_meta"
job_status_table = "job_status"

# Log storage config
log_dir = "logs"
date = datetime.today().strftime('%Y%m%d')
bucket_name = 'l2-output-data-bucket'


# setting logging
def setup_logger(job_id, script_name):
    """
    Sets up the logging configuration.
    Returns the local log path and corresponding S3 key.
    """
    # Clean up any existing handlers
    for handler in logging.root.handlers[:]:
        logging.root.removeHandler(handler)

    temp_dir = tempfile.gettempdir()
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    log_filename = f"{script_name}_{timestamp}.log"
    local_log_path = os.path.join(temp_dir, log_filename)
    s3_log_key = f"{log_dir}/{job_id}/{date}/{log_filename}"

    # Configure logging
    logging.basicConfig(
        filename=local_log_path,
        filemode='w',
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s'
    )

    # Also print logs to console
    logging.getLogger().addHandler(logging.StreamHandler(sys.stdout))

    return local_log_path, s3_log_key


# upload log file to s3 bucket
def upload_log_to_s3(local_path, s3_key):
    """
    Uploads a local log file to a specified location in an S3 bucket.
    """
    try:
        s3.upload_file(local_path, bucket_name, s3_key)
        logging.info(f"Log uploaded to s3://{bucket_name}/{s3_key}")
    except Exception as e:
        logging.error(f"Failed to upload log to S3: {str(e)}")


BUCKET_NAME = "l1-pro-input-data-bucket"
FILE_KEY = "validation/validation_result.json"