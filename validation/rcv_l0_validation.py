from botocore.exceptions import ClientError, NoCredentialsError, EndpointConnectionError
import re
import os
import json

# Get current directory of this script
current_dir = os.path.dirname(__file__)

# Path to config/rcv_10_validation_config.json
rcv_10_path = os.path.join(current_dir, "config", "rcv_l0_validation_config.json")

#checking s3 connections 
def check_s3_connection(s3,log):
    try:
        s3.list_buckets()
        log.info("S3 connection established successfully.")
        return s3
    except NoCredentialsError:
        log.error("AWS credentials not found.")
    except EndpointConnectionError:
        log.error("Unable to connect to the S3 endpoint.")
    except ClientError as e:
        log.error(f"ClientError: {e}")
    return None


# read the data from l0 config file
try:
    with open(rcv_10_path) as f:
        table_config_valid = json.load(f)
        # logging.info("Successfully fetched data from config file")
except Exception as e:
    # logging.error(f"Failed to load config file: {str(e)}")
    raise e

class S3Validator:
    def __init__(self, s3_client, log, bucket_name, table_key):
        self.s3 = s3_client
        self.log = log
        self.bucket_name = bucket_name
        self.table_key = table_key
        self.config = self._load_config()

    def _load_config(self):
        """
        Load the configuration from the JSON file.
        Returns:
            dict: Configuration dictionary loaded from the JSON file.
        """
        current_dir = os.path.dirname(__file__)
        config_path = os.path.join(current_dir, "config", "rcv_l0_validation_config.json")
        try:
            with open(config_path) as f:
                return json.load(f)
        except Exception as e:
            raise RuntimeError(f"Failed to load config: {e}")

    def check_file_exists(self, bucket_name, table_key):
        """
        Check if the specific file exists in the S3 bucket.
        """
        try:
            config = self.config[table_key]
            schema = config["schema"]
            file_name = config["file_name"]
            data_path = config["data_path"]
            file_key = f"{data_path}/{schema}/{table_key}/{file_name}.tsv"

            self.s3.head_object(Bucket=bucket_name, Key=file_key)
            self.log.info(f"File '{file_name}' exists in s3://{bucket_name}/{file_key}")
            return True
        except ClientError as e:
            self.log.error(f"File not found in S3: {e}")
            return False

    def files_count(self, bucket_name, table_key):
        """
        Count the number of objects under the specific prefix in the S3 bucket.
        """
        try:
            config = self.config[table_key]
            schema = config["schema"]
            data_path = config["data_path"]
            prefix = f"{data_path}/{schema}/{table_key}/"

            paginator = self.s3.get_paginator("list_objects_v2")
            total_count = 0

            for page in paginator.paginate(Bucket=bucket_name, Prefix=prefix):
                if "Contents" in page:
                    total_count += len(page["Contents"])

            self.log.info(f"Total objects in s3://{bucket_name}/{prefix}: {total_count}")
            return total_count
        except ClientError as e:
            self.log.error(f"Error counting files in S3: {e}")
            return 0

    def run_validations(self, bucket_name, table_key):
        """
        Run validations listed in config[type] for the given table.
        """
        if table_key not in self.config:
            self.log.error(f"Table key '{table_key}' not found in config")
            return None

        checks = self.config[table_key].get("type", [])
        for check in checks:
            if hasattr(self, check):
                getattr(self, check)(bucket_name, table_key)
            else:
                self.log.warning(f"Unknown check '{check}' for table {table_key}")


