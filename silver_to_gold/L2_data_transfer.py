# import required modules
import sys
import os

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

import json
import boto3
from jinja2 import Template
from py4j.protocol import Py4JJavaError
from pyspark.sql.utils import AnalysisException
# from application_manager import ApplicationManager
from common.session import SessionManager
from reader.reader import ReaderUtils
# from writer import WriterUtils
from Utils import Utils

sys.path.append(os.path.join(os.path.dirname(__file__), 'S3_tables'))
from common.common_file import *

os.environ["SPARK_VERSION"] = "3.3"

# --- Setup logging ---

script_name = os.path.splitext(os.path.basename(__file__))[0] if '__file__' in globals() else 'pipeline_script'
local_log_path, s3_key = None, None
local_log_path, s3_key = setup_logger("L2_data_transfer", script_name)
# logger = logging.getLogger()


logging.info("l2 Pipeline started..")

# --- Initialize SparkSession ---
spark = SessionManager.get_spark_session(warehouse_base = "s3://l1-pro-input-data-bucket/tables")

def main():
    def load_config():
        # current directory of this file (e.g., .../DataJet/silver_to_gold)
        current_dir = os.path.dirname(os.path.abspath(__file__))

        # project root (go one level up → .../DataJet)
        project_root = os.path.dirname(current_dir)

        # build path to config (inside DataJet/config/l2_config/L2_config.json)
        config_path = os.path.join(project_root, "config", "l2_config", "L2_config.json")

        try:
            with open(config_path, "r") as f:
                config = json.load(f)
                print(f"Loaded config from: {config_path}")
                return config
        except Exception as e:
            raise RuntimeError(f"Failed to load config: {e}")
    
    config = load_config()
    

    # sql file existed or not in s3 bucket 
    def file_existance_check(s3, bucket_name, file_key):
        from botocore.exceptions import ClientError
        try:
            s3.head_object(Bucket=bucket_name, Key=file_key)
            print("File exists ")
            return True
        except ClientError as e:
            if e.response['Error']['Code'] == "404":
                print("File does not exist ")
                return False
            else:
                print("File does not exist ")
                raise  # Some other error

    file_existance_check(s3,config.get('bucket_name', None), config.get('file_key', None))

    # get file from s3 and run sql, data frame creation
    def get_sql_from_s3(s3, bucket_name, file_key):
        response = s3.get_object(Bucket=bucket_name, Key=file_key)
        
        # Read SQL content as string
        sql_query = response['Body'].read().decode("utf-8")
        return sql_query

    query = get_sql_from_s3(s3,config.get('bucket_name', None), config.get('file_key', None))

    def table_creation(spark, df, target_table):
        """
        Creates or appends to an Iceberg table in Glue catalog.
        If table exists → append.
        If table does not exist → create it.
        """
        # Add partition column with static date

        try:
            full_table_name = f"glue_cat.ex_cargo.{target_table}"

            table_exists = spark.catalog.tableExists(full_table_name)

            if table_exists:
                (
                    df.writeTo(full_table_name)
                    .append()
                )
            else:
                (
                    df.writeTo(full_table_name)
                    .using("iceberg")
                    .option("format-version", "2")
                    .partitionedBy(config.get('partition'))
                    .create()
                )

        except Exception as e:
            raise

    try:
        df = spark.sql(query)
        table_creation(spark, df,config.get('target_table'))

    except Exception as e:
        raise e

try:
    main()
    logging.info("main function completed")
except Exception as e:
    logging.error("main function failed.")
    logging.error(f"Reason:{e}")
finally:
    upload_log_to_s3(local_log_path, s3_key)

