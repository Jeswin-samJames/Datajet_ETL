import sys,os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from common.common_file import *
from common.session import SessionManager

import json
import traceback
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
import tempfile

# Import local modules
# sys.path.append(os.path.join(os.path.dirname(__file__), 'S3_tables'))
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from Utils.load_config import LoadConfig
from reader.reader import ReaderUtils

# Add s3tables folder to path
sys.path.append(os.path.join(os.path.dirname(__file__), 'S3_tables'))
from S3_tables.l1_table_creation import table_creation  

script_name = os.path.splitext(os.path.basename(__file__))[0] if '__file__' in globals() else 'pipeline_script'
local_log_path, s3_key = None, None
local_log_path, s3_key = setup_logger("common_process", script_name)
logger = logging.getLogger()


warehouse_base = "s3://l1-pro-input-data-bucket/tables"

# Set up Spark session
spark = SessionManager().get_spark_session(warehouse_base)

# Read config
# config_path = os.path.join('config', 'common_tbls_config.json')
config_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "config", "common_tbls_config.json"))
print('config apth:',config_path)


# if not os.path.isfile(config_path):
#     raise FileNotFoundError(f"Configuration file not found at {config_path}")

config = LoadConfig.load_config(spark, config_path)
print(f"Loaded config: {config}")
schema = config['schema']
partition = config.get('partition', '')
storage_type = config.get("storage_type", "iceberg").lower()

tables = [
    config['job_run_table'],
    config['job_status_table']
]

# Set up Spark session
# spark = SessionManager().get_spark_session(warehouse_base)

# Iterate and create each table
for table in tables:
    logger.info(f"Processing table: {schema}.{table}")

    try:
        schema = schema.lower()
        table = table.lower()
        table_creation(spark, schema, table, logging, partition, config, storage_type,warehouse_base)
        logger.info(f"Successfully created table: {schema}.{table}")
    except Exception as e:
        logger.error(f"Failed to create table {schema}.{table}: {e}")

# Stop Spark
spark.stop()
