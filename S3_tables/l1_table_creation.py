import sys,os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from common.common_file import *
import re
from pyspark.sql.utils import AnalysisException
from datetime import datetime


# Set up path to import from root directory
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from common.session import SessionManager
from S3_tables.open_table_utils import OpenTableUtils
from Utils.Utils import Utils

# Initialize Spark session
# spark = SessionManager.get_spark_session()

def table_creation(spark, schema_name, table_name, logging, partition, config, storage_type, warehouse_base):
    """
    Creates a table in either S3 or Iceberg based on the storage_type in config.
    Skips creation if the table already exists.
    
    """
    schema_name = schema_name.lower()
    table_name = table_name.lower()
    qualified_name = f"{schema_name}.{table_name}"

    # storage_type = config.get("storage_type", "iceberg").lower()
 
    # Check if table exists using proper catalog
    if storage_type == "s3":
        if OpenTableUtils.s3_table_exists(spark, qualified_name):
            logging.info(f"{qualified_name} already exists in S3 — skipped.")
            return
    elif storage_type == "iceberg":
        if OpenTableUtils.iceberg_table_exists(spark, qualified_name):
            logging.info(f"{qualified_name} already exists in Iceberg — skipped.")
            return
    else:
        logging.error(f"Unknown storage_type '{storage_type}' for {qualified_name}")
        return

    # Read DDL file as DataFrame (instead of with open)
    ddl_folder_path = os.path.join(os.path.dirname(__file__), ddl_folder)
    ddl_path = os.path.join(ddl_folder_path, f"{schema_name}.{table_name}.sql")

    if not os.path.exists(ddl_path):
        raise FileNotFoundError(f"DDL file not found: {ddl_path}")

    try:
        ddl_df = spark.read.text(ddl_path)
        raw_ddl = "\n".join(row['value'] for row in ddl_df.collect())
    except Exception as e:
        logging.error(f"Failed to read DDL file for {qualified_name}: {e}")
        return

    try:
        columns_ddl = Utils.make_iceberg_compatible(spark, raw_ddl)
    except Exception as e:
        logging.error(f"Failed to parse columns for {qualified_name}: {e}")
        return

    # Create namespace if not exists
    if storage_type == "s3":
        OpenTableUtils.create_namespace(spark, schema_name)
        OpenTableUtils.create_s3_table(spark, schema_name, table_name, columns_ddl, partition, warehouse_base)
    elif storage_type == "iceberg":
        OpenTableUtils.create_namespace(spark, schema_name)
        OpenTableUtils.create_iceberg_table(spark, schema_name, table_name, columns_ddl, partition, warehouse_base)

