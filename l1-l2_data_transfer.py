import sys
import os
import json
from py4j.protocol import Py4JJavaError
from pyspark.sql.functions import lit
import boto3
import traceback

os.environ["SPARK_VERSION"] = "3.3"
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ['HADOOP_HOME'] = 'C:/hadoop'
os.environ['hadoop.home.dir'] = 'C:/hadoop'
os.environ['PATH'] += os.pathsep + 'C:/hadoop/bin'

from common.session import SessionManager
from common.common_file import *
from Utils.Utils import *
from S3_tables.open_table_utils import *
from Utils.load_config import LoadConfig


def run_sql_from_s3(spark, sql_s3_path, input_tables):
    """
    Load input tables from Glue catalog, register them as temp views,
    then run SQL from an S3 file.
    """
    for tbl in input_tables:
        namespace = tbl["namespace"].lower()
        table_name = tbl["table_name"].lower()
        try:
            # spark.sql("SHOW TABLES IN glue_cat.app").show()
            df = spark.table(f"glue_cat.{namespace}.{table_name}")
            print(df)
            df.createOrReplaceTempView(table_name)  # use table_name as view name
            print(f"Registered {namespace}.{table_name} as temp view '{table_name}'")

        except Exception as e:
            traceback.print_exc()
            if hasattr(e, "java_exception"):
                print("Java Exception:", e.java_exception.toString())
                print("Java Stack Trace:", e.java_exception.getStackTrace())
                print(e)

    s3 = boto3.client("s3")
    bucket, key = sql_s3_path.replace("s3://", "").split("/", 1)
    sql_text = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    print(f"Executing SQL from {sql_s3_path}:\n{sql_text}")

    return spark.sql(sql_text)


def process_config_with_sql(spark, config):
    """
    Process a config that specifies input tables, output location, and SQL file.
    Runs the SQL, and writes the result to an Iceberg table in Glue Catalog.
    """
    try:
        table_config = config["table_config"]
        input_tables = table_config["input_tables"]
        output_path = table_config["output_data_path"]
        target_schema = table_config["target_namespace"].lower()
        target_table = table_config["target_table_name"].lower()
        partition_col = table_config.get("partition_col")  
        sql_file_path = table_config["sql_file_path"]

        if not table_config.get("process", True):
            print(f"Skipping processing for {target_schema}.{target_table} (process=false)")
            return

        result_df = run_sql_from_s3(spark, sql_file_path, input_tables)
        print(result_df)

        OpenTableUtils.table_creation(
            spark,
            result_df,
            target_schema,
            target_table,
            output_path,
            logger=None,  
        )

        print(f"Created table {target_schema}.{target_table} at {output_path}")

    except Exception as e:
        print(f"Failed to process SQL config: {e}")
        traceback.print_exc()

def main():
    """
    Entry point of the script. Validates args, loads config,
    initializes App Manager and runs the job.
    """
    warehouse_base = "s3://l1-pro-input-data-bucket/tables"
    spark = SessionManager.get_spark_session(warehouse_base)
    print(spark.version)

    config_path = "l2_data_creation_config.json"
    with open(config_path, "r") as f:
        config = json.load(f)
    print(f"the config file is {config}")
    try:
        process_config_with_sql(spark, config)
        logging.info("run_job function executed successfully.")
    except Exception as e:
        logging.error("run_job function failed.")
        logging.error(f"Reason: {e}")
        raise e
    finally:
        spark.stop()

# Main Execution
try:
    main()
    print("main function completed")
except Exception as e:
    print(e)
