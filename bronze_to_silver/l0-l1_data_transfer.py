import sys,os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from common.common_file import *
import json
import traceback
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
import tempfile
from pyspark.sql.functions import current_date, current_timestamp
from pyspark.sql import functions as F

#assgning the environment variables
os.environ["SPARK_VERSION"] = "3.3"


# Import local modules
sys.path.append(os.path.join(os.path.dirname(__file__), 'S3_tables'))
from S3_tables.l1_table_creation import *
from common.session import SessionManager
from reader.reader import ReaderUtils
from Utils.Utils import Utils
from writer.job_run_status import *
from Utils.load_config import LoadConfig

from validation.l0_l1_validation import DataValidator, Summarize_Data
from monitoring.source.get_data import convert_to_cloudwatch

script_name = os.path.splitext(os.path.basename(__file__))[0] if '__file__' in globals() else 'pipeline_script'
local_log_path, s3_key = None, None
local_log_path, s3_key = setup_logger("common_process", script_name)
logger = logging.getLogger()

#pipline logging started
logger.info("l0 to l1 Pipeline started..")

# logging current date and time
logging.info("l0 to l1 Pipeline started time : " + str(datetime.now()))


combined_results = {}
processed_count = None
failed_count = None
obj = Summarize_Data(logging)
def process_tables(args):
    """
    Process a single TSV file: read, write to parquet, and insert into Iceberg table.

    Args:
        args (tuple): Contains spark session, table info, schema, file path, config, etc.
    """
    spark_session, table, schema, target_schema, config, partition, validation, job_id, job_run_schema = args
    iceberg_table = f"glue_cat.{target_schema.lower()}.{table.lower()}"
    s3_table = f"s3tablesbucket.{target_schema.lower()}.{table.lower()}"

    logger.info(f"Processing {table}")
    try:
        insert_job_start_time(spark, job_id, job_run_schema.lower(), job_run_table)
        cdc_column = get_cdc_column(spark, job_id, job_run_schema.lower(), job_status_table)
        print("CDC COLUMN:", cdc_column)
        last_execution_time = get_last_execution_time(spark, job_id, job_run_schema.lower(), job_run_table)

        print("Last execution time:" ,last_execution_time)
        df = spark_session.table(f"glue_cat.{schema.lower()}.{table.lower()}")
        print("df count:", df.count())

        if last_execution_time:
            logger.info(f"Filtering {table} for {cdc_column} > {last_execution_time}")
            # Use PySpark filter properly
            print("cdc value:", F.col(f"`{cdc_column}`"))
            print("exe date:", F.lit(last_execution_time))
            df.select(cdc_column).distinct().show()
            df = df.filter(F.col(f"`{cdc_column}`") > F.lit(last_execution_time))
            df.show()
            print("COUNT:", df.count())

            if df.isEmpty():
                logger.info(f"No new data found in {table} after {last_execution_time}, skipping.")
                return None, 0, 0, None
        else:
            df = df
            print("line 88")
            logger.info(f"No last_execution_time found for {table}, processing full table")
        num_rec_processed = df.count()

        total_res = None
        if validation:
            validation = DataValidator(spark_session, df, table, logger)
            result, cleaned_df = validation.run_all_validations()
            df = cleaned_df
            total_res = {table:result}
        else :
            df = df 

        cnt = df.count()
        num_records_failed = num_rec_processed - cnt
        processed_count = cnt
        failed_count = num_records_failed
        latest_value = (
            df.agg(F.max(F.col(cdc_column)).alias("max_val"))
            .collect()[0]["max_val"]
        )
        print("LATEST VALUE:" , latest_value)
        storage_type = config.get("storage_type", "iceberg").lower()
        logger.info(f"Storage type for table {target_schema}.{table}: {storage_type}")
        storage_type = 'iceberg'

        if cnt > 0:
            OpenTableUtils.table_creation(spark_session, df, target_schema.lower(), table.lower(), warehouse_base,  logger, partition)
            logger.info(f"Table creation completed: {target_schema}.{table},{warehouse_base}")

        else:
            logger.warning(f"Skipping {table} — no data.")
        return total_res, processed_count, failed_count, latest_value

    except Exception as e:
        logger.error(f"Error processing table {table}")
        traceback.print_exc()

def process_config(config):
    """
    Process a single table config:
    - Build schema
    - Read TSV files from S3
    - Write as Parquet
    - Create Iceberg table and insert

    Args:
        config (dict): Table configuration JSON
    """
    try:
        
        table_config = config.get("table_config", {})
        schema = table_config["source_namespace"]
        table = table_config["source_table_name"]
        target_schema = table_config["target_namespace"]
        partition = table_config["partition_col"]
        validation = table_config["validation"]
        input_data_path = table_config["input_data_path"]
        warehouse_base = table_config["output_data_path"]
        job_id = table_config['job_id']
        job_run_schema = table_config["job_run_schema"]

        input_path = f"s3a://{input_data_path}/{schema}/{table}"

        output_path = f"s3a://{warehouse_base}/{target_schema}/{table}"
        logger.info(f"Starting parallel processing for {target_schema}.{table}")

        task_args = [
            (spark, table, schema, target_schema, config, partition, validation, job_id, job_run_schema)
        ]

        with ThreadPoolExecutor(max_workers=20) as executor:
            validation_outputs = list(executor.map(process_tables, task_args))

        for result, processed_count, failed_count, latest_value in validation_outputs:
            if result != None:
                for tbl_name, metrics in result.items():
                    import time
                    time.sleep(5)
                    obj.update_metrics_in_s3(s3,tbl_name, metrics,BUCKET_NAME,FILE_KEY)

                # instead of combine the result result we need to push to s3 bucket
            else:
                pass
        records_processed(spark, job_id, job_run_schema.lower(), job_run_table, processed_count, failed_count)
        update_latest_cdc(spark, job_id, job_run_schema.lower(), job_run_table, latest_value)
        print("line 167")
        update_last_exe_time(spark, job_id, job_run_schema.lower(), job_run_table)
        print("line 145")


    except Exception as e:
        logger.error(f"Failed to process config for table: {config.get('table_name')}")
        logger.error(f"Reason: {e}")
        traceback.print_exc()

# ------------------------
# Main Execution Entry
# ------------------------
try:
    warehouse_base = "s3://l1-pro-input-data-bucket/tables"
    spark = SessionManager.get_spark_session(warehouse_base)

    table_names = sys.argv[:]
    CONFIG_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "config", "l1_table_configs"))
    configs_to_process = LoadConfig.read_json(spark, CONFIG_DIR, table_names[1:])

    list(map(process_config, configs_to_process))

    if configs_to_process:
        target_schema = configs_to_process[0].get("table_config", {}).get("target_namespace")
    else:
        raise Exception("No valid configs found.")

    dt = convert_to_cloudwatch()
    data = dt.load_metrics_from_s3(s3,BUCKET_NAME,FILE_KEY)
    convert_to_cloudwatch.convert_to_cloudwatch(cloudwatch,data)

except Exception as e:
    update_failed_status(spark, job_id, job_run_schema.lower(), job_run_table)
    logger.error("Error occurred while executing l0-l1_data_transfer")
    logger.error(f"Reason: {e}")
    traceback.print_exc()

finally:
    if os.path.exists(local_log_path):
        logger.info("l0 to l1 Pipeline Completed.")
        logging.info("l0 to l1 Pipeline completed time : " + str(datetime.now()))
        upload_log_to_s3(local_log_path, s3_key)
        spark.stop()
    else:
        logger.warning(f"Log file missing: {local_log_path}")
