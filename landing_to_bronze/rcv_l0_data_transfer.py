
#import required modules
import sys,os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from common.common_file import *

os.environ["SPARK_VERSION"] = "3.3"
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ['HADOOP_HOME'] = 'C:/hadoop'
os.environ['hadoop.home.dir'] = 'C:/hadoop'
os.environ['PATH'] += os.pathsep + 'C:/hadoop/bin'

import traceback
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import as_completed
from pyspark.sql.types import (
    StringType, IntegerType, LongType, TimestampType,
    StructType, StructField
)
from reader.reader import ReaderUtils
from common.session import SessionManager
from writer.job_run_status import *
from pyspark.sql.functions import current_date, current_timestamp


sys.path.append(os.path.join(os.path.dirname(__file__), 'S3_tables'))
from S3_tables.open_table_utils import OpenTableUtils
from Utils.load_config import LoadConfig
from Utils.Utils import Utils 

#get the current script name
script_name = os.path.splitext(os.path.basename(__file__))[0] if '__file__' in globals() else 'pipeline_script'

#initilize logging variables
local_log_path, s3_key = None, None

# get setup logger function from validation file
local_log_path, s3_key = setup_logger("common_process", script_name)

#pipline logging started
logging.info("rcv to l0 Pipeline started..")

# logging current date and time
logging.info("rcv to l0 Pipeline started time : " + str(datetime.now()))


class ReaderCaller:
    """
    Reads data from files using Spark, based on JSON config.
    """ 
    def __init__(self, rcv_config_path: str):
        self.warehouse_base = "s3://l0-pro-input-data-bucket/tables"
        self.spark = SessionManager.get_spark_session(self.warehouse_base)
        self.rcv_config = LoadConfig.load_config(self.spark, rcv_config_path)
        print(f"the config of l0:{self.rcv_config}")

    def job_status_insert(self):
        cmn_config = self.rcv_config.get("common_config", {})

        if not cmn_config or 'job_id' not in cmn_config or 'job_name' not in cmn_config:
            logging.error(f"Invalid or missing common tables config")
            return processed_count, None, None, None

        self.job_id = cmn_config['job_id']
        self.job_name = cmn_config['job_name']
        self.cmn_schema = cmn_config["schema"]
        insert_job_start_time(self.spark, self.job_id, self.cmn_schema.lower(), job_run_table)
        # insert_job_status(self.spark, job_id, cmn_schema.lower(), job_name, job_status_table)
       
    def get_spark_dtype(self, code):
        """
        Convert data type code to PySpark data type.
        """
        try:
            code = code.strip().upper()
            if code in ['VC', 'VARCHAR', 'CHAR']:
                return StringType()
            elif code == 'I':
                return IntegerType()
            elif code == 'BI':
                return LongType()
            elif code == 'TS':
                return TimestampType()
            else:
                return StringType()
        except Exception as e:
            logging.error("Error converting data type.")
            logging.error(f"Reason: {e}")
            traceback.print_exc()
            return StringType()

    def build_struct_type_from_csv(self, table_name, csv_path: str) -> StructType:
        """
        Build schema from CSV definition file.
        """
        try:
            df = self.spark.read.option("header", False).csv(csv_path)
            rows = df.collect()
            logical_names = [row[2].strip() for row in rows]
            datatypes = [row[3].strip() for row in rows]

            fields = [
                StructField(name, self.get_spark_dtype(dtype), True)
                for name, dtype in zip(logical_names, datatypes)
            ]

            return StructType(fields)
        except Exception as e:
            logging.error(f"Failed to build schema: {e}")
            traceback.print_exc()
            return None

    def process_table(self, conf):
        """
        Reads one table as defined in the config.
        """
        try:
            table_name = conf["target_table_name"]
            namespace = conf["target_namespace"]
            csv_path = conf["header_path"]
            has_header = conf.get("header", "false").lower() == "true"
            file_type = conf["type"]
            input_data_path = conf["input_data_path"]

            # Get today's date
            today = datetime.today()
            year = today.strftime("%Y")
            month = today.strftime("%m")
            day = today.strftime("%d")

            # Replace placeholders
            input_data_path = (
                input_data_path.replace("YYYY", year)
                            .replace("MM", month)
                            .replace("DD", day)
            )
            print(input_data_path)

            last_execution_time = get_last_execution_time(self.spark, self.job_id, self.cmn_schema.lower(), job_run_table)
            print("Line 132")
            print(last_execution_time)
            if has_header:
                if file_type == "csv":
                    df = ReaderUtils.read_csv(self.spark, input_data_path, file_type, logging, last_execution_time,has_header)
                elif file_type == "tsv":
                    df = ReaderUtils.read_tsv_file(self.spark, input_data_path, file_type, logging, last_execution_time,has_header)
                elif file_type == "xlsx":
                    df = ReaderUtils.read_excel(self.spark, input_data_path, file_type, logging, last_execution_time, has_header)
                elif file_type =="json":
                    df = ReaderUtils.read_json_file(self.spark, input_data_path, file_type, logging, last_execution_time)
                elif file_type =="xml":
                    df = ReaderUtils.read_xml_file(self.spark, input_data_path, file_type, logging, last_execution_time, row_tag)
                elif file_type =="parquet":
                    df = ReaderUtils.read_parquet_file(self.spark, input_data_path, file_type, logging, last_execution_time)
            else:
                schema = self.build_struct_type_from_csv(table_name, csv_path)

                if file_type == "csv":
                    df = ReaderUtils.read_csv(self.spark, input_data_path, file_type, logging, last_execution_time, has_header, schema)
                elif file_type == "tsv":
                    df = ReaderUtils.read_tsv_file(self.spark, input_data_path, file_type, logging, last_execution_time, has_header, schema)
                elif file_type == "xlsx":
                    df = ReaderUtils.read_excel(self.spark, input_data_path, file_type, logging, last_execution_time, has_header, schema)
                        
            if df is None or df.rdd.isEmpty():
                logging.warning(f"Skipping table {table_name} as no data found.")
                return None
            
            df = Utils.fix_us_date_format(df)          
            df = df.withColumn("CURRENT_RUN_TIMESTAMP", current_timestamp())
            df.show()
            OpenTableUtils.table_creation(self.spark, df, namespace.lower(), table_name.lower(), self.warehouse_base, logging)
            return table_name, df

        except Exception as e:
            logging.error(f"Error processing table {conf.get('target_table_name')}: {e}")
            traceback.print_exc()
            return None

    def read_data(self):
        """
        Processes all tables in parallel with 'process': true.
        """
        processed_count = {}
        cmn_schema = None

        file_config = self.rcv_config.get("file_config", {})

        cmn_config = self.rcv_config.get("common_config", {})

        tables_to_process = [
            conf for conf in file_config.values()
            if conf.get("process", False)
        ]
        if not tables_to_process:
            logging.warning("No tables selected for processing.")
            return processed_count, None, job_id, job_name


        # for conf in tables_to_process.values():
        database_name = tables_to_process[0]["target_namespace"].strip().lower()

        self.spark.sql(f"CREATE DATABASE IF NOT EXISTS glue_cat.{database_name}")

        results = []
        with ThreadPoolExecutor(max_workers=10) as executor:
            cmn_schema = cmn_config["schema"]
            futures = {
                executor.submit(self.process_table, conf): conf
                for conf in tables_to_process
            }

            for future in as_completed(futures):
                table_conf = futures[future]
                try:
                    result = future.result()
                    if result:
                        table_name, df = result
                        if not cmn_schema:
                            cmn_schema = cmn_config["schema"]
                        processed_count[table_name] = df.count()
                        print("line 207")
                        print(processed_count)
                        processed_count_str = {k: str(v) for k, v in processed_count.items()}
                        logging.info(f"Successfully processed table: {table_name}")
                except Exception as e:
                    logging.error(f"Error processing table {table_conf['target_table_name']}: {e}")
                    traceback.print_exc()
                    continue
        if cmn_schema:
            # total rows processed across all tables
            total_rows = sum(processed_count.values())  

            if total_rows > 0:  # Only update if at least one DF had rows
                update_cdc_timestamp(
                    self.spark, self.job_id, self.cmn_schema.lower(), job_run_table
                )
                update_processed_count(
                    self.spark, self.job_id, self.cmn_schema.lower(), job_run_table,
                    processed_count, len(processed_count)
                )
            else:
                logging.info("No rows processed. Skipping CDC timestamp update & processed count.")

            # Always update last execution time
            update_last_exe_time(
                self.spark, self.job_id, self.cmn_schema.lower(), job_run_table
            )

            logging.info(f"Total tables successfully processed: {processed_count}")
            return processed_count, self.cmn_schema, self.job_id, self.job_name
        
def get_rcv_path():
    with open(os.path.join(os.path.dirname(__file__), "..", "config", "config_s3.json")) as f:
        config = json.load(f)
    return config["rcv_path"]

# Run if main
try:
    rcv_config_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "config", "l0_table_config.json"))
    # rcv_config_path = get_rcv_path()   # <-- returns the S3 path from local JSON
    obj = ReaderCaller( rcv_config_path)
    insert = obj.job_status_insert()
    output = obj.read_data()

except Exception as e:
    update_job_run_failed_status(obj.spark, obj.job_id, obj.cmn_schema.lower(), job_run_table)
    # update_job_failed_status(spark, job_id, cmn_schema.lower(), job_status_table)
    logging.error("Error occurred while executing rcv-l0_data_transfer")
    logging.error(f"Reason: {e}")    

finally:
    logging.info("rcv to l0 Pipeline Completed.")
    logging.info("rcv to l0 pipeline completed time : " + str(datetime.now()))
    upload_log_to_s3(local_log_path, s3_key)