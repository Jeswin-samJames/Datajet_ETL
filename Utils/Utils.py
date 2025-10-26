# Utility Functions
import sys,os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from common.common_file import *
import traceback
import logging
from pyspark.sql.utils import AnalysisException
import re
from pyspark.sql.types import *
from py4j.java_gateway import java_import
from pyspark.sql import SparkSession
from datetime import datetime
from pyspark.sql.functions import col, when, to_timestamp, date_format



class Utils:

    @staticmethod
    def get_spark_dtype(code):
        """
        Convert a data type code from schema CSV into a PySpark DataType.

        Args:
            code (str): Abbreviated data type string like 'VC', 'I', etc.

        Returns:
            DataType: Corresponding Spark SQL DataType.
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
            logging.error("Error occurred while converting data types.")
            logging.error(f"Reason: {e}")
            traceback.print_exc()

    @staticmethod
    def list_tsv_files(bucket, prefix):
        """
        List all .tsv files in an S3 bucket under the given prefix.

        Args:
            bucket (str): S3 bucket name
            prefix (str): Folder or key prefix

        Returns:
            list: List of TSV S3 paths
        """
        try:
            s3 = boto3.client('s3')
            files = []
            response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
            for obj in response.get('Contents', []):
                key = obj['Key']
                if key.endswith(".tsv"):
                    files.append(f"s3a://{bucket}/{key}")
            return files
        except Exception as e:
            logging.error(f"Error occurred while listing S3 files: {e}")
            traceback.print_exc()
            return []

    @staticmethod
    def s3_path(spark, namespace: str, tbl: str) -> str:
        """
        Build the S3 path for a table.

        Args:
            spark (SparkSession): Spark session (unused here)
            namespace (str): Namespace/schema
            tbl (str): Table name

        Returns:
            str: S3 path
        """
        return f"{warehouse_base}/{tbl}/"

    @staticmethod
    def clean_ddl(spark, ddl: str) -> str:
        """
        Clean Redshift DDL to remove incompatible parts like ENCODE, DISTSTYLE, etc.

        Args:
            spark (SparkSession): Spark session (unused here)
            ddl (str): Raw DDL string

        Returns:
            str: Cleaned DDL
        """
        ddl = re.sub(r"\s+ENCODE\s+\w+", "", ddl, flags=re.IGNORECASE)
        ddl = re.sub(r"PRIMARY\s+KEY\s*\([^)]+\)\s*,?", "", ddl, flags=re.IGNORECASE | re.DOTALL)
        ddl = re.sub(r"DISTSTYLE\s+\w+\s*;?", "", ddl, flags=re.IGNORECASE)
        ddl = re.sub(r"WITHOUT\s+TIME\s+ZONE", "", ddl, flags=re.IGNORECASE)
        ddl = re.sub(r",\s*\)", "\n)", ddl)
        ddl = re.sub(r";\s*$", "", ddl)
        return ddl.strip()

    @staticmethod
    def convert_redshift_to_spark(spark, ddl: str) -> str:
        """
        Convert cleaned Redshift DDL to Spark-compatible DDL.

        Args:
            spark (SparkSession): Spark session (unused here)
            ddl (str): Cleaned DDL

        Returns:
            str: Spark-compatible DDL
        """
        ddl = re.sub(r"VARCHAR\s*\(\d+\)", "STRING", ddl, flags=re.IGNORECASE)
        return ddl

    @staticmethod
    def make_iceberg_compatible(spark, ddl: str) -> str:
        """
        Extract column definitions from cleaned Redshift DDL and convert to Iceberg-compatible format.

        Args:
            spark (SparkSession): Spark session (unused here)
            ddl (str): Raw Redshift DDL

        Returns:
            str: Iceberg-compatible column definitions
        """
        ddl = Utils.clean_ddl(spark, ddl)
        ddl = Utils.convert_redshift_to_spark(spark, ddl)
        columns_part = re.search(r"\((.*)\)", ddl, re.DOTALL)
        if columns_part:
            return columns_part.group(1).strip()
        else:
            raise ValueError("Cannot extract columns part from DDL")


    @staticmethod
    def s3_path_has_files(spark,path: str,logging,last_execution_time,expected_file_type: str = None):
        """
        Checks S3 path, validates file type, filters only files uploaded after last_execution_time.
        
        :param spark: SparkSession
        :param path: S3 path (e.g., s3a://bucket/folder/)
        :param logging: Logging object
        :param last_execution_time: datetime of last job execution
        :param expected_file_type: Expected file extension (e.g., 'csv', 'tsv', 'parquet')
        :return: List of valid file paths (strings) or empty list if none found
        """
        try:
            sc = spark.sparkContext
            hadoop_conf = sc._jsc.hadoopConfiguration()
            java_path = sc._jvm.org.apache.hadoop.fs.Path(path)
            fs = java_path.getFileSystem(hadoop_conf)

            if not fs.exists(java_path):
                logging.error(f"S3 path does not exist: {path}")
                return []

            file_status = fs.listStatus(java_path)
            files = [status for status in file_status if status.isFile()]

            if not files:
                logging.warning(f"No files found in S3 path: {path}")
                return []

            if last_execution_time is None:
                logging.warning(f"Skipping processing for {path} as last_execution_time is None")
                return []

            new_files = []
            for status in files:
                file_path = status.getPath().toString()
                modified_time = status.getModificationTime()
                upload_time = datetime.fromtimestamp(modified_time / 1000.0)

                # Only include new files
                if upload_time <= last_execution_time:
                    continue

                # Validate file type if required
                if expected_file_type:
                    file_ext = file_path.split('.')[-1].lower() if '.' in file_path else None
                    if file_ext != expected_file_type.lower():
                        logging.error(
                            f"File type mismatch: expected '{expected_file_type}', "
                            f"found '{file_ext}' in file {file_path}"
                        )
                        continue  # skip wrong file type instead of raising

                logging.info(f"Valid new file: {file_path}, Uploaded At: {upload_time}")
                new_files.append(file_path)

            if not new_files:
                logging.warning(f"No new {expected_file_type or ''} files found after {last_execution_time} in {path}")

            return new_files

        except Exception as e:
            logging.error(f"Error checking contents of S3 path {path}: {e}")
            raise

    @staticmethod
    def format_dates_ddMMyyyy(df):
        """
        Convert all timestamp/date columns into string with format dd-MM-yyyy HH:mm
        """
        print("line 214")
        for c, dtype in df.dtypes:
            if dtype in ["timestamp", "date"]:
                df = df.withColumn(c, date_format(col(c), "dd-MM-yyyy HH:mm"))
        return df
    
    @staticmethod
    def fix_us_date_format(df):
        """
        Converts 'MM/dd/yy H:mm' style strings (with or without leading zeros)
        into 'dd-MM-yyyy HH:mm:ss.SSS' (string, not timestamp).
        Keeps all other values untouched.
        """
        for c, dtype in df.dtypes:
            if dtype == "string":
                df = df.withColumn(
                    c,
                    when(
                        col(c).rlike(r"^\d{1,2}/\d{1,2}/\d{2} \d{1,2}:\d{2}$"),
                        date_format(
                            to_timestamp(col(c), "M/d/yy H:mm"),
                            "dd-MM-yyyy HH:mm:ss.SSS"   # Always return string with seconds + millis
                        )
                    ).otherwise(col(c))
                )
        return df
