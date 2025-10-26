import sys,os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from common.common_file import *
import json
import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType
from common.session import SessionManager
from Utils.Utils import Utils 
from typing import Optional, Dict

class ReaderUtils:
    """
    Utility class for reading configuration JSONs, CSVs, TSVs, XML files
    using PySpark for use in a data pipeline.
    """
    def read_tsv_file(spark, file_path: str, file_type, logging, last_execution_time,has_header: bool = False, schema: StructType = None) -> DataFrame:
        """
        Reads a TSV file using Spark with or without header.
        If last_execution_time is provided, only reads files newer than last_execution_time.
        """
        try:
            if last_execution_time:  
                # Use Utils to filter only new files
                new_files = Utils.s3_path_has_files(spark, file_path, logging, last_execution_time, file_type)

                if not new_files:   # safety net
                    logging.warning(f"No new TSV files found for {file_path}")
                    return None

                logging.info(f"Reading {len(new_files)} new file(s): {new_files}")

                df = spark.read.csv(
                    new_files,
                    sep="\t",
                    header=has_header,
                    schema=None if has_header else schema,
                    inferSchema=has_header
                )
            else:
                # Skip filtering logic, just read directly from path
                logging.info(f"No last_execution_time provided. Reading all files from {file_path}")

                df = spark.read.csv(
                    file_path,
                    sep="\t",
                    header=has_header,
                    schema=None if has_header else schema,
                    inferSchema=has_header
                )

            return df

        except Exception as e:
            logging.error(f"Error reading TSV file {file_path}: {e}")
            raise

    def read_csv(spark, file_path: str, file_type, logging, last_execution_time, has_header: bool = True, schema: StructType = None) -> DataFrame:
        """
        Reads a CSV file using Spark with or without header.

        :param file_path: Path to the CSV file
        :param has_header: True if the CSV contains a header row
        :param schema: StructType to apply if header is not present
        :return: Spark DataFrame
        """
        try:
            if last_execution_time:  
                # Use Utils to filter only new files
                new_files = Utils.s3_path_has_files(spark, file_path, logging, last_execution_time, file_type)

                if not new_files:   # safety net
                    logging.warning(f"No new TSV files found for {file_path}")
                    return None

                logging.info(f"Reading {len(new_files)} new file(s): {new_files}")
                
                return spark.read.csv(
                    file_path,
                    sep=",",
                    header=has_header,
                    schema=None if has_header else schema,
                    inferSchema=has_header
                )

            else:
                # Skip filtering logic, just read directly from path
                logging.info(f"No last_execution_time provided. Reading all files from {file_path}")

                return spark.read.csv(
                    file_path,
                    sep=",",
                    header=has_header,
                    schema=None if has_header else schema,
                    inferSchema=has_header
                )  

        except Exception as e:
            logging.error(f"Error reading CSV file {file_path}: {e}")
            return None

    def read_excel(spark, file_path: str, file_type, logging, last_execution_time,has_header: bool = True, schema: StructType = None) -> DataFrame:
        """
        Reads an Excel file using Spark.
        If last_execution_time is provided, only reads files newer than last_execution_time.
        If last_execution_time is None or empty, reads all files directly.
        """
        try:
            if last_execution_time:
                # Use Utils to filter only new files
                new_files = Utils.s3_path_has_files(spark, file_path, logging, last_execution_time, file_type)

                if not new_files:   # safety net
                    logging.warning(f"No new Excel files found for {file_path}")
                    return None

                logging.info(f"Reading {len(new_files)} new file(s): {new_files}")

                reader = spark.read.format("com.crealytics.spark.excel") \
                    .option("header", str(has_header).lower())

                if not has_header:
                    reader = reader.schema(schema)

                df = reader.load(new_files)

            else:
                # Skip filtering logic, just read directly from path
                logging.info(f"No last_execution_time provided. Reading all files from {file_path}")

                reader = spark.read.format("com.crealytics.spark.excel") \
                    .option("header", str(has_header).lower())

                if not has_header:
                    reader = reader.schema(schema)

                df = reader.load(file_path)

            return df

        except Exception as e:
            logging.error(f"Error reading Excel file {file_path}: {e}")
            raise


    def read_json_file(spark: SparkSession,file_path: str, file_type, logging, last_execution_time, schema: Optional[StructType] = None,options: Optional[Dict[str, str]] = None) -> DataFrame:
        """
        Reads a JSON file using PySpark.

        :param spark: SparkSession object
        :param path: Path to the JSON file (local or S3 path)
        :param schema: Optional StructType to enforce schema
        :param options: Optional dictionary of options like 'multiLine'
        :return: DataFrame
        """
        try:
            if last_execution_time:
                # Use Utils to filter only new files
                new_files = Utils.s3_path_has_files(spark, file_path, logging, last_execution_time, file_type)

                if not new_files:   # safety net
                    logging.warning(f"No new JSON files found for {file_path}")
                    return None

                logging.info(f"Reading {len(new_files)} new file(s): {new_files}")
                    
                reader = spark.read

                if options:
                    reader = reader.options(**options)

                if schema:
                    reader = reader.schema(schema)

                df = reader.json(file_path)
            else:
                # Skip filtering logic, just read directly from path
                logging.info(f"No last_execution_time provided. Reading all files from {file_path}")
                reader = spark.read

                if options:
                    reader = reader.options(**options)

                if schema:
                    reader = reader.schema(schema)

                df = reader.json(file_path)  

            return df

        except Exception as e:
            import logging
            logging.error(f"Error reading JSON from {file_path}: {e}")
            return None


    def read_xml_file(spark: SparkSession,file_path: str, file_type, logging, last_execution_time, row_tag: str,options: dict = None):
        """
        Reads an XML file into a PySpark DataFrame.

        :param spark: SparkSession object
        :param file_path: Path to the XML file (can be local or S3)
        :param row_tag: The XML tag that defines a row (record)
        :param options: Additional options for spark-xml (like schema, encoding)
        :return: DataFrame
        """
        if options is None:
            options = {}

        try:
            if last_execution_time:
                # Use Utils to filter only new files
                new_files = Utils.s3_path_has_files(spark, file_path, logging, last_execution_time, file_type)

                if not new_files:   # safety net
                    logging.warning(f"No new XML files found for {file_path}")
                    return None

                logging.info(f"Reading {len(new_files)} new file(s): {new_files}")

                df = spark.read \
                    .format("xml") \
                    .options(rowTag=row_tag, **options) \
                    .load(file_path)

            else:
                # Skip filtering logic, just read directly from path
                logging.info(f"No last_execution_time provided. Reading all files from {file_path}")  

                df = spark.read \
                    .format("xml") \
                    .options(rowTag=row_tag, **options) \
                    .load(file_path)      

            return df
        except Exception as e:
            logging.error(f"Error reading xml file from {file_path}: {e}")
            return None

    def read_parquet_file(spark: SparkSession,file_path: str, file_type, logging,  last_execution_time, schema: Optional[StructType] = None,options: Optional[Dict[str, str]] = None) -> DataFrame:
        """
        Reads a Parquet file using PySpark.

        :param spark: SparkSession object
        :param path: Path to the Parquet file or directory (local or S3)
        :param schema: Optional StructType to enforce schema
        :param options: Optional dictionary of read options
        :return: DataFrame
        """
        try:
            if last_execution_time:
                # Use Utils to filter only new files
                new_files = Utils.s3_path_has_files(spark, file_path, logging, last_execution_time, file_type)

                if not new_files:   # safety net
                    logging.warning(f"No new PARQUET files found for {file_path}")
                    return None

                logging.info(f"Reading {len(new_files)} new file(s): {new_files}")

                reader = spark.read

                if options:
                    reader = reader.options(**options)

                if schema:
                    reader = reader.schema(schema)

                df = reader.parquet(file_path)

            else:
                # Skip filtering logic, just read directly from path
                logging.info(f"No last_execution_time provided. Reading all files from {file_path}")   
                reader = spark.read

                if options:
                    reader = reader.options(**options)

                if schema:
                    reader = reader.schema(schema)

                df = reader.parquet(file_path)              
            return df

        except Exception as e:
            logging.error(f"Error reading Parquet from {file_path}: {e}")
            return None

