import sys,os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from common.common_file import *
from pyspark.sql.utils import AnalysisException
import logging
from pyspark.sql import functions as F


class OpenTableUtils:
    """
    Utility class for managing Iceberg and S3 table creation and insertion in Spark.

    """
    @staticmethod
    def create_namespace(spark, namespace: str):
        """
        Creates a namespace (database) in Spark if it doesn't already exist.
        """
        try:
            spark.sql(f"CREATE DATABASE IF NOT EXISTS glue_cat.{namespace}")
            logging.info(f"Namespace created or already exists: glue_cat.{namespace}")
        except Exception as e:
            logging.error(f"Failed to create namespace glue_cat.{namespace}: {e}")

      
    @staticmethod
    def iceberg_table_exists(spark, tbl: str) -> bool:
        try:
            spark.sql(f'DESCRIBE TABLE glue_cat.{tbl}')
            return True
        except AnalysisException:
            return False

    @staticmethod
    def s3_table_exists(spark, tbl: str) -> bool:
        try:
            spark.sql(f'DESCRIBE TABLE s3tablesbucket.{tbl}')
            return True
        except AnalysisException:
            return False


    @staticmethod
    def create_iceberg_table(spark, schema_name, table_name, columns_ddl, partition,warehouse_base):
        """
        Creates an Iceberg table in the Glue catalog.

        """
        qualified_table = f"glue_cat.{schema_name}.{table_name}"
        custom_location = f"{warehouse_base.rstrip('/')}/{schema_name}/{table_name}"

        ddl_exec = f"""
        CREATE TABLE {qualified_table} (
            {columns_ddl}
        )
        USING iceberg
        PARTITIONED BY ({partition})
        LOCATION '{custom_location}'
        """

        try:
            spark.sql(ddl_exec)
            logging.info(f"{qualified_table} created with partitions at {custom_location}")
        except Exception as e:
            logging.error(f"Failed to create {qualified_table}: {e}")

    @staticmethod
    def insert_iceberg_table(spark, df, table_name, logger):
        """
        Inserts data into an existing Iceberg table.

        """
        try:
            df.writeTo(table_name).append()
            logger.info(f"Data successfully written to Iceberg table: {table_name}")
        except Exception as e:
            logger.error(f"Failed to insert into Iceberg table {table_name}: {e}")
            raise

    @staticmethod
    def create_s3_table(spark, schema_name, table_name, columns_ddl, partition, warehouse_base):
        """
        Creates an S3-backed table using Iceberg and a custom S3 catalog.
        """
        qualified_table = f"s3tablesbucket.{schema_name}.`{table_name}`"

        ddl_exec = f"""
        CREATE TABLE IF NOT EXISTS {qualified_table} (
            {columns_ddl}
        )
        USING iceberg
        PARTITIONED BY ({partition})
        """

        try:
            spark.sql(ddl_exec)
            logging.info(f"{qualified_table} created with partitions.")
        except Exception as e:
            logging.error(f"Failed to create {qualified_table}: {e}")

    @staticmethod
    def insert_s3_table(spark, df,table_name, logger):
        """
        Inserts a DataFrame into an S3-backed Iceberg table.

        """       

        try:
            df.writeTo(table_name).append()
            logger.info(f"Data successfully written to S3 table:{table_name} ")
        except Exception as e:
            logger.error(f"Failed to insert into S3 table :{table_name} {e}")
            raise


    @staticmethod
    def table_creation(spark, df, database_name, table_name, s3_path, logger, partition_col=None):
        """
        Creates or appends to an Iceberg table in Glue catalog.
        If table exists → append.
        If table does not exist → create it.
        """
        try:
            full_table_name = f"glue_cat.{database_name}.{table_name}"

            table_exists = spark.catalog.tableExists(full_table_name)

            if partition_col and partition_col in df.columns:
                logger.info(f"Formatting partition column {partition_col}")
                parsed_col = F.coalesce(
                    F.to_date(F.col(partition_col), "dd-MM-yyyy"),
                    F.to_date(F.col(partition_col), "MM/dd/yy"),
                    F.to_date(F.col(partition_col), "yyyy-MM-dd")
                )
                df = df.withColumn(partition_col, parsed_col).filter(F.col(partition_col).isNotNull())

            if table_exists:
                logger.info(f"Table {full_table_name} already exists → appending data.")
                (
                    df.writeTo(full_table_name)
                    .append()
                )
            else:
                logger.info(f"Table {full_table_name} does not exist → creating new table.")
                writer = (
                    df.writeTo(full_table_name)
                    .using("iceberg")
                    .option("path", s3_path)
                    .option("format-version", "2")
                )
                if partition_col and partition_col in df.columns:
                    writer = writer.partitionedBy(F.column(partition_col))
                writer.create()

        except Exception as e:
            logger.error(f"Failed to create/append Iceberg table: {table_name}. Error: {e}")
            raise


