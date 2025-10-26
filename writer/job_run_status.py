import sys
import os
import json
from pyspark.sql import SparkSession
from datetime import datetime, timedelta
import time
from common.session import SessionManager
from pyspark.sql import Row
from datetime import datetime
from dateutil import parser
import logging


#Functions to track the job run status

def insert_job_start_time(spark, job_id: str, schema_name: str, job_run_tbl: str):
    """
    Inserts a new job run record into the job_run_tbl with start time, table count, and status 'INPROGRESS'.

    :param spark: SparkSession
    :param job_id: Unique job identifier
    :param schema_name: Schema/database name
    :param job_run_tbl: Table name to track job execution
    :param count: Number of tables processed (BT_NUM_TBLS_PROCESSED)
    """
    insert_query = f"""
        INSERT INTO glue_cat.{schema_name}.{job_run_tbl}
        SELECT 
            '{job_id}' AS JOB_ID,
            CURRENT_DATE AS EXE_START_DT,
            COALESCE(MAX(JOB_RUN_ID) + 1, 1) AS JOB_RUN_ID,
            NULL AS EXE_END_TM,
            NULL AS CDC_TIMESTAMP,
            NULL AS NUM_REC_PROCESSED,
            NULL AS NUM_REC_FAILED,
            NULL AS BT_NUM_TBLS_PROCESSED,
            NULL AS BT_NUM_REC_IN_TBLS,
            'INPROGRESS' AS JOB_RUN_STATUS
        FROM glue_cat.{schema_name}.{job_run_tbl}

    """
    try:
        spark.sql(insert_query)
        print(f"Successfully inserted job start time for job_id: {job_id}")
    except Exception as e:
        print(f"Error inserting job start time for job_id: {job_id} - {str(e)}")
        raise  # Optional: Re-raise to let calling function handle the exception

def update_cdc_timestamp(spark, job_id: str, schema_name: str, job_run_tbl: str):
    """
    Updates the job run table to set the job run status and cdc timestamp for the most recent run today.

    :param spark: SparkSession
    :param job_id: Unique job identifier
    :param schema_name: Schema/database name
    :param job_run_tbl: Table name to track job execution
    """
    update_cdc_timestamp = f"""
        UPDATE glue_cat.{schema_name}.{job_run_tbl}
        SET
            CDC_TIMESTAMP = CURRENT_TIMESTAMP,
            JOB_RUN_STATUS = 'COMPLETED'
        WHERE JOB_ID = '{job_id}' AND JOB_RUN_ID = (
            SELECT MAX(JOB_RUN_ID) 
            FROM glue_cat.{schema_name}.{job_run_tbl} 
            WHERE JOB_ID = '{job_id}' AND JOB_RUN_STATUS = 'INPROGRESS'
        )
    """
    try:
        spark.sql(update_cdc_timestamp)
        print(f"Updated cdc timestamp for job_id: {job_id}")
    except Exception as e:
        print(f"Updated cdc timestamp for job_id: {job_id} - {str(e)}")
        raise  # Optionally re-raise to propagate error if needed

def update_latest_cdc(spark, job_id: str, schema_name: str, job_run_tbl: str, latest_value):
    """
    Updates the job run table to set the CDC_TIMESTAMP for the most recent run today.
    Accepts multiple datetime string formats (ISO, dd-MM-yyyy, MM/dd/yy, etc.).
    """

    if latest_value is None:
        logging.warning(f"No latest CDC value available for job_id={job_id}, skipping update.")
        return

    if isinstance(latest_value, str):
        try:
            # dateutil handles ISO, dd-MM-yyyy, MM/dd/yy, etc.
            latest_value = parser.parse(latest_value, dayfirst=True)  
            # `dayfirst=True` ensures 24-10-2022 is parsed correctly (not April 10th)
        except Exception as e:
            raise ValueError(f"Failed to parse datetime string: {latest_value} - {e}")

    latest_str = latest_value.strftime("%Y-%m-%d %H:%M:%S.%f")

    latest_cdc = f"""
        UPDATE glue_cat.{schema_name}.{job_run_tbl}
        SET 
            CDC_TIMESTAMP = TIMESTAMP '{latest_str}',
            JOB_RUN_STATUS = 'COMPLETED'
        WHERE JOB_ID = '{job_id}'
          AND JOB_RUN_ID = (
              SELECT MAX(JOB_RUN_ID)
              FROM glue_cat.{schema_name}.{job_run_tbl}
              WHERE JOB_ID = '{job_id}'
                AND JOB_RUN_STATUS = 'INPROGRESS'
          )
    """
    try:
        spark.sql(latest_cdc)
        print("line 93")
        print(f"Updated cdc timestamp for job_id: {job_id}")
    except Exception as e:
        print(f"Updated cdc timestamp for job_id: {job_id} - {str(e)}")
        raise


def update_processed_count(spark, job_id: str, schema_name: str, job_run_tbl: str,processed_count: dict, row_count,):
    """
    Updates the job run table to set the count of processed records for the most recent run today.

    :param spark: SparkSession
    :param job_id: Unique job identifier
    :param schema_name: Schema/database name
    :param job_run_tbl: Table name to track job execution
    :row_count: Number of files processed
    """
    def dict_to_sql_map(d):
        return "map(" + ", ".join([f"'{k}', '{v}'" for k, v in d.items()]) + ")"

    try:
        num_records = dict_to_sql_map(processed_count)

        update_processed_count_query = f"""
            UPDATE glue_cat.{schema_name}.{job_run_tbl}
            SET
                BT_NUM_TBLS_PROCESSED = {row_count},
                BT_NUM_REC_IN_TBLS = {num_records}
            WHERE JOB_ID = '{job_id}' AND JOB_RUN_ID = (
                SELECT MAX(JOB_RUN_ID) 
                FROM glue_cat.{schema_name}.{job_run_tbl} 
                WHERE JOB_ID = '{job_id}' AND EXE_START_DT = CURRENT_DATE
            )
        """
    
        spark.sql(update_processed_count_query)
        print(f"Updated processed count for job_id: {job_id}")
    except Exception as e:
        print(f"Updated processed count for job_id: {job_id} - {str(e)}")
        raise  # Optionally re-raise to propagate error if needed


def update_last_exe_time(spark, job_id: str, schema_name: str, job_run_tbl: str):
    """
    Updates the job run table to set the execution end time for the most recent run today.

    :param spark: SparkSession
    :param job_id: Unique job identifier
    :param schema_name: Schema/database name
    :param job_run_tbl: Table name to track job execution
    """
    update_last_execution_time = f"""
        UPDATE glue_cat.{schema_name}.{job_run_tbl}
        SET
            EXE_END_TM = CURRENT_TIMESTAMP
        WHERE JOB_ID = '{job_id}' AND JOB_RUN_ID = (
            SELECT MAX(JOB_RUN_ID) 
            FROM glue_cat.{schema_name}.{job_run_tbl} 
            WHERE JOB_ID = '{job_id}' AND EXE_START_DT = CURRENT_DATE AND JOB_RUN_STATUS = 'COMPLETE'
        )
    """
    try:
        spark.sql(update_last_execution_time)
        print(f"Updated last execution time for job_id: {job_id}")
    except Exception as e:
        print(f"Updated last execution time for job_id: {job_id} - {str(e)}")
        raise  # Optionally re-raise to propagate error if needed


def get_last_execution_time(spark, job_id: str, schema_name: str, job_run_tbl: str):
    """
    Fetch last execution time from control table.
    """
    last_execution_time_sql = f"""
        SELECT CDC_TIMESTAMP 
        FROM 
            glue_cat.{schema_name}.{job_run_tbl} 
        WHERE JOB_ID = '{job_id}' 
          AND JOB_RUN_ID = (
                SELECT MAX(JOB_RUN_ID) 
                FROM glue_cat.{schema_name}.{job_run_tbl} 
                WHERE JOB_ID = '{job_id}' 
                  AND JOB_RUN_STATUS = 'COMPLETED'
          )
    """
    try:
        print("Executing SQL:\n", last_execution_time_sql)
        df = spark.sql(last_execution_time_sql)

        # If result exists, extract the CDC_TIMESTAMP
        result = df.collect()
        if result and result[0][0] is not None:
            last_execution_time = result[0][0]
            print(f"Last execution time for job_id {job_id}: {last_execution_time}")
            return last_execution_time
        else:
            print(f"No execution time found for job_id {job_id}, returning None")
            return None
    except Exception as e:
        print(f"Error while fetching last execution time for job_id: {job_id} - {str(e)}")
        raise

def get_cdc_column(spark, job_id: str, schema_name: str, job_status_tbl: str):
    """
    Fetch CDC column name for a job from control table.
    """
    query = f"""
        SELECT CDC_COLUMN 
        FROM glue_cat.{schema_name}.{job_status_tbl} 
        WHERE JOB_ID = '{job_id}'
    """
    try:
        result = spark.sql(query).collect()
        if result and result[0][0]:
            return result[0][0]   # return string like "CDC_TIMESTAMP"
        else:
            raise ValueError(f"No CDC_COLUMN found for job_id {job_id}")
    except Exception as e:
        print(f"Failed to fetch CDC column for job_id {job_id}: {e}")
        raise


def update_job_run_failed_status(spark, job_id: str, schema_name: str, job_run_tbl: str):
    """
    Updates the job run table to set the job status as 'FAILED' for the most recent run today.

    :param spark: SparkSession
    :param job_id: Unique job identifier
    :param schema_name: Schema/database name
    :param job_run_tbl: Table name to track job execution
    """
    update_status_query = f"""
        UPDATE glue_cat.{schema_name}.{job_run_tbl}
        SET 
            JOB_RUN_STATUS = 'FAILED'
        WHERE JOB_ID = '{job_id}' AND JOB_RUN_ID = (
            SELECT MAX(JOB_RUN_ID) 
            FROM glue_cat.{schema_name}.{job_run_tbl} 
            WHERE JOB_ID = '{job_id}' AND EXE_START_DT = CURRENT_DATE
        )
    """
    try:
        spark.sql(update_status_query)
        print(f"Job status updated to 'FAILED' for job_id: {job_id}")
    except Exception as e:
        print(f"Error updating job status to 'FAILED' for job_id: {job_id} - {str(e)}")
        raise  # Optionally re-raise the exception



def records_processed(spark, job_id: str, schema_name: str, job_run_tbl: str, processed_count: str, failed_count: str):
    """
    Updates the job run table with the number of records processed per file/table.

    :param spark: SparkSession
    :param job_id: Unique job identifier
    :param schema_name: Schema/database name
    :param job_run_tbl: Table name to track job execution
    :param processed_count: Dictionary of file/table name to record count
    """

    try:
        files_processed_query = f"""
            UPDATE glue_cat.{schema_name}.{job_run_tbl}
            SET 
                NUM_REC_PROCESSED = {processed_count},
                NUM_REC_FAILED = {failed_count}
            WHERE JOB_ID = '{job_id}' AND JOB_RUN_ID = (
                SELECT MAX(JOB_RUN_ID) 
                FROM glue_cat.{schema_name}.{job_run_tbl} 
                WHERE JOB_ID = '{job_id}' AND EXE_START_DT = CURRENT_DATE AND JOB_RUN_STATUS = 'INPROGRESS'
            );
        """

        spark.sql(files_processed_query)
        print(f"Successfully updated records processed info for job_id: {job_id}")

    except Exception as e:
        print(f"Error updating processed file records for job_id: {job_id} - {str(e)}")
        raise  # Optional: re-raise if you want to propagate the error
    

def insert_job_status(spark, job_id: str, schema_name: str, job_name: str, job_status_tbl: str):
    """
    Inserts or updates job status to 'INPROGRESS' in the job status table.

    :param spark: SparkSession
    :param job_id: Unique job identifier
    :param schema_name: Schema/database name
    :param job_name: Name of the job
    :param job_status_tbl: Table name to track job status
    """
    try:
        # Check if the job_id already exists
        check_query = f"""
            SELECT 1 FROM glue_cat.{schema_name}.{job_status_tbl}
            WHERE JOB_ID = '{job_id}'
            LIMIT 1
        """
        exists = spark.sql(check_query).count() > 0

        if exists:
            # Update if job_id already exists
            update_query = f"""
                UPDATE glue_cat.{schema_name}.{job_status_tbl}
                SET 
                    JOB_STATUS = 'ACTIVE'
                WHERE JOB_ID = '{job_id}'
            """
            spark.sql(update_query)
            print(f"Updated job status to 'INPROGRESS' for job_id: {job_id}")
        else:
            # Insert if job_id does not exist
            insert_query = f"""
                INSERT INTO glue_cat.{schema_name}.{job_status_tbl} (JOB_ID, JOB_NAME, JOB_STATUS, CDC_COLUMN)
                SELECT 
                    '{job_id}' AS JOB_ID,
                    '{job_name}' AS JOB_NAME,
                    'ACTIVE' AS JOB_STATUS,
                    'CURRENT_RUN_TIMESTAMP' AS CDC_COLUMN
            """
            spark.sql(insert_query)
            print(f"Inserted new job status as 'INPROGRESS' for job_id: {job_id}")

    except Exception as e:
        print(f"Error inserting/updating job status for job_id: {job_id} - {str(e)}")
        raise  # Optional: re-raise for upstream handling


def update_job_completed_status(spark, job_id: str, schema_name: str, job_status_tbl: str):
    """
    Updates the job status to 'COMPLETED' for the given job_id.

    :param spark: SparkSession
    :param job_id: Unique job identifier
    :param schema_name: Schema/database name
    :param job_status_tbl: Table name to track job status
    """
    update_query = f"""
        UPDATE glue_cat.{schema_name}.{job_status_tbl}
        SET 
            JOB_STATUS = 'INACTIVE'
        WHERE JOB_ID = '{job_id}';
    """
    try:
        spark.sql(update_query)
        print(f"Job status updated to 'COMPLETED' for job_id: {job_id}")
    except Exception as e:
        print(f"Error updating job status to 'COMPLETED' for job_id: {job_id} - {str(e)}")
        raise  # Optional: re-raise to propagate error


def update_job_failed_status(spark, job_id: str, schema_name: str, job_status_tbl: str):
    """
    Updates the job status to 'COMPLETED' for the given job_id.

    :param spark: SparkSession
    :param job_id: Unique job identifier
    :param schema_name: Schema/database name
    :param job_status_tbl: Table name to track job status
    """
    update_query = f"""
        UPDATE glue_cat.{schema_name}.{job_status_tbl}
        SET 
            JOB_STATUS = 'INACTIVE' 
        WHERE JOB_ID = '{job_id}';
    """
    try:
        spark.sql(update_query)
        print(f"Job status updated to 'FAILED' for job_id: {job_id}")
    except Exception as e:
        print(f"Error updating job status to 'FAILED' for job_id: {job_id} - {str(e)}")
        raise  # Optional: re-raise to propagate error


# def get_last_cdc(spark, job_id: str, schema_name: str, job_run_tbl: str, logger, cdc_column):
#     """
#     Fetch last CDC timestamp for a job from the job status table.
#     """
#     cdc_query = f"""
#         SELECT MAX({cdc_column}) as last_cdc
#         FROM glue_cat.{schema_name}.{input_table}
#         WHERE job_id = '{job_id}'
#           AND job_run_status = 'COMPLETED'
#     """
#     try:
#         result_df = spark.sql(cdc_query).collect()
#         last_cdc = result_df[0]["last_cdc"] if result_df and result_df[0]["last_cdc"] else None
#         logger.info(f"Last CDC timestamp for job {job_id}: {last_cdc}")
#         return last_cdc
#     except Exception as e:
#         logger.error(f"Error fetching last CDC timestamp for job_id {job_id}: {str(e)}")
#         raise  # re-raise so caller can decide to fail or continue


'''def insert_job_run_failed_status(spark, job_id: str, schema_name: str, job_run_tbl: str):
    """
    Inserts a new job run record into the job_run_tbl with the start time and status 'FAILURE'.

    :param spark: SparkSession
    :param job_id: Unique job identifier
    :param schema_name: Schema/database name
    :param job_run_tbl: Table name to track job execution
    """
    insert_query = f"""
        INSERT INTO glue_cat.{schema_name}.{job_run_tbl} 
        SELECT 
            '{job_id}' AS JOB_ID,
            CURRENT_DATE AS EXE_START_DT,
            COALESCE(
                (
                    SELECT MAX(JOB_RUN_ID) + 1 
                    FROM glue_cat.{schema_name}.{job_run_tbl}
                    WHERE JOB_ID = '{job_id}' AND EXE_START_DT = CURRENT_DATE
                ), 1
            ) AS JOB_RUN_ID,
            NULL AS EXE_END_TM,
            CURRENT_TIMESTAMP AS CDC_TIMESTAMP,
            NULL AS NUM_REC_PROCESSED,
            NULL AS NUM_REC_FAILED,
            NULL AS BT_NUM_TBLS_PROCESSED,
            NULL AS BT_NUM_REC_IN_TBLS,
            'FAILED' AS JOB_RUN_STATUS
    """
    try:
        spark.sql(insert_query)
        print(f"Job status updated to 'FAILED' for job_id: {job_id}")
    except Exception as e:
        print(f"Error updating job status to 'FAILED' for job_id: {job_id} - {str(e)}")
        raise  # Optionally re-raise to propagate error if needed
    '''