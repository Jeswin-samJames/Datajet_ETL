import pandas as pd
from openpyxl import load_workbook
from openpyxl.worksheet.datavalidation import DataValidation
from openpyxl.utils import get_column_letter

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
job_id1 = sys.argv[1]
job_id = job_id1[0:8]
script_name = os.path.splitext(os.path.basename(__file__))[0] if '__file__' in globals() else 'pipeline_script'

local_log_path, s3_key = setup_logger(job_id, script_name)

logging.info("l2 Pipeline started..")

# --- Initialize SparkSession ---
spark = SessionManager.get_spark_session(warehouse_base = "s3://l1-pro-input-data-bucket/tables")


import pandas as pd
from openpyxl import load_workbook

import pandas as pd
import boto3
from io import BytesIO
from openpyxl import load_workbook

def read_excel_from_s3(s3_path):
    """Reads Excel file from S3 and returns DataFrame."""
    s3 = boto3.client("s3")
    bucket, key = s3_path.replace("s3://", "").split("/", 1)
    obj = s3.get_object(Bucket=bucket, Key=key)
    return pd.read_excel(BytesIO(obj["Body"].read()))

def generate_mappings_from_tables_or_files(table_list=None, file_list=None, output_file="mapping_file.xlsx"):
    table_names = []  # To store table names for index sheet

    # If nothing is provided, exit early
    if not table_list and not file_list:
        return

    # First write each table’s mappings to its own sheet
    with pd.ExcelWriter(output_file, engine="openpyxl") as writer:
        # --- Process tables if provided ---
        if table_list:
            for idx, full_table_name in enumerate(table_list):
                table_name = full_table_name.split(".")[-1]

                if spark.catalog.tableExists(full_table_name):
                    # Case 1: Table exists in Spark
                    print(f"Using Spark table: {full_table_name}")
                    df = spark.table(full_table_name)
                    columns = df.columns
                else:
                    # Case 2: Table not found → fallback to file_list
                    if not file_list or idx >= len(file_list):
                        print(f"Skipping {full_table_name} (no Spark table or file found)")
                        continue

                    file_path = file_list[idx]

                    if file_path.startswith("s3://"):
                        df = read_excel_from_s3(file_path)
                    else:
                        df = pd.read_excel(file_path)

                    if "destination" not in df.columns:
                        print(f"Skipping {file_path} (no 'destination' column found)")
                        continue

                    columns = df["destination"].tolist()

                # Track the table for index sheet
                table_names.append(table_name)

                # Build DataFrame for mapping
                result_df = pd.DataFrame({
                    "target_table": [table_name] * len(columns),
                    "target_column": columns,
                    "source_columns": "",
                    "transformation_logic": "",
                    "transformation_type": "",
                    "filter_condition": ""
                })

                # Write each table into its own sheet
                result_df.to_excel(writer, sheet_name=table_name, index=False)

        # --- If only file_list is provided (no tables) ---
        elif file_list:
            for file_path in file_list:
                table_name = file_path.split("/")[-1].replace(".xlsx", "")

                if file_path.startswith("s3://"):
                    df = read_excel_from_s3(file_path)
                else:
                    df = pd.read_excel(file_path)

                if "destination" not in df.columns:
                    continue

                columns = df["destination"].tolist()
                table_names.append(table_name)

                result_df = pd.DataFrame({
                    "target_table": [table_name] * len(columns),
                    "target_column": columns,
                    "source_columns": "",
                    "transformation_logic": "",
                    "transformation_type": "",
                    "filter_condition": ""
                })

                result_df.to_excel(writer, sheet_name=table_name, index=False)

    # Create index sheet
    wb = load_workbook(output_file)
    if "Index" in wb.sheetnames:
        del wb["Index"]
    index_ws = wb.create_sheet("Index", 0)

    # Add headers
    index_ws.append(["S.No", "Table Name", "Link"])

    # Add rows with serial number, table name, and hyperlink
    for i, table in enumerate(table_names, start=1):
        row = i + 1
        index_ws.cell(row=row, column=1).value = i
        index_ws.cell(row=row, column=2).value = table
        link = f"#{table}!A1"
        index_ws.cell(row=row, column=3).value = "Go to Sheet"
        index_ws.cell(row=row, column=3).hyperlink = link
        index_ws.cell(row=row, column=3).style = "Hyperlink"

    wb.save(output_file)

generate_mappings_from_tables_or_files(
    table_list=["glue_cat.dlk.flightlegchangereasoninfo_tgt"],
    output_file="./mapping_file.xlsx"
)



