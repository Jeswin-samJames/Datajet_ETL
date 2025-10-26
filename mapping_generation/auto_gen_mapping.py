import sys
import os

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from openpyxl import load_workbook
from io import BytesIO
from common.session import SessionManager
from common.common_file import *
spark = SessionManager.get_spark_session(warehouse_base = "s3://l1-pro-input-data-bucket/tables")


def read_excel_from_s3(s3_path):
    """Reads Excel file from S3 and returns DataFrame."""
    s3 = boto3.client("s3")
    bucket, key = s3_path.replace("s3://", "").split("/", 1)
    obj = s3.get_object(Bucket=bucket, Key=key)
    return pd.read_excel(BytesIO(obj["Body"].read()))

def generate_mappings_from_tables_or_files(table_list=None, file_list=None, output_s3_path=None):
    table_names = []

    if not table_list and not file_list:
        return
    # Use in-memory buffer instead of local file
    output_stream = BytesIO()

    with pd.ExcelWriter(output_stream, engine="openpyxl") as writer:
        if file_list:
            for file_path in file_list:
                table_name = file_path.split("/")[-1].replace(".xlsx", "")

                if file_path.startswith("s3://"):
                    df = read_excel_from_s3(file_path)
                else:
                    df = pd.read_excel(file_path)

                if "column_name" not in df.columns:
                    continue

                columns = df["column_name"].tolist()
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

    # Now reopen with openpyxl to add Index sheet
    output_stream.seek(0)  # reset pointer
    wb = load_workbook(output_stream)

    if "Index" in wb.sheetnames:
        del wb["Index"]
    index_ws = wb.create_sheet("Index", 0)
    index_ws.append(["S.No", "Table Name", "Link"])

    for i, table in enumerate(table_names, start=1):
        row = i + 1
        index_ws.cell(row=row, column=1).value = i
        index_ws.cell(row=row, column=2).value = table
        link = f"#{table}!A1"
        index_ws.cell(row=row, column=3).value = "Go to Sheet"
        index_ws.cell(row=row, column=3).hyperlink = link
        index_ws.cell(row=row, column=3).style = "Hyperlink"

    # Save workbook back into memory
    final_stream = BytesIO()
    wb.save(final_stream)
    final_stream.seek(0)

    # --- Upload to S3 ---
    if output_s3_path:
        s3 = boto3.client("s3")
        bucket, key = output_s3_path.replace("s3://", "").split("/", 1)
        s3.upload_fileobj(final_stream, bucket, key)
        print(f"File uploaded to {output_s3_path}")



generate_mappings_from_tables_or_files(
    file_list=["s3://aws-rcv-data-bucket/mapping/dcsdepd_txn.xlsx"],
    output_s3_path="s3://aws-rcv-data-bucket/mapping/mapping_file.xlsx"
)
