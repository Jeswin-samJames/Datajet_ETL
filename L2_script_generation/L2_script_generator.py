#import all required modules
import sys,os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from common.common_file import *
from llm_initilizer import *
import pandas as pd
import io

def load_config():
    # current directory of this file (e.g., .../DataJet/silver_to_gold)
    current_dir = os.path.dirname(os.path.abspath(__file__))

    # project root (go one level up → .../DataJet)
    project_root = os.path.dirname(current_dir)

    # build path to config (inside DataJet/config/l2_config/L2_config.json)
    config_path = os.path.join(project_root, "config", "l2_config", "L2_script_gen.json")

    try:
        with open(config_path, "r") as f:
            config = json.load(f)
            print(f"Loaded config from: {config_path}")
            return config
    except Exception as e:
        raise RuntimeError(f"Failed to load config: {e}")

config = load_config()


class auto_gen_sql:
    @staticmethod
    def read_file(s3, bucket_name, input_key):
        response = s3.get_object(Bucket=bucket_name, Key=input_key)
        return io.BytesIO(response['Body'].read())

    @staticmethod
    def cnvrt_to_df(sheet_name):
        df = pd.read_excel(auto_gen_sql.read_file(s3, bucket_name, input_key),sheet_name=sheet_name)
        return df.to_markdown()

    @staticmethod
    def generate_sql(sheet_name):
        prompt = f"""
        You are a pyspark sql expert.  
        Based on the following mapping rules, generate pyspark sql query. 
        actually input table are belongs to glue catalogs so add glue_cat.ex_app. before each input table
        Mapping rules: 
        {auto_gen_sql.cnvrt_to_df(sheet_name)}
        
        take input column name and table name under source_column.
        write pyspark sql select query using those columns.
        take transformation logic and convert it into pyspark sql code specified for each column.
        
        All columns from tables are explicitly aliased instead of using table.* you have to provide table.column name.

        The final SELECT uses those explicit aliases, so Spark won’t throw UNRESOLVED_COLUMN errors.

        The output query should still be valid PySpark SQL.
        
        convert input column names to upper case.
        
        Any column assigned with NULL or null add casting also to string
        
        note :
        Don't add sql word in starting of script.
        
        example :
        ''' select columns from table ''' 
        
        """

        res = llm.invoke(prompt)
        return res

    @staticmethod
    def save_sql_to_s3(s3, bucket_name, output_key, sheet_name):
        # Upload the SQL text as a file to S3
        s3.put_object(
            Bucket=bucket_name,
            Key=output_key,
            Body=auto_gen_sql.generate_sql(sheet_name).encode("utf-8"),
            ContentType="text/sql" )


# Extract values from config
input_key = config["input_key"]
bucket_name = config["bucket_name"]
output_key = config["output_key"]
sheet_name = config["sheet_name"]

auto_gen_sql.read_file(s3,bucket_name,input_key)
auto_gen_sql.save_sql_to_s3(s3,bucket_name,output_key,sheet_name)


