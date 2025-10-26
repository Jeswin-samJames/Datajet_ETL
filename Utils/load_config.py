import sys,os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from common.common_file import *
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType
from common.session import SessionManager

class LoadConfig:
    @staticmethod
    def load_config(spark, config_path):
        """
        Reads a JSON config file from a path using Spark and returns it as a dictionary.
        Expects the config file to be a single-line JSON object.
        """
        try:
            # spark = SessionManager.default_session()
            content = spark.read.text(config_path).collect()
            # spark.stop()
            json_str = "".join([row.value for row in content])
            config_data = json.loads(json_str)
            return config_data
        except Exception as e:
            logging.error(f"Failed to load config from {config_path}: {e}")
            return {}


    @staticmethod
    def read_json(spark, config_dir, table_names=None):
        """
        Reads JSON configuration files from a directory using Spark.
        Returns only those configs where "table_config.process" == true.
        Filters by `table_names` if provided.
        """
        def is_valid_config(file):
            try:
                table_name = os.path.splitext(file)[0]
                if table_names and table_name not in table_names:
                    return False

                full_path = os.path.join(config_dir, file)
                content = spark.read.text(full_path).collect()
                config = json.loads("".join([row.value for row in content]))

                return config.get("table_config", {}).get("process", False)

            except Exception as e:
                logging.error(f"Error reading config file {file}: {e}")
                return False

        try:
            json_files = [f for f in os.listdir(config_dir) if f.endswith(".json")]
            valid_files = list(filter(is_valid_config, json_files))

            configs = []
            for file in valid_files:
                full_path = os.path.join(config_dir, file)
                content = spark.read.text(full_path).collect()
                config = json.loads("".join([row.value for row in content]))
                configs.append(config)

            return configs

        except Exception as e:
            logging.error(f"Error processing config directory: {e}")
            return []

