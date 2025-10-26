import sys
import os
import json
from pyspark.sql import SparkSession

def load_config(config_path: str) -> dict:
    """
    Loads a JSON configuration file from the local file system.

    :param config_path: Local path to the JSON config file.
    :return: Parsed JSON dictionary.
    """
    print(f"Loading config from: {os.path.abspath(config_path)}")
    if not os.path.isfile(config_path):
        raise FileNotFoundError(f"Config file not found at: {config_path}")
    
    with open(config_path, 'r') as f:
        return json.load(f)

class ApplicationManager:
    def __init__(self, spark: SparkSession, config_path: str, job_name: str):
        self.spark = spark
        self.config_path = config_path
        self.job_name = job_name
        self.app_object = None  # Exposed for SQL formatting

    def start(self):
        # Load full config
        full_config = load_config(self.config_path)
        print(full_config)
        self.app_object = full_config.get(self.job_name)

        if not self.app_object:
            raise ValueError(f"No configuration found for job: {self.job_name}")
