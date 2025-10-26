from common.common_file import l0_config_file
import os,sys
from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException


os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ['HADOOP_HOME'] = 'C:\\hadoop'
os.environ['hadoop.home.dir'] = 'C:\\hadoop'
os.environ['PATH'] += os.pathsep + 'C:\\hadoop\\bin'
os.environ['JAVA_HOME'] = r"D:\Applns\Amazon Corretto\jdk17.0.15_6"
os.environ['PATH'] = r"D:\Applns\Amazon Corretto\jdk17.0.15_6\bin" + os.pathsep + os.environ['PATH']
print("JAVA_HOME:", os.environ['JAVA_HOME'])
os.system("java -version")

class SessionManager:
    @staticmethod
    def default_session(app_name ="Data Processing"):
        """
        Create and return a SparkSession with AWS.
        """
        return SparkSession.builder \
            .appName(app_name) \
            .getOrCreate()

    @staticmethod
    def get_spark_session(warehouse_base, app_name="ETL Process"):
        """
        Create and return a SparkSession with AWS and Deequ jars,
        configured for Iceberg + Glue Catalog + S3 access.
        """
        # Ensure region is set in environment and Spark config
        # os.environ["AWS_REGION"] = "us-east-1"

        # Get absolute path to the jars directory
        current_dir = os.path.dirname(os.path.abspath(__file__))
        jars_dir = os.path.abspath(os.path.join(current_dir, '..', 'common', 'jars'))  # adjust if needed

        # List all JARs (hardcoded or dynamically from folder)
        jar_files = [
            "hadoop-aws-3.3.4.jar",
            "aws-java-sdk-bundle-1.12.525.jar",
            "deequ-2.0.7-spark-3.5.jar",
            "iceberg-spark-runtime-3.5_2.12-1.5.0.jar",
            "iceberg-aws-bundle-1.5.0.jar",
            "glue-2.20.38.jar",
            "sdk-core-2.20.38.jar",
            "auth-2.20.38.jar",
            "regions-2.20.38.jar",
            "netty-nio-client-2.20.38.jar",
            "s3-2.20.38.jar",
            "utils-2.20.38.jar",
            "delta-spark_2.12-3.2.0.jar",
            "delta-storage-3.2.0.jar",
            "protocol-core-2.20.38.jar",
            "annotations-2.20.38.jar",
            "deequ-2.0.2-spark-3.3.jar",
            "s3-tables-catalog-for-iceberg-runtime-0.1.4.jar",
            "spark-excel_2.12-0.13.5.jar",
            "poi-4.1.2.jar",
            "poi-ooxml-4.1.2.jar",
            "commons-collections4-4.4.jar",
            "commons-compress-1.21.jar",
            "xmlbeans-3.1.0.jar",
            "ooxml-schemas-1.4.jar"
        ]

        # Build full paths
        jar_paths = [os.path.join(jars_dir, jar) for jar in jar_files]

        # Now plug into Spark session
        return SparkSession.builder \
            .appName(app_name) \
            .config("spark.jars", ",".join(jar_paths)) \
            .config("spark.jars.packages",
                "org.apache.hadoop:hadoop-aws:3.3.6,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.681,"
                "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.2,"
                "com.databricks:spark-xml_2.12:0.15.0") \
            .config("spark.sql.catalog.glue_cat", "org.apache.iceberg.spark.SparkCatalog") \
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
            .config("spark.hadoop.fs.s3a.endpoint", "s3.amazonaws.com") \
            .config("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.DefaultAWSCredentialsProviderChain") \
            .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1") \
            .config("spark.sql.catalog.glue_cat", "org.apache.iceberg.spark.SparkCatalog") \
            .config("spark.sql.catalog.glue_cat.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog") \
            .config("spark.sql.catalog.glue_cat.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
            .config("spark.sql.catalog.glue_cat.aws.region", "us-east-1") \
            .config("spark.sql.catalog.glue_cat.warehouse", warehouse_base) \
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
            .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
            .config("spark.sql.catalog.hadoop_tbl", "org.apache.iceberg.spark.SparkCatalog") \
            .config("spark.sql.catalog.hadoop_tbl.catalog-impl", "org.apache.iceberg.hadoop.HadoopCatalog") \
            .config("spark.sql.catalog.s3tablesbucket", "org.apache.iceberg.spark.SparkCatalog") \
            .config("spark.sql.catalog.s3tablesbucket.catalog-impl", "software.amazon.s3tables.iceberg.S3TablesCatalog") \
            .config("spark.sql.catalog.s3tablesbucket.warehouse", "arn:aws:s3tables:us-east-1:487288114819:bucket/l1-pro-input-data-bucket") \
            .config("spark.sql.caseSensitive", "true") \
            .getOrCreate()


# .config("spark.sql.defaultCatalog", "s3tablesbucket") \