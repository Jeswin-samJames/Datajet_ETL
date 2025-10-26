import os
import json
from pydeequ.verification import VerificationSuite
from pydeequ.checks import Check, CheckLevel
import re
from datetime import datetime, timedelta
import json
import boto3
from botocore.exceptions import ClientError
from pydeequ.verification import VerificationResult, VerificationSuite
from pyspark.sql import functions as F
from validation.validation_cleanup import drop_rows_with_nulls, drop_rows_exceeding_length



class DataValidator:
    def __init__(self, spark, df, table_key, log):
        """
        Initialize the DataValidator with Spark session, dataframe, table key, and logger.
        Config will load automatically based on the table_key.

        Args:
            spark: SparkSession object.
            df: Spark DataFrame to validate.
            table_key (str): Key of the table to validate (used in config).
            log: Logger instance.
        """
        self.spark = spark
        self.df = df
        self.table_key = table_key
        self.log = log
        self.config = self._load_config(table_key).get(table_key, {})

    def _load_config(self,table_key):
        """
        Load the table validation configuration from a JSON file.
        Args:
            table_key:table name
        Returns:
            dict: Loaded JSON config.
        Raises:
            Error: Failed to load config error.
        """
        current_dir = os.path.dirname(__file__)
        # get json file based on table name
        config_path = os.path.join(current_dir, "config", f"{table_key}.json")
        try:
            with open(config_path) as f:
                self.log.info(f"Loaded validation config from {config_path}")
                return json.load(f)
        except Exception as e:
            self.log.error(f"Failed to load config: {e}")
            raise RuntimeError(f"Failed to load config: {e}")

    def df_count(self):
        """ Get the row count from DataFrame.
            Return: data count
            Exception: Error occurred while counting the rows error
        """
        try:
            cnt = self.df.count()
            self.log.info(f"Row count in dataframe: {cnt}")
            return cnt
        except Exception as e:
            self.log.error(f"Error occurred while counting the rows: {e}")
            return f"Error occurred while counting the rows: {e}"

    def data_length(self):
        """ Validate the length of specified columns in the DataFrame."""

        column_length_config = self.config.get("data_length", {})
        if not column_length_config:
            self.log.warning("No column length config found.")
            return {}

        check = Check(self.spark, CheckLevel.Error, "Column Length Check")

        for column, expected_length in column_length_config.items():
            condition = f"length({column}) = {expected_length}"
            check = check.satisfies(condition, f"{column} length == {expected_length}")

        self.log.info("Running data length check with conditions: " + str(check.constraints))

        result = VerificationSuite(self.spark).onData(self.df).addCheck(check).run()

        
        # Final results per column
        column_results = {}

        # result.checkResults is a list
        for check_obj in result.checkResults:
            constraint = check_obj.get("constraint", "")
            constraint_status = check_obj.get("constraint_status", "")
            
            # Try to extract column name from constraint string using regex
            match = re.search(r'Compliance\((\w+)', constraint)
            if match:
                column = match.group(1)
                column_results[column] = "PASS" if constraint_status == "Success" else "FAIL"
            else:
                self.log.warning(f"Could not extract column name from: {constraint}")
                continue
        self.log.info("Data length check results: " + str(column_results))
        return column_results

    def not_null(self):
        """ Validate that specified columns are not null in the DataFrame.
            Return : column result in dict format
        """

        not_null_columns = self.config.get("not_null", [])
        if not not_null_columns:
            self.log.warning("No not_null columns defined.")
            return {}

        check = Check(self.spark, CheckLevel.Error, "Not Null Check")
        for column in not_null_columns:
            check = check.isComplete(column)
        
        self.log.info("Running not null check with conditions: " + str(check.constraints))
        result = VerificationSuite(self.spark).onData(self.df).addCheck(check).run()

        column_results = {}

        try:
            for check_obj in result.checkResults:  # list of result dicts
                constraint = check_obj.get("constraint", "")
                constraint_status = check_obj.get("constraint_status", "")

                # Extract column name from constraint like: CompletenessConstraint(Completeness(EXTRACT_DATE,...))
                match = re.search(r'Completeness\((\w+)', constraint)
                if match:
                    column = match.group(1)
                    column_results[column] = "PASS" if constraint_status == "Success" else "FAIL"
                else:
                    self.log.warning(f"Could not extract column name from: {constraint}")
                    continue
        except Exception as e:
            self.log.warning(f"Error occurred while getting result for not null check: {e}")
            raise f"Error occurred while getting result for not null check:{e}"
        self.log.info("Not null check results: " + str(column_results))
        # Return results in dict format

        return column_results

    def custom_check(self):
        """ Validate custom checks for defined columns in the configuration.
            Return : column result in dict format
        """

        custom_checks = self.config.get("custom_check", {})
        if not custom_checks:
            self.log.warning("No custom checks found.")
            return {}

        check = Check(self.spark, CheckLevel.Error, "Custom Checks")
        for col, rule in custom_checks.items():
            if rule.get("type") == "allowed_values":
                check = check.isContainedIn(col, rule["values"])
        self.log.info("Running custom checks with conditions: " + str(check.constraints))
        result = VerificationSuite(self.spark).onData(self.df).addCheck(check).run()

        column_results = {}

        try:
            for check_obj in result.checkResults:
                constraint = check_obj.get("constraint", "")
                constraint_status = check_obj.get("constraint_status", "")

                # Extract column name from: "ComplianceConstraint(Compliance(CARRIER_CODE contained in [...]))"
                match = re.search(r'\((\w+)\s+contained', constraint)
                if match:
                    column = match.group(1)
                    column_results[column] = "PASS" if constraint_status == "Success" else "FAIL"
                else:
                    self.log.warning(f"Could not extract column name from constraint: {constraint}")
        except Exception as e:
            self.log.warning(f"Error occurred while getting result for custom check: {e}")
            raise f"Error occurred while getting result for custom check:{e}"
        self.log.info("Custom check results: " + str(column_results))
        # Return results in dict format

        return column_results


    def run_all_validations(self):
        """ Run required validation checks defined in the configuration.
            Input: get the required checks from config file
            Return: all checks status(pass/fail) in dict format.
        """
        all_checks = self.config.get("validation", [])
        print(all_checks)
        results = {}
        cleaned_df = self.df

        for check_name in all_checks:
            print("line 176")
            if hasattr(self, check_name):
                self.log.info(f"Running check: {check_name}")
                result = getattr(self, check_name)()
                print(result)
                print("line 179")
                results[check_name] = result
            else:
                self.log.warning(f"Unknown check method: {check_name}")
                results[check_name] = "UNKNOWN"

        # Cleanup actions based on failures
        # Check if any 'not_null' columns failed
        print("Checking not_null:", results.get("not_null", {}))
        if any(str(v).strip().upper() == "FAIL" for v in results.get("not_null", {}).values()):
            print("line 107")  # DEBUG
            not_null_columns = self.config.get("not_null", [])
            cleaned_df, dropped_nulls = drop_rows_with_nulls(cleaned_df, not_null_columns)
            self.log.warning(f"Dropped rows due to NULLs: {dropped_nulls}")
            print("line 107") 

        # Check if any 'data_length' columns failed
        print("Checking data_length:", results.get("data_length", {}))
        if any(v == "FAIL" for v in results.get("data_length", {}).values()):
            print("line 113")
            length_config = self.config.get("data_length", {})
            cleaned_df, dropped_rows = drop_rows_exceeding_length(cleaned_df, length_config)
            self.log.warning(f"Dropped rows due to length violations: {dropped_rows}")
            print("line 113")

        results["data_count"] = self.df.count()
        results["data_count_after_filter"] = cleaned_df.count()

        print('Validation Results:', results)
        return results, cleaned_df

# summarization of result and upload to S3 bucket and cloud wath metrics
class Summarize_Data:
    def __init__(self,log):
        self.log = log
        self.config = self._load_config()
        self.namespace = self.config.get("namespace")
        self.single_metric_name = self.config.get("single_metric_name")
        self.bucket_name = self.config.get("bucket_name")
        self.file_key = self.config.get("file_key")

    def _load_config(self):
        current_dir = os.path.dirname(__file__)
        # get json file based on table name
        config_path = os.path.join(current_dir, "config", "cloud_watch_config.json")

        try:
            with open(config_path) as f:
                self.log.info(f"Loaded validation config from {config_path}")
                return json.load(f)
        except Exception as e:
            self.log.error(f"Failed to load config: {e}")
            raise f"Failed to load config: {e}"

    def determine_final_status(self,table_result):
        """
        Determine the final status for the table based on its metrics.
        - FAIL if any check is FAIL
        - WARNING if no FAIL but at least one WARNING
        - PASS otherwise
        """
        statuses = []
        for val in table_result.values():
            if isinstance(val, dict):
                statuses.extend(v.upper() for v in val.values() if isinstance(v, str))
            elif isinstance(val, str):
                statuses.append(val.upper())

        if "FAIL" in statuses:
            return "FAIL"
        else:
            return "PASS"


    def update_metrics_in_s3(self,s3,table_name, table_result, bucket_name, key_name):
        """
        Updates the single daily JSON file in S3 with this table's metrics.
        Merges today's section, tracks table pass/fail lists, and per-check counts.
        No separate 'summary' key.
        """
        # today_str = datetime.today().strftime("%Y-%m-%d")

        # from datetime import datetime, timedelta

        today_str = (datetime.today() + timedelta(days=2)).strftime("%Y-%m-%d")
        print(today_str)

        # Load existing file if present and valid
        try:
            obj = s3.get_object(Bucket=bucket_name, Key=key_name)
            content = obj['Body'].read().decode('utf-8').strip()

            if content:
                metrics_data = json.loads(content)
            else:
                metrics_data = {}  # Empty file → treat as fresh
        except ClientError as e:
            if e.response['Error']['Code'] == "NoSuchKey":
                metrics_data = {}  # File doesn't exist yet
            else:
                raise
        except json.JSONDecodeError:
            metrics_data = {}  # Corrupt or partial JSON → reset

        # Ensure today's entry exists
        if today_str not in metrics_data:
            metrics_data[today_str] = {"tables": {}}

        # Add overall status to the table result
        final_status = self.determine_final_status(table_result)
        table_result["over_all_status"] = final_status

        # Update/merge table entry
        metrics_data[today_str]["tables"][table_name] = table_result

        # Calculate summary fields directly at root level (not nested under 'summary')
        passed_tables = [
            name for name, data in metrics_data[today_str]["tables"].items()
            if data.get("over_all_status") == "PASS"
        ]
        failed_tables = [
            name for name, data in metrics_data[today_str]["tables"].items()
            if data.get("over_all_status") == "FAIL"
        ]
        total_tables = len(metrics_data[today_str]["tables"])

        # Count how many tables have each check key
        data_length_count = sum(
            1 for t in metrics_data[today_str]["tables"].values()
            if "data_length" in t
        )
        custom_check_count = sum(
            1 for t in metrics_data[today_str]["tables"].values()
            if "custom_check" in t
        )
        not_null_count = sum(
            1 for t in metrics_data[today_str]["tables"].values()
            if "not_null" in t
        )

        metrics_data[today_str]["total_tables"] = total_tables
        metrics_data[today_str]["passed_tables"] = passed_tables
        metrics_data[today_str]["failed_tables"] = failed_tables
        metrics_data[today_str]["total_pass"] = len(passed_tables)
        metrics_data[today_str]["total_fails"] = len(failed_tables)
        metrics_data[today_str]["data_length"] = str(data_length_count)
        metrics_data[today_str]["custom_check"] = str(custom_check_count)
        metrics_data[today_str]["not_null"] = str(not_null_count)

        # Save back to S3
        s3.put_object(
            Bucket=bucket_name,
            Key=key_name,
            Body=json.dumps(metrics_data, indent=2),
            ContentType="application/json"
        )
        self.log.info(f"Validation JSON has been created/updated in s3://{bucket_name}/{key_name}")

