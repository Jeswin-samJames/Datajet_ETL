import boto3
from botocore.exceptions import ClientError
import json

class cnvrt_to_prometheus:
    # Load JSON file from S3
    def load_metrics_from_s3(self,s3,BUCKET_NAME,FILE_KEY):
        try:
            response = s3.get_object(Bucket=BUCKET_NAME, Key=FILE_KEY)
            data = response['Body'].read().decode('utf-8')
            return json.loads(data)
        except ClientError as e:
            print(f"Error loading S3 object: {e}")
            return {}

    def convert_to_prometheus(self, metrics_json):
        lines = []

        # Sort dates (keys) in descending order
        sorted_dates = sorted(metrics_json.keys(), reverse=True)
        
        if not sorted_dates:
            return ["No data available"]

        # Use only the latest date
        latest_date = sorted_dates[0]
        data = metrics_json[latest_date]
        tables = data.get("tables", {})

        total_tables = len(tables)
        passed_tables = sum(1 for t in tables.values() if t.get("over_all_status") == "PASS")
        failed_tables = total_tables - passed_tables

        # Count failed checks by type
        failed_check_counter = {}
        for table_data in tables.values():
            for check in table_data.get("failed_checks", []):
                failed_check_counter[check] = failed_check_counter.get(check, 0) + 1

        # Append summary metrics
        lines.append(f'tables_total{{date="{latest_date}"}} {total_tables}')
        lines.append(f'tables_passed{{date="{latest_date}"}} {passed_tables}')
        lines.append(f'tables_failed{{date="{latest_date}"}} {failed_tables}')

        # Append failed checks count per type
        for check, count in failed_check_counter.items():
            lines.append(f'failed_checks_total{{date="{latest_date}",check="{check}"}} {count}')

        # Append your aggregated counters
        not_null_failed = int(data.get("not_null", "0"))
        data_length_failed = int(data.get("data_length", "0"))
        custom_check_failed = int(data.get("custom_check", "0"))

        lines.append(f'not_null_checks_total{{date="{latest_date}"}} {not_null_failed}')
        lines.append(f'data_length_checks_total{{date="{latest_date}"}} {data_length_failed}')
        lines.append(f'custom_checks_total{{date="{latest_date}"}} {custom_check_failed}')

        return lines


class convert_to_cloudwatch:
    # Load JSON file from S3
    @staticmethod
    def load_metrics_from_s3(s3,BUCKET_NAME,FILE_KEY):
        try:
            response = s3.get_object(Bucket=BUCKET_NAME, Key=FILE_KEY)
            data = response['Body'].read().decode('utf-8')
            return json.loads(data)
        except ClientError as e:
            print(f"Error loading S3 object: {e}")
            return {}
    
    @staticmethod
    def convert_to_cloudwatch(cloudwatch,data):
        single_metric_name = "validation1"
        # Get the latest validation date
        latest_date = sorted(data.keys())[-1]
        metrics = data[latest_date]
        tables_info = metrics.get("tables", {})

        # Prepare CloudWatch metric data
        metric_data = []

        metric_data.extend([
            {
                'MetricName': single_metric_name,
                'Dimensions': [
                    {'Name': 'MetricType', 'Value': 'TotalFails'},
                    {'Name': 'ValidationDate', 'Value': latest_date}
                ],
                'Value': int(metrics.get('total_fails', 0)),
                'Unit': 'Count'
            },
            {
                'MetricName': single_metric_name,
                'Dimensions': [
                    {'Name': 'MetricType', 'Value': 'TotalPass'},
                    {'Name': 'ValidationDate', 'Value': latest_date}
                ],
                'Value': int(metrics.get('total_pass', 0)),
                'Unit': 'Count'
            },
            {
                'MetricName': single_metric_name,
                'Dimensions': [
                    {'Name': 'MetricType', 'Value': 'TotalTables'},
                    {'Name': 'ValidationDate', 'Value': latest_date}
                ],
                'Value': len(tables_info),
                'Unit': 'Count'
            }
        ])

        for check_type in ['data_length', 'custom_check', 'not_null']:
            if check_type in metrics:
                metric_data.append({
                    'MetricName': single_metric_name,
                    'Dimensions': [
                        {'Name': 'MetricType', 'Value': check_type},
                        {'Name': 'ValidationDate', 'Value': latest_date}
                    ],
                    'Value': int(metrics[check_type]),
                    'Unit': 'Count'
                })

        # 3. Per-table metrics
        for table_name, table_data in tables_info.items():
            over_all_status = table_data.get("over_all_status", "UNKNOWN")

            # Table status (FAIL = 1, PASS = 0)
            metric_data.append({
                'MetricName': single_metric_name,
                'Dimensions': [
                    {'Name': 'MetricType', 'Value': 'TableStatus'},
                    {'Name': 'TableName', 'Value': table_name},
                    {'Name': 'ValidationDate', 'Value': latest_date}
                ],
                'Value': 1 if over_all_status == "FAIL" else 0,
                'Unit': 'Count'
            })

            # Failed checks count
            metric_data.append({
                'MetricName': single_metric_name,
                'Dimensions': [
                    {'Name': 'MetricType', 'Value': 'FailedChecks'},
                    {'Name': 'TableName', 'Value': table_name},
                    {'Name': 'ValidationDate', 'Value': latest_date}
                ],
                'Value': int(table_data.get("no_of_failed_checks", 0)),
                'Unit': 'Count'
            })

            # Passed checks count
            metric_data.append({
                'MetricName': single_metric_name,
                'Dimensions': [
                    {'Name': 'MetricType', 'Value': 'PassedChecks'},
                    {'Name': 'TableName', 'Value': table_name},
                    {'Name': 'ValidationDate', 'Value': latest_date}
                ],
                'Value': int(table_data.get("no_of_passed_checks", 0)),
                'Unit': 'Count'
            })

            # Individual failed check types
            for check_type in table_data.get("failed_checks", []):
                metric_data.append({
                    'MetricName': single_metric_name,
                    'Dimensions': [
                        {'Name': 'MetricType', 'Value': 'FailedCheckType'},
                        {'Name': 'TableName', 'Value': table_name},
                        {'Name': 'CheckType', 'Value': check_type},
                        {'Name': 'ValidationDate', 'Value': latest_date}
                    ],
                    'Value': 1,
                    'Unit': 'Count'
                })

            # Raw data count
            if "data_count" in table_data:
                metric_data.append({
                    'MetricName': single_metric_name,
                    'Dimensions': [
                        {'Name': 'MetricType', 'Value': 'RawDataCount'},
                        {'Name': 'TableName', 'Value': table_name},
                        {'Name': 'ValidationDate', 'Value': latest_date}
                    ],
                    'Value': int(table_data.get("data_count")),
                    'Unit': 'Count'
                })
        
        # 4. Push metrics to CloudWatch
        for i in range(0, len(metric_data), 20):
            cloudwatch.put_metric_data(
                Namespace="namespace",
                MetricData=metric_data[i:i + 20] )