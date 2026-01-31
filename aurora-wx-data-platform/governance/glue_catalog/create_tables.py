"""
Create Glue Catalog tables for data lake zones.
Run in AWS (Glue API) or use boto3 for local testing.
"""
import os
import boto3
from botocore.exceptions import ClientError

REGION = os.getenv("AWS_REGION", "us-east-1")
DATABASE = os.getenv("GLUE_DATABASE", "aurora_wx")
BUCKET = os.getenv("S3_BUCKET", "aurora-wx-datalake")


def create_database(client):
    try:
        client.create_database(
            DatabaseInput={
                "Name": DATABASE,
                "Description": "AURORA-WX weather data lake",
            }
        )
        print(f"Created database {DATABASE}")
    except ClientError as e:
        if e.response["Error"]["Code"] != "AlreadyExistsException":
            raise


def create_raw_table(client):
    client.create_table(
        DatabaseName=DATABASE,
        TableInput={
            "Name": "raw_weather_events",
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"classification": "parquet"},
            "StorageDescriptor": {
                "Columns": [
                    {"Name": "timestamp", "Type": "bigint"},
                    {"Name": "source", "Type": "string"},
                    {"Name": "temp_c", "Type": "double"},
                    {"Name": "humidity", "Type": "int"},
                    {"Name": "pressure_hpa", "Type": "double"},
                    {"Name": "trust_score", "Type": "double"},
                ],
                "Location": f"s3://{BUCKET}/raw/",
                "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                },
            },
        }
    )
    print("Created table raw_weather_events")


def main():
    client = boto3.client("glue", region_name=REGION)
    create_database(client)
    try:
        create_raw_table(client)
    except ClientError as e:
        if e.response["Error"]["Code"] != "AlreadyExistsException":
            raise


if __name__ == "__main__":
    main()
