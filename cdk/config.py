# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import os
import json
from aws_cdk import Environment
import os

cfg = json.load(open("asl_config.json"))
ACCOUNT_ID=os.environ["CDK_DEFAULT_ACCOUNT"]
REGION_NAME=os.environ["CDK_DEFAULT_REGION"]
cfg['asl_target_bucket'] = cfg['asl_target_bucket'].format(ACCOUNT_ID=ACCOUNT_ID,REGION_NAME=REGION_NAME)
ENV_MAIN = Environment(
    account=ACCOUNT_ID,
    region=REGION_NAME
)

"""1 or more comma separated values from https://schema.ocsf.io/1.0.0-rc.3/classes?extensions="""
CLASS_NAMES="api_activity" 

"""OCSF API Version number"""
OCSF_API_VERSION="1.1.0"

"""True or False, If true, a valid CUSTOMER_VPC_ID must be provided"""
USING_ENHANCEMENT = cfg["using_enrichment"]

CREATE_VPC = cfg["create_vpc"] # only created if not using enhancement

"""Valid VPC Info if using enrichment DB OR not using a CDK created VPC"""
CUSTOMER_VPC_ID =cfg["vpc_id"] # "some-valid-vpc-id" 
vpc_sec_group_ids = cfg["vpc_sec_group_ids"]
CUSTOMER_VPC_SECURITY_GROUP_IDS =vpc_sec_group_ids.split(",") if vpc_sec_group_ids else None# ["sg-id","sg-id2"] - attached to lambda, EMR serverless, and Glue


if USING_ENHANCEMENT:
    SECRET_ID=cfg["enchancement_secret_id"] # secret ID for RDS enrichment DB
    # glue connection vpc info
    JDBC_CONNECTION_URL=cfg["jdbc_conn_url"]
    GLUE_CONN_AZ=cfg["glue_conn_az"]
    GLUE_CONN_SEC_GROUP_ID_LIST=cfg["glue_conn_sec_group_ids"].split(",") # ["sg-id","sg-id2"]
    GLUE_CONN_SUBNET_ID=cfg["glue_conn_subnet_id"] # "subnet-id"
    ENHANCEMENT_CONN_NAME=cfg["enhancement_conn_name"] # name given to the Glue Connection
else: 
    if CREATE_VPC:
        VPC_MAX_AZs=cfg["max_azs"] # number of AZs/subnets in the created VPC

# name for target bucket, created or imported
CREATE_TARGET_BUCKET=cfg["create_target_bucket"]
SDL_TARGET_BUCKET_NAME = cfg['asl_target_bucket']

# v2.20.1 https://aws-sdk-pandas.readthedocs.io/en/2.20.1/layers.html
AWS_SDK_PANDAS_ARNS:dict  = {
    "us-east-1":"arn:aws:lambda:us-east-1:336392948345:layer:AWSSDKPandas-Python39:5",
    "us-east-2":"arn:aws:lambda:us-east-2:336392948345:layer:AWSSDKPandas-Python39:5",
    "us-west-2":"arn:aws:lambda:us-west-2:336392948345:layer:AWSSDKPandas-Python39:5"
}


SECURE_DATALAKE_NAME="asl-etl-framework" # prefix for created resources
# dynamodb table names
ATTRIBUTE_MAPPING_TABLE = f"{SECURE_DATALAKE_NAME}-ocsf-attribute-mapping"
REFERENCE_TABLE = f"{SECURE_DATALAKE_NAME}-ocsf-reference"
RUN_STATUS_TABLE = f"{SECURE_DATALAKE_NAME}-run-status"
METADATA_TABLE = f"{SECURE_DATALAKE_NAME}-source-ocsf-metadata"
TABLE_DETAILS_TABLE = f"{SECURE_DATALAKE_NAME}-table-details"

PATH_CDK = os.path.dirname(os.path.abspath(__file__))
PATH_ROOT = os.path.dirname(PATH_CDK)
PATH_SRC = os.path.join(PATH_ROOT, "src")

# ETL job resources
GLUE_EXTRA_PYTHON_MODULES=["jobs.zip","utility_class.zip","map_class.zip"]
OCSF_CONVERSION_SCRIPT="asl-etl-framework-init-ocsf-conversion.py"
MYSQL_JAR="mysql-connector-j-8.0.32.jar"

"""# cron scheduling for ETL"""
CRON_SCHEDULE = cfg["cron_schedule"]
EVENTBRIDGE_RULE= {
    "source_log_type": cfg["source_log_type"],
    "load_type": cfg["load_type"], # 'daily','monthly','hourly
    "full_load": cfg["full_load"], # 'true' or 'false'
    "execution_engine": cfg["execution_engine"], # 'emr-serverless' or 'glue'
    "ddb_lookup_table": TABLE_DETAILS_TABLE,
    "ddb_mapping_table": ATTRIBUTE_MAPPING_TABLE,
    "ddb_metadata_table": METADATA_TABLE,
    "ddb_reference_table": REFERENCE_TABLE,
    "asl_status_table": RUN_STATUS_TABLE,
}

# EMR serverless config
EMR_RELEASE_LABEL="emr-6.10.0"
EMR_TYPE="Spark"
EMR_ARCH="X86_64"
DRIVER_CPU="4vcpu"
DRIVER_MEMORY="16GB"
DRIVER_DISK="20GB"
INITIAL_DRIVERS=1
EXEC_CPU="4vcpu"
EXEC_MEMORY="16GB"
EXEC_DISK="20GB"
INITIAL_EXECS=3
MAX_CPU="400vcpu"
MAX_MEM="3000GB"
MAX_DISK="20000GB"


# EMR PARAMS
SPARK_SUBMIT_PARAMS = """
--class org.apache.spark.examples.SparkPi 
--conf spark.dynamicAllocation.enabled=true 
--conf spark.dynamicAllocation.minExecutors=1 
--conf spark.dynamicAllocation.maxExecutors=100 
--conf spark.executor.memory=20g 
--conf spark.executor.cores=16 
--conf spark.driver.memory=10g 
--conf spark.network.timeout=600 
--conf spark.submit.pyFiles={EXTRA_PY_FILES_S3_URLS} 
--conf spark.hadoop.hive.metastore.client.factory.class=com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory 
--jars {MYSQL_JAR_S3_URL}
"""

ENTRY_POINT_ARGS_STATES_ARRAY = """
States.Array(
'--load_type',$$.Execution.Input.load_type,
'--partition_to_process',$,
'--source_log_type',$$.Execution.Input.source_log_type,
'--ddb_lookup_table','{DDB_LOOKUP_TABLE}',
'--ddb_mapping_table','{DDB_MAPPING_TABLE}',
'--ddb_metadata_table', '{DDB_METADATA_TABLE}',
'--ddb_reference_table','{DDB_REFERENCE_TABLE}',
'--asl_status_table', '{ASL_STATUS_TABLE}',
'--execution_engine',$$.Execution.Input.execution_engine,
'--job_name',States.Format('{{}}-{{}}',$$.Execution.Input.source_log_type,$),
'--region','{REGION}',
'--account_id','{ACCOUNT_ID}',
'--sns_topic_arn','{FAILURE_SNS_ARN}'
)
"""


if USING_ENHANCEMENT:
    if CREATE_VPC:
        raise Exception("CREATE_VPC must be set to false when USING_ENHANCEMENT")
    if None in [GLUE_CONN_SUBNET_ID, GLUE_CONN_SEC_GROUP_ID_LIST, GLUE_CONN_AZ, SECRET_ID]:
        raise Exception("GLUE_CONN_SUBNET_ID, GLUE_CONN_SEC_GROUP_ID_LIST, GLUE_CONN_AZ, SECRET_ID must be set when USING_ENHANCEMENT")
else:
    if not CREATE_VPC and not CUSTOMER_VPC_ID:
        raise Exception("CUSTOMER_VPC_ID must be set when CREATE_VPC is False ")
    if CREATE_VPC and CUSTOMER_VPC_ID:
        raise Exception("CUSTOMER_VPC_ID cannot be set when CREATE_VPC is True ")


print(f"Deploying to {ENV_MAIN}")
print(f"Deploying with config:: {json.dumps(cfg,indent=2)}")