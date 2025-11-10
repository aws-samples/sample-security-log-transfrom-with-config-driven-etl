# Copyright 2025 Amazon.com and its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import sys
import argparse
import boto3
from pyspark.context import SparkContext
from jobs import ASLETLJob
from utility_class.ASLETLExecutionInit import ASLETLExecutionInit
from utility_class.ASLETLLogger import init_logger
from utility_class.ASLETLSNS import send_sns_notification

logger = init_logger(__name__)

def initiate_etl(etl_args):
    try:
        asl_etl_exec = ASLETLExecutionInit(etl_args)
        spark_session = asl_etl_exec.get_execution_session()
        etl_job = ASLETLJob.ASLETLJob(spark_session,etl_args)
        etl_job.trigger_etl_flow()
    except Exception as e:
        logger.error(f"Unable to initiate ETL: {e}")
        raise Exception(e)
        
if __name__ == '__main__':
    try:
        etl_args = dict()
        logger.info(str(sys.argv))

        parser = argparse.ArgumentParser()
        parser.add_argument('--ddb_lookup_table')
        parser.add_argument('--ddb_mapping_table')
        parser.add_argument('--ddb_metadata_table')
        parser.add_argument('--ddb_reference_table')
        parser.add_argument('--asl_status_table')
        parser.add_argument('--source_log_type')
        parser.add_argument('--load_type')
        parser.add_argument('--partition_to_process')
        parser.add_argument('--job_name')
        parser.add_argument('--execution_engine')
        parser.add_argument('--region_name')
        parser.add_argument('--account_id')
        parser.add_argument('--sns_topic_arn')

        args,argv = parser.parse_known_args()
        etl_args["ddb_lookup_table"] = args.ddb_lookup_table
        etl_args["ddb_mapping_table"] = args.ddb_mapping_table
        etl_args["ddb_metadata_table"] = args.ddb_metadata_table
        etl_args["ddb_reference_table"] = args.ddb_reference_table
        etl_args["asl_status_table"] = args.asl_status_table
        etl_args["source_log_type"] = args.source_log_type
        etl_args["load_type"] = args.load_type
        etl_args["partition_to_process"] = args.partition_to_process
        etl_args["job_name"] = args.job_name
        etl_args["execution_engine"] = args.execution_engine
        etl_args["region_name"] = args.region_name
        etl_args["account_id"] = args.account_id
        initiate_etl(etl_args)
        
    except Exception as e :
        if args.execution_engine == 'emr-serverless':
            sns_client = boto3.client('sns',region_name=args.region_name)
            sns_topic = args.sns_topic_arn
            message = e
            subject = f"OCSF Conversion Job Failed for {args.source_log_type}:{args.load_type}:{args.partition_to_process}"
            logger.error(f"ETL Job Failed: {e}")
            send_sns_notification(sns_client, sns_topic, message, subject)
        raise Exception(e)
