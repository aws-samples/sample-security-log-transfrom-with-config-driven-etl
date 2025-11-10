# Copyright 2025 Amazon.com and its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

from pyspark.sql import SparkSession
from pyspark import SparkContext
from utility_class.ASLETLLogger import init_logger

logger = init_logger(__name__)


class ASLETLExecutionInit :

    def __init__(self,arguments):
        #self.engine_type = engine_type
        #self.job_name = job_name
        self.arguments = arguments


    def get_spark_session(self):
        try:
            spark = SparkSession.builder.appName(self.arguments["job_name"]).getOrCreate()
            return spark
        except Exception as e:
            logger.error(f"Unable to get Spark Session: {e}")
            raise Exception(f"Unable to get Spark Session: {e}")



    def initialize_session(self):
        try:
            if self.arguments["execution_engine"].casefold()== 'emr-serverless':
                session = self.get_spark_session()
                return session
            else:
                from awsglue.context import GlueContext
                logger.info("Create Glue")
                sc = SparkContext("local", "First App")
                logger.info("spark context ")
                logger.info(sc)
                glueContext = GlueContext(sc)
                logger.info(glueContext)
                spark = glueContext.spark_session
                logger.info(spark)
                return spark
        except Exception as e:
            logger.error(f"Unable to initiate Spark Session: {e}")
            raise Exception(f"Unable to initiate Spark Session: {e}")

    def get_execution_session(self):
        try:
            logger.info("Going to initate the session")
            session= self.initialize_session()
            return session
        except Exception as e:
            logger.error(f"Unable to get execution session: {e}")
            raise Exception(f"Unable to get execution session: {e}")