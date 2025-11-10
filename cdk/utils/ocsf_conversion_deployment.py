# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import os
import subprocess as sp
import config as cf
from aws_cdk import(
    aws_s3 as s3,
    aws_glue as glue,
    aws_s3_assets as s3assets,
    aws_s3_deployment as s3_deploy,
    Environment
)
import csv
from constructs import Construct
from models.secure_datalake_props import SecureDatalakeProps


def deploy_ocsf_conversion_etl(scope: Construct, props: SecureDatalakeProps, cdk_env:Environment, s3_bucket: s3.Bucket):

    #substitute in placeholders for s3 access log metadata
    metadata_path=os.path.join(cf.PATH_SRC, "sample_config_files/config/metadata/")
    s3_log_template = "TEMPLATE-s3_access_log_metadata.csv"
    s3_access_logs_file = "s3_access_log_metadata.csv"

    rows=[]
    headers=None
    with open(os.path.join(metadata_path,s3_log_template),newline='') as csvfile:
        reader=csv.DictReader(csvfile)
        headers = reader.fieldnames
        for row in reader:
            row.update({
                "mapping_file_s3_bucket":props.artifact_bucket_name,
                "source_log_s3_bucket":props.source_bucket_name,
                "target_s3_bucket":props.target_bucket_name,
            })
            rows.append(row)

    with open(os.path.join(metadata_path,s3_access_logs_file),'w',newline='') as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=headers)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)

    libs_dir = os.path.join(cf.PATH_SRC,"library")
    sp.call(["make", "bundle"], cwd=libs_dir)
    etl_deployment = s3_deploy.BucketDeployment(
        scope,
        id=f"ocsf-etl-deployment",
        sources=[s3_deploy.Source.asset(
            os.path.join(cf.PATH_SRC, "library/s3_deployment")
        )],
        destination_bucket=s3_bucket
    )

    sp.call(["make", "clean"], cwd=libs_dir)
    
    return etl_deployment

