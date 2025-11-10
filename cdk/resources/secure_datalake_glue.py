# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import os
import subprocess as sp
import config as cf
from aws_cdk import(
    aws_iam as iam,
    aws_glue as glue,
    aws_s3_deployment as s3_deploy,
    aws_iam as iam,
    aws_ec2 as ec2,
    aws_kms as kms,
    Environment
)
from constructs import Construct
from models.secure_datalake_props import SecureDatalakeProps

def create_glue_resources(
    scope: Construct, 
    props: SecureDatalakeProps, 
    vpc,
    etl:s3_deploy.BucketDeployment,  
    dynamdo_db_resources, 
    sdl_storage, 
    sns_topics, 
    cdk_env:Environment):
    
    glue_job_role = __create_glue_job_role(scope, props,dynamdo_db_resources,sdl_storage,sns_topics,cdk_env)
 
    etl.deployed_bucket.grant_read(glue_job_role,objects_key_pattern="library/*")
    extra_python_paths = [f"s3://{etl.deployed_bucket.bucket_name}/library/{mod}"for mod in cf.GLUE_EXTRA_PYTHON_MODULES]
    glue_script_s3_url = f"s3://{etl.deployed_bucket.bucket_name}/library/{cf.OCSF_CONVERSION_SCRIPT}"

    glue_kms_key = kms.Key(
        scope,
        "glue-kms-key",
        alias=f"alias/{props.glue_job_name}_key",
        enable_key_rotation=True,
    )
    glue_kms_key.grant_encrypt_decrypt(glue_job_role)
    glue_kms_key.grant(glue_job_role,"kms:Describe*")
    glue_kms_key.add_to_resource_policy(
        statement = iam.PolicyStatement(
            actions=["kms:*"],
            resources=["*"],
            principals=[iam.ServicePrincipal(f"logs.{str(cdk_env.region)}.amazonaws.com")]
        )
    )

    cfn_security_configuration = glue.CfnSecurityConfiguration(
        scope, 
        "sdl_glue_security_config",
        encryption_configuration=glue.CfnSecurityConfiguration.EncryptionConfigurationProperty(
            cloud_watch_encryption=glue.CfnSecurityConfiguration.CloudWatchEncryptionProperty(
                cloud_watch_encryption_mode="SSE-KMS",
                kms_key_arn=glue_kms_key.key_arn
            ),
            job_bookmarks_encryption=glue.CfnSecurityConfiguration.JobBookmarksEncryptionProperty(
                job_bookmarks_encryption_mode="CSE-KMS",
                kms_key_arn=glue_kms_key.key_arn
            )
        ),
        name="sdl_glue_job_security_config"
    )

    glue_job = glue.CfnJob(
        scope,
        "sdl_glue_job",
        name=f"{props.glue_job_name}",
        command=glue.CfnJob.JobCommandProperty(
            name="glueetl",
            script_location=glue_script_s3_url,
        ),
        role=glue_job_role.role_arn,
        description="ASL ETL Glue Job",
        timeout=2880,
        execution_property=glue.CfnJob.ExecutionPropertyProperty(
            max_concurrent_runs=100
        ),
        glue_version="4.0",
        worker_type="G.1X",
        number_of_workers=10,
        max_retries=0,
        security_configuration="sdl_glue_job_security_config",
        default_arguments={
            "--enable-glue-datacatalog":True,
            "--enable-job-insights": True,
            "--enable-metrics":True,
            "--enable-continuous-cloudwatch-log":True,
            "--enable-spark-ui":True,
            "--extra-py-files": ','.join(extra_python_paths),
            "--account_id": str(cdk_env.account),
            "--region_name": str(cdk_env.region),
            "--ddb_lookup_table": props.table_details_table,
            "--asl_status_table": props.run_status_table,
        }
        # connections=glue.CfnJob.ConnectionsListProperty(connections=[cf.ENHANCEMENT_CONN_NAME]) if cf.USING_ENHANCEMENT else None
    )
    
    glue_job.node.add_dependency(etl)
    glue_job.node.add_dependency(cfn_security_configuration)

    conn_names=[] # all glue connection names
    # create vpc connections
    glue_vpc_conns = __create_glue_connection_vpc(scope,str(cdk_env.account),vpc)
    for conn in glue_vpc_conns:
        glue_job.node.add_dependency(conn)
        conn_names.append(conn.ref)

    # create enrichment connection if applicable
    if cf.USING_ENHANCEMENT:
        glue_conn = __create_enrichment_glue_connection(scope,str(cdk_env.account))
        glue_job.node.add_dependency(glue_conn)
        conn_names.append(cf.ENHANCEMENT_CONN_NAME)
    # add to glue job
    job_connections = glue.CfnJob.ConnectionsListProperty(connections=conn_names)
    glue_job.connections=job_connections
    
    return {'GLUE_JOB':glue_job}

def __create_enrichment_glue_connection(scope:Construct, catalog_id:str):

    return glue.CfnConnection(scope, "AslEtlGlueConnection",
        catalog_id=catalog_id,
        connection_input=glue.CfnConnection.ConnectionInputProperty(
            connection_type="JDBC",
            connection_properties={
                "JDBC_CONNECTION_URL":cf.JDBC_CONNECTION_URL,
                "SECRET_ID": cf.SECRET_ID,
                "JDBC_ENFORCE_SSL":"false"
            },
            description="ASL ETL Glue connection for an enhancement JDBC DB",
            name=cf.ENHANCEMENT_CONN_NAME,
            physical_connection_requirements=glue.CfnConnection.PhysicalConnectionRequirementsProperty(
                availability_zone= cf.GLUE_CONN_AZ,
                security_group_id_list=cf.GLUE_CONN_SEC_GROUP_ID_LIST,
                subnet_id=cf.GLUE_CONN_SUBNET_ID
            )
        )
    )

def __create_glue_connection_vpc(scope:Construct, catalog_id:str, vpc):

    security_groups = vpc["SECURITY_GROUP_IDS"]
    selection = vpc["VPC"].select_subnets(subnet_type=ec2.SubnetType.PRIVATE_WITH_EGRESS)
    connections=[]
    for idx,subnet in enumerate(selection.subnets):
        conn = glue.CfnConnection(scope, f"asl-etl-glue-vpc-conn-{idx+1}",
            catalog_id=catalog_id,
            connection_input=glue.CfnConnection.ConnectionInputProperty(
                connection_type="NETWORK",
                description="ASL ETL Glue connection for an enhancement JDBC DB",
                name=f"asl-etl-glue-vpc-conn-{subnet.subnet_id}",
                physical_connection_requirements=glue.CfnConnection.PhysicalConnectionRequirementsProperty(
                    availability_zone= subnet.availability_zone,
                    security_group_id_list=vpc["SECURITY_GROUP_IDS"],
                    subnet_id=subnet.subnet_id
                )
            )
        )
        connections.append(conn)

    return connections


def __create_glue_job_role(scope, props,dynamdo_db_resources,sdl_storage,sns_topics,cdk_env):
    glue_job_role = iam.Role(
        scope,
        props.glue_role,
        role_name=props.glue_role,
        assumed_by=iam.ServicePrincipal("glue.amazonaws.com")
    )
    glue_job_role.attach_inline_policy(
        iam.Policy(scope,f"asl-etl-glue-role-logs-policy",
            statements=[
                iam.PolicyStatement(
                    actions=["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents","logs:AssociateKmsKey"],
                    effect=iam.Effect.ALLOW,
                    resources=[f"arn:aws:logs:{str(cdk_env.region)}:{str(cdk_env.account)}:log-group*"],
                    sid="LogsAccess",
                ),
                iam.PolicyStatement(
                    actions=["cloudwatch:PutMetricData"],
                    effect=iam.Effect.ALLOW,
                    resources=["*"]
                )
            ]
    ))
    if cf.USING_ENHANCEMENT:
        glue_job_role.attach_inline_policy(
            iam.Policy(scope,f"asl-etl-glue-role-read-secret",
                statements=[
                    iam.PolicyStatement(
                        effect=iam.Effect.ALLOW,
                        resources=[
                            f"arn:aws:secretsmanager:{str(cdk_env.region)}:{str(cdk_env.account)}:secret:{cf.SECRET_ID}*"
                        ],
                        actions=[
                            "secretsmanager:GetSecretValue",
                        ],
                    )
                ]
        ))
    glue_job_role.attach_inline_policy(
        iam.Policy(scope,f"asl-etl-glue-role-glue-policy",
            statements=[
                iam.PolicyStatement(
                    effect=iam.Effect.ALLOW,
                    resources=[
                        f"arn:aws:glue:*:{str(cdk_env.account)}:catalog",
                        f"arn:aws:glue:*:{str(cdk_env.account)}:connection/*",
                        f"arn:aws:ec2:*:{str(cdk_env.account)}:network-interface/*",
                        f"arn:aws:ec2:*:{str(cdk_env.account)}:vpc/*",
                        f"arn:aws:ec2:*:{str(cdk_env.account)}:security-group/*",
                        f"arn:aws:ec2:*:{str(cdk_env.account)}:subnet/*"
                    ],
                    actions=[
                        "ec2:CreateNetworkInterface",
                        "glue:GetConnection",
                        "ec2:DeleteNetworkInterface",
                        "ec2:DescribeVpcAttribute",
                    ],
                ),
                iam.PolicyStatement(
                    effect=iam.Effect.ALLOW,
                    resources=["*"],
                    actions=[
                        "ec2:DescribeSubnets",
                        "ec2:DescribeAvailabilityZones",
                        "ec2:DescribeSecurityGroups",
                        "ec2:DescribeVpcEndpoints",
                        "ec2:DescribeRouteTables",
                    ],
                ),
                iam.PolicyStatement(
                    effect=iam.Effect.ALLOW,
                    resources=[
                        "arn:aws:ec2:*:*:network-interface/*",
                        "arn:aws:ec2:*:*:security-group/*",
                        "arn:aws:ec2:*:*:instance/*"
                    ],
                    actions=[
                        "ec2:CreateTags",
                        "ec2:DeleteTags"
                    ],
                    conditions={
                        "ForAllValues:StringEquals": {
                            "aws:TagKeys": ["aws-glue-service-resource"]
                        }
                    }
                ),
            ]
    ))
    dynamdo_db_resources[props.attribute_mapping_table].grant_read_write_data(glue_job_role)
    dynamdo_db_resources[props.reference_table].grant_read_write_data(glue_job_role)
    dynamdo_db_resources[props.metadata_table].grant_read_write_data(glue_job_role)
    dynamdo_db_resources[props.run_status_table].grant_read_write_data(glue_job_role)
    dynamdo_db_resources[props.table_details_table].grant_read_write_data(glue_job_role)
    sdl_storage.artifacts_bucket.grant_read_write(glue_job_role)
    sdl_storage.target_bucket.grant_read_write(glue_job_role)
    sdl_storage.source_bucket.grant_read_write(glue_job_role)
    sns_topics[props.failure_sns_topic_name].grant_publish(glue_job_role)
    sns_topics[f"{props.failure_sns_topic_name}_kms_key"].grant(glue_job_role,'kms:Decrypt', 'kms:GenerateDataKey*')

    return glue_job_role