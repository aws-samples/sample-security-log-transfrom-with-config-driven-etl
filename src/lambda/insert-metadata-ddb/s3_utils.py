# Copyright 2025 Amazon.com and its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

from logger import init_logger

logger = init_logger(__name__)

# Check if any object exists in the s3 location.
def s3_object_exists(s3_client, s3_location, delimiter=None):
    try:
        bucket_name = s3_location.split("/")[2]
        prefix_name = "/".join(s3_location.split("/")[3:])
        if delimiter:
            resp = s3_client.list_objects_v2(
                Bucket=bucket_name, Prefix=prefix_name, Delimiter=delimiter
            )
        else:
            resp = s3_client.list_objects_v2(Bucket=bucket_name, Prefix=prefix_name)
        if "Contents" in resp:
            return True, resp
        else:
            return False, resp
    except Exception as e:
        logger.error("Issue found during listing S3 object. Please check the exception")
        logger.error(str(e))
