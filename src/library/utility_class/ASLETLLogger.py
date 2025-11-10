# Copyright 2025 Amazon.com and its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import logging
import sys

def init_logger(file_name, log_level=None):
    if not log_level:
        log_level = 'INFO'
    logging.basicConfig(format='%(asctime)s - %(name)s - %(levelname)s - %(message)s', level=log_level, handlers=[logging.StreamHandler(sys.stdout)])
    logger = logging.getLogger(file_name)
    return logger