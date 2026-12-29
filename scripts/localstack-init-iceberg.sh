#!/bin/sh
set -eu

# Local development only. "test" credentials are intentionally non-sensitive.
awslocal s3api create-bucket --bucket warehouse 2>/dev/null || true
