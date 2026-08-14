#!/usr/bin/env bash
set -e

snowsql \
  -a "$SNOWFLAKE_ACCOUNT" \
  -u "$SNOWFLAKE_USER" \
  --private-key-path "$SNOWFLAKE_PRIVATE_KEY_PATH" \
  -q "SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_DATABASE();"