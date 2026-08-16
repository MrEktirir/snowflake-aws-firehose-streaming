```bash
#!/usr/bin/env bash
set -e

snowsql \
  -a "$SNOWFLAKE_ACCOUNT" \
  -u "$SNOWFLAKE_USER" \
  --private-key-path "$SNOWFLAKE_PRIVATE_KEY_PATH" \
  -d ADF_STREAMING_DB \
  -s ADF_STREAMING_SCHEMA \
  -q "SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_WAREHOUSE(), CURRENT_DATABASE(), CURRENT_SCHEMA();"
```
