# Real-Time Flight Data Streaming with AWS and Snowflake

A hands-on data engineering project that builds an end-to-end real-time data ingestion pipeline using **Amazon Data Firehose, Amazon EC2, Python, IAM, Amazon S3, and Snowflake**.

The project streams real-time flight data from a Python producer running on an EC2 instance into Amazon Data Firehose and delivers the records directly into Snowflake for querying and transformation.

## Architecture

```text
Flight Data Source
        |
        v
Python Producer
(Amazon EC2)
        |
        | boto3 / PutRecord
        v
Amazon Data Firehose
        |
        +--------------------> Amazon S3
        |                      (Backup / Error Records)
        |
        v
Snowflake
        |
        v
ADF_STREAMING_TBL
(Raw Flight Data)
        |
        v
FLIGHTS_VW
(Typed & Enriched View)
        |
        v
SQL Analytics
```

## Technologies

- Amazon Web Services (AWS)
- Amazon EC2
- AWS Systems Manager Session Manager
- AWS Identity and Access Management (IAM)
- Amazon Data Firehose
- Amazon S3
- Python 3
- Boto3
- Snowflake
- SnowSQL
- SQL
- OpenSSL

## Project Structure

```text
.
├── README.md
├── scripts/
│   └── test_snowflake_connection.sh
└── sql/
    ├── snowflake_setup.sql
    └── snowflake_ingestion.sql
```

## 1. AWS Environment Setup

An Amazon EC2 instance was created in the **Europe (Frankfurt) – `eu-central-1`** region and used as the jump host and Python producer environment.

Instead of exposing SSH access, the instance was accessed through **AWS Systems Manager Session Manager**.

An IAM role with the required Systems Manager permissions was attached to the EC2 instance.

This provided a terminal environment for:

- installing SnowSQL,
- generating authentication keys,
- testing Snowflake connectivity,
- running the Python flight-data producer.

## 2. Snowflake Key-Pair Authentication

An RSA private/public key pair was generated on the EC2 instance using OpenSSL.

Example:

```bash
openssl genrsa 2048 | \
openssl pkcs8 -topk8 -inform PEM -out rsa_key.p8

openssl rsa \
  -in rsa_key.p8 \
  -pubout \
  -out rsa_key.pub
```

The public key was assigned to the Snowflake streaming user.

The private key and its passphrase were kept outside the Git repository.

> **Security:** Private keys, passwords, passphrases, and other credentials are intentionally not stored in this repository.

## 3. Snowflake Environment

The Snowflake environment was prepared with dedicated resources for the streaming pipeline.

The setup included:

- streaming user,
- custom Snowflake role,
- database,
- schema,
- virtual warehouse,
- key-pair authentication and required privileges.

The corresponding SQL configuration is available in:

```text
sql/snowflake_setup.sql
```

## 4. SnowSQL Installation and Connectivity

SnowSQL `1.2.24` was installed on the EC2 instance.

The connection used key-pair authentication:

```bash
$HOME/bin/snowsql \
  -a <ACCOUNT_IDENTIFIER> \
  -u streaming_user \
  --private-key-path $HOME/rsa_key.p8 \
  -d adf_streaming_db \
  -s adf_streaming_schema
```

The private-key passphrase was supplied through the environment rather than being committed to source control.

A reusable connection test is documented in:

```text
scripts/test_snowflake_connection.sh
```

## 5. Amazon Data Firehose

An Amazon Data Firehose stream was configured with:

```text
Source      : Direct PUT
Destination : Snowflake
Region      : eu-central-1
```

The Firehose destination was configured using the Snowflake account endpoint and key-pair authentication.

A public Snowflake endpoint was used, so an AWS PrivateLink/VPC endpoint was not required for this implementation.

JSON keys were configured to map to Snowflake table column names.

## 6. Amazon S3 Backup

An Amazon S3 bucket in the Frankfurt region was configured as the Firehose backup/error destination.

The bucket was kept private using the default public-access protections.

## 7. Raw Snowflake Table

A raw table was created as the destination for the streaming flight records:

```sql
CREATE OR REPLACE TABLE ADF_STREAMING_TBL (
    ORIG VARCHAR(20),
    UTC NUMBER(38,0),
    ALT VARCHAR(20),
    ICAO VARCHAR(20),
    LON VARCHAR(20),
    ID VARCHAR(20),
    DEST VARCHAR(20),
    LAT VARCHAR(20)
);
```

Firehose writes incoming JSON records into this table.

## 8. Real-Time Python Producer

A Python producer running on the EC2 instance retrieves flight data and sends individual JSON records to Amazon Data Firehose using Boto3.

The core delivery operation is:

```python
kdfClient.put_record(
    DeliveryStreamName=deliveryStreamName,
    Record={"Data": json.dumps(item)}
)
```

The producer sends new flight records periodically to the Firehose delivery stream.

### EC2 Region Compatibility

The original workshop producer attempted to discover the AWS region through the EC2 Instance Metadata Service:

```python
http://169.254.169.254/latest/meta-data/placement/availability-zone
```

In the current EC2 environment this resulted in an empty region value and consequently an invalid Firehose endpoint:

```text
https://firehose..amazonaws.com
```

For this implementation, the producer was configured explicitly for:

```python
region = "eu-central-1"
```

This allowed the Boto3 Firehose client to connect to the correct regional endpoint.

## 9. IAM Permission for Firehose PutRecord

During the first producer test, AWS returned an `AccessDeniedException` because the EC2 instance role did not have permission to send records to the Firehose stream.

A least-privilege IAM policy was therefore added to the EC2 role:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "firehose:PutRecord",
        "firehose:PutRecordBatch"
      ],
      "Resource": "<FIREHOSE_DELIVERY_STREAM_ARN>"
    }
  ]
}
```

After applying the policy, the Python producer successfully delivered records to Firehose.

## 10. End-to-End Validation

The pipeline was validated by querying the destination table:

```sql
SELECT *
FROM ADF_STREAMING_TBL;
```

Approximately 2,000 flight records were streamed during testing.

This verified the complete data path:

```text
Flight Source
    ↓
Python Producer
    ↓
EC2 IAM Role
    ↓
Amazon Data Firehose
    ↓
Snowflake
    ↓
ADF_STREAMING_TBL
```

## 11. Data Transformation

The raw streaming table stores several fields as strings.

A Snowflake view was therefore created to expose correctly typed and enriched flight data:

```sql
CREATE OR REPLACE VIEW FLIGHTS_VW AS
SELECT
    UTC::TIMESTAMP_NTZ AS TS_UTC,
    CONVERT_TIMEZONE(
        'UTC',
        'America/Los_Angeles',
        TS_UTC::TIMESTAMP_NTZ
    ) AS TS_PT,
    ALT::INTEGER AS ALT,
    DEST::STRING AS DEST,
    ORIG::STRING AS ORIG,
    ID::STRING AS ID,
    ICAO::STRING AS ICAO,
    LAT::FLOAT AS LAT,
    LON::FLOAT AS LON,
    ST_GEOHASH(
        TO_GEOGRAPHY(ST_MAKEPOINT(LON, LAT)),
        12
    ) AS GEOHASH,
    ST_DISTANCE(
        ST_MAKEPOINT(-122.366340, 37.616245),
        ST_MAKEPOINT(LON, LAT)
    ) / 1609::FLOAT AS DIST_TO_SFO,
    YEAR(TS_PT) AS YR,
    MONTH(TS_PT) AS MO,
    DAY(TS_PT) AS DD,
    HOUR(TS_PT) AS HR
FROM ADF_STREAMING_TBL;
```

The view provides:

- proper timestamp conversion,
- numeric latitude and longitude,
- numeric altitude,
- Pacific Time conversion,
- geohash generation,
- distance from San Francisco International Airport,
- year/month/day/hour attributes for analysis.

## 12. Result

The project successfully demonstrated an end-to-end real-time data engineering workflow:

```text
Ingestion
   ↓
Amazon Data Firehose
   ↓
Cloud Data Warehouse
   ↓
Raw Data
   ↓
Transformation
   ↓
Analytics-Ready View
```

The final Snowflake environment contained:

```text
ADF_STREAMING_DB
└── ADF_STREAMING_SCHEMA
    ├── ADF_STREAMING_TBL
    └── FLIGHTS_VW
```

## 13. Cleanup

After validating the pipeline, AWS resources created specifically for the project were removed to avoid unnecessary cloud costs.

The cleanup included:

- terminating the EC2 jump host,
- deleting the Firehose delivery stream,
- deleting the S3 backup buckets,
- removing project-specific IAM roles and policies,
- verifying that no orphaned EBS volumes remained,
- verifying that no Elastic IP addresses remained.

The Snowflake virtual warehouse was also verified as:

```text
SUSPENDED
```

The Snowflake database objects were retained for project review and demonstration.

## Optional Extension

The original workshop also includes an optional real-time analytics extension using **Amazon Managed Service for Apache Flink**.

That extension is not implemented in the current version of this project and can be added as a future enhancement.

## Key Learnings

This project provided practical experience with:

- building an end-to-end streaming data pipeline,
- integrating AWS with Snowflake,
- configuring key-pair authentication,
- managing IAM permissions using least privilege,
- working with Amazon Data Firehose Direct PUT,
- using Boto3 to publish streaming records,
- troubleshooting EC2 metadata and AWS region configuration,
- diagnosing IAM `AccessDeniedException` errors,
- transforming raw streaming data into analytics-ready Snowflake objects,
- validating and cleaning up cloud infrastructure.

## Security Notes

This repository does **not** contain:

- AWS credentials,
- Snowflake passwords,
- private RSA keys,
- private-key passphrases,
- Snowflake secrets.

All sensitive authentication material should be provided through secure local configuration or environment variables.