-- =====================================================
-- NZ EV Analytics - AWS S3 Storage Integration
-- =====================================================

USE ROLE ACCOUNTADMIN;

-- 1. Create storage integration
-- Replace placeholders with environment-specific values.

CREATE STORAGE INTEGRATION IF NOT EXISTS NZ_EV_S3_INT_DEV
    TYPE = EXTERNAL_STAGE
    STORAGE_PROVIDER = 'S3'
    ENABLED = TRUE
    STORAGE_AWS_ROLE_ARN =
        'arn:aws:iam::<AWS_ACCOUNT_ID>:role/NZ_EV_SNOWFLAKE_READ'
    STORAGE_ALLOWED_LOCATIONS =
        ('s3://<S3_BUCKET_NAME>/sources/')
    USE_PRIVATELINK_ENDPOINT = FALSE;


-- 2. Retrieve Snowflake-generated IAM details

DESC STORAGE INTEGRATION NZ_EV_S3_INT_DEV;


-- 3. AWS IAM configuration
-- Configure the AWS IAM role trust policy using:
-- STORAGE_AWS_IAM_USER_ARN
-- STORAGE_AWS_EXTERNAL_ID
--
-- Configure S3 read permissions for the allowed location.


-- 4. Verify integration and permissions

SHOW STORAGE INTEGRATIONS;

SHOW GRANTS ON INTEGRATION NZ_EV_S3_INT_DEV;
