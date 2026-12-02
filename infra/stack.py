from pathlib import Path

import aws_cdk as cdk
from aws_cdk import aws_athena as athena
from aws_cdk import aws_glue as glue
from aws_cdk import aws_lambda as _lambda
from aws_cdk import aws_logs as logs
from aws_cdk import aws_s3 as s3
from constructs import Construct

LAMBDA_SRC = Path(__file__).parent.parent / "examples" / "lambda_ingest"
PREFIX = "analytics"  # the env prefix awsdatakit adds to every key


class DataKitStack(cdk.Stack):
    def __init__(self, scope: Construct, id: str, *, env_name: str, **kwargs) -> None:
        super().__init__(scope, id, **kwargs)
        prod = env_name == "prod"
        removal = cdk.RemovalPolicy.RETAIN if prod else cdk.RemovalPolicy.DESTROY

        bucket = s3.Bucket(
            self,
            "Data",
            versioned=True,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            enforce_ssl=True,
            encryption=s3.BucketEncryption.S3_MANAGED,
            removal_policy=removal,
            auto_delete_objects=not prod,
            lifecycle_rules=[
                s3.LifecycleRule(
                    prefix="_athena_results/", expiration=cdk.Duration.days(7)
                ),
                # Versioning keeps every overwritten object; cap how long old versions cost money.
                s3.LifecycleRule(
                    noncurrent_version_expiration=cdk.Duration.days(30),
                    abort_incomplete_multipart_upload_after=cdk.Duration.days(7),
                ),
            ],
        )

        db_name = f"datakit_{env_name}"
        db = glue.CfnDatabase(
            self, "Db", catalog_id=self.account, database_input={"name": db_name}
        )
        db.apply_removal_policy(removal)

        workgroup = athena.CfnWorkGroup(
            self,
            "Wg",
            name=f"datakit-{env_name}",
            state="ENABLED",
            work_group_configuration=athena.CfnWorkGroup.WorkGroupConfigurationProperty(
                enforce_work_group_configuration=True,
                bytes_scanned_cutoff_per_query=10 * 1024**3,
                result_configuration=athena.CfnWorkGroup.ResultConfigurationProperty(
                    output_location=bucket.s3_url_for_object("_athena_results/")
                ),
            ),
        )
        workgroup.apply_removal_policy(removal)

        # Example ingest Lambda. DATAKIT_ENV pins it to this stack's backend.
        log_group = logs.LogGroup(
            self, "IngestLogs", retention=logs.RetentionDays.ONE_MONTH, removal_policy=removal
        )
        fn = _lambda.Function(
            self,
            "Ingest",
            runtime=_lambda.Runtime.PYTHON_3_12,
            handler="handler.handler",
            code=_lambda.Code.from_asset(str(LAMBDA_SRC), exclude=["__pycache__", "*.pyc"]),
            memory_size=1024,  # pandas + pyarrow need more than the 128 MB default
            timeout=cdk.Duration.minutes(1),
            log_group=log_group,
            environment={
                "DATAKIT_ENV": env_name,
                "DATAKIT_BUCKET": bucket.bucket_name,
                "DATAKIT_PREFIX": PREFIX,
                "DATAKIT_GLUE_DATABASE": db_name,
                "DATAKIT_ATHENA_WORKGROUP": f"datakit-{env_name}",
            },
        )
        # Least privilege: read incoming/, write the orders table, nothing else. With no delete
        # permission, a malicious input file can't be used to remove data or old versions.
        bucket.grant_read(fn, f"{PREFIX}/incoming/*")
        bucket.grant_put(fn, f"{PREFIX}/orders/*")

        cdk.CfnOutput(self, "BucketName", value=bucket.bucket_name)
        cdk.CfnOutput(self, "GlueDatabase", value=db_name)
        cdk.CfnOutput(self, "AthenaWorkgroup", value=f"datakit-{env_name}")
