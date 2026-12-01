from pathlib import Path

import aws_cdk as cdk
from aws_cdk import aws_athena as athena
from aws_cdk import aws_glue as glue
from aws_cdk import aws_lambda as _lambda
from aws_cdk import aws_s3 as s3
from constructs import Construct

LAMBDA_SRC = Path(__file__).parent.parent / "examples" / "lambda_ingest"


class DataKitStack(cdk.Stack):
    def __init__(self, scope: Construct, id: str, *, env_name: str, **kwargs) -> None:
        super().__init__(scope, id, **kwargs)
        prod = env_name == "prod"

        bucket = s3.Bucket(
            self,
            "Data",
            versioned=True,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            enforce_ssl=True,
            encryption=s3.BucketEncryption.S3_MANAGED,
            removal_policy=cdk.RemovalPolicy.RETAIN if prod else cdk.RemovalPolicy.DESTROY,
            auto_delete_objects=not prod,
            lifecycle_rules=[
                s3.LifecycleRule(
                    prefix="_athena_results/", expiration=cdk.Duration.days(7)
                )
            ],
        )

        db_name = f"datakit_{env_name}"
        glue.CfnDatabase(
            self, "Db", catalog_id=self.account, database_input={"name": db_name}
        )

        athena.CfnWorkGroup(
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

        # Example ingest Lambda. DATAKIT_ENV pins it to this stack's backend.
        fn = _lambda.Function(
            self,
            "Ingest",
            runtime=_lambda.Runtime.PYTHON_3_12,
            handler="handler.handler",
            code=_lambda.Code.from_asset(str(LAMBDA_SRC)),
            timeout=cdk.Duration.minutes(1),
            environment={
                "DATAKIT_ENV": env_name,
                "DATAKIT_BUCKET": bucket.bucket_name,
                "DATAKIT_GLUE_DATABASE": db_name,
                "DATAKIT_ATHENA_WORKGROUP": f"datakit-{env_name}",
            },
        )
        bucket.grant_read_write(fn)

        cdk.CfnOutput(self, "BucketName", value=bucket.bucket_name)
        cdk.CfnOutput(self, "GlueDatabase", value=db_name)
        cdk.CfnOutput(self, "AthenaWorkgroup", value=f"datakit-{env_name}")
