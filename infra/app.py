#!/usr/bin/env python3
"""One stack per environment. Each stack writes its own bucket/database/workgroup names into the
Lambda's DATAKIT_ENV settings and into a config JSON that awsdatakit reads."""

import aws_cdk as cdk
from stack import DataKitStack

app = cdk.App()
for env_name in ("beta", "prod"):
    DataKitStack(
        app,
        f"DataKit-{env_name}",
        env_name=env_name,
        env=cdk.Environment(
            account=app.node.try_get_context(f"{env_name}_account"),
            region=app.node.try_get_context("region") or "us-east-1",
        ),
    )
app.synth()
