from spark_app.common.bases.logging import REDACTED, redact_config


def test_redact_config_masks_secret_values_only():
    config = {
        "spark.sql.catalog.homelab.credential": "id:secret",
        "spark.sql.catalog.local.s3.access-key-id": "minioadmin",
        "spark.sql.catalog.local.s3.secret-access-key": "minioadmin",
        "spark.hadoop.fs.s3a.access.key": "minioadmin",
        "spark.hadoop.fs.s3a.bucket.homelab.secret.key": "pw",
        "spark.kubernetes.driver.secretKeyRef.POLARIS_CLIENT_SECRET": "spark-homelab-env:POLARIS_CLIENT_SECRET",
        "spark.sql.catalog.local.uri": "http://localhost:8181",
        "spark.driver.memory": "512m",
    }

    redacted = redact_config(config)

    assert redacted["spark.sql.catalog.local.uri"] == "http://localhost:8181"
    assert redacted["spark.driver.memory"] == "512m"
    secret_keys = [k for k in config if k not in ("spark.sql.catalog.local.uri", "spark.driver.memory")]
    assert all(redacted[k] == REDACTED for k in secret_keys)
