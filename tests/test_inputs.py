import pytest

from spark_app.common.inputs import Input

LOCAL_CONFIG = {
    "spark.dataworks.prod": "homelab",
    "spark.dataworks.landing.local": "s3a://dataworks-local-landing",
    "spark.dataworks.landing.homelab": "s3a://dataworks-homelab-landing/",
}


def test_default_reads_running_env():
    source = Input(LOCAL_CONFIG, "local")

    assert source.source == "local"
    assert source.table("bronze.sample.orders") == "bronze.sample.orders"
    assert source.landing("sample/orders.parquet") == "s3a://dataworks-local-landing/sample/orders.parquet"


def test_prod_role_from_local_reads_homelab():
    source = Input(LOCAL_CONFIG, "local", "prod")

    assert source.source == "homelab"
    assert source.table("bronze.sample.orders") == "homelab_bronze.sample.orders"
    assert source.landing("/sample/orders.parquet") == "s3a://dataworks-homelab-landing/sample/orders.parquet"


def test_prod_role_in_its_own_env_reads_itself():
    config = {"spark.dataworks.prod": "homelab", "spark.dataworks.landing.homelab": "s3a://dataworks-homelab-landing"}
    source = Input(config, "homelab", "prod")

    assert source.table("bronze.sample.orders") == "bronze.sample.orders"
    assert source.landing("x.parquet") == "s3a://dataworks-homelab-landing/x.parquet"


def test_unknown_role_names_the_missing_key():
    with pytest.raises(KeyError, match="spark.dataworks.staging"):
        Input(LOCAL_CONFIG, "local", "staging")


def test_landing_requires_bucket_for_source_env():
    with pytest.raises(KeyError, match="spark.dataworks.landing.aws"):
        Input({"spark.dataworks.prod": "aws"}, "local", "prod").landing("x.parquet")


def test_app_input_uses_its_config(test_app):
    test_app.config.update(LOCAL_CONFIG)

    assert test_app.input("prod").table("silver.ads.clicks") == "homelab_silver.ads.clicks"
