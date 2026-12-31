import pytest

from spark.platform.scala_udf import scala_udf

CASES = [
    # query, title, overlap, lcs
    ("1|2|3", "1|2|3", 3, 3),
    ("1|2|3", "3|2|1", 3, 1),
    ("1|2|3", "9|1|8|3", 2, 2),
    ("1|1|2", "1|2|2", 2, 2),
    ("12", "1|2", 0, 0),
    ("", "1|2", 0, 0),
    (None, "1", None, None),
]


@pytest.mark.parametrize(("class_name", "expected"), [("TokenOverlap", 2), ("TokenLcs", 3)])
def test_token_udfs(spark_session, class_name, expected):
    similarity = scala_udf(spark_session, class_name, "int")
    df = spark_session.createDataFrame(
        [(i, *case) for i, case in enumerate(CASES)], "i int, q string, t string, o int, l int"
    )

    rows = df.select(similarity("q", "t")).orderBy("i").collect()

    assert [row[0] for row in rows] == [case[expected] for case in CASES]


def test_registered_name_works_in_sql(spark_session):
    scala_udf(spark_session, "TokenLcs", "int")

    assert spark_session.sql("SELECT TokenLcs('1|2|3', '1|3')").first()[0] == 2
