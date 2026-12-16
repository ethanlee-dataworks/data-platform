-- No LOCATION: Polaris places the table under the catalog's base location.
CREATE TABLE IF NOT EXISTS bronze.sample.orders (
  order_id BIGINT,
  customer_id BIGINT,
  status STRING,
  amount DOUBLE,
  order_date STRING
)
USING ICEBERG
TBLPROPERTIES ('format-version' = '2')
