-- Athena tables and views for the payment & settlement analytics platform.
-- __BUCKET__ is replaced by deploy.ps1 with the data platform bucket name.

CREATE EXTERNAL TABLE IF NOT EXISTS payment_analytics.dim_merchant (
  merchant_id       string,
  merchant_name     string,
  merchant_category string,
  country           string,
  status            string,
  created_at        timestamp,
  snapshot_ts       timestamp
)
STORED AS PARQUET
LOCATION 's3://__BUCKET__/reference/merchant_master/'
TBLPROPERTIES ('parquet.compression' = 'SNAPPY');

CREATE EXTERNAL TABLE IF NOT EXISTS payment_analytics.silver_payments (
  transaction_id  string,
  payment_method  string,
  merchant_id     string,
  customer_id     string,
  amount          bigint,
  currency        string,
  status_raw      string,
  event_time      timestamp,
  channel_detail  string,
  status_norm     string,
  is_success      boolean,
  hour            int,
  ingested_at     timestamp
)
PARTITIONED BY (dt string)
STORED AS PARQUET
LOCATION 's3://__BUCKET__/silver/payments/'
TBLPROPERTIES (
  'parquet.compression' = 'SNAPPY',
  'projection.enabled' = 'true',
  'projection.dt.type' = 'date',
  'projection.dt.range' = '2020-01-01,2035-01-01',
  'projection.dt.format' = 'yyyy-MM-dd',
  'projection.dt.interval' = '1',
  'projection.dt.interval.unit' = 'DAYS',
  'storage.location.template' = 's3://__BUCKET__/silver/payments/dt=${dt}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS payment_analytics.silver_fees (
  fee_id          string,
  transaction_ref string,
  payment_method  string,
  fee_type        string,
  fee_amount      bigint,
  currency        string,
  fee_time        timestamp,
  hour            int
)
PARTITIONED BY (dt string)
STORED AS PARQUET
LOCATION 's3://__BUCKET__/silver/fees/'
TBLPROPERTIES (
  'parquet.compression' = 'SNAPPY',
  'projection.enabled' = 'true',
  'projection.dt.type' = 'date',
  'projection.dt.range' = '2020-01-01,2035-01-01',
  'projection.dt.format' = 'yyyy-MM-dd',
  'projection.dt.interval' = '1',
  'projection.dt.interval.unit' = 'DAYS',
  'storage.location.template' = 's3://__BUCKET__/silver/fees/dt=${dt}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS payment_analytics.silver_settlements (
  settlement_id     string,
  merchant_id       string,
  transaction_ref   string,
  settled_amount    bigint,
  currency          string,
  settlement_status string,
  settlement_time   timestamp,
  payment_method    string,
  hour              int
)
PARTITIONED BY (dt string)
STORED AS PARQUET
LOCATION 's3://__BUCKET__/silver/settlements/'
TBLPROPERTIES (
  'parquet.compression' = 'SNAPPY',
  'projection.enabled' = 'true',
  'projection.dt.type' = 'date',
  'projection.dt.range' = '2020-01-01,2035-01-01',
  'projection.dt.format' = 'yyyy-MM-dd',
  'projection.dt.interval' = '1',
  'projection.dt.interval.unit' = 'DAYS',
  'storage.location.template' = 's3://__BUCKET__/silver/settlements/dt=${dt}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS payment_analytics.fact_payments (
  transaction_id       string,
  payment_method       string,
  merchant_id          string,
  customer_id          string,
  amount               bigint,
  currency             string,
  status_raw           string,
  event_time           timestamp,
  channel_detail       string,
  status_norm          string,
  is_success           boolean,
  hour                 int,
  ingested_at          timestamp,
  merchant_name        string,
  merchant_category    string,
  merchant_country     string,
  merchant_status      string,
  merchant_created_at  timestamp,
  is_unknown_merchant  boolean
)
PARTITIONED BY (dt string)
STORED AS PARQUET
LOCATION 's3://__BUCKET__/gold/fact_payments/'
TBLPROPERTIES (
  'parquet.compression' = 'SNAPPY',
  'projection.enabled' = 'true',
  'projection.dt.type' = 'date',
  'projection.dt.range' = '2020-01-01,2035-01-01',
  'projection.dt.format' = 'yyyy-MM-dd',
  'projection.dt.interval' = '1',
  'projection.dt.interval.unit' = 'DAYS',
  'storage.location.template' = 's3://__BUCKET__/gold/fact_payments/dt=${dt}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS payment_analytics.fact_fees (
  fee_id                  string,
  transaction_ref         string,
  payment_method          string,
  merchant_id             string,
  fee_type                string,
  fee_amount              bigint,
  currency                string,
  fee_time                timestamp,
  hour                    int,
  is_unknown_transaction  boolean,
  merchant_name           string,
  merchant_category       string,
  merchant_country        string,
  merchant_status         string,
  merchant_created_at     timestamp,
  is_unknown_merchant     boolean
)
PARTITIONED BY (dt string)
STORED AS PARQUET
LOCATION 's3://__BUCKET__/gold/fact_fees/'
TBLPROPERTIES (
  'parquet.compression' = 'SNAPPY',
  'projection.enabled' = 'true',
  'projection.dt.type' = 'date',
  'projection.dt.range' = '2020-01-01,2035-01-01',
  'projection.dt.format' = 'yyyy-MM-dd',
  'projection.dt.interval' = '1',
  'projection.dt.interval.unit' = 'DAYS',
  'storage.location.template' = 's3://__BUCKET__/gold/fact_fees/dt=${dt}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS payment_analytics.fact_settlements (
  settlement_id           string,
  transaction_ref         string,
  payment_method          string,
  merchant_id             string,
  settled_amount          bigint,
  currency                string,
  settlement_status       string,
  settlement_time         timestamp,
  hour                    int,
  is_unknown_transaction  boolean,
  merchant_id_mismatch    boolean,
  merchant_name           string,
  merchant_category       string,
  merchant_country        string,
  merchant_status         string,
  merchant_created_at     timestamp,
  is_unknown_merchant     boolean
)
PARTITIONED BY (dt string)
STORED AS PARQUET
LOCATION 's3://__BUCKET__/gold/fact_settlements/'
TBLPROPERTIES (
  'parquet.compression' = 'SNAPPY',
  'projection.enabled' = 'true',
  'projection.dt.type' = 'date',
  'projection.dt.range' = '2020-01-01,2035-01-01',
  'projection.dt.format' = 'yyyy-MM-dd',
  'projection.dt.interval' = '1',
  'projection.dt.interval.unit' = 'DAYS',
  'storage.location.template' = 's3://__BUCKET__/gold/fact_settlements/dt=${dt}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS payment_analytics.agg_payment_hourly (
  hour                     int,
  merchant_id              string,
  merchant_name            string,
  merchant_category        string,
  payment_method           string,
  gross_payment_amount     bigint,
  txn_count                bigint,
  success_count            bigint,
  failed_count             bigint,
  total_fee_amount         bigint,
  processing_fee_amount    bigint,
  platform_fee_amount      bigint,
  settled_amount           bigint,
  unsettled_amount         bigint,
  settled_count            bigint,
  unsettled_count          bigint
)
PARTITIONED BY (dt string)
STORED AS PARQUET
LOCATION 's3://__BUCKET__/gold/agg_payment_hourly/'
TBLPROPERTIES (
  'parquet.compression' = 'SNAPPY',
  'projection.enabled' = 'true',
  'projection.dt.type' = 'date',
  'projection.dt.range' = '2020-01-01,2035-01-01',
  'projection.dt.format' = 'yyyy-MM-dd',
  'projection.dt.interval' = '1',
  'projection.dt.interval.unit' = 'DAYS',
  'storage.location.template' = 's3://__BUCKET__/gold/agg_payment_hourly/dt=${dt}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS payment_analytics.agg_fee_daily (
  fee_type          string,
  merchant_id       string,
  merchant_name     string,
  merchant_category string,
  payment_method    string,
  total_fee_amount  bigint,
  fee_count         bigint
)
PARTITIONED BY (dt string)
STORED AS PARQUET
LOCATION 's3://__BUCKET__/gold/agg_fee_daily/'
TBLPROPERTIES (
  'parquet.compression' = 'SNAPPY',
  'projection.enabled' = 'true',
  'projection.dt.type' = 'date',
  'projection.dt.range' = '2020-01-01,2035-01-01',
  'projection.dt.format' = 'yyyy-MM-dd',
  'projection.dt.interval' = '1',
  'projection.dt.interval.unit' = 'DAYS',
  'storage.location.template' = 's3://__BUCKET__/gold/agg_fee_daily/dt=${dt}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS payment_analytics.agg_settlement_daily (
  merchant_id       string,
  merchant_name     string,
  merchant_category string,
  payment_method    string,
  settled_amount    bigint,
  settled_count     bigint
)
PARTITIONED BY (dt string)
STORED AS PARQUET
LOCATION 's3://__BUCKET__/gold/agg_settlement_daily/'
TBLPROPERTIES (
  'parquet.compression' = 'SNAPPY',
  'projection.enabled' = 'true',
  'projection.dt.type' = 'date',
  'projection.dt.range' = '2020-01-01,2035-01-01',
  'projection.dt.format' = 'yyyy-MM-dd',
  'projection.dt.interval' = '1',
  'projection.dt.interval.unit' = 'DAYS',
  'storage.location.template' = 's3://__BUCKET__/gold/agg_settlement_daily/dt=${dt}/'
);

-- Gross Payment Amount, Total Fee, Actual Settlement and Unsettled Amount are
-- all attributed to the payment date (event_time) so the headline metrics are
-- directly comparable. The fee-type breakdown (v_fee_by_type) uses the fee
-- record date and contains every valid fee record.
CREATE OR REPLACE VIEW payment_analytics.v_dashboard_daily AS
SELECT
  dt,
  gross_payment_amount,
  total_fee_amount,
  actual_settlement_amount,
  unsettled_amount
FROM (
  SELECT dt,
         SUM(gross_payment_amount) AS gross_payment_amount,
         SUM(total_fee_amount) AS total_fee_amount,
         SUM(settled_amount) AS actual_settlement_amount,
         SUM(unsettled_amount) AS unsettled_amount
  FROM payment_analytics.agg_payment_hourly
  GROUP BY dt
) p;

CREATE OR REPLACE VIEW payment_analytics.v_dashboard_merchant_daily AS
SELECT
  dt,
  merchant_id,
  merchant_name,
  merchant_category,
  gross_payment_amount,
  total_fee_amount,
  actual_settlement_amount,
  unsettled_amount
FROM (
  SELECT dt, merchant_id, merchant_name, merchant_category,
         SUM(gross_payment_amount) AS gross_payment_amount,
         SUM(total_fee_amount) AS total_fee_amount,
         SUM(settled_amount) AS actual_settlement_amount,
         SUM(unsettled_amount) AS unsettled_amount
  FROM payment_analytics.agg_payment_hourly
  GROUP BY dt, merchant_id, merchant_name, merchant_category
) p;

CREATE OR REPLACE VIEW payment_analytics.v_dashboard_hourly AS
SELECT
  dt,
  hour,
  payment_method,
  SUM(gross_payment_amount) AS gross_payment_amount,
  SUM(total_fee_amount) AS total_fee_amount,
  SUM(settled_amount) AS actual_settlement_amount,
  SUM(unsettled_amount) AS unsettled_amount,
  SUM(txn_count) AS txn_count,
  SUM(success_count) AS success_count,
  SUM(failed_count) AS failed_count
FROM payment_analytics.agg_payment_hourly
GROUP BY dt, hour, payment_method;

CREATE OR REPLACE VIEW payment_analytics.v_payment_method_daily AS
SELECT
  dt,
  payment_method,
  gross_payment_amount,
  total_fee_amount,
  actual_settlement_amount,
  unsettled_amount,
  txn_count,
  success_count,
  failed_count
FROM (
  SELECT dt, payment_method,
         SUM(gross_payment_amount) AS gross_payment_amount,
         SUM(total_fee_amount) AS total_fee_amount,
         SUM(settled_amount) AS actual_settlement_amount,
         SUM(unsettled_amount) AS unsettled_amount,
         SUM(txn_count) AS txn_count,
         SUM(success_count) AS success_count,
         SUM(failed_count) AS failed_count
  FROM payment_analytics.agg_payment_hourly
  GROUP BY dt, payment_method
) p;

CREATE OR REPLACE VIEW payment_analytics.v_fee_by_type AS
SELECT
  dt,
  fee_type,
  merchant_id,
  merchant_name,
  payment_method,
  total_fee_amount,
  fee_count
FROM payment_analytics.agg_fee_daily;

-- Cash view: settlement records grouped by the date the money was settled.
CREATE OR REPLACE VIEW payment_analytics.v_settlement_cash_daily AS
SELECT
  dt,
  merchant_id,
  merchant_name,
  merchant_category,
  payment_method,
  SUM(settled_amount) AS cash_settled_amount,
  SUM(settled_count) AS settled_count
FROM payment_analytics.agg_settlement_daily
GROUP BY dt, merchant_id, merchant_name, merchant_category, payment_method;
