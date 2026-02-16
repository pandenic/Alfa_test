CREATE DATABASE IF NOT EXISTS stream_analytics;

CREATE TABLE IF NOT EXISTS stream_analytics.orderlog
(
    idx          UInt64,
    DateTime     Int64,
    OrderID      Int64,
    Price        Float64,
    Size         UInt32,
    Action       Int8,
    Side         String,
    DealID       Int64,
    DealPrice    Float64,
    inserted_at  DateTime  DEFAULT now()
)
ENGINE = MergeTree()
ORDER BY (idx)
SETTINGS index_granularity = 8192;

CREATE TABLE IF NOT EXISTS stream_analytics.orderbook
(
    orderlog_idx UInt64,
    best_bid     Nullable(Float64),
    best_ask     Nullable(Float64),
    mid_price    Nullable(Float64),
    avg_mid_60   Nullable(Float64),
    inserted_at  DateTime  DEFAULT now()
)
ENGINE = MergeTree()
ORDER BY (orderlog_idx)
SETTINGS index_granularity = 8192;
