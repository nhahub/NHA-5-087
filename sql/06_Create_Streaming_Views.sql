-- =====================================================================
-- Streaming analysis views (source: FactMarketTicks), MySQL 8.0+
-- Run after 05_Create_Analysis_Views.sql. Safe to re-run.
-- Views always read the latest rows, so new streaming data shows up
-- automatically (in Power BI press Refresh, or use DirectQuery).
-- Times are UTC. Egypt is UTC+2 in winter and UTC+3 in summer.
-- Peak and Drawdown from the stream are not used here: they start from
-- the first streamed event, so they are not comparable with the historical ones.
-- =====================================================================

USE financialdw;

-- S6. Price history of every streamed event, ready for line charts.
--     change_since_first_pct puts all assets on the same scale (Bitcoin at 60,000
--     and USD/EGP at 50 cannot share one price axis), so use it when comparing assets.
--     Charts: line chart (X = event_time_utc, Y = change_since_first_pct, legend = AssetName)
--             and, with one asset selected in a slicer, a line chart of Price.
CREATE OR REPLACE VIEW vw_stream_price_history AS
SELECT a.AssetName,
       a.AssetType,
       f.EventTimestamp AS event_time_utc,
       f.DateKey,
       f.Price,
       ROUND((f.Price / FIRST_VALUE(f.Price) OVER (PARTITION BY f.AssetKey
                                                   ORDER BY f.EventTimestamp, f.TickKey) - 1) * 100, 3) AS change_since_first_pct,
       ROUND(f.ReturnValue * 100, 3) AS change_vs_previous_pct
FROM FactMarketTicks f
JOIN DimAsset a ON a.AssetKey = f.AssetKey;


-- S7. Open / High / Low / Close for every asset and day, built from the streamed events.
--     Open = first event of the day, Close = last event of the day.
--     Charts: line chart of close_price, or a candlestick (free "Candlestick" visual
--     from AppSource in Power BI: Date = trade_date, Open/High/Low/Close).
CREATE OR REPLACE VIEW vw_stream_daily_ohlc AS
SELECT a.AssetName,
       a.AssetType,
       d.FullDate AS trade_date,
       t.open_price,
       t.high_price,
       t.low_price,
       t.close_price,
       t.events,
       ROUND((t.close_price / t.open_price - 1) * 100, 3) AS day_change_pct
FROM (
    SELECT f.AssetKey,
           f.DateKey,
           FIRST_VALUE(f.Price) OVER w AS open_price,
           LAST_VALUE(f.Price)  OVER w AS close_price,
           MAX(f.Price) OVER (PARTITION BY f.AssetKey, f.DateKey) AS high_price,
           MIN(f.Price) OVER (PARTITION BY f.AssetKey, f.DateKey) AS low_price,
           COUNT(*)     OVER (PARTITION BY f.AssetKey, f.DateKey) AS events,
           ROW_NUMBER() OVER (PARTITION BY f.AssetKey, f.DateKey
                              ORDER BY f.EventTimestamp DESC, f.TickKey DESC) AS rn
    FROM FactMarketTicks f
    WINDOW w AS (PARTITION BY f.AssetKey, f.DateKey
                 ORDER BY f.EventTimestamp, f.TickKey
                 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
) t
JOIN DimAsset a ON a.AssetKey = t.AssetKey
JOIN DimDate  d ON d.DateKey  = t.DateKey
WHERE t.rn = 1;


-- S8. Summary of everything streamed so far, one row per asset.
--     Which assets rose or fell the most, which swung the most, and what was
--     the biggest single move between two events.
--     Charts: bar of total_change_pct (sorted), table, scatter of stddev vs change.
CREATE OR REPLACE VIEW vw_stream_summary AS
SELECT a.AssetName,
       a.AssetType,
       t.events,
       t.first_event,
       t.last_event,
       t.first_price,
       t.last_price,
       ROUND((t.last_price / t.first_price - 1) * 100, 3)  AS total_change_pct,
       t.min_price,
       t.max_price,
       ROUND((t.max_price / t.min_price - 1) * 100, 3)     AS price_range_pct,
       ROUND(t.event_return_stddev * 100, 3)               AS stddev_event_move_pct,
       ROUND(t.biggest_up   * 100, 3)                      AS biggest_up_move_pct,
       ROUND(t.biggest_down * 100, 3)                      AS biggest_down_move_pct
FROM (
    SELECT f.AssetKey,
           COUNT(*)                       OVER p AS events,
           MIN(f.EventTimestamp)          OVER p AS first_event,
           MAX(f.EventTimestamp)          OVER p AS last_event,
           FIRST_VALUE(f.Price)           OVER o AS first_price,
           LAST_VALUE(f.Price)            OVER o AS last_price,
           MIN(f.Price)                   OVER p AS min_price,
           MAX(f.Price)                   OVER p AS max_price,
           STDDEV_SAMP(f.ReturnValue)     OVER p AS event_return_stddev,
           MAX(f.ReturnValue)             OVER p AS biggest_up,
           MIN(f.ReturnValue)             OVER p AS biggest_down,
           ROW_NUMBER() OVER (PARTITION BY f.AssetKey ORDER BY f.EventTimestamp DESC, f.TickKey DESC) AS rn
    FROM FactMarketTicks f
    WINDOW p AS (PARTITION BY f.AssetKey),
           o AS (PARTITION BY f.AssetKey ORDER BY f.EventTimestamp, f.TickKey
                 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
) t
JOIN DimAsset a ON a.AssetKey = t.AssetKey
WHERE t.rn = 1;
