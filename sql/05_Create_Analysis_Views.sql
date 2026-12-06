-- =====================================================================
-- Analysis views for the dashboard (MySQL 8.0+)
-- Run once in MySQL Workbench. Every view answers one question, and the
-- dashboard (Power BI / Streamlit / Metabase / anything) just reads it:
--     SELECT * FROM vw_hist_risk_return;
-- Re-running the file is safe (CREATE OR REPLACE).
-- Percent columns are already multiplied by 100.
-- =====================================================================

USE financialdw;

-- =====================================================================
-- PART 1: HISTORICAL  (source: FactHistorical, from 2000)
-- =====================================================================

-- H1. Is the data complete?  Rows, date range and NULL counts per asset.
--     Chart: table.  Use it to explain the NULLs (warm-up of rolling metrics).
CREATE OR REPLACE VIEW vw_hist_coverage AS
SELECT a.AssetName,
       a.AssetType,
       MIN(d.FullDate)                 AS first_date,
       MAX(d.FullDate)                 AS last_date,
       COUNT(*)                        AS n_rows,
       SUM(f.ReturnValue IS NULL)      AS null_returns,
       SUM(f.Volatility IS NULL)       AS null_volatility,
       SUM(f.RollingReturn IS NULL)    AS null_rolling_return
FROM FactHistorical f
JOIN DimAsset a ON a.AssetKey = f.AssetKey
JOIN DimDate  d ON d.DateKey  = f.DateKey
GROUP BY a.AssetName, a.AssetType;


-- H2. Which assets give the best return for the risk they carry?
--     cagr_pct = compound annual growth, annual_volatility_pct = yearly swings,
--     max_drawdown_pct = worst fall from a previous peak.
--     Chart: scatter (x = annual_volatility_pct, y = cagr_pct) or bar of return_per_risk.
CREATE OR REPLACE VIEW vw_hist_risk_return AS
SELECT t.*,
       ROUND(t.cagr_pct / NULLIF(t.annual_volatility_pct, 0), 2) AS return_per_risk
FROM (
    SELECT a.AssetName,
           a.AssetType,
           MIN(d.FullDate) AS first_date,
           MAX(d.FullDate) AS last_date,
           ROUND(DATEDIFF(MAX(d.FullDate), MIN(d.FullDate)) / 365.25, 2) AS years,
           ROUND((POWER(EXP(SUM(LN(1 + f.ReturnValue))),
                        365.25 / NULLIF(DATEDIFF(MAX(d.FullDate), MIN(d.FullDate)), 0)) - 1) * 100, 2) AS cagr_pct,
           ROUND(STDDEV_SAMP(f.ReturnValue)
                 * SQRT(COUNT(f.ReturnValue) / (DATEDIFF(MAX(d.FullDate), MIN(d.FullDate)) / 365.25))
                 * 100, 2) AS annual_volatility_pct,
           ROUND(MIN(f.Drawdown) * 100, 2) AS max_drawdown_pct
    FROM FactHistorical f
    JOIN DimAsset a ON a.AssetKey = f.AssetKey
    JOIN DimDate  d ON d.DateKey  = f.DateKey
    GROUP BY a.AssetName, a.AssetType
) t;


-- H3. What happened to 100 invested at the start of each asset's history?
--     Chart: line chart, one line per asset (filter the date range in the dashboard).
CREATE OR REPLACE VIEW vw_hist_growth_of_100 AS
SELECT a.AssetName,
       a.AssetType,
       d.FullDate,
       f.Price,
       ROUND(100 * f.Price / FIRST_VALUE(f.Price) OVER (PARTITION BY f.AssetKey ORDER BY f.DateKey), 2) AS growth_of_100
FROM FactHistorical f
JOIN DimAsset a ON a.AssetKey = f.AssetKey
JOIN DimDate  d ON d.DateKey  = f.DateKey;


-- H4. How deep and how long were the falls?
--     Chart: area/line chart of drawdown_pct over time.
CREATE OR REPLACE VIEW vw_hist_drawdown AS
SELECT a.AssetName,
       a.AssetType,
       d.FullDate,
       ROUND(f.Drawdown * 100, 2) AS drawdown_pct
FROM FactHistorical f
JOIN DimAsset a ON a.AssetKey = f.AssetKey
JOIN DimDate  d ON d.DateKey  = f.DateKey;


-- H5. Which type of asset is riskier: stocks, commodities, crypto, currency, index?
--     Chart: grouped bar.
CREATE OR REPLACE VIEW vw_hist_asset_type_summary AS
SELECT AssetType,
       COUNT(*)                              AS assets,
       ROUND(AVG(cagr_pct), 2)               AS avg_cagr_pct,
       ROUND(AVG(annual_volatility_pct), 2)  AS avg_volatility_pct,
       ROUND(MIN(max_drawdown_pct), 2)       AS worst_drawdown_pct
FROM vw_hist_risk_return
GROUP BY AssetType;


-- H6. How did each asset do in each calendar year?
--     Chart: heatmap (rows = asset, columns = year, color = return_pct).
CREATE OR REPLACE VIEW vw_hist_yearly_return AS
SELECT a.AssetName,
       a.AssetType,
       d.`Year` AS calendar_year,
       ROUND((EXP(SUM(LN(1 + f.ReturnValue))) - 1) * 100, 2) AS return_pct
FROM FactHistorical f
JOIN DimAsset a ON a.AssetKey = f.AssetKey
JOIN DimDate  d ON d.DateKey  = f.DateKey
GROUP BY a.AssetName, a.AssetType, d.`Year`;


-- H7. Which assets move together?  (daily-return correlation, only on days both traded)
--     Low or negative values = better diversification.
--     Chart: heatmap matrix (asset_x by asset_y).
CREATE OR REPLACE VIEW vw_hist_correlation AS
SELECT a1.AssetName AS asset_x,
       a2.AssetName AS asset_y,
       ROUND((AVG(r1.ReturnValue * r2.ReturnValue) - AVG(r1.ReturnValue) * AVG(r2.ReturnValue))
             / NULLIF(STDDEV_POP(r1.ReturnValue) * STDDEV_POP(r2.ReturnValue), 0), 3) AS correlation,
       COUNT(*) AS common_days
FROM FactHistorical r1
JOIN FactHistorical r2 ON r2.DateKey = r1.DateKey AND r2.AssetKey <> r1.AssetKey
JOIN DimAsset a1 ON a1.AssetKey = r1.AssetKey
JOIN DimAsset a2 ON a2.AssetKey = r2.AssetKey
WHERE r1.ReturnValue IS NOT NULL
  AND r2.ReturnValue IS NOT NULL
GROUP BY a1.AssetName, a2.AssetName;


-- H8. Is there a best or worst day of the week / month of the year?
--     Chart: bar charts (filter by asset).
CREATE OR REPLACE VIEW vw_hist_day_of_week AS
SELECT a.AssetName,
       a.AssetType,
       d.DayOfWeek,
       d.DayName,
       ROUND(AVG(f.ReturnValue) * 100, 3)         AS avg_daily_return_pct,
       ROUND(STDDEV_SAMP(f.ReturnValue) * 100, 3) AS daily_volatility_pct,
       COUNT(f.ReturnValue)                       AS observations
FROM FactHistorical f
JOIN DimAsset a ON a.AssetKey = f.AssetKey
JOIN DimDate  d ON d.DateKey  = f.DateKey
GROUP BY a.AssetName, a.AssetType, d.DayOfWeek, d.DayName;

CREATE OR REPLACE VIEW vw_hist_month_seasonality AS
SELECT a.AssetName,
       a.AssetType,
       d.`Month` AS month_number,
       d.MonthName,
       ROUND(AVG(f.ReturnValue) * 100, 3) AS avg_daily_return_pct,
       COUNT(f.ReturnValue)               AS observations
FROM FactHistorical f
JOIN DimAsset a ON a.AssetKey = f.AssetKey
JOIN DimDate  d ON d.DateKey  = f.DateKey
GROUP BY a.AssetName, a.AssetType, d.`Month`, d.MonthName;


-- H9. How did each asset behave in the big market crashes?  (is gold a safe haven?)
--     Assets with no data in a period simply do not appear for it.
--     Chart: bar chart per period.
CREATE OR REPLACE VIEW vw_hist_crisis_returns AS
SELECT p.period_name,
       a.AssetName,
       a.AssetType,
       ROUND((EXP(SUM(LN(1 + f.ReturnValue))) - 1) * 100, 2) AS return_pct
FROM FactHistorical f
JOIN DimAsset a ON a.AssetKey = f.AssetKey
JOIN DimDate  d ON d.DateKey  = f.DateKey
JOIN (
    SELECT '2008 financial crisis (Sep 2008 - Mar 2009)' AS period_name,
           DATE '2008-09-01' AS start_date, DATE '2009-03-09' AS end_date
    UNION ALL
    SELECT 'COVID-19 crash (Feb - Mar 2020)', DATE '2020-02-19', DATE '2020-03-23'
    UNION ALL
    SELECT '2022 (calendar year)', DATE '2022-01-01', DATE '2022-12-31'
) p ON d.FullDate BETWEEN p.start_date AND p.end_date
GROUP BY p.period_name, a.AssetName, a.AssetType;


-- H10. Where is each asset today compared with its own peak?
--      Chart: KPI cards / table.
CREATE OR REPLACE VIEW vw_hist_latest AS
SELECT t.AssetName,
       t.AssetType,
       t.last_date,
       t.last_price,
       t.drawdown_from_peak_pct,
       t.rolling_return_pct
FROM (
    SELECT a.AssetName,
           a.AssetType,
           d.FullDate AS last_date,
           f.Price    AS last_price,
           ROUND(f.Drawdown * 100, 2)     AS drawdown_from_peak_pct,
           ROUND(f.RollingReturn * 100, 2) AS rolling_return_pct,
           ROW_NUMBER() OVER (PARTITION BY f.AssetKey ORDER BY f.DateKey DESC) AS rn
    FROM FactHistorical f
    JOIN DimAsset a ON a.AssetKey = f.AssetKey
    JOIN DimDate  d ON d.DateKey  = f.DateKey
) t
WHERE t.rn = 1;


-- =====================================================================
-- PART 2: STREAMING  (source: FactMarketTicks)
-- Note: Peak and Drawdown here are measured from the first streamed event,
-- not from year 2000, so do not compare them with the historical ones.
-- =====================================================================

-- S1. What is the latest price of every asset?
--     Chart: KPI cards / table.
CREATE OR REPLACE VIEW vw_stream_latest_price AS
SELECT t.AssetName,
       t.AssetType,
       t.EventTimestamp AS last_event_time,
       t.Price          AS last_price,
       ROUND(t.ReturnValue * 100, 3) AS change_vs_previous_event_pct
FROM (
    SELECT a.AssetName,
           a.AssetType,
           f.EventTimestamp,
           f.Price,
           f.ReturnValue,
           ROW_NUMBER() OVER (PARTITION BY f.AssetKey ORDER BY f.EventTimestamp DESC, f.TickKey DESC) AS rn
    FROM FactMarketTicks f
    JOIN DimAsset a ON a.AssetKey = f.AssetKey
) t
WHERE t.rn = 1;


-- S2. How much streaming data do we have per asset?
--     Chart: bar chart of events.
CREATE OR REPLACE VIEW vw_stream_activity AS
SELECT a.AssetName,
       a.AssetType,
       COUNT(*)               AS events,
       MIN(f.EventTimestamp)  AS first_event,
       MAX(f.EventTimestamp)  AS last_event,
       MIN(f.Price)           AS min_price,
       MAX(f.Price)           AS max_price
FROM FactMarketTicks f
JOIN DimAsset a ON a.AssetKey = f.AssetKey
GROUP BY a.AssetName, a.AssetType;


-- S3. How did the most recent trading day move?  (first vs last event of the latest day)
--     Chart: bar chart of change_pct.
CREATE OR REPLACE VIEW vw_stream_latest_day_move AS
SELECT t.AssetName,
       t.AssetType,
       t.DateKey,
       t.events,
       t.first_price,
       t.last_price,
       ROUND((t.last_price / t.first_price - 1) * 100, 3) AS change_pct
FROM (
    SELECT a.AssetName,
           a.AssetType,
           f.DateKey,
           COUNT(*)       OVER (PARTITION BY f.AssetKey) AS events,
           FIRST_VALUE(f.Price) OVER w AS first_price,
           LAST_VALUE(f.Price)  OVER w AS last_price,
           ROW_NUMBER()   OVER (PARTITION BY f.AssetKey ORDER BY f.EventTimestamp DESC, f.TickKey DESC) AS rn
    FROM FactMarketTicks f
    JOIN DimAsset a ON a.AssetKey = f.AssetKey
    WHERE f.DateKey = (SELECT MAX(DateKey) FROM FactMarketTicks)
    WINDOW w AS (PARTITION BY f.AssetKey ORDER BY f.EventTimestamp, f.TickKey
                 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
) t
WHERE t.rn = 1;


-- S4. Is the pipeline healthy?  Seconds between the price event and its arrival in MySQL.
--     Big numbers = Spark or Docker was stopped for a while.
--     Chart: line chart per hour.
CREATE OR REPLACE VIEW vw_stream_latency AS
SELECT DATE_FORMAT(f.EventTimestamp, '%Y-%m-%d %H:00') AS event_hour,
       COUNT(*) AS events,
       ROUND(AVG(TIMESTAMPDIFF(SECOND, f.EventTimestamp, f.LoadedAt)), 1) AS avg_seconds_to_warehouse,
       MAX(TIMESTAMPDIFF(SECOND, f.EventTimestamp, f.LoadedAt))           AS max_seconds_to_warehouse
FROM FactMarketTicks f
GROUP BY DATE_FORMAT(f.EventTimestamp, '%Y-%m-%d %H:00');


-- S5. One-row status for the top of the dashboard.
--     Chart: KPI cards.  minutes_since_last_load is the number to watch.
CREATE OR REPLACE VIEW vw_stream_status AS
SELECT COUNT(*)           AS total_events,
       MAX(EventTimestamp) AS last_event_time,
       MAX(LoadedAt)       AS last_load_time,
       TIMESTAMPDIFF(MINUTE, MAX(LoadedAt), UTC_TIMESTAMP()) AS minutes_since_last_load
FROM FactMarketTicks;
