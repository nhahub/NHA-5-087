-- Load DimAsset, DimDate and FactHistorical from the staging table (MySQL 8)
--
-- The checks "staging is empty" and "FactHistorical already has data"
-- are done by the historical_pipeline DAG before this file runs.
-- If you run this file by hand, check both yourself first.

USE FinancialDW;

SET lc_time_names = 'en_US';

-- 1. DimAsset: new assets found in staging
INSERT INTO DimAsset (AssetName, Symbol, AssetType)
SELECT DISTINCT S.AssetName, S.Symbol, S.AssetType
FROM StgHistoricalMarketData S
WHERE NOT EXISTS
(
    SELECT 1
    FROM DimAsset A
    WHERE A.Symbol = S.Symbol
);

-- 2. DimDate: new dates found in staging (Monday = 1 ... Sunday = 7)
INSERT INTO DimDate
    (DateKey, FullDate, `Day`, `Month`, MonthName, `Quarter`, `Year`, DayOfWeek, DayName, IsWeekend)
SELECT
    YEAR(M.MarketDate) * 10000 + MONTH(M.MarketDate) * 100 + DAY(M.MarketDate),
    M.MarketDate,
    DAY(M.MarketDate),
    MONTH(M.MarketDate),
    MONTHNAME(M.MarketDate),
    QUARTER(M.MarketDate),
    YEAR(M.MarketDate),
    WEEKDAY(M.MarketDate) + 1,
    DAYNAME(M.MarketDate),
    IF(WEEKDAY(M.MarketDate) IN (5, 6), 1, 0)
FROM (SELECT DISTINCT MarketDate FROM StgHistoricalMarketData) M
WHERE NOT EXISTS
(
    SELECT 1
    FROM DimDate D
    WHERE D.FullDate = M.MarketDate
);

-- 3. FactHistorical: staging rows with their dimension keys
INSERT INTO FactHistorical
    (AssetKey, DateKey, Price, ReturnValue, Volatility, Peak, Drawdown, RollingReturn)
SELECT
    A.AssetKey,
    D.DateKey,
    S.Price,
    S.ReturnValue,
    S.Volatility,
    S.Peak,
    S.Drawdown,
    S.RollingReturn
FROM StgHistoricalMarketData S
INNER JOIN DimAsset A ON S.Symbol = A.Symbol AND A.IsCurrent = 1
INNER JOIN DimDate D ON S.MarketDate = D.FullDate;

-- 4. Verify the load
SELECT
    (SELECT COUNT(*) FROM StgHistoricalMarketData) AS StagingRecords,
    (SELECT COUNT(*) FROM FactHistorical) AS FactRecords;
