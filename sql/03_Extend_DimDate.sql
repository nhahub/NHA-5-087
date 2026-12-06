-- Extend DimDate until the end of NEXT year (MySQL 8)
--
-- Why: the streaming job looks up DateKey for every incoming tick.
-- If today is missing from DimDate, the micro-batch fails.
--
-- Safe to run many times: it only inserts dates that do not exist yet.
-- The DAG checks that DimDate is not empty before running this file.

USE FinancialDW;

SET lc_time_names = 'en_US';
SET SESSION cte_max_recursion_depth = 100000;

SET @start_date = (SELECT MIN(FullDate) FROM DimDate);
SET @end_date = DATE_SUB(MAKEDATE(YEAR(CURDATE()) + 2, 1), INTERVAL 1 DAY);

INSERT INTO DimDate
    (DateKey, FullDate, `Day`, `Month`, MonthName, `Quarter`, `Year`, DayOfWeek, DayName, IsWeekend)
WITH RECURSIVE all_dates AS
(
    SELECT CAST(@start_date AS DATE) AS d
    UNION ALL
    SELECT DATE_ADD(d, INTERVAL 1 DAY)
    FROM all_dates
    WHERE d < @end_date
)
SELECT
    YEAR(d) * 10000 + MONTH(d) * 100 + DAY(d),
    d,
    DAY(d),
    MONTH(d),
    MONTHNAME(d),
    QUARTER(d),
    YEAR(d),
    WEEKDAY(d) + 1,
    DAYNAME(d),
    IF(WEEKDAY(d) IN (5, 6), 1, 0)
FROM all_dates
WHERE NOT EXISTS
(
    SELECT 1
    FROM DimDate X
    WHERE X.FullDate = all_dates.d
);

SELECT MIN(FullDate) AS FirstDate, MAX(FullDate) AS LastDate, COUNT(*) AS TotalDates
FROM DimDate;
