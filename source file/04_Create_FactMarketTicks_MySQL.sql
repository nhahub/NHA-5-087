-- Run this only if FactMarketTicks does not exist yet in financialdw.
-- Column names match what spark/streaming.py writes.

USE financialdw;

CREATE TABLE IF NOT EXISTS FactMarketTicks (
    TickKey        BIGINT AUTO_INCREMENT PRIMARY KEY,
    EventId        VARCHAR(100)   NOT NULL,
    AssetKey       INT            NOT NULL,
    DateKey        INT            NOT NULL,
    EventTimestamp DATETIME(6)    NOT NULL,
    KafkaTimestamp DATETIME(6)    NULL,
    Price          DECIMAL(20,8)  NOT NULL,
    ReturnValue    DECIMAL(18,10) NULL,
    Volatility     DECIMAL(18,10) NULL,
    Peak           DECIMAL(20,8)  NULL,
    Drawdown       DECIMAL(18,10) NULL,
    RollingReturn  DECIMAL(18,10) NULL,
    LoadedAt       DATETIME(6)    NULL,
    UNIQUE KEY uq_fact_market_ticks_event (EventId)
);

-- Quick checks before starting the stream:
-- SELECT AssetKey, Symbol FROM DimAsset;          -- must contain GC=F, EGP=X, BTC-USD, ^GSPC, META, MSFT, AMZN, BZ=F, NVDA, AAPL
-- SELECT MAX(FullDate) FROM DimDate;              -- must cover today's date
