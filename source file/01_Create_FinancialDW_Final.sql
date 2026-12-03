-- Financial Data Warehouse - MySQL 8 schema
-- Safe to run many times: it only creates what is missing.
-- The historical_pipeline DAG runs this file as its first step.

CREATE DATABASE IF NOT EXISTS FinancialDW CHARACTER SET utf8mb4;

USE FinancialDW;

-- 1. Asset dimension
CREATE TABLE IF NOT EXISTS DimAsset
(
    AssetKey   INT NOT NULL AUTO_INCREMENT,
    AssetName  VARCHAR(100) NOT NULL,
    Symbol     VARCHAR(20) NOT NULL,
    AssetType  VARCHAR(30) NOT NULL,
    IsActive   TINYINT(1) NOT NULL DEFAULT 1,
    CreatedAt  DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),

    PRIMARY KEY (AssetKey),
    UNIQUE KEY UQ_DimAsset_Symbol (Symbol)
) ENGINE=InnoDB;

-- 2. Date dimension
CREATE TABLE IF NOT EXISTS DimDate
(
    DateKey    INT NOT NULL,
    FullDate   DATE NOT NULL,
    `Day`      TINYINT UNSIGNED NOT NULL,
    `Month`    TINYINT UNSIGNED NOT NULL,
    MonthName  VARCHAR(20) NOT NULL,
    `Quarter`  TINYINT UNSIGNED NOT NULL,
    `Year`     SMALLINT NOT NULL,
    DayOfWeek  TINYINT UNSIGNED NOT NULL,
    DayName    VARCHAR(20) NOT NULL,
    IsWeekend  TINYINT(1) NOT NULL,

    PRIMARY KEY (DateKey),
    UNIQUE KEY UQ_DimDate_FullDate (FullDate)
) ENGINE=InnoDB;

-- 3. Historical staging table
CREATE TABLE IF NOT EXISTS StgHistoricalMarketData
(
    StagingKey    BIGINT NOT NULL AUTO_INCREMENT,
    AssetName     VARCHAR(100) NOT NULL,
    Symbol        VARCHAR(20) NOT NULL,
    AssetType     VARCHAR(30) NOT NULL,
    Price         DECIMAL(20,8) NOT NULL,
    MarketDate    DATE NOT NULL,
    ReturnValue   DECIMAL(18,10) NULL,
    Volatility    DECIMAL(18,10) NULL,
    Peak          DECIMAL(20,8) NOT NULL,
    Drawdown      DECIMAL(18,10) NOT NULL,
    RollingReturn DECIMAL(18,10) NULL,
    LoadedAt      DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),

    PRIMARY KEY (StagingKey)
) ENGINE=InnoDB;

-- 4. Historical fact table
CREATE TABLE IF NOT EXISTS FactHistorical
(
    HistoricalKey BIGINT NOT NULL AUTO_INCREMENT,
    AssetKey      INT NOT NULL,
    DateKey       INT NOT NULL,
    Price         DECIMAL(20,8) NOT NULL,
    ReturnValue   DECIMAL(18,10) NULL,
    Volatility    DECIMAL(18,10) NULL,
    Peak          DECIMAL(20,8) NOT NULL,
    Drawdown      DECIMAL(18,10) NOT NULL,
    RollingReturn DECIMAL(18,10) NULL,
    LoadedAt      DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),

    PRIMARY KEY (HistoricalKey),
    UNIQUE KEY UQ_FactHistorical_Asset_Date (AssetKey, DateKey),

    CONSTRAINT FK_FactHistorical_DimAsset
        FOREIGN KEY (AssetKey) REFERENCES DimAsset (AssetKey),

    CONSTRAINT FK_FactHistorical_DimDate
        FOREIGN KEY (DateKey) REFERENCES DimDate (DateKey)
) ENGINE=InnoDB;

-- 5. Streaming fact table
CREATE TABLE IF NOT EXISTS FactMarketTicks
(
    TickKey        BIGINT NOT NULL AUTO_INCREMENT,
    EventId        VARCHAR(100) NOT NULL,
    AssetKey       INT NOT NULL,
    DateKey        INT NOT NULL,
    EventTimestamp DATETIME(6) NOT NULL,
    KafkaTimestamp DATETIME(6) NULL,
    Price          DECIMAL(20,8) NOT NULL,
    ReturnValue    DECIMAL(18,10) NULL,
    Volatility     DECIMAL(18,10) NULL,
    Peak           DECIMAL(20,8) NOT NULL,
    Drawdown       DECIMAL(18,10) NOT NULL,
    RollingReturn  DECIMAL(18,10) NULL,
    LoadedAt       DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),

    PRIMARY KEY (TickKey),
    UNIQUE KEY UQ_FactMarketTicks_EventId (EventId),

    CONSTRAINT FK_FactMarketTicks_DimAsset
        FOREIGN KEY (AssetKey) REFERENCES DimAsset (AssetKey),

    CONSTRAINT FK_FactMarketTicks_DimDate
        FOREIGN KEY (DateKey) REFERENCES DimDate (DateKey),

    CONSTRAINT CK_FactMarketTicks_Price
        CHECK (Price > 0)
) ENGINE=InnoDB;

-- Basic schema verification
SELECT TABLE_NAME AS TableName, TABLE_ROWS AS ApproximateRows
FROM information_schema.TABLES
WHERE TABLE_SCHEMA = 'FinancialDW'
ORDER BY TABLE_NAME;
