-- SCD Type 2 for DimAsset (MySQL 8)
--
-- When AssetName or AssetType of an existing asset changes, the current row is
-- closed (EffectiveTo, IsCurrent = 0) and a new row with a NEW AssetKey is added.
-- Old facts keep the old AssetKey, new facts use the new one, so history is kept.
--
-- Safe to run many times: if nothing changed, nothing is inserted or updated.
-- Run 01_Create_FinancialDW_Final.sql first (it adds EffectiveFrom, EffectiveTo, IsCurrent).
--
-- Change the 3 values below, then run the file.

USE FinancialDW;

SET @symbol      = 'GC=F';
SET @asset_name  = 'Gold Futures';
SET @asset_type  = 'Commodity';
SET @change_time = NOW(6);

-- 1. Close the current version if its attributes changed
UPDATE DimAsset
SET EffectiveTo = @change_time,
    IsCurrent   = 0
WHERE Symbol = @symbol
  AND IsCurrent = 1
  AND (AssetName <> @asset_name OR AssetType <> @asset_type);

-- 2. Insert the new version (also inserts a brand new asset)
INSERT INTO DimAsset (AssetName, Symbol, AssetType, EffectiveFrom)
SELECT @asset_name, @symbol, @asset_type, @change_time
FROM DUAL
WHERE NOT EXISTS
(
    SELECT 1
    FROM DimAsset A
    WHERE A.Symbol = @symbol
      AND A.IsCurrent = 1
);

-- 3. Show the history of this asset
SELECT AssetKey, Symbol, AssetName, AssetType, EffectiveFrom, EffectiveTo, IsCurrent
FROM DimAsset
WHERE Symbol = @symbol
ORDER BY EffectiveFrom;
