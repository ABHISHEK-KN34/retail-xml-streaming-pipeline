-- Databricks notebook source
-- Run once with a catalog owner in a dedicated demo catalog.
CREATE CATALOG IF NOT EXISTS retail_demo;
CREATE SCHEMA IF NOT EXISTS retail_demo.bronze;
CREATE SCHEMA IF NOT EXISTS retail_demo.silver;
CREATE SCHEMA IF NOT EXISTS retail_demo.gold;
CREATE VOLUME IF NOT EXISTS retail_demo.bronze.landing;
CREATE VOLUME IF NOT EXISTS retail_demo.bronze.state;

-- COMMAND ----------
-- Substitute your own account group before granting access.
-- GRANT USE CATALOG ON CATALOG retail_demo TO `retail_analysts`;
-- GRANT USE SCHEMA ON SCHEMA retail_demo.gold TO `retail_analysts`;
-- GRANT SELECT ON SCHEMA retail_demo.gold TO `retail_analysts`;
