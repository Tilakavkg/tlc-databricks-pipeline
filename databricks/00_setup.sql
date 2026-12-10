-- Databricks notebook source
CREATE SCHEMA IF NOT EXISTS workspace.tlc_bronze;
CREATE SCHEMA IF NOT EXISTS workspace.tlc_silver;
CREATE SCHEMA IF NOT EXISTS workspace.tlc_gold;

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS workspace.tlc_bronze.landing;
CREATE VOLUME IF NOT EXISTS workspace.tlc_bronze.checkpoints;

-- COMMAND ----------

SHOW SCHEMAS IN workspace;