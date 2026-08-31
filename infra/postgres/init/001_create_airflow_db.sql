-- This script runs automatically the first time the PostgreSQL container starts.
-- Airflow metadata uses a separate database so system tables remain isolated from
-- the Citi Bike raw data.

CREATE DATABASE airflow_meta;
