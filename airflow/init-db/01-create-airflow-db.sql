-- CleanCart Analytics — PostgreSQL initialization
-- Creates a dedicated metadata database for Apache Airflow so Airflow tables
-- stay isolated from the CleanCart schemas (auth, audit, dw, mart) in cleancart_dw.

SELECT 'CREATE DATABASE airflow'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')\gexec
