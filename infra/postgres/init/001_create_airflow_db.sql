-- Bu skript Postgres konteyneri İLK DƏFƏ başlayanda avtomatik işə düşür.
-- Airflow-un öz metadata cədvəlləri üçün ayrı bir database yaradır,
-- ki, sənin raw_trips datası ilə Airflow-un sistem datası qarışmasın.

CREATE DATABASE airflow_meta;
