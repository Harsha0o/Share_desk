-- Share engine: objects in every account (source and destination). Run by load_code.py on a source, and by
-- the bootstrap block on a destination (one statement per CODE row ddl/01_*, in name order).
CREATE DATABASE IF NOT EXISTS SHARE_ENGINE COMMENT = 'share engine: pack once, share to many, own copy everywhere';
CREATE SCHEMA IF NOT EXISTS SHARE_ENGINE.CORE;
-- Code that travels in share SHARE_ENGINE_CODE: skill scripts (pack/, unpack/), engine job, procedure DDL.
CREATE TABLE IF NOT EXISTS SHARE_ENGINE.CORE.CODE (NAME STRING, BODY STRING, VERSION STRING,
    UPDATED_AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
-- Source side: one row per send / remove.
CREATE TABLE IF NOT EXISTS SHARE_ENGINE.CORE.REGISTRY (ACCOUNT STRING, ACTION STRING, PACK_VERSION STRING,
    DBS VARIANT, STAGES VARIANT, NOTE STRING, AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
-- Every engine job writes its result here (pack on a source, install on a destination).
CREATE TABLE IF NOT EXISTS SHARE_ENGINE.CORE.REPORTS (JOB STRING, ACTION STRING, SOURCE STRING, PACK_VERSION STRING,
    STATE STRING, DETAIL VARIANT, AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
-- ML job payloads, written from CODE before each job.
CREATE STAGE IF NOT EXISTS SHARE_ENGINE.CORE.CODE_STAGE ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE');
