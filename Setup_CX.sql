-- =====================================================================
-- Setup_CX.sql — ambiente do projeto DBT_CX (CX / pesquisas de NPS)
-- Rodar no Snowsight, em worksheet, UMA VEZ. Pode rodar de novo sem medo (IF NOT EXISTS).
-- O database DB_CX e o schema RAW já existem (criados pelo app Streamlit): não são mexidos aqui.
-- =====================================================================

-- 1) Resource monitor (precisa de ACCOUNTADMIN)
--    Cota de 10 créditos por mês é só um PONTO DE PARTIDA: ajuste o número abaixo ao orçamento da área.
USE ROLE ACCOUNTADMIN;

CREATE RESOURCE MONITOR IF NOT EXISTS CX_RM
  WITH CREDIT_QUOTA = 10
       FREQUENCY = MONTHLY
       START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 75  PERCENT DO NOTIFY
           ON 100 PERCENT DO SUSPEND
           ON 110 PERCENT DO SUSPEND_IMMEDIATE;

-- 2) Warehouse (CX_WH pode já existir: o IF NOT EXISTS não recria nem muda o que existe)
USE ROLE SYSADMIN;

CREATE WAREHOUSE IF NOT EXISTS CX_WH
  WITH WAREHOUSE_SIZE = 'XSMALL'
       AUTO_SUSPEND = 60
       AUTO_RESUME = TRUE
       INITIALLY_SUSPENDED = TRUE;

-- 3) Liga o monitor ao warehouse (precisa de ACCOUNTADMIN)
USE ROLE ACCOUNTADMIN;
ALTER WAREHOUSE CX_WH SET RESOURCE_MONITOR = CX_RM;

-- 4) Schemas (RAW já existe)
USE ROLE SYSADMIN;
USE DATABASE DB_CX;

CREATE SCHEMA IF NOT EXISTS STG;       -- dbt: stage (views) e seeds
CREATE SCHEMA IF NOT EXISTS TRUSTED;   -- dbt: regra de negócio
CREATE SCHEMA IF NOT EXISTS REFINED;   -- dbt: fct_ e dim_
CREATE SCHEMA IF NOT EXISTS APP;       -- fora do dbt: objeto do dbt deployado, procedures, tasks, log

-- 5) Conferência
SHOW SCHEMAS IN DATABASE DB_CX;
SHOW WAREHOUSES LIKE 'CX_WH';
SHOW RESOURCE MONITORS LIKE 'CX_RM';