{{ config(
    materialized='risingwave_source',
    tags=['databricks'],
    schema='public',
    connector='iceberg',
    catalog_uri=env_var('DBT_DATABRICKS_HOST') ~ '/api/2.1/unity-catalog/iceberg-rest',
    warehouse_path=env_var('DATABRICKS_CATALOG'),
    database_name='sr_poc_vented_test2',
    table_name='rw_casino_transactions',
    oauth2_server_uri='https://login.microsoftonline.com/' ~ env_var('DATABRICKS_AZURE_TENANT_ID') ~ '/oauth2/v2.0/token',
    catalog_credential=env_var('DATABRICKS_AZURE_CLIENT_ID') ~ ':' ~ env_var('DATABRICKS_AZURE_CLIENT_SECRET'),
    catalog_scope='2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default',
    vended_credentials='true'
) }}
-- depends_on: {{ ref('sink_casino_transactions_databricks') }}
SELECT 'customer_id' AS customer_id WHERE 1=0
