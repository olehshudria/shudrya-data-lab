# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "0f0c95c7-8f91-48f4-bbb7-7f6ab675e6a0",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "a20f7e46-0b2f-4b83-b3da-6989857cc662",
# META       "known_lakehouses": [
# META         {
# META           "id": "0f0c95c7-8f91-48f4-bbb7-7f6ab675e6a0"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # setup_bronze
# Одноразове налаштування `lh_bronze`: схеми та таблиця керування.
# Ноутбук ідемпотентний: повторний запуск нічого не перезаписує.

# CELL ********************

# MAGIC %%sql
# MAGIC -- Схеми за джерелом даних: shop — ShopDB, nbu — курси НБУ, control — таблиця керування
# MAGIC CREATE SCHEMA IF NOT EXISTS control;
# MAGIC 
# MAGIC CREATE SCHEMA IF NOT EXISTS shop;
# MAGIC 
# MAGIC CREATE SCHEMA IF NOT EXISTS nbu;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Чому вимкнено deletion vectors
# 
# `UPDATE` у `log_table_load` створює deletion vectors (DV): окремі файли з позначками змінених рядків.
# Spark їх читає, а Lookup у `pl_bronze` падає з `DeltaUnableToProcessDeletionVector`.
# 
# Тому для **цієї** таблиці в `CREATE TABLE` задано `delta.enableDeletionVectors = false`:
# кожен `UPDATE` переписує файл даних повністю. Для 17 рядків це нічого не коштує.
# 
# > Властивість у `CREATE` діє лише під час створення. Для наявної таблиці `IF NOT EXISTS` пропускає команду, і тоді потрібен `ALTER TABLE … SET TBLPROPERTIES`.

# CELL ********************

# MAGIC %%sql
# MAGIC -- Таблиця керування завантаженням ShopDB - lh_bronze.
# MAGIC -- Налаштування (що й як вантажити) + журнал останнього завантаження.
# MAGIC -- Ключ: source_schema + source_table.
# MAGIC 
# MAGIC CREATE TABLE IF NOT EXISTS control.tables_to_load 
# MAGIC (
# MAGIC     source_schema    STRING     NOT NULL COMMENT 'схема в ShopDB (PostgreSQL)', 
# MAGIC     source_table     STRING     NOT NULL COMMENT 'таблиця в ShopDB', 
# MAGIC     target_schema    STRING     NOT NULL COMMENT 'схема в lh_bronze',
# MAGIC     target_table     STRING     NOT NULL COMMENT 'куди писати в lh_bronze', 
# MAGIC     load_type        STRING     NOT NULL COMMENT 'full - повне перевантаження, incremental - лише нові та змінені рядки', 
# MAGIC     watermark_column STRING              COMMENT 'колонка водяного знака для incremental, напр. updated_at', 
# MAGIC     last_watermark   STRING              COMMENT 'останнє завантажене значення водяного знака, текст у форматі ISO', 
# MAGIC     is_active        BOOLEAN    NOT NULL COMMENT 'false - таблицю не завантажувати', 
# MAGIC     last_loaded_at   TIMESTAMP           COMMENT 'журнал: час останнього завантаження', 
# MAGIC     last_rows        BIGINT              COMMENT 'журнал: скільки рядків скопійовано востаннє'
# MAGIC )
# MAGIC COMMENT 'Таблиця керування Bronze: налаштування + журнал. Ключ: source_schema + source_table'
# MAGIC TBLPROPERTIES ('delta.enableDeletionVectors' = false)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- Перевірка: delta.enableDeletionVectors має бути false
# MAGIC SHOW TBLPROPERTIES control.tables_to_load

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- Початкове наповнення таблиці керування: таблиці ShopDB, усі full.
# MAGIC -- MERGE без WHEN MATCHED: додає лише нові рядки, наявні (з журналом) не змінює.
# MAGIC -- Щоб додати таблицю — дописати рядок у VALUES і перезапустити клітинку.
# MAGIC 
# MAGIC MERGE INTO control.tables_to_load AS t
# MAGIC USING (
# MAGIC SELECT *
# MAGIC   FROM VALUES
# MAGIC     ('shop', 'brands',               'shop', 'brands',               'full', true),
# MAGIC     ('shop', 'carriers',             'shop', 'carriers',             'full', true),
# MAGIC     ('shop', 'categories',           'shop', 'categories',           'full', true),
# MAGIC     ('shop', 'cities',               'shop', 'cities',               'full', true),
# MAGIC     ('shop', 'countries',            'shop', 'countries',            'full', true),
# MAGIC     ('shop', 'customer_addresses',   'shop', 'customer_addresses',   'full', true),
# MAGIC     ('shop', 'customers',            'shop', 'customers',            'full', true),
# MAGIC     ('shop', 'order_items',          'shop', 'order_items',          'full', true),
# MAGIC     ('shop', 'order_status_history', 'shop', 'order_status_history', 'full', true),
# MAGIC     ('shop', 'orders',               'shop', 'orders',               'full', true),
# MAGIC     ('shop', 'payment_schedule',     'shop', 'payment_schedule',     'full', true),
# MAGIC     ('shop', 'payments',             'shop', 'payments',             'full', true),
# MAGIC     ('shop', 'pickup_points',        'shop', 'pickup_points',        'full', true),
# MAGIC     ('shop', 'product_prices',       'shop', 'product_prices',       'full', true),
# MAGIC     ('shop', 'products',             'shop', 'products',             'full', true),
# MAGIC     ('shop', 'regions',              'shop', 'regions',              'full', true),
# MAGIC     ('shop', 'shipments',            'shop', 'shipments',            'full', true)
# MAGIC   AS v (source_schema, source_table, target_schema, target_table, load_type, is_active)
# MAGIC ) AS s
# MAGIC ON s.source_schema = t.source_schema AND s.source_table = t.source_table
# MAGIC WHEN NOT MATCHED THEN INSERT (source_schema, source_table, target_schema, target_table, load_type, is_active)
# MAGIC VALUES (s.source_schema, s.source_table, s.target_schema, s.target_table, s.load_type, s.is_active)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- Перевірка: вміст таблиці керування (очікувано: по одному рядку на таблицю, без дублікатів)
# MAGIC 
# MAGIC SELECT *
# MAGIC   FROM control.tables_to_load
# MAGIC  ORDER BY source_schema, source_table;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- Перевірка: історія змін (0 CREATE TABLE, 1 MERGE, далі UPDATE з pipeline і клітинки 10)
# MAGIC 
# MAGIC DESCRIBE HISTORY control.tables_to_load

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Перемикання великих таблиць на incremental
# За результатами профілювання (`profile_bronze`, блок 7) `orders` і `customers` завантажуються інкрементально за `updated_at`.
# Окремий `UPDATE`, бо MERGE вище лише додає нові рядки й не змінює наявні. `UPDATE` змінює тільки дві колонки налаштувань, журнал (`last_rows`, `last_loaded_at`, `last_watermark`) лишається.
# Клітинку можна запускати повторно: результат той самий.

# CELL ********************

spark.sql("""
    UPDATE control.tables_to_load
    SET load_type = 'incremental',
        watermark_column = 'updated_at'
    WHERE source_schema = 'shop'
      AND source_table IN ('orders', 'customers')
""")
display(spark.table("control.tables_to_load")
        .filter("load_type = 'incremental'")
        .select("source_table", "load_type", "watermark_column", "last_watermark"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
