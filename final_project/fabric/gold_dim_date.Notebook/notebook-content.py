# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "59ce95c5-62dc-46f9-93a0-dfdb69ec7edd",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "a20f7e46-0b2f-4b83-b3da-6989857cc662",
# META       "known_lakehouses": [
# META         {
# META           "id": "59ce95c5-62dc-46f9-93a0-dfdb69ec7edd"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # gold_dim_date
# 
# Календар `lh_gold.dbo.dim_date`: один рядок на кожен день від 1 січня року першого замовлення до 31 грудня року останнього. Ключ — число `yyyyMMdd` (стабільний: залежить лише від дати). Рядок `-1` — «невідома дата» для фактів без дати.
# 
# | Крок | Що відбудеться |
# |---|---|
# | 1. Діапазон | перша й остання **місцева** дата замовлення (UA — Київ, PL — Варшава), розширені до повних років |
# | 2. Генерація | один рядок на день + атрибути (рік, квартал, місяць, день тижня, вихідний) + рядок `-1` |
# | 3. MERGE за `date_key` | нові дні додаються; змінені атрибути оновлюються; незмінні не переписуються |

# MARKDOWN ********************

# ## Імпорти

# CELL ********************

from datetime import date
from pyspark.sql import functions as F
spark.conf.set("spark.sql.session.timeZone", "UTC")
from pyspark.sql.types import StructType, StructField

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Цільова таблиця
# Створюється один раз з явними типами. `date_key` — `yyyyMMdd`, `-1` для невідомої дати.

# CELL ********************

spark.sql("""
    CREATE TABLE IF NOT EXISTS lh_gold.dbo.dim_date (
        date_key     INT     NOT NULL,
        date         DATE,
        year         INT,
        quarter      INT,
        month        INT,
        month_name   STRING,
        year_month   STRING,
        day_of_week  INT,
        day_name     STRING,
        is_weekend   BOOLEAN
    )
    USING DELTA
    COMMENT 'Gold: календар, один рядок на день; -1 — невідома дата'
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Діапазон
# Час у Silver — UTC; дату замовлення беремо місцеву за країною. Країна поза UA/PL дала б NULL і мовчки випала б з `min`/`max`, тому спершу перевірка.

# CELL ********************

o = spark.table("lh_silver.shop.orders")

other = o.filter(~F.col("country_code").isin("UA", "PL")).count()
assert other == 0, f"{other} замовлень з країною поза UA/PL — додай часовий пояс"

local_ts = (F.when(F.col("country_code") == "UA", F.from_utc_timestamp("created_at", "Europe/Kyiv"))
             .when(F.col("country_code") == "PL", F.from_utc_timestamp("created_at", "Europe/Warsaw")))

bounds = o.select(F.min(F.to_date(local_ts)).alias("first"),
                  F.max(F.to_date(local_ts)).alias("last")).first()

start = date(bounds["first"].year, 1, 1)
end   = date(bounds["last"].year, 12, 31)
print(f"Замовлення: {bounds['first']} … {bounds['last']} → календар {start} … {end}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Генерація
# `sequence` дає масив усіх днів між межами, `explode` розгортає його в рядки. День тижня — ISO: 1 = понеділок … 7 = неділя (`dayofweek` у Spark рахує від неділі).

# CELL ********************

days = spark.range(1).select(F.explode(F.sequence(F.lit(start), F.lit(end))).alias("date"))

dow = (F.dayofweek("date") + 5) % 7 + 1          # 1 = понеділок … 7 = неділя

dim = days.select(
    F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
    "date",
    F.year("date").alias("year"),
    F.quarter("date").alias("quarter"),
    F.month("date").alias("month"),
    F.date_format("date", "MMMM").alias("month_name"),
    F.date_format("date", "yyyy-MM").alias("year_month"),
    dow.alias("day_of_week"),
    F.date_format("date", "EEEE").alias("day_name"),
    (dow >= 6).alias("is_weekend"),
)

nullable_schema = StructType([StructField(f.name, f.dataType, True) for f in dim.schema])

unknown = spark.createDataFrame(
    [(-1, None, None, None, None, "Unknown", "Unknown", None, "Unknown", None)],
    nullable_schema,
)

dim = dim.unionByName(unknown)
print(f"Днів: {dim.count() - 1} + рядок -1")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. MERGE за `date_key`
# Атрибути дня не змінюються самі, але можуть змінитися правила (наприклад, формат назви місяця) — тоді рядок оновиться. Порівняння null-safe, бо в рядку `-1` атрибути порожні.

# CELL ********************

dim.createOrReplaceTempView("src_date")

compare = [c for c in dim.columns if c != "date_key"]
changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in compare)

result = spark.sql(f"""
    MERGE INTO lh_gold.dbo.dim_date AS t
    USING src_date AS s
    ON t.date_key = s.date_key
    WHEN MATCHED AND ({changed}) THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
display(result)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Перевірка
# Рядків = днів у діапазоні + 1 (рядок `-1`); ключі унікальні; на прикладі новорічного тижня видно правильні дні тижня й вихідні.

# CELL ********************

t = spark.table("lh_gold.dbo.dim_date")
rows = t.count()
keys = t.select("date_key").distinct().count()
expected = (end - start).days + 1 + 1          # дні включно + рядок -1

print(f"рядків: {rows}, ключів: {keys}, очікувано: {expected}")
display(t.filter("date BETWEEN '2024-12-28' AND '2025-01-03'").orderBy("date"))

assert rows == keys, "Дублікати date_key"
assert rows == expected, f"Рядків {rows}, а очікувано {expected}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
