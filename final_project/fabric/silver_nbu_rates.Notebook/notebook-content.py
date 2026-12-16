# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "0cefc9e8-cb07-4b1d-bc93-fb19b7dcd964",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "a20f7e46-0b2f-4b83-b3da-6989857cc662",
# META       "known_lakehouses": [
# META         {
# META           "id": "0cefc9e8-cb07-4b1d-bc93-fb19b7dcd964"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Silver: курси НБУ
# 
# Джерело — `lh_bronze.nbu.exchange_rates` (USD і PLN, один курс на кожен календарний день).
# Результат — `lh_silver.nbu.exchange_rates`: дата, код валюти, курс у гривнях за 1 одиницю валюти.
# Ключ — дата + валюта. Повторний запуск нічого не змінює.

# MARKDOWN ********************

# ## Очищення
# Дата курсу — з тексту `ДД.ММ.РРРР`, код валюти — без пробілів і великими літерами,
# курс за одиницю — `decimal` замість `double`, щоб не було похибок на копійках.

# CELL ********************

from pyspark.sql import functions as F

src = spark.table("lh_bronze.nbu.exchange_rates")

rates = src.select(
    F.to_date(F.trim("exchangedate"), "dd.MM.yyyy").alias("rate_date"),
    F.upper(F.trim("cc")).alias("currency_code"),
    F.col("rate_per_unit").cast("decimal(12, 6)").alias("rate_per_unit"),
    F.to_timestamp("_loaded_at").alias("_loaded_at"),
)

bad = rates.filter(
    F.col("rate_date").isNull()
    | F.col("rate_per_unit").isNull()
    | (F.col("rate_per_unit") <= 0)
    | F.col("currency_code").isNull()
).count()
print(f"Рядків: {rates.count()}, зіпсованих: {bad}")
assert bad == 0, f"Зіпсованих рядків: {bad}"
display(rates.orderBy("currency_code", "rate_date").limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Повнота
# Для кожної валюти: рівно один курс на кожен день між першою і останньою датою.

# CELL ********************

check = (rates.groupBy("currency_code")
    .agg(F.count("*").alias("rows"),
         F.countDistinct("rate_date").alias("days"),
         F.min("rate_date").alias("first"),
         F.max("rate_date").alias("last"))
    .withColumn("expected", F.datediff("last", "first") + 1))
display(check)

wrong = check.filter(
    (F.col("rows") != F.col("days")) | (F.col("days") != F.col("expected"))
).count()
assert wrong == 0, "Є дублікати дат або пропущені дні"

EXPECTED_CURRENCIES = {"USD", "PLN"}
got = {r.currency_code for r in check.select("currency_code").collect()}
assert got == EXPECTED_CURRENCIES, f"Валюти: {got}, очікувалось {EXPECTED_CURRENCIES}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Запис у Silver
# MERGE за ключем дата + валюта: нові дні додаються, змінений курс оновлюється. Рядки не видаляються — курси за минулі дні не змінюються, тому Silver накопичує історію, навіть якщо Bronze колись завантажить коротший період.

# CELL ********************

spark.sql("CREATE SCHEMA IF NOT EXISTS lh_silver.nbu")
spark.sql("""
CREATE TABLE IF NOT EXISTS lh_silver.nbu.exchange_rates (
    rate_date     DATE,
    currency_code STRING,
    rate_per_unit DECIMAL(12, 6),
    _loaded_at    TIMESTAMP
)""")

rates.createOrReplaceTempView("src_rates")
res = spark.sql("""
MERGE INTO lh_silver.nbu.exchange_rates t
USING src_rates s
ON t.rate_date = s.rate_date AND t.currency_code = s.currency_code
WHEN MATCHED AND NOT (t.rate_per_unit <=> s.rate_per_unit) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
display(res)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Перевірка
# Ключі в Silver унікальні; кожен ключ з Bronze є в Silver (Silver може бути більшим — він накопичує історію). Діапазон дат і курсів по валютах.

# CELL ********************

t = spark.table("lh_silver.nbu.exchange_rates")
rows = t.count()
keys = t.select("rate_date", "currency_code").distinct().count()
missing = (rates.select("rate_date", "currency_code")
           .join(t, ["rate_date", "currency_code"], "left_anti")
           .count())
assert rows == keys, f"Silver {rows} рядків, {keys} ключів"
assert missing == 0, f"{missing} ключів з Bronze немає в Silver"

display(t.groupBy("currency_code").agg(
    F.count("*").alias("rows"),
    F.min("rate_date").alias("first"), F.max("rate_date").alias("last"),
    F.min("rate_per_unit").alias("min_rate"), F.max("rate_per_unit").alias("max_rate")))
print("Перевірки пройдено")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

notebookutils.notebook.exit(f"ok: {rows} рядків у lh_silver.nbu.exchange_rates")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
