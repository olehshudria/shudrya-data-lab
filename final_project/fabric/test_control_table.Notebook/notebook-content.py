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

# # Тест таблиці керування
# 
# Перевірка двох критеріїв приймання без зміни pipeline `pl_bronze`:
# 1. **Вимкнена таблиця не завантажується:** 16 таблиць отримують `is_active = false`, і їхні `last_loaded_at` не змінюються.
# 2. **Нова таблиця з'являється:** рядок `shop.carriers` тимчасово перереєстровано з новою ціллю `shop.carriers_test`. Змінено лише таблицю керування.
# 
# Чому перереєстрація, а не дубль рядка: усі 17 таблиць ShopDB уже зареєстровані, а `log_table_load` шукає рядок журналу за `source_schema + source_table`. Дубль `carriers` зробив би ключ неоднозначним.
# 
# Порядок: клітинки 2–3 → pl_bronze → 5 (перевірка, скриншот 03) → 6–7 (повернення, скриншот 04).

# CELL ********************

T = "control.tables_to_load"
B = "control.tables_to_load_before_test"

before = spark.table(T)
assert before.count() == 17, "у таблиці керування має бути 17 рядків"
assert before.filter("NOT is_active").count() == 0, "до тесту всі таблиці активні"

spark.sql(f"CREATE OR REPLACE TABLE {B} AS SELECT * FROM {T}")   # копія для точного повернення
assert spark.table(B).count() == 17
print("стан до тесту: ок, копію збережено в", B)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql(f"UPDATE {T} SET is_active = false WHERE source_table <> 'carriers'")
spark.sql(f"DELETE FROM {T} WHERE source_table = 'carriers'")
spark.sql(f"""
    INSERT INTO {T} (source_schema, source_table, target_schema, target_table,
                     load_type, watermark_column, last_watermark, is_active,
                     last_loaded_at, last_rows)
    VALUES ('shop', 'carriers', 'shop', 'carriers_test',
            'full', NULL, NULL, true, NULL, NULL)
""")
spark.table(T).select("source_table", "target_table", "is_active").orderBy("source_table").show(30)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **▶ Тут вручну запустити pl_bronze, потім виконати клітинку 5**


# CELL ********************

from pyspark.sql import functions as F

ctl = spark.table(T).alias("c")
old = spark.table(B).alias("b")

# 1) нова таблиця завантажена й записана в журнал
new = ctl.filter("target_table = 'carriers_test'").first()
assert new["last_loaded_at"] is not None and new["last_rows"] == spark.table("shop.carriers_test").count()
assert spark.table("shop.carriers_test").count() == spark.table("shop.carriers").count()

# 2) вимкнені таблиці не завантажувались: журнал = копії «до»
cmp = (ctl.filter("NOT is_active")
          .join(old, "target_table")
          .select("target_table", F.col("c.last_loaded_at").alias("now"), F.col("b.last_loaded_at").alias("before")))
changed = cmp.filter(~F.col("now").eqNullSafe(F.col("before"))).count()
assert cmp.count() == 16 and changed == 0, f"змінились вимкнені таблиці: {changed}"

spark.table(T).select("target_table", "is_active", "last_loaded_at", "last_rows") \
     .orderBy(F.col("is_active").desc(), "target_table").show(30, truncate=False)
print(f"ок: carriers_test з'явилась ({new['last_rows']} рядків); {cmp.count()} вимкнених таблиць не оновлювались")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql(f"INSERT OVERWRITE {T} SELECT * FROM {B}")
diff = spark.table(T).exceptAll(spark.table(B)).count() + spark.table(B).exceptAll(spark.table(T)).count()
assert diff == 0, f"таблиця керування не збігається з копією: {diff}"

spark.sql("DROP TABLE IF EXISTS shop.carriers_test")
spark.sql(f"DROP TABLE IF EXISTS {B}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

after = spark.table(T)
assert after.count() == 17 and after.filter("NOT is_active").count() == 0
assert not spark.catalog.tableExists("shop.carriers_test")
after.select("target_table", "load_type", "is_active", "last_loaded_at", "last_rows", "last_watermark") \
     .orderBy("target_table").show(30, truncate=False)
print("ок: таблиця керування у вихідному стані (17 рядків, усі активні)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
