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

# # silver_customers
# Чиста таблиця клієнтів `lh_silver.shop.customers`: одна строка на `customer_id`, явні типи, однаковий запис значень.
# 
# | Крок | Що відбувається |
# |---|---|
# | 1. Очищення | типи як у цільовій таблиці; порожні рядки → `NULL`; код країни ВЕЛИКИМИ, email малими; імена й телефон — лише без пробілів по краях; дата народження — `DATE` |
# | 2. Дедуплікація | з усіх версій клієнта в Bronze лишається одна — з найпізнішим `updated_at` (при рівності — з найпізнішим `_loaded_at`) |
# | 3. MERGE за `customer_id` | нові додаються; змінені (новіший `updated_at` або той самий час, але інший зміст) оновлюються; незмінні не переписуються |
# 
# Повторний запуск з тими самими даними не змінює ні кількості рядків, ні вмісту.

# MARKDOWN ********************

# ## Імпорти

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window
spark.conf.set("spark.sql.session.timeZone", "UTC")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Цільова таблиця
# Створюється один раз з явними типами. `birth_date` — `DATE`: дата народження — це день, а не момент часу.

# CELL ********************

spark.sql("CREATE SCHEMA IF NOT EXISTS lh_silver.shop")
spark.sql("""
    CREATE TABLE IF NOT EXISTS lh_silver.shop.customers (
        customer_id    BIGINT    NOT NULL,
        country_code   STRING,
        first_name     STRING,
        last_name      STRING,
        phone          STRING,
        email          STRING,
        birth_date     DATE,
        registered_at  TIMESTAMP,
        updated_at     TIMESTAMP,
        _loaded_at     TIMESTAMP
    )
    USING DELTA
    COMMENT 'Silver: клієнти, одна строка на customer_id'
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Очищення
# `clean_str` прибирає пробіли по краях і перетворює порожній рядок на `NULL` — щоб «немає значення» скрізь виглядало однаково.
# Email — малими (регістр в адресі не має значення); імена — без зміни регістру (регістр в імені значущий).

# CELL ********************

def clean_str(col_name):
    """Обрізає пробіли; порожній рядок → NULL."""
    trimmed = F.trim(F.col(col_name))
    return F.when(trimmed == '', None).otherwise(trimmed)

src = spark.table("lh_bronze.shop.customers")

clean = src.select(
    F.col("customer_id").cast("bigint").alias("customer_id"),
    F.upper(clean_str("country_code")).alias("country_code"),
    clean_str("first_name").alias("first_name"),
    clean_str("last_name").alias("last_name"),
    clean_str("phone").alias("phone"),
    F.lower(clean_str("email")).alias("email"),
    F.to_date("birth_date").alias("birth_date"),
    F.col("registered_at").cast("timestamp").alias("registered_at"),
    F.col("updated_at").cast("timestamp").alias("updated_at"),
    F.to_timestamp("_loaded_at").alias("_loaded_at"),
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Дедуплікація
# Для кожного `customer_id` лишається найсвіжіша версія; при повній рівності `updated_at` — та, що пізніше потрапила в Bronze.

# CELL ********************

def check_required(df, cols):
    """Падає, якщо в обов'язкових колонках є NULL.

    NULL у ключі чи часі версії означає зламане джерело або невдале
    приведення типу (при вимкненому ANSI cast мовчки дає NULL).
    Один прохід по даних: для кожної колонки сумуємо ознаку «NULL» (1/0).
    """
    counts = df.select(
        [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in cols]
    ).first().asDict()
    bad = {c: n for c, n in counts.items() if n > 0}
    if bad:
        raise ValueError(f"NULL в обов'язкових колонках: {bad}")

check_required(clean, ["customer_id", "updated_at"])

w = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc(), F.col("_loaded_at").desc())

latest = (clean
          .withColumn("rn", F.row_number().over(w))
          .filter("rn = 1")
          .drop("rn")
          .persist())

expected = latest.count()
if expected == 0:
    raise ValueError("Bronze порожня — MERGE не запускаємо")
print(f"Bronze: {src.count()} рядків → після дедуплікації: {expected}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. MERGE за customer_id
# - немає в Silver → вставити;
# - є, і в джерелі `updated_at` новіший → оновити;
# - є, `updated_at` той самий, але зміст інший (змінилися правила очищення) → оновити;
# - є, і нічого не змінилося → не чіпати: рядок не переписується, нова версія Delta не створює змін вмісту.
# 
# `_loaded_at` у порівнянні не бере участі: повторне завантаження того самого рядка — не зміна.

# CELL ********************

latest.createOrReplaceTempView("src_customers")

KEY = "customer_id"
compare = [c for c in latest.columns if c not in (KEY, "_loaded_at")]
changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in compare)

result = spark.sql(f"""
    MERGE INTO lh_silver.shop.customers AS t
    USING src_customers AS s
    ON t.{KEY} = s.{KEY}
    WHEN MATCHED AND (
        s.updated_at > t.updated_at
        OR (s.updated_at == t.updated_at AND ({changed}))
    ) THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
display(result)
latest.unpersist()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Перевірка
# Строк = унікальних `customer_id` (дублікатів немає) і = унікальних ключів Bronze (нічого не загубилось); порожніх рядків замість `NULL` немає; розподіл за країнами.

# CELL ********************

t = spark.table("lh_silver.shop.customers")
rows = t.count()
keys = t.select("customer_id").distinct().count()
blank = t.filter(
    (F.col("email") == "") | (F.col("phone") == "") |
    (F.col("first_name") == "") | (F.col("last_name") == "")
).count()
no_email = t.filter(F.col("email").isNull()).count()

print(f"рядків: {rows}, унікальних customer_id: {keys}, порожніх рядків: {blank}, без email: {no_email}")
display(t.groupBy("country_code").count().orderBy("country_code"))

assert rows == keys, "У Silver є дублікати customer_id"
assert blank == 0, "Залишились порожні рядки замість NULL"
assert rows == expected, f"У Silver {rows} рядків, а унікальних ключів у Bronze {expected}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

notebookutils.notebook.exit(f"ok: {rows} рядків у lh_silver.shop.customers")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
