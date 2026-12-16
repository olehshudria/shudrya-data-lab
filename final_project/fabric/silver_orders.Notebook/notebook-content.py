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

# # silver_orders
# Чиста таблиця замовлень `lh_silver.shop.orders`: одна строка на `order_id`, явні типи, однаковий запис значень.
# 
# | Крок | Що відбувається |
# |---|---|
# | 1. Очищення | типи як у цільовій таблиці; коди й категорії без пробілів, в одному регістрі |
# | 2. Дедуплікація | з усіх версій замовлення в Bronze лишається одна — з найпізнішим `updated_at` (при рівності — з найпізнішим `_loaded_at`) |
# | 3. MERGE за `order_id` | нові додаються; змінені (новіший `updated_at` або той самий час, але інший зміст) оновлюються; незмінні не переписуються |
# 
# Повторний запуск з тими самими даними не змінює ні кількості рядків, ні вмісту.

# MARKDOWN ********************

# ## Імпорти
# `Window` — для вибору однієї версії замовлення; сесія в UTC, як у Bronze.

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
# Створюється один раз з явними типами (`IF NOT EXISTS` — повторний запуск нічого не змінює).
# Технічна колонка `_loaded_at` — коли рядок потрапив у Bronze; потрібна для вибору версії і для простежування.

# CELL ********************

spark.sql("CREATE SCHEMA IF NOT EXISTS lh_silver.shop")
spark.sql("""
    CREATE TABLE IF NOT EXISTS lh_silver.shop.orders (
        order_id            BIGINT    NOT NULL,
        customer_id         BIGINT    NOT NULL,
        country_code        STRING,
        created_at          TIMESTAMP,
        status              STRING,
        updated_at          TIMESTAMP,
        total_amount        DECIMAL(12, 2),
        payment_method      STRING,
        installments_count  INT,
        delivery_type       STRING,
        carrier_id          INT,
        pickup_point_id     INT,
        address_id          BIGINT,
        _loaded_at          TIMESTAMP
    )
    USING DELTA
    COMMENT 'Silver: замовлення, одна строка на order_id'
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Очищення
# Читаємо всі версії з Bronze і приводимо до типів цільової таблиці. Коди країн — ВЕЛИКИМИ, категорії (`status`, `payment_method`, `delivery_type`) — малими; `clean_str` прибирає пробіли по краях і перетворює порожній рядок на `NULL`, щоб «немає значення» скрізь виглядало однаково.

# CELL ********************

def clean_str(col_name):
    """Обрізає пробіли; порожній рядок → NULL."""
    trimmed = F.trim(F.col(col_name))
    return F.when(trimmed == '', None).otherwise(trimmed)

src = spark.table("lh_bronze.shop.orders")

clean = src.select(
    F.col("order_id").cast("bigint").alias("order_id"),
    F.col("customer_id").cast("bigint").alias("customer_id"),
    F.upper(clean_str("country_code")).alias("country_code"),
    F.col("created_at").cast("timestamp").alias("created_at"),
    F.lower(clean_str("status")).alias("status"),
    F.col("updated_at").cast("timestamp").alias("updated_at"),
    F.col("total_amount").cast("decimal(12, 2)").alias("total_amount"),
    F.lower(clean_str("payment_method")).alias("payment_method"),
    F.col("installments_count").cast("int").alias("installments_count"),
    F.lower(clean_str("delivery_type")).alias("delivery_type"),
    F.col("carrier_id").cast("int").alias("carrier_id"),
    F.col("pickup_point_id").cast("int").alias("pickup_point_id"),
    F.col("address_id").cast("bigint").alias("address_id"),
    F.to_timestamp("_loaded_at").alias("_loaded_at"),
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Дедуплікація
# Одне замовлення може лежати в Bronze кілька разів: нова версія після зміни (інший `updated_at`) або повтор того самого рядка після перезапуску (той самий `updated_at`, інший `_loaded_at`). Для кожного `order_id` нумеруємо версії від найсвіжішої і лишаємо першу.
# `row_number`, а не `rank`: при повній рівності `rank` дав би обом рядкам 1 — і дубль пройшов би далі.
# Без цього кроку MERGE впаде: дві строки джерела з одним ключем.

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

check_required(clean, ["order_id", "customer_id", "updated_at"])

w = (Window.partitionBy("order_id")
           .orderBy(F.col("updated_at").desc(), F.col("_loaded_at").desc()))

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

# ## 3. MERGE за order_id
# - немає в Silver → вставити;
# - є, і в джерелі `updated_at` новіший → оновити;
# - є, `updated_at` той самий, але зміст інший (змінилися правила очищення) → оновити;
# - є, і нічого не змінилося → не чіпати: рядок не переписується, нова версія Delta не створює змін вмісту.
# 
# `_loaded_at` у порівнянні не бере участі: повторне завантаження того самого рядка — не зміна.

# CELL ********************

latest.createOrReplaceTempView("src_orders")

KEY = "order_id"
compare = [c for c in latest.columns if c not in (KEY, "_loaded_at")]
changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in compare)

result = spark.sql(f"""
    MERGE INTO lh_silver.shop.orders AS t
    USING src_orders AS s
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
# Строк = унікальних `order_id` (дублікатів немає) і = унікальних ключів Bronze (нічого не загубилось); порожніх рядків замість `NULL` немає; розподіл статусів; сума — для порівняння між запусками.

# CELL ********************

t = spark.table("lh_silver.shop.orders")
rows = t.count()
keys = t.select("order_id").distinct().count()
total = t.agg(F.sum("total_amount")).first()[0]
bad_loaded = t.filter(F.col("_loaded_at").isNull()).count()

blank = t.filter(
    (F.col("country_code") == "") | (F.col("status") == "") |
    (F.col("payment_method") == "") | (F.col("delivery_type") == "")
).count()

print(f"рядків: {rows}, унікальних order_id: {keys}, сума total_amount: {total}, _loaded_at = NULL: {bad_loaded}, порожніх рядків: {blank}")
display(t.groupBy("status").count().orderBy("status"))

assert rows == keys, "У Silver є дублікати order_id"
assert bad_loaded == 0, "_loaded_at не розпізнано як час"

assert rows == expected, f"У Silver {rows} рядків, а унікальних ключів у Bronze {expected}"
assert blank == 0, "Залишились порожні рядки замість NULL"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

notebookutils.notebook.exit(f"ok: {rows} рядків у lh_silver.shop.orders")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
