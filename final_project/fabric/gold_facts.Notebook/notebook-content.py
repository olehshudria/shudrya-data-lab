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

# # gold_facts
# 
# Факти зірки в lh_gold.dbo.
# 
# - **fact_sales** — один рядок на товар у замовленні. Дата — локальна, за часовим поясом країни замовлення; той самий день використовується для курсу НБУ. Факт зберігає замовлення в усіх статусах: що вважати виручкою, визначають міри моделі.
# - **fact_payments** — один рядок на платіжну операцію (оплата, повернення, невдала спроба). Дата й курс — на локальну дату платежу. `net_amount` має знак: оплата +, повернення −, невдала спроба 0.
# 
# Суми — у валюті країни і в USD. Ключі вимірів без пари отримують −1.

# MARKDOWN ********************

# ## Імпорти

# CELL ********************

from pyspark.sql import functions as F
spark.conf.set("spark.sql.session.timeZone", "UTC")

S = "lh_silver.shop"
G = "lh_gold.dbo"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Основа: рядки замовлень
# Рядок замовлення + замовлення + країна (валюта, часовий пояс) + місто доставки (кур'єр — адреса замовлення, самовивіз — точка видачі).

# CELL ********************

o  = spark.table(f"{S}.orders").alias("o")
oi = spark.table(f"{S}.order_items").alias("oi")
co = spark.table(f"{S}.countries").alias("co")
ca = spark.table(f"{S}.customer_addresses").alias("ca")
pp = spark.table(f"{S}.pickup_points").alias("pp")

base = (oi
    .join(o,  F.col("oi.order_id")        == F.col("o.order_id"),      "inner")
    .join(co, F.col("o.country_code")     == F.col("co.country_code"), "left")
    .join(ca, F.col("o.address_id")       == F.col("ca.address_id"),   "left")
    .join(pp, F.col("o.pickup_point_id")  == F.col("pp.point_id"),     "left")
    .select(
        F.col("oi.order_id"),
        F.col("oi.product_id"),
        F.col("o.customer_id"),
        F.col("o.carrier_id"),
        F.col("o.status"),
        F.col("o.payment_method"),
        F.col("o.installments_count"),
        F.col("o.delivery_type"),
        F.coalesce(F.col("ca.city_id"), F.col("pp.city_id")).alias("city_id"),
        F.to_date(F.from_utc_timestamp("o.created_at", F.col("co.timezone"))).alias("order_date"),
        F.col("co.currency_code"),
        F.col("oi.quantity"),
        F.col("oi.unit_price"),
        F.col("oi.vat_rate"),
        (F.col("oi.quantity") * F.col("oi.unit_price")).alias("line_amount"),
    ))

print("рядків:", base.count(), "| без дати:", base.filter(F.col("order_date").isNull()).count(),
      "| без міста:", base.filter(F.col("city_id").isNull()).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Курси НБУ і суми в USD
# Курс валюти до гривні і курс USD до гривні — на локальну дату замовлення. Для гривні курс = 1. сума_USD = сума × курс_валюти / курс_USD. Курси зберігаються у факті, щоб будь-яке замовлення можна було перерахувати вручну. Рядок без курсу — помилка.

# CELL ********************

r = spark.table("lh_silver.nbu.exchange_rates")

cur = r.select(F.col("rate_date").alias("cur_date"),
               F.col("currency_code").alias("cur_code"),
               F.col("rate_per_unit").alias("fx_rate_uah"))
usd = (r.filter(F.col("currency_code") == "USD")
        .select(F.col("rate_date").alias("usd_date"),
                F.col("rate_per_unit").alias("usd_rate_uah")))

sales = (base
    .join(cur, (F.col("order_date") == F.col("cur_date")) & (F.col("currency_code") == F.col("cur_code")), "left")
    .join(usd, F.col("order_date") == F.col("usd_date"), "left")
    .withColumn("fx_rate_uah",
                F.when(F.col("currency_code") == "UAH", F.lit(1)).otherwise(F.col("fx_rate_uah")))
    .withColumn("line_amount_usd",
                (F.col("line_amount") * F.col("fx_rate_uah") / F.col("usd_rate_uah")).cast("decimal(18,6)"))
    .drop("cur_date", "cur_code", "usd_date"))

no_rate = sales.filter(F.col("line_amount_usd").isNull()).count()
print("рядків без курсу:", no_rate)
assert no_rate == 0, f"{no_rate} рядків без курсу НБУ"

sales.groupBy("currency_code").agg(
    F.count("*").alias("рядків"),
    F.sum("line_amount").alias("сума_у_валюті"),
    F.sum("line_amount_usd").alias("сума_USD"),
    F.min("fx_rate_uah"), F.max("fx_rate_uah"),
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Ключі вимірів
# lookup додає сурогатний ключ виміру за бізнес-ключем (порівняння null-safe). Рядок без пари отримує −1 і не зникає. Ключ дати рахується з локальної дати замовлення, без join. Ключ покупця шукається в одному місці.

# CELL ********************

def lookup(df, dim, on, key):
    """Додає сурогатний ключ виміру за бізнес-ключем.

    on — словник {колонка_факту: колонка_виміру}; порівняння null-safe.
    Рядок без пари отримує key = -1 (рядок «невідомий» виміру), а не зникає.
    """
    d = (spark.table(f"{G}.{dim}")
         .filter(F.col(key) != -1)
         .select(key, *[F.col(c).alias(f"_d_{c}") for c in on.values()]))
    cond = [F.col(f).eqNullSafe(F.col(f"_d_{c}")) for f, c in on.items()]
    out = df.join(d, cond, "left").drop(*[f"_d_{c}" for c in on.values()])
    return out.withColumn(key, F.coalesce(F.col(key), F.lit(-1).cast("bigint")))


PROFILE = ["payment_method", "installments_count", "delivery_type"]
KEYS = ["customer_key", "product_key", "geography_key", "carrier_key", "order_profile_key"]

f = sales.withColumn("date_key", F.date_format("order_date", "yyyyMMdd").cast("int"))
f = lookup(f, "dim_customer",      {"customer_id": "customer_id"}, "customer_key")
f = lookup(f, "dim_product",       {"product_id": "product_id"},   "product_key")
f = lookup(f, "dim_geography",     {"city_id": "city_id"},         "geography_key")
f = lookup(f, "dim_carrier",       {"carrier_id": "carrier_id"},   "carrier_key")
f = lookup(f, "dim_order_profile", {c: c for c in PROFILE},        "order_profile_key")

fact = f.select(
    "order_id", "product_id",
    "date_key", *KEYS,
    "status", "currency_code",
    "quantity", "unit_price", "vat_rate", "line_amount",
    "fx_rate_uah", "usd_rate_uah", "line_amount_usd",
).persist()

print("рядків:", fact.count())
fact.select([F.sum((F.col(k) == -1).cast("int")).alias(k) for k in KEYS]).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## MERGE у fact_sales
# Ключ рядка — order_id + product_id. Факт синхронізується із Silver одним MERGE: нові рядки додаються, змінені оновлюються, рядки, яких більше немає в Silver, видаляються (Silver теж видаляє рядки, зниклі з джерела, тож Gold повторює його поведінку). Запобіжник: якщо MERGE видалив би більше ніж 5 % факту (мінімум 10 рядків), ноутбук зупиняється до запису — так неповне завантаження Silver не зітре факт.

# CELL ********************

DELETE_LIMIT_SHARE = 0.05   # частка факту, яку дозволено видалити за один запуск
DELETE_LIMIT_MIN = 10       # стільки рядків можна видалити завжди


def merge_fact(df, table, keys, view):
    """Синхронізує факт із DataFrame одним MERGE: новий ключ → INSERT,
    змінилась колонка → UPDATE, ключа більше немає в джерелі → DELETE.
    Перед MERGE перевіряє, що видалень не більше ліміту. Повертає (вставлено, оновлено, видалено)."""
    if not spark.catalog.tableExists(table):
        cols = ", ".join(f"{fld.name} {fld.dataType.simpleString()}" for fld in df.schema)
        spark.sql(f"CREATE TABLE {table} ({cols}) USING DELTA")
    else:
        tgt = spark.table(table)
        tgt_rows = tgt.count()
        to_delete = (tgt.select(*keys)
                        .join(df.select(*keys), keys, "left_anti")
                        .count())
        limit = max(tgt_rows * DELETE_LIMIT_SHARE, DELETE_LIMIT_MIN)
        assert to_delete <= limit, (f"{table}: MERGE видалив би {to_delete} з {tgt_rows} рядків "
                                    f"(ліміт {limit:.0f}) — перевірте Silver")

    df.createOrReplaceTempView(view)
    on      = " AND ".join(f"t.{c} = s.{c}" for c in keys)
    compare = [c for c in df.columns if c not in keys]
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in compare)

    m = spark.sql(f"""
        MERGE INTO {table} AS t
        USING {view} AS s
        ON {on}
        WHEN MATCHED AND ({changed}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE THEN DELETE
    """).first()
    return m["num_inserted_rows"], m["num_updated_rows"], m["num_deleted_rows"]


T  = f"{G}.fact_sales"
BK = ["order_id", "product_id"]
res_sales = merge_fact(fact, T, BK, "src_sales")
print("fact_sales (вставлено, оновлено, видалено):", res_sales)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Перевірка
# Рядків стільки ж, скільки рядків замовлень у Silver, ключ рядка унікальний; сума у валюті дорівнює сумі замовлень; кожен date_key є в dim_date; ключів −1 немає.

# CELL ********************

t = spark.table(T)
rows       = t.count()
src_rows   = spark.table(f"{S}.order_items").count()
uniq       = t.select(*BK).distinct().count()
amount     = t.agg(F.sum("line_amount")).first()[0]
src_amount = spark.table(f"{S}.orders").agg(F.sum("total_amount")).first()[0]
no_date    = t.join(spark.table(f"{G}.dim_date"), "date_key", "left_anti").count()
unknown    = {k: t.filter(F.col(k) == -1).count() for k in KEYS}

fact.unpersist()

print(f"рядків {rows} (Silver {src_rows}), унікальних {uniq}")
print(f"сума {amount} (Silver {src_amount}), date_key поза dim_date: {no_date}")
print("ключів -1:", unknown)

assert rows == src_rows == uniq, "кількість рядків або дублікати"
assert amount == src_amount, "сума не збігається з замовленнями"
assert no_date == 0, "дата поза календарем"
assert all(v == 0 for v in unknown.values()), f"рядки без пари у вимірах: {unknown}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## fact_payments: основа, курси, ключі
# 
# Платіж + атрибути його замовлення (покупець, профіль, місто доставки, країна). Дата платежу — локальна, за часовим поясом країни; на неї ж береться курс НБУ. Повернення в джерелі мають додатну суму, тому знак ставимо самі в `net_amount`.
# Таблиця payments не містить валюти: вважаємо, що платіж — у валюті країни замовлення (`co.currency_code`).

# CELL ********************

pm = spark.table(f"{S}.payments").alias("pm")

pay_base = (pm
    .join(o,  F.col("pm.order_id")       == F.col("o.order_id"),      "inner")
    .join(co, F.col("o.country_code")    == F.col("co.country_code"), "left")
    .join(ca, F.col("o.address_id")      == F.col("ca.address_id"),   "left")
    .join(pp, F.col("o.pickup_point_id") == F.col("pp.point_id"),     "left")
    .select(
        F.col("pm.payment_id"),
        F.col("pm.order_id"),
        F.col("pm.installment_no"),
        F.col("pm.payment_type"),
        F.col("pm.method"),
        F.col("pm.status"),
        F.col("pm.amount"),
        F.col("o.customer_id"),
        F.col("o.payment_method"),
        F.col("o.installments_count"),
        F.col("o.delivery_type"),
        F.coalesce(F.col("ca.city_id"), F.col("pp.city_id")).alias("city_id"),
        F.to_date(F.from_utc_timestamp("pm.created_at", F.col("co.timezone"))).alias("pay_date"),
        F.col("co.currency_code"),
    )
    .withColumn("net_amount",
        F.when((F.col("payment_type") == "payment") & (F.col("status") == "succeeded"), F.col("amount"))
         .when((F.col("payment_type") == "refund")  & (F.col("status") == "succeeded"), -F.col("amount"))
         .otherwise(F.lit(0))
         .cast("decimal(12,2)")))

def to_usd(c):
    """Сума колонки c у USD: валюта → гривня → долар, курси на дату рядка."""
    return (F.col(c) * F.col("fx_rate_uah") / F.col("usd_rate_uah")).cast("decimal(18,6)")

pay = (pay_base
    .join(cur, (F.col("pay_date") == F.col("cur_date")) & (F.col("currency_code") == F.col("cur_code")), "left")
    .join(usd, F.col("pay_date") == F.col("usd_date"), "left")
    .withColumn("fx_rate_uah",
                F.when(F.col("currency_code") == "UAH", F.lit(1)).otherwise(F.col("fx_rate_uah")))
    .withColumn("amount_usd",     to_usd("amount"))
    .withColumn("net_amount_usd", to_usd("net_amount"))
    .drop("cur_date", "cur_code", "usd_date"))

no_rate = pay.filter(F.col("amount_usd").isNull()).count()
assert no_rate == 0, f"{no_rate} платежів без курсу НБУ"

PKEYS = ["customer_key", "geography_key", "order_profile_key"]

f = pay.withColumn("date_key", F.date_format("pay_date", "yyyyMMdd").cast("int"))
f = lookup(f, "dim_customer",      {"customer_id": "customer_id"}, "customer_key")
f = lookup(f, "dim_geography",     {"city_id": "city_id"},         "geography_key")
f = lookup(f, "dim_order_profile", {c: c for c in PROFILE},        "order_profile_key")

fact_p = f.select(
    "payment_id", "order_id", "installment_no",
    "date_key", *PKEYS,
    "payment_type", "method", "status", "currency_code",
    "amount", "net_amount",
    "fx_rate_uah", "usd_rate_uah", "amount_usd", "net_amount_usd",
).persist()

print("рядків:", fact_p.count())
fact_p.select([F.sum((F.col(k) == -1).cast("int")).alias(k) for k in PKEYS]).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## MERGE у fact_payments
# 
# Ключ рядка — payment_id. Та сама функція `merge_fact`, що й для продажів: нові платежі додаються, змінені (наприклад, статус) оновлюються, зниклі із Silver видаляються.

# CELL ********************

TP  = f"{G}.fact_payments"
BKP = ["payment_id"]
res_pay = merge_fact(fact_p, TP, BKP, "src_payments")
print("fact_payments (вставлено, оновлено, видалено):", res_pay)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Перевірка fact_payments
# 
# Рядків стільки ж, скільки платежів у Silver, ключ унікальний; суми `amount` і `net_amount` дорівнюють розрахованим із Silver; кожен date_key є в dim_date; ключів −1 немає.

# CELL ********************

tp = spark.table(TP)
src = spark.table(f"{S}.payments")

rows     = tp.count()
src_rows = src.count()
uniq     = tp.select(*BKP).distinct().count()

amount     = tp.agg(F.sum("amount")).first()[0]
src_amount = src.agg(F.sum("amount")).first()[0]
net        = tp.agg(F.sum("net_amount")).first()[0]
src_net    = (src.filter(F.col("status") == "succeeded")
                 .agg(F.sum(F.when(F.col("payment_type") == "refund", -F.col("amount"))
                             .otherwise(F.col("amount")))).first()[0])

no_date = tp.join(spark.table(f"{G}.dim_date"), "date_key", "left_anti").count()
unknown = {k: tp.filter(F.col(k) == -1).count() for k in PKEYS}

fact_p.unpersist()

print(f"рядків {rows} (Silver {src_rows}), унікальних {uniq}")
print(f"amount {amount} (Silver {src_amount}), net_amount {net} (Silver {src_net})")
print(f"date_key поза dim_date: {no_date}, ключі −1: {unknown}")

tp.groupBy("payment_type", "status").agg(
    F.count("*").alias("рядків"),
    F.sum("amount").alias("amount"),
    F.sum("net_amount").alias("net_amount"),
    F.sum("net_amount_usd").alias("net_USD"),
).orderBy("payment_type", "status").show(truncate=False)

assert rows == src_rows == uniq, "кількість рядків або дублікати"
assert amount == src_amount, "amount не збігається з Silver"
assert net == src_net, "net_amount не збігається з Silver"
assert no_date == 0, "дата поза календарем"
assert all(v == 0 for v in unknown.values()), f"рядки без пари у вимірах: {unknown}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Результат для pipeline
# Ноутбук повертає кількість вставлених / оновлених / видалених рядків для кожного факту. Це значення видно в моніторингу pipeline. Клітинка має бути останньою: `exit` зупиняє виконання.

# CELL ********************

notebookutils.notebook.exit(
    f"fact_sales +{res_sales[0]} ~{res_sales[1]} -{res_sales[2]}; "
    f"fact_payments +{res_pay[0]} ~{res_pay[1]} -{res_pay[2]}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
