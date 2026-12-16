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

# # gold_dims
# 
# Малі виміри зірки в `lh_gold.dbo`: `dim_geography`, `dim_carrier`, `dim_order_profile`, `dim_product`, `dim_customer`.
# 
# Усі будуються однією функцією `merge_dim`:
# 
# | Крок | Що відбудеться |
# |---|---|
# | 1. Таблиця | створюється з типами джерела + сурогатний ключ `BIGINT` |
# | 2. Рядок `-1` | «невідомий» член виміру — один раз; на нього посилаються факти без пари |
# | 3. Відомі рядки | знаходять свій уже призначений ключ за бізнес-ключем |
# | 4. Нові рядки | отримують наступні номери після максимального — старі ключі не змінюються |
# | 5. MERGE за ключем | змінені атрибути оновлюються, нові рядки додаються; зниклі з джерела **лишаються** (на них можуть посилатися факти) |

# MARKDOWN ********************

# ## Імпорти

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window
spark.conf.set("spark.sql.session.timeZone", "UTC")

S = "lh_silver.shop"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Функція `merge_dim`
# Бізнес-ключ може містити `NULL` (наприклад, кількість платежів розстрочки), тому пошук наявного ключа — null-safe: `NULL` дорівнює `NULL`.

# CELL ********************

def merge_dim(table, src, bk, key):
    """Оновлює вимір через MERGE зі стабільними сурогатними ключами.

    Ключ призначається один раз, коли бізнес-ключ уперше з'являється:
    новим рядкам — max(key) + 1, 2, 3…; наявні ключі не змінюються.
    Рядок key = -1 — «невідомий» член для фактів без пари.
    Рядки, що зникли з джерела, лишаються: на них можуть посилатися факти.
    Повертає (вставлено, оновлено).
    """
    target = f"lh_gold.dbo.{table}"

    dup = src.groupBy(*bk).count().filter(F.col("count") > 1).count()
    if dup:
        raise ValueError(f"{table}: {dup} бізнес-ключів повторюються в джерелі")

    # 1. Таблиця: сурогатний ключ + колонки джерела з їхніми типами
    if not spark.catalog.tableExists(target):
        cols = ", ".join(f"{f.name} {f.dataType.simpleString()}" for f in src.schema)
        spark.sql(f"CREATE TABLE {target} ({key} BIGINT NOT NULL, {cols}) USING DELTA")

    # 2. Рядок -1 (один раз): текстові колонки — 'Unknown', решта — NULL
    if spark.table(target).filter(F.col(key) == -1).count() == 0:
        unknown = spark.range(1).select(
            F.lit(-1).cast("bigint").alias(key),
            *[(F.lit("Unknown") if f.dataType.simpleString() == "string" else F.lit(None))
              .cast(f.dataType).alias(f.name) for f in src.schema],
        )
        unknown.write.format("delta").mode("append").saveAsTable(target)

    # 3. Відомим рядкам — їхній ключ, новим — NULL
    existing = spark.table(target).filter(F.col(key) != -1).select(key, *bk)
    cond = [src[c].eqNullSafe(existing[c]) for c in bk]
    staged = src.join(existing, cond, "left").select(src["*"], existing[key])

    # 4. Новим — наступні номери після максимального
    start = max(spark.table(target).agg(F.max(key)).first()[0], 0)
    w = Window.orderBy(*bk)
    new = (staged.filter(F.col(key).isNull())
                 .withColumn(key, (F.row_number().over(w) + start).cast("bigint")))
    staged = staged.filter(F.col(key).isNotNull()).unionByName(new)

    # 5. MERGE за сурогатним ключем
    staged.createOrReplaceTempView("src_dim")
    compare = [c for c in src.columns if c not in bk]
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in compare) or "false"
    m = spark.sql(f"""
        MERGE INTO {target} AS t
        USING src_dim AS s
        ON t.{key} = s.{key}
        WHEN MATCHED AND ({changed}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).first()
    return m["num_inserted_rows"], m["num_updated_rows"]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## dim_geography — місто
# Місто → регіон → країна. Валюта й часовий пояс — з довідника країн, а не з коду: нова країна не вимагатиме змін у ноутбуках. Місто без регіону чи країни — помилка.

# CELL ********************

geo = (spark.table(f"{S}.cities").alias("ci")
       .join(spark.table(f"{S}.regions").alias("r"), F.col("ci.region_id") == F.col("r.region_id"), "left")
       .join(spark.table(f"{S}.countries").alias("co"), F.col("r.country_code") == F.col("co.country_code"), "left")
       .select(
           F.col("ci.city_id"),
           F.col("ci.name").alias("city_name"),
           F.col("r.name").alias("region_name"),
           F.col("co.country_code"),
           F.col("co.name").alias("country_name"),
           F.col("co.currency_code"),
           F.col("co.timezone"),
       ))

lost = geo.filter(F.col("country_code").isNull()).count()
assert lost == 0, f"{lost} міст без регіону або країни"
print("dim_geography (вставлено, оновлено):", merge_dim("dim_geography", geo, ["city_id"], "geography_key"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## dim_carrier — перевізник

# CELL ********************

carriers = spark.table(f"{S}.carriers").select("carrier_id", F.col("name").alias("carrier_name"))
print("dim_carrier (вставлено, оновлено):", merge_dim("dim_carrier", carriers, ["carrier_id"], "carrier_key"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## dim_order_profile — комбінація ознак замовлення
# Усі три колонки разом — бізнес-ключ, атрибутів поза ним немає (тому рядки лише додаються). Дивимось, які комбінації реально трапляються.

# CELL ********************

PROFILE = ["payment_method", "installments_count", "delivery_type"]
profile = spark.table(f"{S}.orders").select(*PROFILE).distinct()

display(profile.orderBy(*PROFILE))
print("dim_order_profile (вставлено, оновлено):", merge_dim("dim_order_profile", profile, PROFILE, "order_profile_key"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## dim_product — товар
# Товар + бренд + три рівні категорій. Дерево категорій нерівне (листки на 3-му або 4-му рівні), тому рівні беремо зі шляху від кореня: department_name — напрям (рівень 2), category_group_name — група (рівень 3; для листка на 3-му рівні — він сам), category_name — категорія товару. Глибина понад 4 рівні — помилка.

# CELL ********************

c = spark.table(f"{S}.categories")

cat_path = (c.alias("c")
    .join(c.alias("p1"), F.col("c.parent_id")  == F.col("p1.category_id"), "left")
    .join(c.alias("p2"), F.col("p1.parent_id") == F.col("p2.category_id"), "left")
    .join(c.alias("p3"), F.col("p2.parent_id") == F.col("p3.category_id"), "left")
    .select(
        F.col("c.category_id"),
        F.col("c.name").alias("category_name"),
        F.col("p3.parent_id").alias("too_deep"),
        F.array_compact(F.array("p3.name", "p2.name", "p1.name", "c.name")).alias("path"),
    ))

deep = cat_path.filter(F.col("too_deep").isNotNull()).count()
assert deep == 0, f"{deep} категорій глибше 4 рівнів"

cat_path = cat_path.select(
    "category_id", "category_name",
    F.col("path").getItem(1).alias("department_name"),
    F.coalesce(F.col("path").getItem(2), F.col("category_name")).alias("category_group_name"),
)

p = spark.table(f"{S}.products").alias("p")
b = spark.table(f"{S}.brands").alias("b")

product = (p.join(b, F.col("p.brand_id") == F.col("b.brand_id"), "left")
            .join(cat_path.alias("k"), F.col("p.category_id") == F.col("k.category_id"), "left")
            .select(
                F.col("p.product_id"),
                F.col("p.sku"),
                F.col("p.name").alias("product_name"),
                F.col("b.name").alias("brand_name"),
                F.col("k.department_name"),
                F.col("k.category_group_name"),
                F.col("k.category_name"),
            ))

display(product.groupBy("department_name", "category_group_name").count().orderBy("department_name", F.desc("count")))
print("dim_product (вставлено, оновлено):", merge_dim("dim_product", product, ["product_id"], "product_key"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## dim_customer — покупець
# Країна — з довідника країн. Місто й регіон — останньої доставки покупця: для кур'єра — адреса, вказана в замовленні, для самовивозу — місто точки видачі; last_delivery_type показує, який це був спосіб. Адреса за замовчуванням не підходить: вона є лише в покупців, які хоч раз замовляли кур'єром, і може відрізнятися від адреси конкретного замовлення. Якщо в покупця кілька замовлень з однаковим часом, береться більший номер замовлення — так результат однаковий при кожному запуску. Телефон, email та ім'я в Gold не потрапляють: аналітиці вони не потрібні. Зберігається рік народження, а не вік. Дата реєстрації — локальна, за часовим поясом країни. Зміна атрибутів перезаписує рядок (SCD 1).

# CELL ********************

cust = spark.table(f"{S}.customers").alias("cu")
co   = spark.table(f"{S}.countries").alias("co")
geo  = spark.table("lh_gold.dbo.dim_geography").filter(F.col("geography_key") != -1).alias("g")

# місто доставки кожного замовлення: кур'єр — адреса замовлення, самовивіз — точка видачі
o  = spark.table(f"{S}.orders").alias("o")
ca = spark.table(f"{S}.customer_addresses").alias("ca")
pp = spark.table(f"{S}.pickup_points").alias("pp")

deliv = (o
    .join(ca, F.col("o.address_id")      == F.col("ca.address_id"), "left")
    .join(pp, F.col("o.pickup_point_id") == F.col("pp.point_id"),   "left")
    .select(
        F.col("o.customer_id"),
        F.col("o.order_id"),
        F.col("o.created_at"),
        F.col("o.delivery_type"),
        F.coalesce(F.col("ca.city_id"), F.col("pp.city_id")).alias("city_id"),
    ))

no_city = deliv.filter(F.col("city_id").isNull()).count()
print("замовлень без міста доставки:", no_city)

# останнє замовлення покупця; order_id — щоб за однакового часу вибір був завжди той самий
w = Window.partitionBy("customer_id").orderBy(F.col("created_at").desc(), F.col("order_id").desc())
home = (deliv
        .filter(F.col("city_id").isNotNull())
        .withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .select("customer_id", "city_id", "delivery_type")
        .alias("h"))

joined = (cust
    .join(co,   F.col("cu.country_code") == F.col("co.country_code"), "left")
    .join(home, F.col("cu.customer_id")  == F.col("h.customer_id"),   "left")
    .join(geo,  F.col("h.city_id")       == F.col("g.city_id"),       "left"))

customer = joined.select(
    F.col("cu.customer_id"),
    F.col("cu.country_code"),
    F.col("co.name").alias("country_name"),
    F.year("cu.birth_date").alias("birth_year"),
    F.to_date(F.from_utc_timestamp("cu.registered_at", F.col("co.timezone"))).alias("registered_date"),
    F.col("g.city_name").alias("last_delivery_city_name"),
    F.col("g.region_name").alias("last_delivery_region_name"),
    F.col("h.delivery_type").alias("last_delivery_type"),
)

expected = spark.table(f"{S}.customers").count()
rows     = customer.count()
no_city_cust = customer.filter(F.col("last_delivery_city_name").isNull()).count()
foreign  = joined.filter(F.col("g.country_code") != F.col("cu.country_code")).count()
print(f"покупців {rows} (у Silver {expected}), без міста доставки {no_city_cust}, місто з іншої країни {foreign}")
assert rows == expected, "join розмножив покупців"

print("dim_customer (вставлено, оновлено):", merge_dim("dim_customer", customer, ["customer_id"], "customer_key"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Перевірка
# У кожному вимірі: сурогатні ключі унікальні; бізнес-ключі унікальні; рядок `-1` рівно один.

# CELL ********************

DIMS = {
    "dim_geography":     ("geography_key",     ["city_id"]),
    "dim_carrier":       ("carrier_key",       ["carrier_id"]),
    "dim_order_profile": ("order_profile_key", PROFILE),
    "dim_product":       ("product_key",       ["product_id"]),
    "dim_customer":      ("customer_key",      ["customer_id"]),
}

for table, (key, bk) in DIMS.items():
    t = spark.table(f"lh_gold.dbo.{table}")
    rows    = t.count()
    keys    = t.select(key).distinct().count()
    bks     = t.filter(F.col(key) != -1).select(*bk).distinct().count()
    unknown = t.filter(F.col(key) == -1).count()
    print(f"{table}: рядків {rows}, ключів {keys}, бізнес-ключів {bks}, рядків -1: {unknown}")
    assert rows == keys,     f"{table}: дублікати {key}"
    assert bks == rows - 1,  f"{table}: дублікати бізнес-ключа"
    assert unknown == 1,     f"{table}: рядок -1 відсутній або повторюється"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
