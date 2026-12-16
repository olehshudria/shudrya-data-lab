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

# # silver_full
# Silver для 15 таблиць, які Bronze завантажує повністю. Один ноутбук: налаштування таблиць — у словнику `TABLES`, логіка — у трьох функціях, цикл проходить усі таблиці.
# 
# | Крок | Що відбувається |
# |---|---|
# | 1. Очищення | текст без пробілів по краях, порожній рядок → `NULL`; `country_code` ВЕЛИКИМИ; дати зі словника → `DATE`; `_loaded_at` → `TIMESTAMP` |
# | 2. Унікальність ключа | якщо в Bronze два рядки з одним ключем — помилка (вибрати «правильний» неможливо: у повної таблиці однаковий `_loaded_at`) |
# | 3. MERGE за ключем | нові рядки додаються; рядок оновлюється, лише якщо змінилась хоч одна колонка, крім ключа й `_loaded_at` (`<=>` враховує NULL); рядок, якого більше немає в Bronze, видаляється |
# 
# Повторний запуск з тими самими даними не змінює ні кількості рядків, ні вмісту.

# MARKDOWN ********************

# ## Імпорти

# CELL ********************

from pyspark.sql import functions as F
spark.conf.set("spark.sql.session.timeZone", "UTC")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Налаштування таблиць
# `keys` — бізнес-ключ для MERGE (може бути складеним); `dates` — колонки, які зберігаються як дата без часу.
# `ONLY` — список таблиць для пробного запуску; `None` — усі.
# `DELETE_LIMIT_SHARE` і `DELETE_LIMIT_MIN` — скільки рядків Silver дозволено видалити за один запуск; `ALLOW_MASS_DELETE` — таблиці, для яких масове видалення дозволено свідомо.

# CELL ********************

TABLES = {
    "order_items":          {"keys": ["order_id", "product_id"]},
    "order_status_history": {"keys": ["order_id", "changed_at"]},
    "payments":             {"keys": ["payment_id"]},
    "payment_schedule":     {"keys": ["order_id", "installment_no"], "dates": ["due_date"]},
    "shipments":            {"keys": ["shipment_id"]},
    "pickup_points":        {"keys": ["point_id"]},
    "product_prices":       {"keys": ["product_id", "country_code", "valid_from"]},
    "customer_addresses":   {"keys": ["address_id"]},
    "cities":               {"keys": ["city_id"]},
    "products":             {"keys": ["product_id"]},
    "regions":              {"keys": ["region_id"]},
    "brands":               {"keys": ["brand_id"]},
    "categories":           {"keys": ["category_id"]},
    "countries":            {"keys": ["country_code"]},
    "carriers":             {"keys": ["carrier_id"]},
}

ONLY = None

DELETE_LIMIT_SHARE = 0.05   # частка таблиці, яку дозволено видалити за один запуск
DELETE_LIMIT_MIN = 10       # стільки рядків можна видалити завжди (для маленьких таблиць)
ALLOW_MASS_DELETE = []      # таблиці, для яких масове видалення дозволено свідомо в цьому запуску

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Очищення
# Правила однакові для всіх таблиць, тому функція не перелічує колонки, а йде по схемі DataFrame: що робити з колонкою, вирішує її тип і назва.

# CELL ********************

def clean_str(c):
    """Обрізає пробіли по краях; порожній рядок після обрізки → NULL."""
    trimmed = F.trim(F.col(c))
    return F.when(trimmed == "", None).otherwise(trimmed)


def clean_table(table, cfg):
    """Читає Bronze-таблицю і повертає очищений DataFrame.

    Правила за типом і назвою колонки: _source відкидається; _loaded_at → TIMESTAMP;
    колонки з cfg["dates"] → DATE; текст → clean_str, country_code ще й ВЕЛИКИМИ;
    решта без змін (типи успадковуються з Bronze).
    """
    src = spark.table(f"lh_bronze.shop.{table}")
    dates = cfg.get("dates", [])

    cols = []
    for field in src.schema.fields:
        c = field.name
        if c == "_source":
            continue
        elif c == "_loaded_at":
            cols.append(F.to_timestamp(c).alias(c))
        elif c in dates:
            cols.append(F.to_date(c).alias(c))
        elif field.dataType.simpleString() == "string":
            expr = clean_str(c)
            if c == "country_code":
                expr = F.upper(expr)
            cols.append(expr.alias(c))
        else:
            cols.append(F.col(c))
    return src.select(*cols)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Унікальність ключа
# Рядки з NULL у будь-якій колонці ключа — помилка (MERGE не зміг би їх зіставити і вставляв би заново щоразу). Значення ключа, що повторюються, — теж помилка.
# Перед MERGE рахуємо, скільки рядків Silver зникло б (їх ключів немає в новому знімку Bronze). Більше ніж max(частка, мінімум) — помилка: частково завантажена Bronze не повинна стерти Silver.

# CELL ********************

def check_unique(df, table, keys):
    """Перевіряє ключ перед MERGE: жодного NULL у колонках ключа і жодного повтору.

    Порушення → ValueError з кількістю і прикладами (MERGE не зміг би зіставити такі рядки).
    """
    null_cond = F.lit(False)
    for k in keys:
        null_cond = null_cond | F.col(k).isNull()
    nulls = df.filter(null_cond).count()
    if nulls > 0:
        raise ValueError(f"{table}: {nulls} рядків з NULL у ключі {keys}")

    dups = df.groupBy(*keys).count().filter(F.col("count") > 1)
    n = dups.count()
    if n > 0:
        examples = [r.asDict() for r in dups.limit(3).collect()]
        raise ValueError(f"{table}: {n} значень ключа {keys} повторюються, приклади: {examples}")


def check_delete_share(df, table, keys):
    """Рахує, скільки рядків Silver видалив би MERGE (їх ключів немає в новому знімку Bronze).

    Більше ніж max(DELETE_LIMIT_SHARE × рядків Silver, DELETE_LIMIT_MIN) → ValueError,
    якщо таблиці немає в ALLOW_MASS_DELETE. Лише читає дані; при першому запуску
    (таблиці ще немає) нічого не перевіряє.
    """
    target = f"lh_silver.shop.{table}"
    if not spark.catalog.tableExists(target):
        return
    silver = spark.table(target)
    silver_rows = silver.count()
    to_delete = (silver.select(*keys)
                 .join(df.select(*keys), keys, "left_anti")
                 .count())
    limit = max(silver_rows * DELETE_LIMIT_SHARE, DELETE_LIMIT_MIN)
    if to_delete > limit and table not in ALLOW_MASS_DELETE:
        raise ValueError(
            f"{table}: MERGE видалив би {to_delete} з {silver_rows} рядків "
            f"(ліміт {limit:.0f}) — перевірте Bronze; якщо видалення свідоме, додайте таблицю в ALLOW_MASS_DELETE")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Таблиця і MERGE
# Таблиця створюється один раз за схемою очищеного DataFrame; нова колонка в Bronze → MERGE зупиниться з помилкою (свідомо).
# Bronze для цих таблиць — повний знімок джерела, тому MERGE і видаляє рядки, яких у знімку більше немає.
# `_loaded_at` у Silver — час останньої **зміни змісту** рядка, не останнього запуску.

# CELL ********************

def merge_table(df, table, keys):
    """Синхронізує lh_silver.shop.<table> з очищеним знімком Bronze одним MERGE.

    Таблиця створюється при першому запуску за схемою df. Новий ключ → INSERT;
    змінилась хоч одна колонка, крім ключа й _loaded_at → UPDATE; ключа немає в знімку → DELETE.
    Повертає (вставлено, оновлено, видалено).
    """
    target = f"lh_silver.shop.{table}"

    ddl = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in df.schema.fields)
    created = not spark.catalog.tableExists(target)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {target} ({ddl}) USING DELTA")
    if created:
        print(f"  створено {target}: {ddl}")

    compare = [c for c in df.columns if c not in keys and c != "_loaded_at"]
    on_cond = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
    changed = " OR ".join(f"NOT (t.`{c}` <=> s.`{c}`)" for c in compare)

    df.createOrReplaceTempView("src")
    matched = f"WHEN MATCHED AND ({changed}) THEN UPDATE SET *" if compare else ""
    m = spark.sql(f"""
        MERGE INTO {target} AS t
        USING src AS s
        ON {on_cond}
        {matched}
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE THEN DELETE
        """).first()
    return m["num_inserted_rows"], m["num_updated_rows"], m["num_deleted_rows"]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Запуск по всіх таблицях
# Очищений DataFrame кешується: його читають перевірки, MERGE і підрахунок. Порожня Bronze — помилка до MERGE, бо інакше видалення стерло б Silver.
# Помилка в одній таблиці не зупиняє решту; наприкінці — підсумок, і якщо були помилки, ноутбук завершується з помилкою (щоб pipeline це побачив).

# CELL ********************

summary, errors = [], []

for table, cfg in TABLES.items():
    if ONLY and table not in ONLY:
        continue
    print(f"{table} …")
    try:
        df = clean_table(table, cfg).persist()
        n = df.count()
        if n == 0:
            raise ValueError(f"{table}: Bronze порожня — MERGE з видаленням стер би Silver")
        check_unique(df, table, cfg["keys"])
        check_delete_share(df, table, cfg["keys"])
        ins, upd, dele = merge_table(df, table, cfg["keys"])
        rows = spark.table(f"lh_silver.shop.{table}").count()
        summary.append((table, n, rows, ins, upd, dele, "ok"))
        df.unpersist()
    except Exception as e:
        summary.append((table, None, None, None, None, None, str(e)[:300]))
        errors.append(table)

display(spark.createDataFrame(
    summary,
    "table string, bronze_rows long, silver_rows long, inserted long, updated long, deleted long, status string"))

if errors:
    raise RuntimeError(f"Помилки в таблицях: {errors}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Перевірка
# Для кожної таблиці: строк у Silver = строк у Bronze, дублікатів ключа немає.

# CELL ********************

for table, cfg in TABLES.items():
    if ONLY and table not in ONLY:
        continue
    t = spark.table(f"lh_silver.shop.{table}")
    rows = t.count()
    keys = t.select(*cfg["keys"]).distinct().count()
    bronze = spark.table(f"lh_bronze.shop.{table}").count()
    assert rows == keys, f"{table}: дублікати ключа ({rows} рядків, {keys} ключів)"
    assert rows == bronze, f"{table}: у Silver {rows}, у Bronze {bronze}"
print("Перевірки пройдено")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
