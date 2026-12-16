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

# # profile_bronze
# 
# Профілювання сирих таблиць ShopDB у `lh_bronze`. Ноутбук **лише читає**, у pipeline не входить.
# Мета — зібрати факти для рішень Silver і Gold. Висновки — після кожного блоку і в підсумку наприкінці.
# 
# | Блок | Питання | На яке рішення впливає |
# |---|---|---|
# | 1. Огляд | чи все завантажено, де є `updated_at` і дати | full / incremental |
# | 2. Типи | чи правильні типи дат і грошей | явні типи в Silver |
# | 3. Ключі | чи унікальний ключ, чи є дублікати | дедуплікація і ключ `MERGE` |
# | 4. Період і `updated_at` | період замовлень; чи надійний водяний знак; валюта; сума замовлення | дати для НБУ; incremental; формула USD |
# | 5. Категорійні значення | як записані статуси, способи оплати, типи доставки | нормалізація в Silver |
# | 6. Сироти | чи всі `*_id` мають пару в довідниках | unknown member у Gold |
# | 7. Підсумок | паспорт таблиць і рішення | Silver і Gold |
# | 8. Курси НБУ *(після кроку 2.4)* | пропуски вихідних, дублікати дата+валюта, одиниці курсу | таблиця курсів у Silver, формула USD |
# 
# **Терміни:**
# - **ключ** — колонка (або кілька), що однозначно визначає рядок;
# - **складений ключ** — ключ із кількох колонок, наприклад `product_id + country_code + valid_from`;
# - **водяний знак** — колонка, за якою інкремент бере лише нові й змінені рядки (`updated_at`).
# 
# Тривалість Run all — кілька хвилин: `count()` і `distinct()` проходять по всіх таблицях (найбільша — 3 млн рядків).
# 
# **Навігація:** кожен блок закінчується Markdown-клітинкою «Висновок»; підсумок усіх рішень — паспорт у блоці 7.
# 
# **Діагностика Fabric:** під деякими клітинками з'являється попередження *Data skew* (перекіс даних між задачами Spark).
# Це не помилка: одна задача прочитала більше даних, ніж інші (Delta-файли різного розміру). На наших обсягах на результат і швидкість не впливає.


# MARKDOWN ********************

# ## Імпорти

# CELL ********************

from pyspark.sql import functions as F
from functools import reduce

# Технічні колонки, які Copy додає в кожну таблицю Bronze (не з джерела)
tech_cols = ["_source", "_loaded_at"]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Функція `profile_table`
# 
# Профілює **одну** таблицю й повертає словник показників. Цикл у блоці 1 викликає її для кожної таблиці зі списку керування.
# 
# **Як працює:**
# 1. Читає таблицю Bronze: `spark.table("shop.orders")`.
# 2. Рахує рядки (`count()`) — **єдиний** прохід по даних, тому викликаємо один раз.
# 3. Решту показників бере зі **списку колонок** (`df.columns`) — це миттєво, дані не читаються.
# 
# **Параметри:** `schema`, `table` — де таблиця в Bronze; `last_rows` — скільки рядків записано в журналі керування (для порівняння).
# 
# ⚠️ Якщо змінюєте ключі словника `return`, змініть і схему `profile_schema` у блоці 1. Інакше колонка стане `NULL` або мовчки зникне.

# CELL ********************

def profile_table(schema, table, last_rows):
    """Профілює одну таблицю Bronze. last_rows — очікувана кількість рядків із журналу керування. Повертає словник показників."""

    df = spark.table(f"{schema}.{table}")                      # прочитати таблицю

    # Показники: усі, крім count(), рахуються зі списку колонок без проходу по даних.
    table_name = f"{schema}.{table}"
    count_rows = df.count()
    match_rows = count_rows == last_rows
    n_source_cols = len([c for c in df.columns if c not in tech_cols])
    id_cols = [c for c in df.columns if c.endswith("_id")]
    has_updated_at = "updated_at" in df.columns
    missing_tech_cols = [item for item in tech_cols if item not in df.columns]
    date_cols = [c for c in df.columns if ("date" in c or c.endswith("_at")) and not c.startswith("_")]
    return {
        "table": table_name,
        "rows": count_rows,
        "last_rows": last_rows,
        "match_rows": match_rows,
        "n_source_cols": n_source_cols,
        "id_cols": id_cols,
        "has_updated_at": has_updated_at,
        "missing_tech_cols": missing_tech_cols,
        "date_cols": date_cols        
    }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Огляд усіх таблиць
# 
# Список таблиць беремо з `control.tables_to_load`, а не з переліку в коді: нова таблиця в керуванні автоматично потрапить в огляд.
# `match_rows` — чи збігається `count()` у Bronze з `last_rows` у журналі.
# `missing_tech_cols` — чи додав Copy технічні колонки `_source` і `_loaded_at`.
# 
# **Як читати:**
# | Колонка | Норма | Якщо ні |
# |---|---|---|
# | `match_rows` | `true` | Copy завантажив не все або журнал застарів → перезапустити `pl_bronze` |
# | `missing_tech_cols` | `[]` | у Copy не налаштовані Additional columns |
# | `has_updated_at` | — | `true` → таблиця — кандидат на `incremental` |
# | `date_cols` | — | дати, знайдені **за назвою** (`date`, `_at`). Можуть пропустити дату з іншою назвою — див. блок 2 |
# | `id_cols` | — | колонки `*_id`: ключ таблиці та зв'язки з іншими таблицями |

# CELL ********************

tables_to_load_collect = spark.table("control.tables_to_load").filter(F.col("is_active") == True).collect()
print(len(tables_to_load_collect))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

profiles_list = []
for r in tables_to_load_collect:
    profiles_list.append(profile_table(r.target_schema, r.target_table, r.last_rows))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Явна схема: Spark не може вгадати тип порожнього списку (missing_tech_cols = [] у всіх таблицях).
# Назви колонок збігаються з ключами словника з profile_table; порядок — як у display.
profile_schema = """
    table             STRING,
    rows              BIGINT,
    last_rows         BIGINT,
    match_rows        BOOLEAN,
    n_source_cols     BIGINT,
    id_cols           ARRAY<STRING>,
    has_updated_at    BOOLEAN,
    missing_tech_cols ARRAY<STRING>,
    date_cols         ARRAY<STRING>
"""

profiles_df = spark.createDataFrame(profiles_list, schema=profile_schema)
display(profiles_df.orderBy("table"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Висновок:**
# - Усі 17 таблиць завантажено повністю: `count()` = `last_rows`, технічні колонки є скрізь.
# - `updated_at` є лише в `orders` і `customers` → кандидати на `incremental` за водяним знаком.
# - `order_status_history` (3 млн рядків) має `changed_at` → кандидат на `incremental`, якщо рядки лише додаються (перевірити).
# - `order_items`, `payments`, `payment_schedule`, `shipments` — без надійної дати зміни → `full`.
# - `product_prices`: колонку-дату за назвою не знайдено; блок 2 показав `valid_from` (timestamp).

# MARKDOWN ********************

# ## 2. Типи колонок
# 
# Які типи створив Copy з PostgreSQL. Шукаємо: дати, збережені рядком; гроші не в `decimal`; колонки `product_prices`.
# Результат — одна таблиця «таблиця — колонка — тип» для всіх таблиць огляду.
# 
# **Як читати:**
# - гроші мають бути `decimal(p,s)` — точний тип; `double`/`float` дають похибку округлення;
# - дати мають бути `timestamp` або `date`; дата в `string` → у Silver потрібен `to_date`/`to_timestamp`;
# - `decimal(p,s)`: `p` — усього цифр, `s` — після коми; `decimal(12,2)` = до 9 999 999 999,99.
# 
# **Як працює код:** `df.dtypes` повертає пари `(назва, тип)` — це метадані Delta, дані не читаються.
# Зовнішній цикл — по таблицях, внутрішній — по колонках; `enumerate(..., start=1)` зберігає порядок колонки в таблиці (`position`).
# Результат — одна таблиця `columns_df`, по якій далі зручно фільтрувати (типи, окрема таблиця, підозрілі колонки).

# CELL ********************

# Типи колонок усіх таблиць огляду: по одному рядку на колонку.
# df.dtypes читає лише схему таблиці — проходу по даних немає, тому працює швидко.
columns_list = []
for r in tables_to_load_collect:
    df = spark.table(f"{r.target_schema}.{r.target_table}")
    for position, (col_name, col_type) in enumerate(df.dtypes, start=1):
        columns_list.append({
            "table":    f"{r.target_schema}.{r.target_table}",
            "position": position,
            "column":   col_name,
            "type":     col_type,
        })

columns_schema = "table STRING, position INT, column STRING, type STRING"
columns_df = spark.createDataFrame(columns_list, schema=columns_schema)

display(columns_df.orderBy("table", "position"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Зведення: які типи взагалі є в Bronze і скільки колонок кожного.
display(columns_df.groupBy("type").count().orderBy(F.desc("count")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# product_prices: в огляді не знайшлося колонок-дат за назвою — дивимось усі колонки.
display(columns_df.filter(F.col("table") == "shop.product_prices").orderBy("position"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Кандидати на проблеми: колонки-рядки, схожі за назвою на дату або гроші.
suspect_df = columns_df.filter(
    (F.col("type") == "string")
    & (
        F.col("column").rlike("date|_at$|amount|price|total|sum|cost")
    )
)
display(suspect_df.orderBy("table", "position"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Висновок:**
# - Гроші — лише `decimal`, без `double`/`float` → точні суми, перетворення не потрібне.
# - Усі дати з джерела — `timestamp`; дат, збережених рядком, немає.
# - `birth_date`, `due_date` за змістом — дати без часу → у Silver привести до `DATE`.
# - `_loaded_at` — `string` (TriggerTime з pipeline) → у Silver привести до `timestamp`.
# - `product_prices`: `product_id`, `country_code`, `valid_from`, `price` → історія цін за товаром і країною; валюта визначається країною.

# MARKDOWN ********************

# ## 3. Ключі та дублікати
# 
# Чи однозначно ключ визначає рядок. Від цього залежить дедуплікація перед `MERGE` у Silver і ключ `MERGE`.
# Ключ за замовчуванням — перша колонка таблиці; складені ключі задано в `key_overrides`.
# 
# **Як читати:**
# | `key_dup_rows` | `full_dup_rows` | Означає | Дія |
# |---|---|---|---|
# | 0 | 0 | ключ унікальний | нічого |
# | > 0 | 0 | за ключем кілька **різних** рядків | найчастіше **ключ вибрано неправильно** → знайти складений ключ і додати в `key_overrides` |
# | > 0 | > 0 | є **повні копії** рядків | справжні дублікати → прибрати в Silver (`dropDuplicates`) |
# 
# `null_keys > 0` — рядки без ключа (проблема якості). `error` — у `key_overrides` вказано колонку, якої немає в таблиці.
# `full_dup_rows` порівнює всі колонки, крім технічних (`_source`, `_loaded_at`).

# MARKDOWN ********************

# ### Як працює `check_key`
# 
# **Що таке ключ.** Колонка (або кілька), значення якої **не повторюється** — за ним однозначно знаходиться рядок.
# Аналогія: номер паспорта — ключ; ім'я — ні (два Івани в класі).
# 
# **Складений ключ** — кілька колонок разом. Окремо кожна повторюється, а комбінація — ні.
# Аналогія: адреса. Вулиця Шевченка є тисячу разів, будинок 5 — теж, а «Шевченка, 5» — один раз.
# 
# | order_id | product_id | |
# |---|---|---|
# | 1 | 10 | |
# | 1 | 11 | `order_id` повторюється, пара (1, 11) — ні |
# | 2 | 10 | `product_id` повторюється, пара (2, 10) — ні |
# 
# **Як позначено.** Словник `key_overrides`: «таблиця → список колонок ключа». Таблиці, яких у словнику немає, перевіряються за **першою колонкою**.
# 
# **Як рахується:**
# - `countDistinct(*key_cols)` — кількість **різних комбінацій** колонок ключа (`*` розгортає список в окремі аргументи);
# - `key_dup_rows = rows − null_keys − distinct_keys` — скільки рядків «зайві» за ключем;
# - `full_dup_rows = rows − distinct(усі колонки джерела)` — скільки рядків є повними копіями.
# 
# Усе рахується в одному `agg` — один прохід по даних замість трьох.
# 
# **Що це дає:** ключ для `MERGE` у Silver (за ним MERGE вирішує «оновити чи додати») і рішення, чи потрібна дедуплікація.
# 
# ⚠️ Унікальність — **факт про сьогоднішні дані**, а не гарантія: обмежень у джерелі не оголошено. Дедуплікацію в Silver лишаємо як захист.


# CELL ********************

# Ключ за замовчуванням — перша колонка таблиці (зазвичай *_id).
# Складені ключі задаємо явно (припущення, перевіряємо результатом).
key_overrides = {
    "shop.order_items":          ["order_id", "product_id"],
    "shop.order_status_history": ["order_id", "changed_at"],
    "shop.payment_schedule":     ["order_id", "installment_no"],
    "shop.product_prices":       ["product_id", "country_code", "valid_from"],
}


def check_key(table_name, key_cols=None):
    """Перевіряє унікальність ключа таблиці Bronze.
    key_cols — список колонок ключа; якщо не задано, береться перша колонка таблиці.
    Повертає словник: рядки, різні ключі, порожні ключі, дублікати за ключем і повні дублікати рядків."""
    df = spark.table(table_name)
    key_cols = key_cols or [df.columns[0]]

    # Захист від помилки в назвах колонок ключа
    missing = [c for c in key_cols if c not in df.columns]
    if missing:
        return {"table": table_name, "key_cols": key_cols, "rows": None, "distinct_keys": None,
                "null_keys": None, "key_dup_rows": None, "full_dup_rows": None,
                "error": f"немає колонок: {missing}"}

    # Рядок вважаємо з порожнім ключем, якщо хоч одна колонка ключа NULL
    any_key_null = reduce(lambda a, b: a | b, [F.col(c).isNull() for c in key_cols])

    # Один прохід по даних: усі три показники разом
    stats = df.agg(
        F.count("*").alias("rows"),
        F.countDistinct(*key_cols).alias("distinct_keys"),
        F.sum(F.when(any_key_null, 1).otherwise(0)).alias("null_keys"),
    ).first()

    # Повні дублікати: однакові всі колонки з джерела (технічні не враховуємо)
    source_cols = [c for c in df.columns if c not in tech_cols]
    distinct_rows = df.select(*source_cols).distinct().count()

    return {
        "table":         table_name,
        "key_cols":      key_cols,
        "rows":          stats["rows"],
        "distinct_keys": stats["distinct_keys"],
        "null_keys":     stats["null_keys"],
        "key_dup_rows":  stats["rows"] - stats["null_keys"] - stats["distinct_keys"],
        "full_dup_rows": stats["rows"] - distinct_rows,
        "error":         None,
    }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Тест на маленькій таблиці перед циклом
print(check_key("shop.brands"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Перевірка ключів усіх таблиць зі списку керування (≈1–3 хв: два проходи по кожній таблиці)
keys_list = []
for r in tables_to_load_collect:
    name = f"{r.target_schema}.{r.target_table}"
    keys_list.append(check_key(name, key_overrides.get(name)))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Явна схема — як у блоці 1. Спершу таблиці з дублікатами або помилками.
keys_schema = """
    table STRING, key_cols ARRAY<STRING>, rows BIGINT, distinct_keys BIGINT,
    null_keys BIGINT, key_dup_rows BIGINT, full_dup_rows BIGINT, error STRING
"""
keys_df = spark.createDataFrame(keys_list, schema=keys_schema)
display(keys_df.orderBy(F.desc("key_dup_rows"), "table"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Пошук складених ключів
# 
# Перший запуск з ключем «перша колонка» дав дублікати в `order_items` і `payment_schedule` при `full_dup_rows = 0` — тобто рядки **різні**, а ключ вибрано неправильно.
# Порядок дій: подивитися колонки таблиці (нижче) → припустити, яка комбінація робить рядок унікальним → додати в `key_overrides` → перезапустити перевірку → `key_dup_rows = 0` підтверджує ключ.

# CELL ********************

# Колонки таблиць, де ключ за першою колонкою дав дублікати — шукаємо складений ключ
display(columns_df.filter(F.col("table").isin("shop.order_items", "shop.payment_schedule")).orderBy("table", "position"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Висновок:**
# - Порожніх ключів і повних дублікатів рядків немає в жодній таблиці → дедуплікація в Silver — лише як захист.
# - Усі 17 таблиць мають унікальний ключ. Складені ключі:
#   - `order_items`: `order_id + product_id`;
#   - `order_status_history`: `order_id + changed_at`;
#   - `payment_schedule`: `order_id + installment_no`;
#   - `product_prices`: `product_id + country_code + valid_from`.
# - Перша колонка `order_id` в `order_items` і `payment_schedule` не є ключем: кілька позицій / платежів на одне замовлення.
# - Кожне з 475 195 замовлень має хоча б одну позицію; 72 947 замовлень (≈15 %) — у розстрочку.

# MARKDOWN ********************

# ## 4. Період, `updated_at` і валюта
# 
# Відповідаємо на питання: за який період потрібні курси НБУ; чи можна довіряти `updated_at` для інкременту;
# де записана валюта і як рахується сума замовлення.
# 
# **Як читати:**
# - `updated_at < created_at` або `NULL` у `updated_at` → водяному знаку довіряти не можна;
# - `orders.updated_at` < останнього `changed_at` у статусах → зміна статусу не оновлює `updated_at`, інкремент її пропустить;
# - `sum(quantity × unit_price)` ≠ `total_amount` → у сумі є ще щось (ПДВ, доставка, знижка) — з'ясувати перед Gold.

# MARKDOWN ********************

# ### 4.1 Чи можна довіряти `updated_at`
# Водяний знак придатний, якщо: немає `NULL`, оновлення не раніше створення. `never_updated` — скільки рядків не змінювалися після створення.
# `created_col` — параметр, бо в `customers` дата створення називається `registered_at`.

# CELL ********************

def check_watermark(table_name, created_col, updated_col="updated_at"):
    """Перевіряє, чи можна довіряти колонці updated_at як водяному знаку.
    created_col — колонка дати створення (у різних таблицях називається по-різному).
    Повертає словник: період створення, останнє оновлення і підозрілі рядки."""
    df = spark.table(table_name)
    stats = df.agg(
        F.count("*").alias("rows"),
        F.min(created_col).alias("min_created"),
        F.max(created_col).alias("max_created"),
        F.max(updated_col).alias("max_updated"),
        # NULL у водяному знаку — такий рядок інкремент ніколи не підхопить
        F.sum(F.when(F.col(updated_col).isNull(), 1).otherwise(0)).alias("null_updated"),
        # Оновлення раніше за створення — логічна помилка в даних
        F.sum(F.when(F.col(updated_col) < F.col(created_col), 1).otherwise(0)).alias("updated_before_created"),
        # Рядок жодного разу не змінювався після створення
        F.sum(F.when(F.col(updated_col) == F.col(created_col), 1).otherwise(0)).alias("never_updated"),
    ).first()
    return {"table": table_name, "created_col": created_col, **stats.asDict()}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# У customers дата створення називається registered_at, в orders — created_at
watermark_list = [
    check_watermark("shop.orders", "created_at"),
    check_watermark("shop.customers", "registered_at"),
]

watermark_schema = """
    table STRING, created_col STRING, rows BIGINT,
    min_created TIMESTAMP, max_created TIMESTAMP, max_updated TIMESTAMP,
    null_updated BIGINT, updated_before_created BIGINT, never_updated BIGINT
"""
display(spark.createDataFrame(watermark_list, schema=watermark_schema))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 4.2 Період замовлень за країнами
# Перше й останнє замовлення — межі запиту курсів НБУ (`start` / `end`).

# CELL ********************

# Період замовлень окремо для кожної країни: дати start / end для API НБУ
display(
    spark.table("shop.orders")
    .groupBy("country_code")
    .agg(
        F.count("*").alias("orders"),
        F.min("created_at").alias("first_order"),
        F.max("created_at").alias("last_order"),
    )
    .orderBy("country_code")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 4.3 Чи оновлює зміна статусу `orders.updated_at`
# Беремо останню зміну статусу кожного замовлення з журналу і порівнюємо з `updated_at`.
# `updated_earlier > 0` означало б: статус змінився, а `updated_at` — ні → інкремент пропустив би зміну.
# `left join` залишає всі замовлення, навіть без історії статусів (`no_status_history`).

# CELL ********************

# Остання зміна статусу кожного замовлення з журналу статусів
last_status = (
    spark.table("shop.order_status_history")
    .groupBy("order_id")
    .agg(F.max("changed_at").alias("last_changed_at"))
)

# Порівнюємо з updated_at самого замовлення
status_cmp = (
    spark.table("shop.orders")
    .select("order_id", "updated_at")
    .join(last_status, "order_id", "left")
)

display(status_cmp.agg(
    F.count("*").alias("orders"),
    F.sum(F.when(F.col("last_changed_at").isNull(), 1).otherwise(0)).alias("no_status_history"),
    F.sum(F.when(F.col("updated_at") == F.col("last_changed_at"), 1).otherwise(0)).alias("equal"),
    F.sum(F.when(F.col("updated_at") > F.col("last_changed_at"), 1).otherwise(0)).alias("updated_later"),
    F.sum(F.when(F.col("updated_at") < F.col("last_changed_at"), 1).otherwise(0)).alias("updated_earlier"),
    F.max("updated_at").alias("max_updated_at"),
    F.max("last_changed_at").alias("max_changed_at"),
))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 4.4 Країни, валюта, часовий пояс

# CELL ********************

# Довідник країн: 2 рядки — дивимось очима, де валюта і ставка ПДВ
display(spark.table("shop.countries"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 4.5 Часовий пояс `created_at`
# Якщо час у UTC, а магазини відкрилися опівночі за місцевим часом, перше замовлення UA (UTC+2) буде ≈ 22:00, а PL (UTC+1) ≈ 23:00 31.12 за UTC.

# CELL ********************

# Пояс сесії Spark: у якому поясі ми БАЧИМО timestamp
print("spark.sql.session.timeZone =", spark.conf.get("spark.sql.session.timeZone"))

# Перше й останнє замовлення окремо по країнах
display(
    spark.table("shop.orders")
    .groupBy("country_code")
    .agg(
        F.min("created_at").alias("first_order"),
        F.max("created_at").alias("last_order"),
        F.count("*").alias("orders"),
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 4.6 Сума замовлення = сума позицій?
# `items_total = sum(quantity × unit_price)` за позиціями; `diff = total_amount − items_total`.
# Клітинка нижче показує приклади розбіжностей; порожній результат = розбіжностей немає.

# CELL ********************

# Сума позицій кожного замовлення: кількість × ціна за одиницю
items_total = (
    spark.table("shop.order_items")
    .groupBy("order_id")
    .agg(F.sum(F.col("quantity") * F.col("unit_price")).alias("items_total"))
)

totals_cmp = (
    spark.table("shop.orders")
    .select("order_id", "country_code", "total_amount")
    .join(items_total, "order_id", "left")
    .withColumn("diff", F.col("total_amount") - F.col("items_total"))
)

# Зведення за країнами: скільки замовлень збігаються, скільки — ні
display(totals_cmp.groupBy("country_code").agg(
    F.count("*").alias("orders"),
    F.sum(F.when(F.col("diff") == 0, 1).otherwise(0)).alias("equal"),
    F.sum(F.when(F.col("diff") != 0, 1).otherwise(0)).alias("different"),
    F.min("diff").alias("min_diff"),
    F.max("diff").alias("max_diff"),
))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Приклади розбіжностей: чи схоже total_amount на суму з ПДВ (ratio ≈ 1 + ставка)?
display(
    totals_cmp.filter(F.col("diff") != 0)
    .withColumn("ratio", F.round(F.col("total_amount") / F.col("items_total"), 4))
    .limit(20)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Висновок:**
# - `updated_at` в `orders` і `customers` — без `NULL` і логічних помилок → придатний водяний знак.
# - Зміна статусу завжди оновлює `orders.updated_at` (475 195 з 475 195 збігаються з останнім `changed_at`) → `orders` можна вантажити `incremental`.
# - `customers`: 19 233 покупці змінювалися після реєстрації → перевірити, що саме (кандидат на SCD 2).
# - Період замовлень (UTC): 2023-12-31 22:08 — 2025-12-31 23:27; за місцевим часом — 01.01.2024 … 01.01.2026.
# - Курси НБУ: період із даних ± 1 день → 20231230 … 20260101; API дає курс на кожен календарний день (734 записи на валюту).
# - Валюта — за країною: UA → UAH (ПДВ 20 %, Europe/Kyiv), PL → PLN (ПДВ 23 %, Europe/Warsaw).
# - `total_amount` = `sum(quantity × unit_price)` для всіх замовлень → суму можна брати з позицій (для `fact_sales`).
# - Останнє оновлення джерела — 31.12.2025: дані статичні, інкремент знаходитиме 0 нових рядків (пояснити в README).
# - `created_at` — **UTC** (пояс сесії UTC; перше замовлення UA 22:08 = 00:08 Київ, PL 23:57 = 00:57 Варшава). Дата для курсу в Silver — місцева: `Europe/Kyiv` / `Europe/Warsaw` за `country_code`. Частина замовлень за місцевим часом — 01.01.2026.


# MARKDOWN ********************

# ## 5. Категорійні значення
# 
# Як записані статуси, способи оплати, типи доставки та інші текстові колонки з невеликим набором значень. Шукаємо варіанти одного значення (`Paid` / `paid` / `paid `), порожні рядки, `NULL`. Від цього залежить нормалізація в Silver і чи будуть групування в Gold правильними.
# 
# **Які колонки:** усі `string` з блоку 2, крім технічних (`_source`, `_loaded_at`). **Категорія** — колонка з ≤ 30 різними значеннями. Для неї показуємо самі значення з кількістю. Для решти (імена, адреси, email) — лише показники.
# 
# **Як читати:**
# 
# | Колонка | Норма | Якщо ні |
# |---|---|---|
# | `n_distinct` = `n_normalized` | рівні | є варіанти регістру або пробілів → у Silver `lower(trim(...))` |
# | `empty` | 0 | порожні рядки `''` замість `NULL` → у Silver замінити на `NULL` |
# | `untrimmed` | 0 | пробіли на початку або в кінці → у Silver `trim` |
# | `nulls` | залежить від змісту | `NULL` у статусі — проблема; у `apartment` — нормально |
# | `top_values` | очима | значення з кількістю: чи немає дивних, рідкісних, схожих |


# MARKDOWN ********************

# ### Функція `profile_categories`
# 
# Профілює **всі текстові колонки однієї таблиці** за два кроки:
# 1. **Один `agg`** рахує 5 показників для кожної колонки разом: один прохід по даних замість п'яти на колонку. Назва показника — `колонка__показник` (наприклад `status__distinct`), щоб потім знайти його в результаті.
# 2. Для колонок з ≤ `max_values` різних значень робить `groupBy(колонка).count()` і збирає значення в список рядків `"значення (кількість)"`.
# 
# **Показники:**
# - `n_distinct` — `countDistinct` як є (`NULL` не рахується);
# - `n_normalized` — `countDistinct(lower(trim(...)))`: те саме після приведення до нижнього регістру й обрізання пробілів. Якщо менше за `n_distinct`, то якісь значення відрізнялися лише регістром або пробілами;
# - `untrimmed` — рядки, де значення ≠ `trim(значення)`.
# 
# Повертає **список** словників (по одному на колонку), тому в циклі `extend`, а не `append`.
# 
# ⚠️ Числові коди-категорії (`installments_count`, `smallint`) сюди не потрапляють: перевіряємо лише текст.
# 
# ℹ️ Маленькі довідники (`brands.name`, `categories.name`, `countries.*`) теж потрапляють у категорії, бо мають ≤ 30 рядків. Це не помилка порогу: просто значень мало (кожне по 1 разу).


# CELL ********************

def profile_categories(table_name, cols, max_values=30):
    """Профілює текстові колонки однієї таблиці: кількість різних значень, варіанти регістру/пробілів,
    порожні рядки. Для колонок з <= max_values значень повертає самі значення з кількістю.
    Повертає список словників — по одному на колонку."""
    df = spark.table(table_name)

    # Крок 1. Один прохід по даних: 5 показників для кожної колонки.
    # Назва показника "колонка__показник", щоб потім знайти його в stats.
    aggs = []
    for c in cols:
        normalized = F.lower(F.trim(F.col(c)))
        aggs += [
            F.countDistinct(c).alias(f"{c}__distinct"),
            F.countDistinct(normalized).alias(f"{c}__normalized"),
            F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"{c}__nulls"),
            F.sum(F.when(F.trim(F.col(c)) == "", 1).otherwise(0)).alias(f"{c}__empty"),
            F.sum(F.when(F.col(c) != F.trim(F.col(c)), 1).otherwise(0)).alias(f"{c}__untrimmed"),
        ]
    stats = df.agg(*aggs).first()

    # Крок 2. Для категорій (мало різних значень) — самі значення з кількістю.
    result = []
    for c in cols:
        n_distinct = stats[f"{c}__distinct"]
        is_category = n_distinct <= max_values
        top_values = None
        if is_category:
            rows = df.groupBy(c).count().orderBy(F.desc("count")).collect()
            top_values = [f"{r[c]} ({r['count']})" for r in rows]   # NULL покажеться як "None (n)"
        result.append({
            "table":        table_name,
            "column":       c,
            "n_distinct":   n_distinct,
            "n_normalized": stats[f"{c}__normalized"],
            "nulls":        stats[f"{c}__nulls"],
            "empty":        stats[f"{c}__empty"],
            "untrimmed":    stats[f"{c}__untrimmed"],
            "is_category":  is_category,
            "top_values":   top_values,
        })
    return result

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 5.1 Які колонки перевіряємо
# Усі `string`-колонки з `columns_df` (блок 2), крім технічних, згруповані по таблицях: одна таблиця → один виклик функції → один `agg`. Список будується автоматично, тож нова текстова колонка в джерелі потрапить у перевірку сама.

# CELL ********************

# Текстові колонки джерела з блоку 2 (columns_df), згруповані по таблицях:
# одна таблиця -> один виклик функції -> один agg.
text_cols = (
    columns_df
    .filter((F.col("type") == "string") & (~F.col("column").isin(tech_cols)))
    .groupBy("table")
    .agg(F.collect_list("column").alias("cols"))
    .orderBy("table")
    .collect()
)
for r in text_cols:
    print(r["table"], r["cols"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 5.2 Тест функції на `payments`
# Три відомі категорійні колонки. Перевіряємо, що функція повертає список словників з усіма показниками, перш ніж запускати на всіх таблицях.

# CELL ********************

# Тест перед циклом: payments — там три категорійні колонки (payment_type, method, status)
for row in profile_categories("shop.payments", ["payment_type", "method", "status"]):
    print(row)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 5.3 Усі текстові колонки
# Одна таблиця на всі 39 колонок. Спочатку категорії (`is_category = true`) зі значеннями в `top_values`, далі решта лише з показниками. `extend` замість `append`, бо функція повертає список.

# CELL ********************

# Усі таблиці з текстовими колонками (≈1–3 хв: agg + groupBy для кожної категорії)
categories_list = []
for r in text_cols:
    categories_list.extend(profile_categories(r["table"], r["cols"]))   # extend: функція повертає список

categories_schema = """
    table STRING, column STRING, n_distinct BIGINT, n_normalized BIGINT,
    nulls BIGINT, empty BIGINT, untrimmed BIGINT, is_category BOOLEAN, top_values ARRAY<STRING>
"""
categories_df = spark.createDataFrame(categories_list, schema=categories_schema)
display(categories_df.orderBy(F.desc("is_category"), "table", "column"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 5.4 Лише колонки з ознаками бруду
# Фільтр: `n_distinct ≠ n_normalized` (варіанти регістру/пробілів), `empty > 0`, `untrimmed > 0`. Порожній результат = текст чистий.

# CELL ********************

# Колонки з ознаками брудних значень. Порожній результат = текст чистий.
display(
    categories_df.filter(
        (F.col("n_distinct") != F.col("n_normalized"))
        | (F.col("empty") > 0)
        | (F.col("untrimmed") > 0)
    ).orderBy("table", "column")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 5.5 Статуси й способи оплати поруч
# `order_status_history` — скільки замовлень **колись проходили** статус; `orders.status` — де замовлення **зараз**. Разом вони показують воронку:
# 
# | Крок | Пройшли (історія) | Зараз у статусі | Перевірка |
# |---|---|---|---|
# | new | 475 195 | 29 | = усі замовлення; 29 = `never_updated` (блок 4) |
# | awaiting_payment | 333 940 | 5 | = card_online 260 993 + installments 72 947 → накладений платіж цей крок пропускає |
# | confirmed | 455 371 | 279 | |
# | packed | 429 639 | 106 | 429 639 − 106 = 429 533 = shipped |
# | shipped | 429 533 | 1 121 | 429 533 − 1 121 = 428 412 = arrived |
# | arrived | 428 412 | 845 | 428 412 − 845 = 427 567 = received + returned_to_sender |
# | received | 413 964 | 413 964 | кінцевий |
# | returned_to_sender | 13 603 | 13 603 | кінцевий |
# | cancelled | 45 243 | 45 243 | кінцевий; скасування до пакування |
# 
# Воронка сходиться на кожному кроці → статуси внутрішньо узгоджені. «В дорозі» на кінець знімка: 2 385 замовлень.

# CELL ********************

# Статуси, способи оплати, типи — в одному місці, щоб порівняти словники різних таблиць
# (наприклад: чи ті самі статуси в orders і order_status_history).
display(
    categories_df
    .filter(F.col("is_category") & F.col("column").rlike("status|method|type"))
    .select("table", "column", "n_distinct", "nulls", "top_values")
    .orderBy("column", "table")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 5.6 Які саме значення відрізняються регістром
# Групуємо за `lower(trim(...))` і показуємо групи, де більше одного варіанта написання.

# CELL ********************

# Які назви відрізняються лише регістром/пробілами: групуємо за нормалізованим значенням
for table_name, col in [("shop.cities", "name"), ("shop.pickup_points", "address")]:
    display(
        spark.table(table_name)
        .groupBy(F.lower(F.trim(F.col(col))).alias("normalized"))
        .agg(F.collect_set(col).alias("variants"), F.count("*").alias("rows"))
        .filter(F.size("variants") > 1)
        .limit(10)
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Висновок:**
# - Категорійні колонки (21) чисті: без `NULL`, порожніх рядків, пробілів і варіантів регістру; значення в `snake_case` → у Silver лише `trim` як запобіжник.
# - Брудні лише 2 некатегорійні колонки, і це **не дублікати**: `cities.name` — 2 різні міста `Sulmierzyce` / `SULMIERZYCE` (різні `city_id`, непослідовний регістр); `pickup_points.address` — 2–3 пункти за однією адресою, записаною з різним регістром (`1 Maja 53` / `1 maja 53`), + 58 адрес з пробілами на краях → у Silver лише `trim`; дедуплікація за адресою заборонена, ключ — `point_id`.
# - `NULL` очікувані: `apartment` (приватні будинки), `email` (≈14 %, необов'язковий).
# - Воронка статусів узгоджена: new 475 195 → confirmed → packed → shipped → arrived → received / returned_to_sender; cancelled — до пакування.
# - `awaiting_payment` (333 940) = card_online + installments → накладений платіж цей крок пропускає.
# - `orders.status = new` (29) = `never_updated` з блоку 4 — ті самі замовлення.
# - Для Gold вирішити: що вважати продажем (`received`? без `cancelled` і `returned_to_sender`); `refund` (20 585) — перевірити знак `amount`; `failed` (40 382) не рахувати в оплатах.


# MARKDOWN ********************

# ## 6. Сироти та узгодженість зв'язків
# 
# Чи кожне посилання (`*_id`, `country_code`) знаходить пару в довіднику. **Сирота** — рядок, чий зовнішній ключ вказує на запис, якого немає (наприклад, замовлення покупця, якого немає в `customers`).
# 
# **Навіщо:** у Gold факти з'єднуються з вимірами. Inner join мовчки викине сироти (виручка зменшиться), left join дасть порожній вимір. Від результату залежить, де потрібен **unknown member** (рядок виміру «Невідомо» з ключем `-1`).
# 
# **Як читати:**
# 
# | Колонка | Норма | Якщо ні |
# |---|---|---|
# | `orphan_rows` | 0 | є зламані зв'язки → unknown member у Gold або з'ясувати причину |
# | `orphan_values` | 0 | скільки **різних** ключів відсутні (5 сиріт можуть бути одним ключем) |
# | `null_fk` | залежить від змісту | `NULL` — не сирота: зв'язку немає за змістом (кур'єр без пункту видачі, коренева категорія) |
# | `examples` | `[]` | до 5 відсутніх ключів — щоб подивитися в джерелі |
# | `error` | `NULL` | у списку зв'язків вказано колонку, якої немає |
# 
# Далі — перевірки змісту: тип доставки ↔ заповнені поля (6.2), адреса належить покупцю (6.3), країна замовлення = країна покупця (6.4).


# MARKDOWN ********************

# ### 6.1 Як працює `check_orphans`
# 
# Аналогія: охоронець на вході зі списком запрошених. Кожен гість (рядок дочірньої таблиці) називає ім'я (зовнішній ключ), охоронець шукає його в списку (ключі батьківської таблиці).
# 
# 1. Беремо зовнішній ключ дочірньої таблиці й перейменовуємо на `fk`, а ключ батьківської — теж на `fk`. Однакова назва потрібна, щоб з'єднати `join(..., "fk")`; це працює й тоді, коли таблиця посилається сама на себе (`categories.parent_id`).
# 2. `NULL` відкидаємо (рахуємо окремо як `null_fk`): відсутній зв'язок ≠ зламаний.
# 3. `left_anti` join повертає рядки, для яких **немає пари** у батьківській таблиці. Це і є сироти.
# 4. `distinct()` на ключах батьківської таблиці зменшує дані перед join.
# 
# **Список зв'язків** `relations` — кортежі `(дочірня таблиця, колонка, батьківська таблиця, колонка)`. Задаємо вручну, бо назви не завжди збігаються (`pickup_point_id` → `point_id`).
# Клітинка «непокриті колонки» показує `*_id`, яких у списку немає, щоб не пропустити зв'язок.
# 
# ⚠️ Перевіряємо лише **одноколонкові** зв'язки. Складений зв'язок `payments (order_id, installment_no)` → `payment_schedule` не перевіряємо: графік є лише в розстрочок, тож для звичайних оплат «сирота» була б нормою.


# CELL ********************

def check_orphans(child_table, child_col, parent_table, parent_col):
    """Шукає сироти: значення child_table.child_col (не NULL), яких немає в parent_table.parent_col.
    Повертає словник: рядки, NULL-посилання, рядки-сироти, різні відсутні ключі, приклади."""
    child = spark.table(child_table)
    parent = spark.table(parent_table)
    base = {"child": child_table, "child_col": child_col, "parent": parent_table, "parent_col": parent_col}

    # Захист від помилки в назвах колонок (як у check_key)
    missing = [f"{t}.{c}" for t, c, df in [(child_table, child_col, child), (parent_table, parent_col, parent)]
               if c not in df.columns]
    if missing:
        return {**base, "rows": None, "null_fk": None, "orphan_rows": None, "orphan_values": None,
                "examples": None, "error": f"немає колонок: {missing}"}

    # Однакова назва "fk" з обох боків -> join за назвою, працює й для посилання на себе
    fk = child.select(F.col(child_col).alias("fk"))
    parent_keys = parent.select(F.col(parent_col).alias("fk")).distinct()

    stats = fk.agg(
        F.count("*").alias("rows"),
        F.sum(F.when(F.col("fk").isNull(), 1).otherwise(0)).alias("null_fk"),
    ).first()

    # left_anti: рядки дочірньої таблиці, для яких НЕМАЄ пари в батьківській
    orphans = fk.filter(F.col("fk").isNotNull()).join(parent_keys, "fk", "left_anti")
    orphan_stats = orphans.agg(
        F.count("*").alias("orphan_rows"),
        F.countDistinct("fk").alias("orphan_values"),
    ).first()
    examples = [str(r["fk"]) for r in orphans.distinct().limit(5).collect()]

    return {**base,
            "rows":          stats["rows"],
            "null_fk":       stats["null_fk"],
            "orphan_rows":   orphan_stats["orphan_rows"],
            "orphan_values": orphan_stats["orphan_values"],
            "examples":      examples,
            "error":         None}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# (дочірня таблиця, зовнішній ключ, батьківська таблиця, ключ)
relations = [
    # Факти -> замовлення
    ("shop.order_items",          "order_id",        "shop.orders",             "order_id"),
    ("shop.order_status_history", "order_id",        "shop.orders",             "order_id"),
    ("shop.payments",             "order_id",        "shop.orders",             "order_id"),
    ("shop.payment_schedule",     "order_id",        "shop.orders",             "order_id"),
    ("shop.shipments",            "order_id",        "shop.orders",             "order_id"),
    # Замовлення -> довідники
    ("shop.orders",               "customer_id",     "shop.customers",          "customer_id"),
    ("shop.orders",               "country_code",    "shop.countries",          "country_code"),
    ("shop.orders",               "carrier_id",      "shop.carriers",           "carrier_id"),
    ("shop.orders",               "pickup_point_id", "shop.pickup_points",      "point_id"),
    ("shop.orders",               "address_id",      "shop.customer_addresses", "address_id"),
    # Позиції й ціни -> товари
    ("shop.order_items",          "product_id",      "shop.products",           "product_id"),
    ("shop.product_prices",       "product_id",      "shop.products",           "product_id"),
    ("shop.product_prices",       "country_code",    "shop.countries",          "country_code"),
    # Товари -> бренди, категорії (категорія посилається сама на себе)
    ("shop.products",             "brand_id",        "shop.brands",             "brand_id"),
    ("shop.products",             "category_id",     "shop.categories",         "category_id"),
    ("shop.categories",           "parent_id",       "shop.categories",         "category_id"),
    # Покупці, адреси, географія
    ("shop.customers",            "country_code",    "shop.countries",          "country_code"),
    ("shop.customer_addresses",   "customer_id",     "shop.customers",          "customer_id"),
    ("shop.customer_addresses",   "city_id",         "shop.cities",             "city_id"),
    ("shop.pickup_points",        "city_id",         "shop.cities",             "city_id"),
    ("shop.pickup_points",        "carrier_id",      "shop.carriers",           "carrier_id"),
    ("shop.cities",               "region_id",       "shop.regions",            "region_id"),
    ("shop.regions",              "country_code",    "shop.countries",          "country_code"),
]
print(len(relations), "зв'язків")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Колонки-посилання (*_id, country_code), яких немає в relations.
# Перша колонка таблиці (position = 1) — власний ключ, не посилання.
covered = {(child, col) for child, col, _, _ in relations}
uncovered = [
    (r["table"], r["column"])
    for r in columns_df.filter(
        F.col("column").endswith("_id") | (F.col("column") == "country_code")
    ).collect()
    if (r["table"], r["column"]) not in covered and r["position"] != 1
]
print(uncovered if uncovered else "Усі посилання покриті")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Тест перед циклом: невеликий зв'язок + посилання на себе (у кореневих категорій parent_id = NULL)
print(check_orphans("shop.categories", "parent_id", "shop.categories", "category_id"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Усі зв'язки (≈2–4 хв: для кожного — agg, left_anti join, приклади)
orphans_list = [check_orphans(*rel) for rel in relations]   # *rel розгортає кортеж у 4 аргументи

orphans_schema = """
    child STRING, child_col STRING, parent STRING, parent_col STRING,
    rows BIGINT, null_fk BIGINT, orphan_rows BIGINT, orphan_values BIGINT,
    examples ARRAY<STRING>, error STRING
"""
orphans_df = spark.createDataFrame(orphans_list, schema=orphans_schema)
display(orphans_df.orderBy(F.desc("orphan_rows"), "child", "child_col"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 6.2 Тип доставки ↔ заповнені поля
# 
# Очікування: `pickup_point` → є `pickup_point_id`, немає `address_id`; `courier` → навпаки. Перевізник (`carrier_id`) — в обох.
# Якщо так, `NULL` у цих колонках — норма за змістом, а не втрата даних; у Gold — окремі виміри «пункт видачі» та «адреса» з unknown member для «не застосовується».

# CELL ********************

# Скільки замовлень кожного типу доставки мають NULL у полях доставки
display(
    spark.table("shop.orders")
    .groupBy("delivery_type")
    .agg(
        F.count("*").alias("orders"),
        F.sum(F.when(F.col("pickup_point_id").isNull(), 1).otherwise(0)).alias("no_pickup_point"),
        F.sum(F.when(F.col("address_id").isNull(), 1).otherwise(0)).alias("no_address"),
        F.sum(F.when(F.col("carrier_id").isNull(), 1).otherwise(0)).alias("no_carrier"),
    )
    .orderBy("delivery_type")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 6.3 Адреса доставки належить покупцю?
# 
# Сирота за `address_id` — лише половина перевірки: адреса може існувати, але бути **чужою** (іншого покупця).
# Порівнюємо `orders.customer_id` з `customer_addresses.customer_id` для тієї самої адреси.

# CELL ********************

# Власник адреси (перейменовуємо, щоб не сплутати з customer_id замовлення)
addr_owner = spark.table("shop.customer_addresses").select(
    "address_id", F.col("customer_id").alias("addr_customer_id")
)
addr_cmp = (
    spark.table("shop.orders")
    .filter(F.col("address_id").isNotNull())
    .select("order_id", "customer_id", "address_id")
    .join(addr_owner, "address_id", "left")
)
display(addr_cmp.agg(
    F.count("*").alias("orders_with_address"),
    F.sum(F.when(F.col("customer_id") == F.col("addr_customer_id"), 1).otherwise(0)).alias("own_address"),
    F.sum(F.when(F.col("customer_id") != F.col("addr_customer_id"), 1).otherwise(0)).alias("other_customer"),
    F.sum(F.when(F.col("addr_customer_id").isNull(), 1).otherwise(0)).alias("address_not_found"),
))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 6.4 Країна замовлення = країна покупця?
# 
# Валюту беремо з країни **замовлення** (блок 4). Якщо покупець з UA може замовити в PL — це нормально, але треба знати: тоді «покупці за країною» і «продажі за країною» дадуть різні цифри.

# CELL ********************

cust_country = spark.table("shop.customers").select(
    "customer_id", F.col("country_code").alias("customer_country")
)
display(
    spark.table("shop.orders")
    .select("order_id", "customer_id", F.col("country_code").alias("order_country"))
    .join(cust_country, "customer_id", "left")
    .groupBy("order_country", "customer_country")
    .count()
    .orderBy("order_country", "customer_country")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Висновок:**
# - Сиріт немає: усі 23 зв'язки (`orphan_rows = 0`), список зв'язків повний (непокритих `*_id` немає).
# - `NULL`-посилання лише за змістом: `categories.parent_id` (1 коренева), `orders.address_id` (427 823 = pickup_point), `orders.pickup_point_id` (47 372 = courier).
# - Тип доставки однозначно визначає поля: courier → адреса без пункту, pickup_point → пункт без адреси; `carrier_id` заповнений завжди.
# - Усі 47 372 адреси доставки належать покупцю замовлення.
# - Країна замовлення завжди = країна покупця (UA 343 141, PL 132 054).
# - Рішення для Gold: unknown member (`-1`) у вимірах — не для виправлення даних, а як захист для інкременту і для «не застосовується» (пункт видачі / адреса).

# MARKDOWN ********************

# ## 7. Підсумок: паспорт таблиць
# 
# Зводимо висновки блоків 1–6 у рішення для наступних шарів: роль таблиці, ключ для `MERGE`, режим завантаження, що зробити в Silver, куди таблиця йде в Gold.
# 
# **Як читати:**
# - **Роль:** *факт* — події з сумами й кількостями (рядків багато, ростуть щодня); *вимір* — «хто / що / де» для фактів; *довідник* — маленький вимір, що майже не змінюється.
# - **Завантаження:** `incremental` — лише якщо є надійний водяний знак (блок 4: без `NULL`, не раніше створення, зміна статусу оновлює дату). Немає `updated_at` → `full`, бо зміни рядка (статус, дати доставки) інкремент за датою створення пропустив би.
# - Клітинка нижче — зведення фактів з блоків 1, 3, 6 (числа не переписуємо вручну). `null_fk_cols` — колонки з `NULL`-посиланнями та їх кількість; суму не рахуємо, бо це різні колонки (в `orders`: `address_id` + `pickup_point_id` разом дали б «усі 475 195 замовлень»).

# CELL ********************

# Факти з блоків 1 (огляд), 3 (ключі), 6 (сироти) — в одній таблиці на 17 рядків.
# NULL-посилання не сумуємо (різні колонки!), а перелічуємо: "колонка: кількість".
orphans_by_table = (
    orphans_df.groupBy(F.col("child").alias("table"))
    .agg(
        F.sum("orphan_rows").alias("orphan_rows"),
        F.concat_ws(", ", F.collect_list(
            F.when(F.col("null_fk") > 0,
                   F.concat_ws(": ", F.col("child_col"), F.col("null_fk").cast("string")))
        )).alias("null_fk_cols"),
    )
)
passport_df = (
    profiles_df.select("table", "rows", "n_source_cols", "has_updated_at", "date_cols")
    .join(keys_df.select("table", "key_cols", "key_dup_rows", "full_dup_rows"), "table", "left")
    .join(orphans_by_table, "table", "left")      # довідники без зовнішніх ключів -> NULL
    .fillna({"orphan_rows": 0, "null_fk_cols": ""})
    .orderBy(F.desc("rows"))
)
display(passport_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Паспорт 17 таблиць
# 
# | Таблиця | Рядків | Роль | Ключ (`MERGE`) | Завантаження | Silver | Gold |
# |---|---|---|---|---|---|---|
# | `orders` | 475 195 | факт (заголовок) | `order_id` | **incremental** · `updated_at` | типи | `fact_sales`: дата, покупець, статус, географія доставки; `dim_order_profile` |
# | `order_items` | 944 516 | факт (зерно продажу) | `order_id` + `product_id` | full | типи | `fact_sales`: кількість, сума = `quantity × unit_price` |
# | `order_status_history` | 3 024 900 | журнал подій | `order_id` + `changed_at` | full (кандидат incremental за `changed_at`) | типи | не в Gold; поточний статус — з `orders.status` |
# | `payments` | 762 246 | факт | `payment_id` | full (немає `updated_at`) | типи | `fact_payments`: payment / refund, спосіб, статус |
# | `payment_schedule` | 440 770 | графік розстрочки | `order_id` + `installment_no` | full (статус змінюється) | `due_date` → DATE | не в Gold (за бажанням — прострочені внески) |
# | `shipments` | 429 639 | доставка | `shipment_id` | full (дати доповнюються) | типи | за бажанням — знімок доставки |
# | `customers` | 173 553 | вимір | `customer_id` | **incremental** · `updated_at` | `birth_date` → DATE | `dim_customer`: країна, дата реєстрації, birth_year |
# | `pickup_points` | 85 383 | вимір | `point_id` | full | `trim(address)` | місто пункту видачі → `dim_geography` |
# | `product_prices` | 51 660 | історія цін | `product_id` + `country_code` + `valid_from` | full | типи | не в Gold (ціна продажу — `order_items.unit_price`) |
# | `customer_addresses` | 37 637 | вимір | `address_id` | full | типи | місто кур'єрської доставки → `dim_geography` |
# | `cities` | 18 762 | довідник | `city_id` | full | типи | `dim_geography`: місто |
# | `products` | 2 342 | вимір | `product_id` | full | типи | `dim_product`: назва |
# | `regions` | 40 | довідник | `region_id` | full | — | `dim_geography`: регіон |
# | `brands` | 23 | довідник | `brand_id` | full | — | `dim_product`: бренд |
# | `categories` | 22 | довідник | `category_id` | full | — | `dim_product`: категорія + батьківська (`parent_id`) |
# | `countries` | 2 | довідник | `country_code` | full | — | `dim_geography`: країна, валюта |
# | `carriers` | 2 | довідник | `carrier_id` | full | — | `dim_carrier` |
# 
# **Географія доставки** (блок 6.2): `courier` → `orders.address_id` → `customer_addresses.city_id`; `pickup_point` → `orders.pickup_point_id` → `pickup_points.city_id`. Тип доставки однозначно визначає, звідки брати місто.


# MARKDOWN ********************

# ### Спільні правила для Silver (усі таблиці)
# 
# - Явні типи; `_loaded_at` STRING → TIMESTAMP; `birth_date`, `due_date` → DATE (блок 2).
# - Дедуплікація за ключем перед `MERGE` — як захист: дублікатів зараз немає (блок 3), але обмежень у джерелі не оголошено.
# - `MERGE INTO … ON` ключ із паспорта; повторний запуск не змінює кількість рядків і суми.
# - Категорії чисті (блок 5) → лише `trim` як запобіжник; статуси не перекодовуємо.
# 
# ### Рішення для Gold
# 
# - Unknown member (`-1`) у кожному вимірі: сиріт немає (блок 6), але він захищає інкремент і закриває «не застосовується» (пункт видачі / адреса).
# - Валюта — за країною замовлення (`countries.currency_code`); країна замовлення завжди = країна покупця (блок 6.4).
# - USD: `сума × курс_валюти / курс_USD` на дату замовлення (продажі) і дату платежу (оплати). Курси НБУ — період із даних ± 1 день (20231230 … 20260101) на **місцеву** дату замовлення (`from_utc_timestamp` за `countries.timezone`), блок 8.
# 
# ### Відкриті питання
# 
# | Питання | Де вирішуємо |
# |---|---|
# | Що вважати продажем: усі, крім `cancelled`? без `returned_to_sender`? лише `received`? | Gold / міри |
# | `order_status_history`: рядки лише додаються? (тоді incremental за `changed_at`) | після двох завантажень порівняти |
# | `customers`: що змінилося в 19 233 покупців (SCD 2?) | за бажанням, бонус |


# MARKDOWN ********************

# # 8. Курси НБУ
# 
# Таблиця `nbu.exchange_rates` (ноутбук `load_nbu_rates`). Повноту, дублікати й курс > 0 перевіряє сам ноутбук завантаження — тут лише те, що потрібно для рішень у Silver і Gold.
# 
# | Питання | На яке рішення впливає |
# |---|---|
# | який курс брати: `rate` чи `rate_per_unit`; як змінюється курс на вихідних | формула USD у Silver |
# | чи для кожного замовлення є курс USD і курс його валюти на **місцеву** дату | Gold: жодного замовлення без суми в USD |

# MARKDOWN ********************

# ### 8.1 Огляд курсів
# 
# `exchangedate` — дата, **на яку** діє курс; `calcdate` — дата, **коли** його встановили. `lag_days` = різниця між ними: 1 — встановлено напередодні; більше — курс «переноситься» через вихідні або свята.
# `rate_mismatch` — рядки, де `rate ≠ rate_per_unit × units` (норма 0).

# CELL ********************

# Курси з датами як DATE (у Bronze це текст ДД.ММ.РРРР)
rates = (
    spark.table("nbu.exchange_rates")
    .withColumn("rate_date", F.to_date("exchangedate", "dd.MM.yyyy"))
    .withColumn("calc_date", F.to_date("calcdate", "dd.MM.yyyy"))         # той самий формат — з пам'яті
    .withColumn("lag_days", F.datediff("rate_date", "calc_date"))         # різниця дат у днях
)

# Зведення по валютах
display(
    rates.groupBy("cc").agg(
        F.count("*").alias("rows"),
        F.min("rate_date").alias("first_date"),
        F.max("rate_date").alias("last_date"),
        F.collect_set("units").alias("units"),
        F.min("rate_per_unit").alias("min_rate"),
        F.max("rate_per_unit").alias("max_rate"),
        F.sum(F.when(F.abs(F.col("rate") - F.col("rate_per_unit") * F.col("units")) > 1e-6, 1)
               .otherwise(0)).alias("rate_mismatch"),
    ).orderBy("cc")
)

# Як часто курс встановлено за 1, 2, 3… дні до дати дії
display(rates.groupBy("cc", "lag_days").count().orderBy("cc", "lag_days"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 8.2 Чи вистачить курсів для кожного замовлення
# 
# `created_at` — у UTC (блок 4.5), а курс береться на **місцеву** дату замовлення. Часовий пояс і валюта — з `shop.countries` (`timezone`, `currency_code`), а не вручну в коді.
# Сироти тут — замовлення, для дати яких немає курсу: `left_anti` (як у блоці 6). Для UAH курс не потрібен (= 1).

# CELL ********************

# Місцева дата кожного замовлення: UTC → пояс країни → DATE
orders_local = (
    spark.table("shop.orders").select("order_id", "country_code", "created_at")
    .join(spark.table("shop.countries").select("country_code", "timezone", "currency_code"), "country_code")
    .withColumn("order_date", F.to_date(F.from_utc_timestamp("created_at", F.col("timezone"))))
)

# Замовлення без курсу USD на свою дату
usd_dates = rates.filter(F.col("cc") == "USD").select(F.col("rate_date").alias("order_date"))
no_usd = orders_local.join(usd_dates, "order_date", "left_anti")

# Замовлення без курсу своєї валюти (UAH пропускаємо: курс = 1)
local_rates = rates.select(F.col("cc").alias("currency_code"), F.col("rate_date").alias("order_date"))
no_local = (
    orders_local.filter(F.col("currency_code") != "UAH")
    .join(local_rates, ["currency_code", "order_date"], "left_anti")
)

# Вивести обидві кількості одним рядком
print(f"замовлень без курсу USD: {no_usd.count()}, без курсу своєї валюти: {no_local.count()}")

# Місцеві межі періоду й замовлення, що за місцевим часом припали на 2026 рік
display(
    orders_local.groupBy("country_code").agg(
        F.min("order_date").alias("first_local_date"),
        F.max("order_date").alias("last_local_date"),
        F.sum(F.when(F.year("order_date") == 2026, 1).otherwise(0)).alias("orders_2026"),
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Висновок:**
# 
# - Курси USD і PLN — по 734 на кожен календарний день 2023-12-30 … 2026-01-01; `units` = 1, `rate = rate_per_unit × units` у всіх рядках → у формулі беремо `rate_per_unit`.
# - Діапазон: USD 37.45 … 42.40 грн, PLN 9.28 … 11.80 грн — без нулів і стрибків.
# - Курс на дату встановлюється за 1–3 дні (`calcdate`): будні — напередодні, сб — за 2 дні, нд і пн — за 3. Довших розривів (свята) немає → курс на кожну дату — офіційний, а не наш перенос.
# - Місцева дата замовлення = `from_utc_timestamp(created_at, countries.timezone)` → для **кожного** замовлення є курс USD і курс його валюти (0 і 0 без курсу).
# - Місцеві межі: 01.01.2024 … 01.01.2026 в обох країнах; на 2026 рік припадає по 2 замовлення (UA, PL).
# - Рішення для Silver: таблиця курсів = `(дата DATE, валюта, курс_за_одиницю)` + рядок UAH = 1 не потрібен — у формулі `ЯКЩО валюта = UAH → 1`.

# MARKDOWN ********************

# ## 9. Розвідка для SCD 2 (на очищених даних Silver)

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

S = "lh_silver.shop"

o  = spark.table(f"{S}.orders").alias("o")
ca = spark.table(f"{S}.customer_addresses").alias("ca")
pp = spark.table(f"{S}.pickup_points").alias("pp")

# місто доставки кожного замовлення: кур'єр — адреса, самовивіз — пункт видачі (як у gold_dims)
deliv = (o
    .join(ca, F.col("o.address_id")      == F.col("ca.address_id"), "left")
    .join(pp, F.col("o.pickup_point_id") == F.col("pp.point_id"),   "left")
    .select("o.customer_id", "o.order_id", "o.created_at",
            F.coalesce(F.col("ca.city_id"), F.col("pp.city_id")).alias("city_id")))

# порядок замовлень покупця; місто попереднього замовлення
w = Window.partitionBy("customer_id").orderBy("created_at", "order_id")
seq = (deliv
    .withColumn("prev_city", F.lag("city_id").over(w))
    .withColumn("is_change", F.col("prev_city").isNull() | (F.col("city_id") != F.col("prev_city"))))

per_cust = seq.groupBy("customer_id").agg(
    F.count("*").alias("orders"),
    F.countDistinct("city_id").alias("cities"),
    F.sum(F.col("is_change").cast("int")).alias("versions"),
)

display(per_cust.groupBy("versions").count().orderBy("versions"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

cust = spark.table(f"{S}.customers")

no_orders   = cust.join(per_cust, "customer_id", "left_anti").count()
returns     = per_cust.filter(F.col("versions") > F.col("cities")).count()
ties        = deliv.groupBy("customer_id", "created_at").count().filter("count > 1").count()

first_order = deliv.groupBy("customer_id").agg(F.min("created_at").alias("first_order_at"))
before_reg  = (cust.join(first_order, "customer_id")
                   .filter(F.col("first_order_at") < F.col("registered_at")).count())

total_versions = per_cust.agg(F.sum("versions")).first()[0] + no_orders

print(f"покупців {cust.count()}, без замовлень {no_orders}")
print(f"версій усього (з покупцями без замовлень): {total_versions}")
print(f"покупців, що поверталися в попереднє місто: {returns}")
print(f"однаковий час двох замовлень покупця: {ties}")
print(f"перше замовлення раніше за реєстрацію: {before_reg}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Висновок.** У всіх 173 553 покупців рівно одна версія: жоден не змінював місто доставки, покупців без замовлень немає. SCD 2 за містом доставки на цих даних не дасть історії → `dim_customer` лишається SCD 1 (README, розділ 11).
