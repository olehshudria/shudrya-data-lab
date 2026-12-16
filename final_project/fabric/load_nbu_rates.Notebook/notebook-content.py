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

# # load_nbu_rates
# 
# Завантажує офіційні курси НБУ (USD, PLN → UAH) у `lh_bronze` **сирими**. Запускається з `pl_bronze` активністю Notebook **після** ForEach: період курсів береться з `shop.orders`, тому замовлення мають бути вже завантажені.
# 
# | Крок | Що відбувається |
# |---|---|
# | 1. Параметри | валюти, адреса API, куди писати |
# | 2. Період | `min`/`max(created_at)` з `shop.orders` ± 1 день; немає замовлень → пропуск |
# | 3. Запит | один запит на валюту за весь період |
# | 4. Архів | кожна відповідь — окремий JSON у `Files/`, час запуску в шляху |
# | 5. Перевірки | відповідь коректна й повна; інакше — помилка, таблиця не змінюється |
# | 6. Запис | обидві валюти — **одна** заміна (Overwrite) таблиці |
# | 7. Контроль | рядки по валютах, діапазон дат, підсумок для pipeline |
# 
# **Рішення:**
# - **Період із даних, а не константою** — старіші чи новіші замовлення автоматично отримують курси. ±1 день — запас на часовий пояс `created_at`.
# - **Таблиця — заміна:** ~1,5 тис. рядків, історичні курси НБУ не змінюються → повне перезавантаження дешеве й ідемпотентне (повторний запуск = той самий результат).
# - **JSON — новий файл щоразу:** архів того, що віддав НБУ; можна переграти без API.
# - **Спершу архів, потім перевірки, потім запис:** погана відповідь лишається у файлі для розбору, але не затирає добрі курси.
# - **Порожній Bronze → пропуск без запису**, з повідомленням у виводі активності.
# 
# **Перевірки перед записом:** відповідь 200 і JSON; обидві валюти не порожні; код валюти = запитаний; немає дублікатів `дата + валюта`; курс не NULL і > 0; рівно один курс на кожен день періоду.
# 
# Підключення Fabric до НБУ не потрібне: API відкритий, без ключа — секрету, який треба ховати, немає.


# MARKDOWN ********************

# ## Імпорти
# Усі бібліотеки ноутбука в одному місці; коментар — у якому блоці використовується.

# CELL ********************

from datetime import datetime, timedelta, timezone   # блок 1: мітка запуску (UTC); блок 2: ± запас днів
from pyspark.sql import functions as F               # блок 2: F.min / F.max; далі — колонки таблиці
import requests                                      # блок 3: HTTP-запит до API НБУ

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Параметри
# 
# Перша кодова клітинка — **parameter cell**: значення за замовчуванням, які pipeline може перевизначити (наприклад, інші валюти для тесту). Друга — константи запуску, обчислюються один раз.

# PARAMETERS CELL ********************

# ── Параметри (parameter cell): pipeline може перевизначити їх через Base parameters ──

currencies = ["usd", "pln"]          # коди для valcode в URL — малими літерами; гривня не потрібна (курс = 1)
api_url = "https://bank.gov.ua/NBU_Exchange/exchange_site"   # лише основа, ?start=…&end=… додамо в блоці 3

orders_table = "shop.orders"         # звідки рахуємо період
date_col = "created_at"              # за якою колонкою min / max
margin_days = 1                      # created_at в UTC; місцева дата (Київ +2, Варшава +1) може бути на день пізніше

target_table = "nbu.exchange_rates"  # Delta-таблиця в lh_bronze, режим — заміна
archive_dir = "Files/nbu/raw"        # архів JSON, відносно default lakehouse (lh_bronze)

request_timeout = 30                 # секунд на запит; без тайм-ауту requests може чекати безкінечно

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Один момент часу на весь запуск: однаковий у _loaded_at кожного рядка і в шляху архіву
run_ts = datetime.now(timezone.utc)

loaded_at = run_ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ")   # як _loaded_at у ShopDB-таблицях: string, ISO 8601, UTC
run_id = run_ts.strftime("%Y%m%dT%H%M%SZ")             # для шляху файлів: без двокрапок і пробілів
source_tag = "nbu.exchange_site"                       # як _source у ShopDB (shop.brands): постачальник.ресурс API

print(f"run_id={run_id}, loaded_at={loaded_at}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Перевірка:** `print` показує `run_id` і `loaded_at` в UTC — ці дві мітки пов'яжуть рядки таблиці з файлом архіву.

# MARKDOWN ********************

# ## 2. Період
# 
# Курси потрібні на кожну дату, коли було замовлення. Тому період беремо з даних: найраніший і найпізніший `created_at` у `shop.orders`, плюс запас `margin_days` з кожного боку (часовий пояс).
# 
# | Ситуація | Що робимо |
# |---|---|
# | таблиці `shop.orders` немає (перший запуск) | вихід `skipped`, нічого не пишемо |
# | таблиця є, але порожня (`min` = NULL) | вихід `skipped`, нічого не пишемо |
# | є замовлення | `start` = дата `min` − запас, `end` = дата `max` + запас, формат `РРРРММДД` для URL |
# 
# `notebookutils.notebook.exit(...)` зупиняє ноутбук і передає текст у pipeline (видно у виводі активності Notebook). Таблиця курсів при цьому лишається як була.

# CELL ********************

# ── Крок 1. Чи є таблиця замовлень? ──
if not spark.catalog.tableExists(orders_table):
    notebookutils.notebook.exit(f"skipped: таблиці {orders_table} немає")

# ── Крок 2. Найраніший і найпізніший created_at — одним проходом по таблиці ──
bounds = (
    spark.table(orders_table)
    .agg(
        F.min(date_col).alias("min_ts"),
        F.max(date_col).alias("max_ts"),
    )
    .first()                                 # результат agg — 1 рядок; .first() забирає його в Python
)
min_ts = bounds["min_ts"]                    # Python datetime, наприклад 2023-12-31 22:08:45
max_ts = bounds["max_ts"]

# ── Крок 3. Таблиця є, але порожня → min повертає None ──
if min_ts is None:
    notebookutils.notebook.exit(f"skipped: {orders_table} порожня")

# ── Крок 4. Дата без часу ± запас ──
start_date = min_ts.date() - timedelta(days=margin_days)
end_date   = max_ts.date() + timedelta(days=margin_days)

# ── Крок 5. Формат для URL НБУ: РРРРММДД ──
start_str = start_date.strftime("%Y%m%d")
end_str   = end_date.strftime("%Y%m%d")

print(f"замовлення: {min_ts} … {max_ts}")
print(f"період курсів: {start_str} … {end_str}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Запит до API
# 
# Один запит на валюту за весь період `start_str … end_str`. Функція повертає дві речі:
# - **текст відповіді** — як є, для архіву (блок 4);
# - **список записів** — розібраний JSON, для перевірок і таблиці (блоки 5–6).
# 
# Відповідь не 200 або не JSON → помилка одразу, далі ноутбук не йде.

# CELL ********************

def fetch_rates(currency):
    """Курси однієї валюти за період start_str … end_str.
    Повертає (текст відповіді, список записів)."""

    url = f"{api_url}?start={start_str}&end={end_str}&valcode={currency}&json"

    response = requests.get(url, timeout=request_timeout) # HTTP-запит: «дай дані за адресою»
    response.raise_for_status()                           # статус не 200 → помилка тут, а не далі
    records = response.json()                             # текст JSON → список Python-словників
    return response.text, records


raw_by_currency = {}       # валюта → текст відповіді (для архіву)
records_by_currency = {}   # валюта → список записів

for currency in currencies:
    raw_text, records = fetch_rates(currency)
    raw_by_currency[currency] = raw_text
    records_by_currency[currency] = records
    print(f"{currency}: {len(records)} записів")

# Подивитися, як виглядає один запис: назви полів і формат дати
print(records_by_currency["usd"][0])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Архів
# 
# Кожна відповідь НБУ — окремий файл **як є**, до будь-яких перевірок:
# `Files/nbu/raw/<run_id>/<валюта>.json`
# 
# Одна тека на запуск: видно, що саме прийшло в конкретний запуск, і файл пов'язаний з `_loaded_at` у таблиці через ту саму мітку `run_id`. Якщо перевірки (блок 5) впадуть, файл лишиться для розбору.

# CELL ********************

for currency, raw_text in raw_by_currency.items():           # пари «валюта → текст» зі словника
    path = f"{archive_dir}/{run_id}/{currency}.json"         # тека запуску / файл валюти
    notebookutils.fs.put(path, raw_text, True)               # записати текст у файл lakehouse
    print("збережено:", path)

# Перевірка: що лежить у теці цього запуску
for f in notebookutils.fs.ls(f"{archive_dir}/{run_id}"):
    print(f.name, f.size, "байт")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Перевірки перед записом
# 
# Спершу збираємо **всі** проблеми в список `errors` (5a), потім один вердикт (5b): є проблеми → помилка, таблиця не змінюється; немає → запис.
# 
# | Перевірка | Чому |
# |---|---|
# | відповідь не порожня | порожній список затер би курси |
# | `cc` = запитана валюта | API повертає код ВЕЛИКИМИ — порівнюємо через `upper()` |
# | `rate_per_unit` не NULL і > 0 | інакше NULL або 0 у сумах USD |
# | немає дублікатів дат | дубль подвоїть суми після join у Silver |
# | дат рівно стільки, скільки днів у періоді; перша = `start`, остання = `end` | НБУ дає курс на кожен календарний день (блок 3) → будь-яка розбіжність = неповна відповідь |

# CELL ********************

expected_days = (end_date - start_date).days + 1     # скільки днів у періоді, включно з обома краями
errors = []                                          # сюди складаємо описи проблем

for currency, records in records_by_currency.items():
    cur = currency.upper()                           # 'usd' → 'USD', як у полі cc

    # 1. Відповідь не порожня (інакше решту перевірок робити нема з чим)
    if len(records) == 0:
        errors.append(f"{cur}: порожня відповідь")
        continue

    # 2. Код валюти в кожному записі = запитаний
    wrong_cc = {r["cc"] for r in records if r["cc"] != cur}
    if wrong_cc:
        errors.append(f"{cur}: чужі коди валют {wrong_cc}")

    # 3. Курс за одиницю не NULL і > 0
    bad_rate = [r["exchangedate"] for r in records
                if r["rate_per_unit"] is None or r["rate_per_unit"] <= 0]
    if bad_rate:
        errors.append(f"{cur}: некоректний курс на {len(bad_rate)} дат, напр. {bad_rate[:3]}")

    # 4. Немає дублікатів дат
    dates = [r["exchangedate"] for r in records]
    unique_dates = set(dates)
    if len(dates) != len(unique_dates):
        errors.append(f"{cur}: дублікати дат ({len(dates) - len(unique_dates)})")

    # 5. Повнота: кількість і межі періоду (текст 'ДД.ММ.РРРР' → дата)
    parsed = sorted(datetime.strptime(d, "%d.%m.%Y").date() for d in unique_dates)
    if len(parsed) != expected_days:
        errors.append(f"{cur}: {len(parsed)} дат замість {expected_days}")
    if parsed[0] != start_date or parsed[-1] != end_date:
        errors.append(f"{cur}: межі {parsed[0]} … {parsed[-1]} ≠ {start_date} … {end_date}")

    print(f"{cur}: {len(records)} записів, {parsed[0]} … {parsed[-1]}")

print(f"очікувано днів: {expected_days}; проблем: {len(errors)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if errors:
    raise ValueError("Перевірки не пройдено:\n" + "\n".join(errors))
print("✅ Усі перевірки пройдено — можна записувати")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Запис
# 
# Обидві валюти — **один** DataFrame і **одна** заміна таблиці: або оновлюються обидві, або жодна.
# 
# - Поля API — без перейменувань і без зміни типів (Bronze = сирі дані); `exchangedate` лишається текстом `ДД.ММ.РРРР` — у DATE перетворить Silver.
# - Додаємо технічні колонки, як у таблиць ShopDB: `_source` = `nbu.exchange_site`, `_loaded_at` — мітка запуску (та сама, що в імені теки архіву).
# - Схема задана явно: Spark не вгадує типи, а поле `special` (завжди NULL) не ламає визначення типу.

# CELL ********************

# Явна схема: поля API + технічні колонки. `group` — у зворотних лапках, бо GROUP — слово SQL
rates_schema = """
    exchangedate STRING, r030 INT, cc STRING, txt STRING, enname STRING,
    rate DOUBLE, units INT, rate_per_unit DOUBLE, `group` STRING,
    calcdate STRING, special STRING,
    _source STRING, _loaded_at STRING
"""

# Один список рядків з обох валют + технічні колонки до кожного запису
rows = []
for records in records_by_currency.values():             # лише значення словника (списки записів)
    for r in records:
        rows.append({**r, "_source": source_tag, "_loaded_at": loaded_at})

rates_df = spark.createDataFrame(rows, schema=rates_schema)
print(f"рядків: {rates_df.count()}, колонок: {len(rates_df.columns)}")

# Одна заміна таблиці
(
    rates_df.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(target_table)
)
print(f"записано в {target_table}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Контроль
# 
# Читаємо таблицю **назад** (а не DataFrame з пам'яті) — так перевіряємо те, що реально лягло в lakehouse.
# 
# | Показник | Норма |
# |---|---|
# | `rows` по кожній валюті | = кількість днів періоду |
# | `first_date` … `last_date` | = `start` … `end` |
# | `loads` (різних `_loaded_at`) | 1 — таблиця замінена одним записом, хвостів старих запусків немає |
# | файли архіву `<run_id>/<валюта>.json` | є для кожної валюти → рядки таблиці пов'язані з файлом |
# 
# Підсумок іде в `notebookutils.notebook.exit` → видно у виводі активності Notebook у pipeline.

# CELL ********************

# Таблиця, як вона лежить у lakehouse: по валютах
check_df = (
    spark.table(target_table)
    .withColumn("rate_date", F.to_date("exchangedate", "dd.MM.yyyy"))   # текст ДД.ММ.РРРР → DATE (лише для перевірки)
    .groupBy("cc")
    .agg(
        F.count("*").alias("rows"),
        F.min("rate_date").alias("first_date"),
        F.max("rate_date").alias("last_date"),  
        F.countDistinct("_loaded_at").alias("loads"),                   # скільки РІЗНИХ міток завантаження
    )
    .orderBy("cc")
)
display(check_df)

# Скільки рядків у таблиці всього
total = spark.table(target_table).count()

# Архів цього запуску на місці?
missing = [c for c in currencies
           if not notebookutils.fs.exists(f"{archive_dir}/{run_id}/{c}.json")]
if missing:
    raise ValueError(f"немає файлів архіву для {missing} у {archive_dir}/{run_id}")

summary = f"ok: {total} рядків, {start_str}…{end_str}, run_id={run_id}"
print(summary)
notebookutils.notebook.exit(summary)                              # підсумок → pipeline

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Висновок (станом на 11.12.2026)
# 
# - **Результат:** `nbu.exchange_rates` — 1 468 рядків (USD і PLN по 734), період 2023-12-30 … 2026-01-01; архів `Files/nbu/raw/<run_id>/usd.json, pln.json` (≈150 КБ кожен).
# - **API НБУ** дає курс на **кожен календарний день**, включно з вихідними (`calcdate` — дата встановлення, `exchangedate` — дата дії). Тому перевірка повноти точна: дат = днів періоду.
# - **Поля для Silver:** `exchangedate` — текст `ДД.ММ.РРРР` → DATE; `cc` — ВЕЛИКИМИ; у формулі брати `rate_per_unit` (курс за 1 одиницю), а не `rate`.
# - **Ідемпотентність:** повторний запуск дає ту саму таблицю (`loads = 1`) і лише нову теку в архіві.
# - **Захист:** погана відповідь лишається в архіві, але таблиця не змінюється — ноутбук падає до запису, pipeline червоний.
# - **Порожній Bronze** → `exit("skipped: …")` без запису.
# - **Виклик:** активність `Load NBU rates` у `pl_bronze` після ForEach (On success), Base parameters порожні; профілювання курсів — блок 8 у `profile_bronze` (замовлень без курсу: 0).

