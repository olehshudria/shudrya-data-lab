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

# # log_table_load
# 
# Записує журнал завантаження в `control.tables_to_load`: час, кількість скопійованих рядків і — для incremental-таблиць — новий водяний знак (`last_watermark`). Викликається з `pl_bronze` у кожній ітерації ForEach — після успішної Copy data однієї таблиці. Підсумок (режим, рядки, закладка) повертає через `exit` — його видно в Output pipeline.
# 
# | Параметр | Звідки | Що означає |
# |---|---|---|
# | `source_schema`, `source_table` | `item()` | ключ рядка таблиці керування |
# | `rows_copied` | output Copy data → `rowsCopied` | скільки рядків завантажено |
# | `loaded_at` | `pipeline().TriggerTime` | час завантаження |
# 
# Решту ноутбук бере з рядка цієї таблиці в `control.tables_to_load`: назву таблиці в Bronze, `load_type`, `watermark_column` і попередню закладку `last_watermark`.

# MARKDOWN ********************

# ## Імпорти
# 
# - `DeltaTable` — доступ до Delta-таблиці для операції `update` (аналог SQL `UPDATE`).
# - `functions as F` — функції для роботи з колонками: `F.col`, `F.lit`, `F.to_timestamp`.
# - `spark.sql.session.timeZone = UTC` — закладка записується як текст із часовим поясом; фіксуємо UTC, щоб текст не залежав від налаштувань середовища (у Bronze і в джерелі час — UTC).

# CELL ********************

from delta.tables import DeltaTable
from pyspark.sql import functions as F
spark.conf.set("spark.sql.session.timeZone", "UTC")   # закладка завжди в UTC, незалежно від середовища

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Параметри
# 
# Клітинка нижче позначена як **Parameters**. Під час запуску з `pl_bronze` Fabric вставляє
# після неї клітинку зі значеннями з pipeline, і вони замінюють тестові.
# 
# Тестові значення — лише для ручної перевірки.
# ⚠️ Ручний **Run all** справді оновить журнал для `shop.pickup_points` тестовими даними.
# Це не страшно (наступний запуск pipeline перезапише), але варто пам'ятати.

# PARAMETERS CELL ********************

# Параметри від pl_bronze (тут — тестові значення для ручного запуску)

source_schema = 'shop'
source_table = 'pickup_points'
rows_copied = 85383
loaded_at = '2026-12-10T13:34:14.3154891Z'

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Налаштування таблиці
# 
# Читаємо рядок цієї таблиці з `control.tables_to_load` **до** оновлення журналу: потрібні `target_*`, `load_type`, `watermark_column` і **стара** закладка.
# 
# **Навіщо `cfg`.** Pipeline передає лише ключ таблиці (`source_schema` + `source_table`), кількість рядків і час. Решта налаштувань лежить в одному рядку таблиці керування — `.first()` забирає цей рядок у Python як об'єкт `Row`, з якого поля читаються як зі словника: `cfg["load_type"]`.
# 
# ⚠️ Умова режиму нижче має **збігатися** з умовою в Copy data `pl_bronze` (запит і Table action): ноутбук не знає, що реально зробив Copy, — він повторює те саме рішення.
# 
# | `load_type` | `last_watermark` | Режим |
# |---|---|---|
# | `full` | будь-який | full |
# | `incremental` | NULL | full (перше завантаження / перезаливка) |
# | `incremental` | є | incremental |

# CELL ********************

# Рядок налаштувань цієї таблиці — читаємо ДО оновлення журналу (потрібна стара закладка)
cfg = (
    spark.table("control.tables_to_load")
    .filter((F.col("source_schema") == source_schema) & (F.col("source_table") == source_table))
    .first()                                              # перший (єдиний) рядок → Python-об'єкт Row
)

# Перевірки конфігурації — зрозуміла помилка замість «NoneType is not subscriptable»
if cfg is None:
    raise ValueError(f"Немає рядка {source_schema}.{source_table} у control.tables_to_load")
if cfg["load_type"] == "incremental" and not cfg["watermark_column"]:
    raise ValueError(f"{source_schema}.{source_table}: incremental без watermark_column")

target = f"{cfg['target_schema']}.{cfg['target_table']}"  # таблиця в Bronze, напр. shop.orders
is_incremental = cfg["load_type"] == "incremental"
old_wm = cfg["last_watermark"]                            # закладка до цього завантаження; None, якщо її немає

# Який режим реально відпрацював Copy: incremental лише за наявності закладки
mode = "incremental" if is_incremental and old_wm is not None else "full"

print(f"{source_schema}.{source_table} → {target}: load_type={cfg['load_type']}, mode={mode}, old_wm={old_wm}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Новий водяний знак
# 
# Лише для incremental: `MAX(watermark_column)` з таблиці **в Bronze** — межа того, що реально завантажено.
# 
# Формат — рядок `yyyy-MM-dd HH:mm:ss.SSSSSS+00:00`:
# - `SSSSSS` — мікросекунди: обрізання до секунд змусило б читати межовий рядок повторно;
# - `xxx` → `+00:00` — явно UTC (сесію зафіксовано в клітинці 3): PostgreSQL зрозуміє однаково для `timestamp` і `timestamptz`. Без фіксації пояс брався б із налаштувань середовища, і для колонки `timestamp` без поясу зсув відкинувся б — частину рядків було б пропущено.
# 
# Для full-таблиць закладку не чіпаємо (лишається NULL).

# CELL ********************

# Новий водяний знак = найбільше значення watermark_column серед того, що ВЖЕ лежить у Bronze
new_wm = None
if is_incremental:
    new_wm = (
        spark.table(target)
        .agg(F.date_format(F.max(cfg["watermark_column"]), "yyyy-MM-dd HH:mm:ss.SSSSSSxxx"))
        .first()[0]                                       # перший рядок → перше (єдине) значення
    )

print(f"new_wm = {new_wm}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Оновлення журналу
# 
# Знаходимо в `control.tables_to_load` рядок завантаженої таблиці й записуємо в нього час і кількість рядків.
# 
# ### Як читати `DeltaTable.update`
# 
# | Код | Аналог у SQL | Що означає |
# |---|---|---|
# | `DeltaTable.forName(spark, "control.tables_to_load")` | `UPDATE control.tables_to_load` | яку таблицю змінюємо |
# | `condition=(...) & (...)` | `WHERE ... AND ...` | які рядки змінюємо — за ключем `source_schema` + `source_table` |
# | `F.col("назва")` | назва колонки | колонка **таблиці** |
# | `== змінна` | `= значення` | порівняння зі значенням **параметра** ноутбука |
# | `set={"колонка": значення}` | `SET колонка = значення` | що записати |
# | `F.lit(змінна)` | значення | «це дані, а не код» |
# | `F.to_timestamp(...)` | `CAST(... AS TIMESTAMP)` | текст ISO → дата й час |
# 
# ### Чому не `spark.sql(..., args=...)`
# 
# Параметризований SQL безпечний, але Delta `UPDATE` не підставляє в себе параметри
# (помилка `UNBOUND_SQL_PARAMETER`). `DeltaTable` API дає той самий захист:
# значення передаються через `F.lit` і ніколи не стають частиною тексту запиту —
# апостроф чи SQL-ін'єкція в значенні нічого не зламають.
# 
# ⚠️ Кожну умову перед `&` беремо в дужки: без них Python спершу виконає `&`, а потім `==`.
# 
# Для incremental-таблиць разом із журналом записуємо `last_watermark` — в одному `update`, тож журнал і закладка не можуть розійтися.
# 
# ⚠️ ForEach у `pl_bronze` — послідовний. Якщо зробити його паралельним, кілька `update` однієї маленької таблиці одночасно конфліктуватимуть (Delta перезаписує той самий файл) — тоді потрібні повтори активності або журнал після циклу.


# CELL ********************

# Що записати в журнал: завжди — час і рядки; для incremental — ще й нову закладку
changes = {
    "last_rows":      F.lit(rows_copied),
    "last_loaded_at": F.to_timestamp(F.lit(loaded_at)),
}
if is_incremental:
    changes["last_watermark"] = F.lit(new_wm)                               # додати в словник ключ last_watermark

# Оновлюємо рядок цієї таблиці (значення — через F.lit, не в тексті SQL)
table_for_change = DeltaTable.forName(spark, "control.tables_to_load")
table_for_change.update(
    condition=(F.col("source_schema") == source_schema) & (F.col("source_table") == source_table),
    set=changes,
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Контроль
# 
# Показує рядок журналу **саме цієї** таблиці після оновлення.
# Під час запуску з pipeline цей вивід зберігається в історії запуску (Monitor → запуск → ноутбук),
# тож можна перевірити, що саме записано, без окремих запитів.

# CELL ********************

display(spark.table("control.tables_to_load").filter((F.col("source_schema") == source_schema) & (F.col("source_table") == source_table)))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Підсумок
# 
# Повертає в pipeline один рядок: таблиця, режим, кількість рядків, закладка. У pipeline він у Output активності `Log table load` → `exitValue`. Неочікуваний `full` для incremental-таблиці = закладку обнулено.
# 
# ⚠️ `exit` зупиняє ноутбук — тому ця клітинка остання.

# CELL ********************

# Підсумок для Output pipeline: incremental — від якої закладки; full — скільки рядків і яка закладка тепер
if mode == "incremental":
    summary = f"{source_table}: incremental від {old_wm}, {rows_copied} рядків, W={new_wm}"
else:
    reason = " (закладки не було — повне завантаження)" if is_incremental else ""
    summary = f"{source_table}: full{reason}, {rows_copied} рядків" + (f", W={new_wm}" if new_wm else "")

notebookutils.notebook.exit(summary)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
