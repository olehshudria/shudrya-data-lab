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

# # gold_checks
# 
# Перевірки цілісності зірки в lh_gold.dbo після побудови вимірів і фактів:
# 
# - у фактах немає рядків без пари у вимірах (сиріт);
# - ключі вимірів унікальні — без цього зв'язок «один до багатьох» у семантичній моделі неможливий;
# - **повна звірка USD**: кожен рядок обох фактів перераховується за курсом НБУ й порівнюється з сумою в Gold;
# - ручний перерахунок USD для кількох замовлень з України й Польщі та одного платежу розстрочки — ілюстрація формули для людини.
# 
# Сирота, дубль ключа або розбіжність USD зупиняють ноутбук помилкою, тож у pipeline наступні кроки не виконуються. Ключ −1 (невідомий член виміру) — не помилка: рядок має пару, вона лише показується окремо. Остання клітинка повертає короткий підсумок у pipeline.

# MARKDOWN ********************

# ## Імпорти

# CELL ********************

from pyspark.sql import functions as F

G = "lh_gold.dbo"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Сироти
# 
# Для кожної пари «факт → вимір»: скільки рядків факту мають ключ, якого немає у вимірі (orphans), і скільки мають ключ −1 (unknown).

# CELL ********************

REL = [
    ("fact_sales",    "date_key",          "dim_date"),
    ("fact_sales",    "customer_key",      "dim_customer"),
    ("fact_sales",    "product_key",       "dim_product"),
    ("fact_sales",    "geography_key",     "dim_geography"),
    ("fact_sales",    "carrier_key",       "dim_carrier"),
    ("fact_sales",    "order_profile_key", "dim_order_profile"),
    ("fact_payments", "date_key",          "dim_date"),
    ("fact_payments", "customer_key",      "dim_customer"),
    ("fact_payments", "geography_key",     "dim_geography"),
    ("fact_payments", "order_profile_key", "dim_order_profile"),
]

res = []
for fact, key, dim in REL:
    f = spark.table(f"{G}.{fact}")
    d = spark.table(f"{G}.{dim}").select(key)
    orphans = f.join(d, key, "left_anti").count()
    unknown = f.filter(F.col(key) == -1).count()
    res.append((fact, key, dim, orphans, unknown))

spark.createDataFrame(res, "fact string, key string, dim string, orphans long, unknown long").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Унікальність ключів вимірів і підсумок
# 
# Кожен ключ виміру має зустрічатися рівно один раз. Після цього — умова зупинки: сироти або дублі → помилка.

# CELL ********************

DIMS = sorted({(dim, key) for _, key, dim in REL})

dup = []
for dim, key in DIMS:
    d = spark.table(f"{G}.{dim}")
    total = d.count()
    uniq  = d.select(key).distinct().count()
    dup.append((dim, key, total, uniq, total - uniq))

spark.createDataFrame(dup, "dim string, key string, rows long, uniq long, dup long").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

bad_orphans = [r for r in res if r[3] > 0]
bad_dups    = [r for r in dup if r[4] > 0]

assert not bad_orphans, f"сироти: {bad_orphans}"
assert not bad_dups,    f"дублі ключів у вимірах: {bad_dups}"
print("зірка цілісна: сиріт 0, ключі вимірів унікальні")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Повна звірка USD
# 
# Для **кожного** рядка `fact_sales` і `fact_payments` курс знову шукається прямо в таблиці НБУ за `date_key` і валютою, сума перераховується в USD і порівнюється з колонкою факту. Перевіряються три пари: `line_amount → line_amount_usd`, `amount → amount_usd`, `net_amount → net_amount_usd`.
# 
# - `no_rate` — рядки, для яких курс не знайшовся; має бути 0;
# - `max_diff` — найбільша різниця між USD у факті й перерахунком; допустимо не більше 0,000001 (суми у факті округлені до 6 знаків).
# 
# Порушення зупиняє ноутбук.
# 
# **Чому перевіряється вся таблиця, а не лише змінені рядки (свідоме рішення).** Факти щоразу перераховуються з Silver повністю, а MERGE записує лише зміни, тож окремого «сьогоднішнього інкременту» немає. Головне ж — цілісність є властивістю всієї таблиці: старі рядки можуть зламатися без оновлення факту (перебудова виміру, виправлений курс НБУ, відкат версії Delta). Перевірка свідомо не залежить від логіки побудови факту, щоб помилка в цій логіці не сховала сама себе. Ціна — до хвилини на ~1,7 млн рядків при щоденному запуску. Якщо обсяг зросте на порядки, план такий: щодня — лише змінені рядки (Delta Change Data Feed), раз на тиждень — повна перевірка.


# CELL ********************

rates = (spark.table("lh_silver.nbu.exchange_rates")
           .withColumn("date_key", F.date_format("rate_date", "yyyyMMdd").cast("int")))

cur_nbu = rates.select("date_key", "currency_code", F.col("rate_per_unit").alias("cur_nbu"))
usd_nbu = (rates.filter(F.col("currency_code") == "USD")
                .select("date_key", F.col("rate_per_unit").alias("usd_nbu")))

def usd_diff(fact, amount, amount_usd):
    """Звіряє USD-колонку факту з перерахунком за курсом НБУ: рядки, без курсу, найбільша розбіжність."""
    t = (spark.table(f"{G}.{fact}")
           .join(cur_nbu, ["date_key", "currency_code"], "left")
           .join(usd_nbu, "date_key", "left")
           .withColumn("cur_nbu", F.when(F.col("currency_code") == "UAH", F.lit(1)).otherwise(F.col("cur_nbu")))
           .withColumn("usd_check", F.col(amount) * F.col("cur_nbu") / F.col("usd_nbu")))
    return t.agg(
        F.count("*").alias("rows"),
        F.sum(F.col("usd_check").isNull().cast("int")).alias("no_rate"),
        F.max(F.abs(F.col(amount_usd) - F.col("usd_check"))).alias("max_diff"),
    ).first()

CHECKS = [
    ("fact_sales",    "line_amount", "line_amount_usd"),
    ("fact_payments", "amount",      "amount_usd"),
    ("fact_payments", "net_amount",  "net_amount_usd"),
]

usd_res = []
for fact, amount, amount_usd in CHECKS:
    m = usd_diff(fact, amount, amount_usd)
    usd_res.append((fact, amount_usd, m["rows"], m["no_rate"], float(m["max_diff"])))

spark.createDataFrame(usd_res, "fact string, col string, rows long, no_rate long, max_diff double").show(truncate=False)

TOL = 0.000001
bad_usd = [r for r in usd_res if r[3] > 0 or r[4] > TOL]
assert not bad_usd, f"USD не збігається з курсом НБУ: {bad_usd}"
print("USD у фактах = перерахунок за курсом НБУ для всіх рядків")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Ручний перерахунок USD
# 
# **Що перевіряємо.** Суми в USD у фактах рахує код. Тут кілька з них рахуємо калькулятором і порівнюємо: так видно, що код бере **правильний курс** (з таблиці НБУ, на правильну дату) і **правильно множить і ділить**.
# 
# **Формула.** НБУ публікує курси лише до гривні, тому шлях іде через гривню:
# 
# `сума_USD = сума_у_валюті × курс_валюти_до_гривні / курс_USD_до_гривні`
# 
# | Крок | Приклад: 1 000 PLN, курс PLN 10,00 грн, курс USD 40,00 грн |
# |---|---|
# | 1. Валюта → гривня: сума × курс валюти | 1 000 × 10,00 = 10 000 грн |
# | 2. Гривня → долар: гривні / курс USD | 10 000 / 40,00 = 250 USD |
# 
# Для гривні крок 1 нічого не змінює (курс = 1): `сума_USD = сума / курс_USD`.
# 
# **Курс на яку дату.** Продаж — на локальну дату замовлення (`date_key` у fact_sales). Платіж — на локальну дату платежу (`date_key` у fact_payments).
# 
# **Звідки курс.** Прямо з таблиці НБУ `lh_silver.nbu.exchange_rates`, а не з колонок факту: інакше факт перевіряв би сам себе.
# 
# **Вибірка.** Перші два замовлення в гривні й перші два в злотих (за `order_id`, тож щоразу ті самі) і всі платежі однієї розстрочки в злотих.
# 
# **Чому ручна частина лишається в цьому ноутбуці (свідоме рішення).** Клітинки 11–16 — ілюстрація формули для людини: вони нічого не зупиняють, а повну автоматичну звірку USD робить клітинка 10. Їх можна було б винести в окремий ноутбук поза pipeline, але вони лишені тут, бо:
# 
# - усі перевірки Gold зібрані в одному місці — всі бачать і автоматичну, і ручну частину поруч;
# - вибірка детермінована (`orderBy("order_id")`), тож при кожному запуску показуються ті самі замовлення, і таблиця ручного розрахунку не застаріває;
# - ціна — близько 25 секунд на запуск pipeline, що для щоденного оновлення неістотно.
# 
# Якщо час pipeline стане важливим, клітинки 11–16 переносяться в окремий ноутбук без змін у коді.


# CELL ********************

rates = spark.table("lh_silver.nbu.exchange_rates")

# Курси НБУ на потрібні дати — з ними звіряємо факт
def show_rates(date_keys):
    """Курси USD і PLN з таблиці НБУ на задані дати (date_key у форматі yyyyMMdd)."""
    (rates.withColumn("date_key", F.date_format("rate_date", "yyyyMMdd").cast("int"))
          .filter(F.col("date_key").isin(date_keys) & F.col("currency_code").isin("USD", "PLN"))
          .select("date_key", "currency_code", "rate_per_unit")
          .orderBy("date_key", "currency_code")
          .show(truncate=False))

# Продажі: сума замовлення = сума його рядків, у валюті й у USD
fs = spark.table(f"{G}.fact_sales")

orders = (fs.groupBy("order_id", "date_key", "currency_code")
            .agg(F.sum("line_amount").alias("сума"),
                 F.sum("line_amount_usd").alias("сума_USD")))

# 2 замовлення в гривні + 2 у злотих; orderBy робить вибірку однаковою при кожному запуску
sample = (orders.filter(F.col("currency_code") == "UAH").orderBy("order_id").limit(2)
          .unionByName(orders.filter(F.col("currency_code") == "PLN").orderBy("order_id").limit(2)))

sample.show(truncate=False)
show_rates([r["date_key"] for r in sample.collect()])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Платежі розстрочки
# 
# Одне замовлення в злотих, оплачене частинами. Кожен платіж перераховується за курсом **на свою дату**, тож однакові суми в злотих дають різні суми в USD. Повернення мали б від'ємний `net_amount`, невдалі спроби — 0.

# CELL ********************

fp = spark.table(f"{G}.fact_payments")

# Замовлення в злотих, де був щонайменше 3-й платіж розстрочки (перше за order_id)
inst_order = (fp.filter((F.col("currency_code") == "PLN") & (F.col("installment_no") == 3))
                .orderBy("order_id").first()["order_id"])

# Усі платежі цього замовлення: у кожного своя дата, отже, свій курс
pays = (fp.filter(F.col("order_id") == inst_order)
          .select("payment_id", "installment_no", "date_key", "payment_type", "status",
                  "net_amount", "net_amount_usd")
          .orderBy("date_key", "payment_id"))

pays.show(truncate=False)
show_rates([r["date_key"] for r in pays.collect()])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Ручний перерахунок USD — результат
# 
# Курси — з виводу `show_rates` (таблиця НБУ), суми й «USD у Gold» — з виводу фактів. Розрахунок записано формулою, щоб його можна було повторити.
# 
# | Що | date_key | Сума у валюті | Курс валюти, грн | Курс USD, грн | Розрахунок | USD вручну | USD у Gold | Збіг |
# |---|---|---|---|---|---|---|---|---|
# | замовлення 1 (UAH) | 20240101 | 6 099,00 | 1 | 38,002000 | 6 099,00 × 1 / 38,002 | 160,491553 | 160,491553 | ✅ |
# | замовлення 2 (UAH) | 20240101 | 56 999,00 | 1 | 38,002000 | 56 999,00 × 1 / 38,002 | 1 499,894742 | 1 499,894742 | ✅ |
# | замовлення 170 (PLN) | 20240101 | 1 427,00 | 9,679600 | 38,002000 | 1 427,00 × 9,6796 = 13 812,7892 грн; / 38,002 | 363,475322 | 363,475322 | ✅ |
# | замовлення 171 (PLN) | 20240101 | 13 199,99 | 9,679600 | 38,002000 | 13 199,99 × 9,6796 = 127 770,6232 грн; / 38,002 | 3 362,207863 | 3 362,207863 | ✅ |
# | платіж 12855, розстрочка 2/6 (PLN) | 20240129 | 164,66 | 9,377100 | 37,781100 | 164,66 × 9,3771 = 1 544,0333 грн; / 37,7811 | 40,867875 | 40,867875 | ✅ |
# 
# Усі п'ять сум збіглися до 6-го знака після коми. Платіж 12855 перераховано за курсом **29.01.2024** — датою платежу, а не датою замовлення (01.01.2024): за курсом дати замовлення вийшло б 164,66 × 9,6796 / 38,002 = 41,941028 USD.


# MARKDOWN ********************

# ## Висновок
# 
# Станом на 15.12.2026, запуск після повного оновлення Gold.
# 
# | Перевірка | Результат |
# |---|---|
# | Сироти: 10 зв'язків «факт → вимір» | 0 у кожному |
# | Рядки з ключем −1 (невідомий член виміру) | 0 у кожному |
# | Унікальність ключів 6 вимірів | дублів 0 |
# | Повна звірка USD: усі рядки fact_sales (944 516) і fact_payments (762 246; amount і net_amount) | без курсу 0, найбільша розбіжність ≤ 0,000001 |
# | Ручний перерахунок USD: 4 замовлення (UAH, PLN) і платіж розстрочки (PLN) | збіг до 6-го знака після коми |
# 
# **Що це означає.**
# 
# - Кожен рядок обох фактів знаходить свій рядок у кожному вимірі: у семантичній моделі жоден продаж чи платіж не випаде з фільтрів.
# - Ключ −1 — не порушення: це справжній рядок «Невідомо» у вимірі, і такі продажі враховуються в загальній сумі. Зараз таких рядків немає.
# - Ключі вимірів унікальні, тож зв'язки «один до багатьох» у моделі можливі. Дубль ключа задвоював би суми.
# - Суми в USD рахуються за курсом НБУ на правильну дату — для продажу дата замовлення, для платежу дата платежу — і це підтверджено для всіх рядків, а не лише для вибірки.
# 
# **Спостереження.** Шість платежів розстрочки — 5 × 164,66 PLN і останній 164,70 (копійки залишку від ділення на 6 частин) — дали від 40,87 до 41,94 USD: та сама сума в злотих коштує в доларах по-різному залежно від курсу на день платежу.
# 
# **Межі ручної частини.** Чотири замовлення з ручної вибірки — від 01.01.2024, тож вручну для продажів перевірено курси одного дня. Усі інші дати покриває повна автоматична звірка.


# CELL ********************

# Підсумок у pipeline: видно у вікні запуску активності (exitValue)
total_rows = sum(r[2] for r in usd_res if r[1] != "net_amount_usd")
notebookutils.notebook.exit(
    f"ok: сиріт 0, дублів ключів 0, USD = НБУ для {total_rows} рядків фактів"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
