# Міри семантичної моделі `sm_shop`

Модель Direct Lake на `lh_gold` (таблиці `dbo`). Міри зберігаються в таблицях фактів `fact_sales` і `fact_payments`.
Звіт: «Продажі, товари, покупці — огляд магазину», 3 сторінки, файл [shop_overview_report.pbix](shop_overview_report.pbix).

Загальні правила, яких дотримуються всі міри:

- **Виручка рахується лише за отриманими замовленнями** (`status = "received"`). Скасовані замовлення й повернені відправнику входять лише в міри про скасування та невикуп.
- **Гривні й злоті не додаються.** Грошові міри рахуються в USD за курсом НБУ на дату замовлення або платежу. Міри «(валюта)» повертають BLANK, якщо в контексті кілька валют (`HASONEVALUE`).
- **Покупців рахуємо за `dim_customer[customer_id]` з фільтром фактом**, а не за `customer_key` чи `COUNTROWS(dim_customer)`. Тому міри дадуть правильний результат і після переходу `dim_customer` на SCD 2: тоді в одного покупця буде кілька `customer_key`.
- Обчислюваних колонок і таблиць у моделі немає (обмеження Direct Lake). Уся логіка зосереджена в мірах.

---

## 1. Базові міри та звірка з SQL

Звірку виконано 16.12.2026 в SQL analytics endpoint `lh_gold` за період 01.01.2024–31.12.2025: такий самий діапазон стоїть у слайсері дати звіту.

| Міра | DAX | Формат | SQL (T-SQL, SQL endpoint) | Звіт | SQL | ✓ |
|---|---|---|---|---|---|---|
| `Виручка USD` | `CALCULATE(SUM(fact_sales[line_amount_usd]), fact_sales[status] = "received")` | `$#,0` | `SELECT SUM(line_amount_usd) FROM dbo.fact_sales WHERE status = 'received' AND date_key BETWEEN 20240101 AND 20251231` | $299,571,012 | 299 571 012.11 | ✅ |
| `Отримано замовлень` | `CALCULATE([Замовлень], fact_sales[status] = "received")` | `#,0` | `SELECT COUNT(DISTINCT order_id) FROM dbo.fact_sales WHERE status = 'received' AND date_key BETWEEN 20240101 AND 20251231` | 413 964 | 413 964 | ✅ |
| `Покупців з отриманими` | `CALCULATE(DISTINCTCOUNT(dim_customer[customer_id]), CALCULATETABLE(fact_sales, fact_sales[status] = "received"))` | `#,0` | `SELECT COUNT(DISTINCT c.customer_id) FROM dbo.fact_sales f JOIN dbo.dim_customer c ON f.customer_key = c.customer_key WHERE f.status = 'received' AND f.date_key BETWEEN 20240101 AND 20251231` | 161 917 | 161 917 | ✅ |
| `Продано одиниць` | `CALCULATE(SUM(fact_sales[quantity]), fact_sales[status] = "received")` | `#,0` | `SELECT SUM(quantity) FROM dbo.fact_sales WHERE status = 'received' AND date_key BETWEEN 20240101 AND 20251231` | 884 743 | 884 743 | ✅ |
| `Надійшло нетто USD` | `SUM(fact_payments[net_amount_usd])` | `$#,0.00` | `SELECT SUM(net_amount_usd) FROM dbo.fact_payments WHERE date_key BETWEEN 20240101 AND 20251231` | $293.21M | 293 213 926.41 | ✅ |

Похідні міри перевіряються діленням чисел із таблиці вище:

| Міра | DAX | Розрахунок | Звіт |
|---|---|---|---|
| `Середній чек USD` | `DIVIDE([Виручка USD], [Отримано замовлень])` | 299 571 012 / 413 964 | $724 |
| `Виручка на покупця USD` | `DIVIDE([Виручка USD], [Покупців з отриманими])` | 299 571 012 / 161 917 | $1,850 |
| `Середня ціна одиниці USD` | `DIVIDE([Виручка USD], [Продано одиниць])` | 299 571 012 / 884 743 | $339 |

Чому `Надійшло нетто USD` у звіті (293 213 926.41) менше за суму по всій таблиці (293 215 228.49): у таблиці є платежі з локальною датою 2026-01-01 на 1 302.08 USD. Слайсер дати їх відрізає. Для платежів `date_key` означає дату платежу, а не дату замовлення.

---

## 2. Міри для аналізу (KPI)

### Продажі — `fact_sales`

| Міра | DAX | Формат | Призначення |
|---|---|---|---|
| `Виручка USD` | див. розділ 1 | `$#,0` | виручка за отриманими замовленнями |
| `Виручка (валюта)` | `IF(HASONEVALUE(fact_sales[currency_code]), CALCULATE(SUM(fact_sales[line_amount]), fact_sales[status] = "received"))` | `#,0.00` | виручка в UAH або PLN; BLANK, якщо в контексті змішані валюти |
| `Замовлень` | `DISTINCTCOUNT(fact_sales[order_id])` | `#,0` | усі оформлені замовлення, будь-який статус |
| `Отримано замовлень` | див. розділ 1 | `#,0` | |
| `Середній чек USD` | див. розділ 1 | `$#,0.00` | |
| `Продано одиниць` | див. розділ 1 | `#,0` | |
| `Частка скасованих` | `DIVIDE(CALCULATE([Замовлень], fact_sales[status] = "cancelled"), [Замовлень])` | `0.0%` | |
| `Покупців` | `CALCULATE(DISTINCTCOUNT(dim_customer[customer_id]), fact_sales)` | `#,0` | покупці з будь-яким замовленням у контексті |
| `Покупців з отриманими` | див. розділ 1 | `#,0` | |
| `Виручка на покупця USD` | див. розділ 1 | `$#,0` | |
| `Повторних покупців %` | `VAR c = CALCULATETABLE(VALUES(dim_customer[customer_id]), CALCULATETABLE(fact_sales, fact_sales[status] = "received")) VAR r = COUNTROWS(FILTER(c, CALCULATE([Отримано замовлень]) >= 2)) RETURN DIVIDE(r, COUNTROWS(c))` | `0.0%` | частка покупців із 2+ отриманими замовленнями |
| `Частка у виручці %` | `DIVIDE([Виручка USD], CALCULATE([Виручка USD], ALLSELECTED()))` | `0.0%` | частка рядка серед вибраних зрізів |
| `Середня ціна одиниці USD` | див. розділ 1 | `$#,0` | |
| `Товарів з продажами` | `CALCULATE(DISTINCTCOUNT(dim_product[product_id]), CALCULATETABLE(fact_sales, fact_sales[status] = "received"))` | `#,0` | |
| `Брендів з продажами` | `CALCULATE(DISTINCTCOUNT(dim_product[brand_name]), CALCULATETABLE(fact_sales, fact_sales[status] = "received"))` | `#,0` | |
| `Зміна виручки за рік %` | `VAR y = MAX(dim_date[year]) VAR cur = CALCULATE([Виручка USD], REMOVEFILTERS(dim_date), dim_date[year] = y) VAR prev = CALCULATE([Виручка USD], REMOVEFILTERS(dim_date), dim_date[year] = y - 1) RETURN IF(NOT ISBLANK(prev) && NOT ISBLANK(cur), DIVIDE(cur - prev, prev))` | `+0.0%` | останній рік у виборі проти попереднього (колонка «2025 / 2024»); обмеження див. у README |
| `Частка онлайн-оплати %` | `DIVIDE(CALCULATE([Отримано замовлень], dim_order_profile[payment_method] = "card_online"), [Отримано замовлень])` | `0.0%` | |
| `Частка розстрочки %` | те саме з `payment_method = "installments"` | `0.0%` | |
| `Частка самовивозу %` | те саме з `dim_order_profile[delivery_type] = "pickup_point"` | `0.0%` | |
| `Частка невикупу %` | `DIVIDE([Повернено відправнику], [Замовлень])` | `0.0%` | |
| `Конверсія в отримані %` | `DIVIDE([Отримано замовлень], [Замовлень])` | `0.0%` | |
| `Повернено відправнику` | `CALCULATE([Замовлень], fact_sales[status] = "returned_to_sender")` | `#,0` | |
| `Скасовано замовлень` | `CALCULATE([Замовлень], fact_sales[status] = "cancelled")` | `#,0` | |
| `Замовлень у дорозі` | `CALCULATE([Замовлень], NOT fact_sales[status] IN {"received", "cancelled", "returned_to_sender"})` | `#,0` | проміжні статуси |
| `Позицій у замовленні` | `DIVIDE(CALCULATE(COUNTROWS(fact_sales), fact_sales[status] = "received"), [Отримано замовлень])` | `0.00` | у звіті не використовується |
| `Виручка USD мин. рік` | `CALCULATE([Виручка USD], SAMEPERIODLASTYEAR(dim_date[date]))` | `$#,0` | у звіті не використовується |
| `Виручка USD рік до року %` | `VAR ly = [Виручка USD мин. рік] RETURN IF(NOT ISBLANK(ly), DIVIDE([Виручка USD] - ly, ly))` | `+0.0%` | дублює `Зміна виручки за рік %`, у звіті не використовується |
| `Накопичена частка бренду %` | Парето: частка виручки бренду разом з усіма більшими брендами серед вибраних | `0.0%` | у звіті не використовується |
| `Ранг бренду` | `RANKX(ALLSELECTED(dim_product[brand_name]), ...)` | `0` | у звіті не використовується |

### Платежі — `fact_payments`

Дата в цій таблиці означає дату платежу.

| Міра | DAX | Формат | Призначення |
|---|---|---|---|
| `Надійшло нетто USD` | див. розділ 1 | `$#,0.00` | оплати мінус повернення |
| `Надійшло нетто (валюта)` | `IF(HASONEVALUE(fact_payments[currency_code]), SUM(fact_payments[net_amount]))` | `#,0.00` | |
| `Оплачено USD` | `CALCULATE(SUM(fact_payments[amount_usd]), fact_payments[payment_type] = "payment", fact_payments[status] = "succeeded")` | `$#,0` | успішні оплати |
| `Повернено коштів USD` | `CALCULATE(SUM(fact_payments[amount_usd]), fact_payments[payment_type] = "refund", fact_payments[status] = "succeeded")` | `$#,0` | успішні повернення (додатна сума) |
| `Частка повернень %` | `DIVIDE([Повернено коштів USD], [Оплачено USD])` | `0.0%` | |
| `Невдалих спроб оплати` | `CALCULATE(COUNTROWS(fact_payments), fact_payments[payment_type] = "payment", fact_payments[status] = "failed")` | `#,0` | |
| `Частка невдалих платежів` | невдалі спроби / усі спроби оплати | `0.0%` | |
| `Платежі розстрочки USD` | `CALCULATE([Оплачено USD], NOT ISBLANK(fact_payments[installment_no]))` | `$#,0` | |

---

## 3. Службові міри для оформлення звіту

Ці міри не містять бізнес-логіки. Вони обгортають міри розділу 2 для конкретних візуалів.

| Група | Приклади | Що роблять |
|---|---|---|
| `Підпис · …` | `Підпис · Виручка`, `Підпис · Покупців`, `Підпис · Нетто` | текстові підзаголовки карток: значення окремо для UA і PL (`FORMAT(CALCULATE([міра], dim_geography[country_code] = "UA"), …)`) |
| `Група · …` | `Група · Назва`, `Група · Покупців`, `Група · Виручка USD`, `… UA/PL`, `Група · Частка …` | таблиця «Покупці за кількістю отриманих замовлень»: 1, 2, 3, 4, 5+ замовлень |
| `Оплата · …` | `Оплата · Назва`, `· Оформлено`, `· Отримано`, `· Конверсія`, `· Виручка`, `· Сер. чек`, `· Скасовано`, `· Невикуп`, `· Частка` | таблиця «Способи оплати» з розбивкою розстрочки за кількістю платежів |
| `Доставка · …` | ті самі показники | таблиця «Доставка і перевізник» |
| `Частка · …` | `Частка · Картка онлайн`, `· Післяплата`, `· Розстрочка`, `· Пункт видачі`, `· Кур'єр` | окремі серії 100%-стовпців з українськими назвами |
| `Смуга · …` | `Смуга · Виручка USD`, `Смуга · Група · …` | копія міри, яка показує смугу даних лише на рядках деталізації, щоб у підсумку не було дублювання |
| `Колір · …`, `… · Фон`, `… · Колір невикупу`, `Таблиця · Колір №` | | умовне форматування: зелений колір для росту, червоний для падіння, червоний для невикупу від 5 % |

Як побудовані таблиці «Покупці за кількістю замовлень», «Способи оплати» й «Доставка», пояснено в README (розділ «Семантична модель: відомі обмеження»).
