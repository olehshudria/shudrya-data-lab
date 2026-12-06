9.2 Тривалість Run bronze: тривалості запуску pl_bronze (304 с, бо ввімкнено Wait on completion)
10.2 Avg PM2.5 однакове в усіх рядках: так (526.76 у кожному рядку, бо CALCULATE замінює фільтр метрики)
10.2 Avg Value дорівнює Avg PM2.5 для метрики: PM2.5 (обидві 526.76)
11.1 Таблиці в lh_gold у _prod: ні (deploy переносить лише визначення елементів, без даних)
11.1 Lakehouse за замовчуванням у clean_silver у _prod: lh_silver з _prod (спрацювала автопривʼязка)
11.1 З якого lh_gold читає air_quality_model у _prod: з _dev (джерело Direct Lake під час deploy не перепривʼязується)
11.3 З якого lh_gold тепер читає air_quality_model у _prod: з _prod (Data source rule замінив джерело під час повторного Deploy моделі)

---

**Примітка для ментора: відхилення в назві deployment pipeline.** Deployment pipeline названо `air_quality_deploy_shudria` замість `air_quality_deploy`, бо назва `air_quality_deploy` у тенанті вже зайнята іншими студентами. Решта відповідає умові: дві стадії, Development — `[homework]_shudria_dev`, Production — `[homework]_shudria_prod`.
