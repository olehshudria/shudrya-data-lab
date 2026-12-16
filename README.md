# shudrya-data-lab

Курс DataLab з інженерії даних: фінальний проєкт і практичні роботи.

*Data engineering course portfolio: a final project in Microsoft Fabric and hands-on assignments.*

## Фінальний проєкт

### [Аналітична платформа магазину в Microsoft Fabric →](final_project/)

Повний шлях даних інтернет-магазину від робочої бази PostgreSQL до звіту Power BI:

- завантаження 17 таблиць під керуванням таблиці метаданих, дві найбільші — інкрементно за водяним знаком;
- Bronze → Silver → Gold з Delta `MERGE`: повторний запуск не змінює жодного рядка;
- схема «зірка» з сурогатними ключами й сумами в USD за курсом НБУ (1,7 млн рядків фактів, кожен звірено автоматично);
- семантична модель Direct Lake і звіт на 3 сторінки;
- робочі простори dev і prod з deployment pipeline і Git-інтеграцією.

**Стек:** Microsoft Fabric (Lakehouse, Delta Lake, Data Factory, Deployment pipelines) · PySpark · Spark SQL · T-SQL · Power BI (Direct Lake, DAX).

## Практичні роботи

| Тека | Тема |
|---|---|
| [practise_07](practise_07/) | ноутбук Data Lake |
| [practise_08](practise_08/) | SQL |
| [practise_09](practise_09/) | медальйонна архітектура в ноутбуці |
| [practise_10](practise_10/) | pipeline курсів НБУ в BigQuery |
| [practise_11](practise_11/) | медальйонний pipeline на DuckLake |
| [practice_12](practice_12/) | основи Apache Airflow: DAG-и, оператори, XCom, розгалуження |
| [practice_14](practice_14/) | Delta-таблиці |
| [practice_15](practice_15/) | lakehouse і warehouse у Microsoft Fabric, SQL-запити |
| [practice_16](practice_16/) | завантаження даних pipeline у Microsoft Fabric |
| [practice_17](practice_17/) | повний цикл dev → prod у Microsoft Fabric |
