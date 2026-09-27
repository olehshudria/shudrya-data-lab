# Завдання 3 — паралельні гілки

from datetime import datetime               # для start_date
from airflow.sdk import dag, task           # основні інструменти Airflow

@dag(
    dag_id="hw_03_parallel",                # назва DAG в інтерфейсі
    start_date=datetime(2025, 1, 1),        # з якої дати рахуються запуски
    schedule=None,                          # запуск тільки вручну
    catchup=False,                          # не доганяти пропущені дати
    tags=["homework"],                      # мітка для фільтра у списку
)
def hw_03_parallel():
    @task                                   # Оголошуємо функцію задачею Airflow
    def start() -> None:
        print("Початок роботи")

    @task                                   # Оголошуємо функцію задачею Airflow
    def load_sales() -> int:
        """Імітує завантаження продажів і повертає задане навчальне значення"""
        sales_value = 1200
        print(f"Імітуємо завантаження продажів: {sales_value}")
        return sales_value

    @task                                   # Оголошуємо функцію задачею Airflow
    def load_stores() -> int:
        """Імітує завантаження кількості магазинів і повертає задане навчальне значення"""
        stores_count = 15
        print(f"Імітуємо завантаження магазинів: {stores_count}")
        return stores_count

    @task                                   # Оголошуємо функцію задачею Airflow
    def load_products() -> int:
        """Імітує завантаження кількості продуктів і повертає задане навчальне значення"""
        products_count = 340
        print(f"Імітуємо завантаження продуктів: {products_count}")
        return products_count

    @task                                   # Оголошуємо функцію задачею Airflow
    def summarize(sales_result, stores_count, products_count) -> None:
        """Приймає три результати завантаження та друкує їхню суму."""
        total = sales_result + stores_count + products_count
        print(total)

    # Створюємо задачі та посилання на їхні майбутні результати
    start_task = start()

    sales_result = load_sales()
    stores_count = load_stores()
    products_count = load_products()

    # Кожне завантаження чекає успішного завершення start
    start_task >> [sales_result, stores_count, products_count]

    # Передаємо результати завантажень у задачу підсумовування.
    summarize(sales_result, stores_count, products_count)

# Створюємо DAG, щоб Airflow міг його знайти
hw_03_parallel()