# Завдання 1 — перший пайплайн

from datetime import datetime               # для start_date
from airflow.sdk import dag, task           # основні інструменти Airflow

# Початкові дані продажів: кожен запис містить магазин і суму продажу
SALES = [
    {"store": "Київ",  "amount": 1200.0},
    {"store": "Львів", "amount": 850.5},
    {"store": "Одеса", "amount": 430.25},
    {"store": "Київ",  "amount": 610.0},
]

@dag(
    dag_id="hw_01_pipeline",                # назва DAG в інтерфейсі
    start_date=datetime(2025, 1, 1),        # з якої дати рахуються запуски
    schedule=None,                          # запуск тільки вручну
    catchup=False,                          # не доганяти пропущені дати
    tags=["homework"],                      # мітка для фільтра у списку
)
def hw_01_pipeline():
    @task                                   # Оголошуємо функцію задачею Airflow
    def extract() -> list:
        """Повідомляє кількість записів і повертає початкові дані продажів"""
        print(len(SALES))                   # Виводимо кількість отриманих записів
        return SALES                        # Повертаємо дані для наступного кроку обробки


    @task                                   # Оголошуємо задачу обчислення показників продажів
    def transform(sales) -> dict:
        """Повертає суму продажів, кількість різних магазинів і записів"""

        summary = {"total": 0,
                   "stores": 0,
                   "rows": 0}               # Готуємо початкові значення підсумкових показників
        unique_stores = set()               # Зберігаємо назви магазинів без повторів.

        # Обходимо продажі: накопичуємо суму, збираємо магазини й рахуємо записи.
        for sale in sales:
            summary["total"] += sale["amount"]
            unique_stores.add(sale["store"])
            summary["rows"] += 1

        # Визначаємо кількість різних магазинів після обробки всіх записів.
        summary["stores"] = len(unique_stores)

        # Округлюємо загальну суму після завершення підрахунку.
        summary["total"] = round(summary["total"], 2)

        return summary                      # Передаємо підсумкові показники наступному кроку.

    @task                                   # Оголошуємо задачу виведення підсумкових показників
    def load(summary) -> None:
        """Приймає результат transform і друкує його"""
        for key, value in summary.items():  # Виводимо назву та значення кожного показника
            print(f"{key}: {value}")

    load(transform(extract()))              # Передаємо результати між задачами та задаємо порядок їх виконання

# Створюємо DAG, щоб Airflow міг його знайти
hw_01_pipeline()