# Завдання 6 — розгалуження

from datetime import datetime               # для start_date
from airflow.sdk import dag, task           # основні інструменти Airflow


@dag(
    dag_id="hw_06_branch",                 # назва DAG в інтерфейсі
    start_date=datetime(2025, 1, 1),        # з якої дати рахуються запуски
    schedule=None,                          # запуск тільки вручну
    catchup=False,                          # не доганяти пропущені дати
    tags=["homework"],                      # мітка для фільтра у списку
)
def hw_06_branch():
    @task                                   # Оголошуємо функцію задачею Airflow
    def count_rows() -> int:
        """Друкує та повертає кількість рядків для вибору гілки"""
        row_count = 4820
        print(f"Кількість рядків: {row_count}")
        return row_count

    @task                                   # Оголошуємо функцію задачею Airflow
    def no_data() -> None:
        """Повідомляє про відсутність даних"""
        print("Кількість рядків: 0. Виконується задача no_data")

    @task                                   # Оголошуємо функцію задачею Airflow
    def load_small() -> None:
        """Повідомляє про обробку малого набору даних"""
        print("Кількість рядків: від 1 до 999. Виконується задача load_small")

    @task                                   # Оголошуємо функцію задачею Airflow
    def load_big() -> None:
        """Повідомляє про обробку великого набору даних"""
        print("Кількість рядків: від 1000 і більше. Виконується задача load_big")

    @task.branch                            # ця задача вибирає, яку гілку запустити
    def choose_path(row_count: int) -> str:
        """Обирає гілку обробки за кількістю рядків"""
        # Повертаємо task_id гілки, яку має виконати Airflow
        if row_count == 0:
            return "no_data"
        elif row_count < 1000:
            return "load_small"
        else:
            return "load_big"

    row_count = count_rows()                # скільки рядків прийшло

    branch_task = choose_path(row_count)    # передаємо число в розгалужувач


    # Підключаємо до задачі вибору всі можливі гілки
    branch_task >> [no_data(), load_small(), load_big()]


# Створюємо DAG, щоб Airflow міг його знайти
hw_06_branch()