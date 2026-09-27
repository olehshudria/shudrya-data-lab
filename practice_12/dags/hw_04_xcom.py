# Завдання 4 — XCom

from datetime import datetime               # для start_date
# get_current_context потрібен для доступу до XCom
from airflow.sdk import dag, task, get_current_context

@dag(
    dag_id="hw_04_xcom",                    # назва DAG в інтерфейсі
    start_date=datetime(2025, 1, 1),        # з якої дати рахуються запуски
    schedule=None,                          # запуск тільки вручну
    catchup=False,                          # не доганяти пропущені дати
    tags=["homework"],                      # мітка для фільтра у списку
)
def hw_04_xcom():
    @task                                   # Оголошуємо функцію задачею Airflow
    def prepare_file() -> None:
        """Записує назву файлу та кількість рядків у XCom"""
        context = get_current_context()     # дістаємо контекст запуску
        ti = context["ti"]                  # ti = task instance, поточний запуск задачі
        # кладемо в XCom два значення під своїми ключами
        ti.xcom_push(key="file_name", value="sales_2025_03.csv")
        ti.xcom_push(key="row_count", value=4820)


    @task                                   # Оголошуємо функцію задачею Airflow
    def check_file() -> None:
        """Читає назву файлу та кількість рядків із XCom і друкує їх"""
        context = get_current_context()
        ti = context["ti"]                  # ti = task instance, поточний запуск задачі
        file_name = ti.xcom_pull(
            task_ids="prepare_file",        # задача, яка записала значення в XCom
            key="file_name"
        )

        row_count = ti.xcom_pull(
            task_ids="prepare_file",
            key="row_count"
        )
        print(f"Виводимо - ім'я файлу: {file_name} та кількість рядків: {row_count}")


    # Читаємо XCom лише після успішного завершення задачі записування
    prepare_file() >> check_file()

# Створюємо DAG, щоб Airflow міг його знайти
hw_04_xcom()