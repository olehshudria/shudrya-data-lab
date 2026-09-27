# Завдання 2 — класичні оператори

from datetime import datetime               # для start_date
from airflow.sdk import dag                 # основні інструменти Airflow

# Імпортуємо оператор для порожніх задач у графі
from airflow.providers.standard.operators.empty import EmptyOperator

# Імпортуємо оператор для bash-команд у графі
from airflow.providers.standard.operators.bash import BashOperator

# Імпортуємо оператор для виклику Python-функцій
from airflow.providers.standard.operators.python import PythonOperator

# звичайна функція, її викликатиме PythonOperator
def report(store, amount) -> None:
    """Друкує назву магазину та передану суму виручки"""
    print(f"Магазин {store} має виручку {amount}")

@dag(
    dag_id="hw_02_operators",               # назва DAG в інтерфейсі
    start_date=datetime(2025, 1, 1),        # з якої дати рахуються запуски
    schedule=None,                          # запуск тільки вручну
    catchup=False,                          # не доганяти пропущені дати
    tags=["homework"],                      # мітка для фільтра у списку
)
def hw_02_operators():

    start = EmptyOperator(task_id="start")  # Створюємо порожню задачу для позначення початку конвеєра

    show_date = BashOperator(
        task_id = "show_date",              # Ідентифікатор задачі в Airflow
        bash_command = "date"               # Виводимо поточну дату й час у контейнері
    )

    count_dags = BashOperator(
        task_id = "count_dags",             # Ідентифікатор задачі в Airflow

        # Рахуємо файли безпосередньо в папці DAG-ів, без вкладених каталогів
        bash_command = "find /opt/airflow/dags -maxdepth 1 -type f | wc -l"
        )

    make_report = PythonOperator(
        task_id = "make_report",            # Ідентифікатор задачі в Airflow
        python_callable  = report,          # Передаємо функцію для виконання під час запуску задачі
        op_kwargs={"store": "Київ", "amount": 1810.0} # Задаємо магазин і суму виручки для звіту
    )

    finish = EmptyOperator(task_id="finish") # Створюємо порожню задачу для позначення завершення конвеєра

    # Задаємо дві незалежні Bash-гілки після start.
    # Звіт чекає успіху обох гілок; після звіту виконується finish.
    start >> [show_date, count_dags] >> make_report >> finish

# Створюємо DAG, щоб Airflow міг його знайти
hw_02_operators()