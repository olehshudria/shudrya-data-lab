# Завдання 5 — контекст запуску і дата

from datetime import datetime               # для start_date
# get_current_context дає dag, ti, dag_run і дату
from airflow.sdk import dag, task, get_current_context

# Імпортуємо оператор для bash-команд у графі
from airflow.providers.standard.operators.bash import BashOperator

@dag(
    dag_id="hw_05_context",                 # назва DAG в інтерфейсі
    start_date=datetime(2025, 1, 1),        # з якої дати рахуються запуски
    schedule=None,                          # запуск тільки вручну
    catchup=False,                          # не доганяти пропущені дати
    tags=["homework"],                      # мітка для фільтра у списку
)
def hw_05_context():
    @task                                   # Оголошуємо функцію задачею Airflow
    def show_context() -> None:
        """Друкує відомості про поточне виконання задачі"""
        context = get_current_context()     # Отримуємо контекст поточного виконання задачі
        dag_id = context["dag"].dag_id      # беремо з контексту назву DAG, задачі і тип запуску
        task_id = context["ti"].task_id
        trigger_type = context["dag_run"].run_type.value
        logical_date = context.get("logical_date") # Логічна дата може бути відсутня
        print(f"DAG id: {dag_id}")          # виводимо все в лог
        print(f"Task id: {task_id}")
        print(f"Trigger type: {trigger_type}")
        print(f"Logical date: {logical_date}")

    echo_date = BashOperator(
        task_id = "echo_date",              # Ідентифікатор задачі в Airflow
        # Airflow підставляє логічну дату в Bash-команду перед виконанням.
        bash_command='echo "Логічна дата: {{ ds | default("<<відсутня>>")}}"'
        )

    @task                                   # Оголошуємо функцію задачею Airflow
    def build_path() -> str | None:
        """Формує та друкує шлях до CSV за логічною датою запуску"""
        context = get_current_context()     # Отримуємо контекст поточного виконання задачі
        logical_date = context.get("logical_date") # Логічна дата може бути відсутня
        # За відсутності логічної дати повідомляємо про це й завершуємо функцію
        if logical_date:
            date_str = logical_date.strftime("%Y-%m-%d") # дата у форматі РРРР-ММ-ДД
        else:
            print("Дата відсутня")
            return None
        file_path = f"/data/sales/{date_str}.csv" # складаємо шлях і друкуємо його
        print(f"File path: {file_path}")
        return file_path

    # спочатку контекст, потім bash, потім шлях
    show_context() >> echo_date >> build_path()


# Створюємо DAG, щоб Airflow міг його знайти
hw_05_context()