"""Точка входу: запускає всі кроки ETL по черзі."""

import sys
from connect_mongo import get_movies
from create_tables import create_tables
from load_data import load_data
from verify import verify

def main():
    """Читає фільми з MongoDB, завантажує їх у PostgreSQL і перевіряє результат."""
    print("1/4 Читання з MongoDB")
    movies = get_movies()
    print(f"Прочитано документів: {len(movies)}")

    # Порожній список означає помилку в джерелі: не очищуємо таблиці даремно
    if not movies:
        sys.exit("Колекція movies порожня, завантаження зупинено")

    print("\n2/4 Створення таблиць")
    create_tables()

    print("\n3/4 Завантаження даних")
    load_data(movies)

    print("\n4/4 Перевірка результату")
    # Код 1 повідомляє, що запуск завершився з помилкою
    if not verify(movies):
        sys.exit(1)

if __name__ == "__main__":
    main()