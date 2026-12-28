"""Перевірка даних у PostgreSQL після завантаження."""

from connect_mongo import get_movies
from create_tables import get_pg_connection

DIM_TABLES = ["genres", "directors", "actors", "countries"]

# Зв'язкова таблиця, довідник, колонка з id довідника
LINK_TABLES = [
    ("movie_genres", "genres", "genre_id"),
    ("movie_directors", "directors", "director_id"),
    ("movie_actors", "actors", "actor_id"),
    ("movie_countries", "countries", "country_id"),
]

def get_value(cur, sql):
    """Виконує запит і повертає одне число."""
    cur.execute(sql)
    return cur.fetchone()[0]

def report(name, is_ok, details):
    """Друкує результат перевірки й повертає його."""
    status = "OK" if is_ok else "ПОМИЛКА"
    print(f"[{status}] {name}: {details}")
    return is_ok

def check_movies_count(cur, movies):
    """Кількість фільмів у PostgreSQL має збігатися з MongoDB."""
    pg_count = get_value(cur, "SELECT COUNT(*) FROM movies")
    return report(
        "Кількість фільмів",
        pg_count == len(movies),
        f"MongoDB {len(movies)}, PostgreSQL {pg_count}",
    )

def check_duplicates(cur, table):
    """У довіднику кожна назва має бути лише один раз."""
    count = get_value(cur, f"SELECT COUNT(*) - COUNT(DISTINCT name) FROM {table}")
    return report(f"Дублікати в {table}", count == 0, count)

def check_orphans(cur, link_table, dim_table, link_column):
    """Кожен зв'язок має вести до наявного фільму й запису довідника."""
    # LEFT JOIN лишає рядки без пари: у них id праворуч дорівнює NULL
    count = get_value(cur, f"""
        SELECT COUNT(*)
        FROM {link_table} AS l
        LEFT JOIN movies AS m ON m.id = l.movie_id
        LEFT JOIN {dim_table} AS d ON d.id = l.{link_column}
        WHERE m.id IS NULL OR d.id IS NULL
    """)
    return report(f"Висячі посилання в {link_table}", count == 0, count)

def check_log(cur):
    """Останній запуск має бути в etl_log для кожної таблиці."""
    # Усі рядки одного запуску мають однаковий час: вони з однієї транзакції
    cur.execute("""
        SELECT table_name, row_count, updated_at
        FROM etl_log
        WHERE updated_at = (SELECT MAX(updated_at) FROM etl_log)
        ORDER BY id
    """)
    rows = cur.fetchall()

    print("\nОстанній запуск в etl_log:")
    for table_name, row_count, updated_at in rows:
        print(f"  {table_name:<16} {row_count:>6}  {updated_at:%Y-%m-%d %H:%M:%S}")

    expected = {"movies", *DIM_TABLES, *(link[0] for link in LINK_TABLES)}
    logged = {row[0] for row in rows}
    return report(
        "Таблиці в etl_log",
        logged == expected,
        f"{len(logged)} з {len(expected)}",
    )

def verify(movies):
    """Запускає всі перевірки. Повертає True, якщо помилок немає."""
    conn = get_pg_connection()
    with conn.cursor() as cur:
        results = [check_movies_count(cur, movies)]
        for table in DIM_TABLES:
            results.append(check_duplicates(cur, table))
        for link_table, dim_table, link_column in LINK_TABLES:
            results.append(check_orphans(cur, link_table, dim_table, link_column))
        results.append(check_log(cur))
    conn.close()

    is_ok = all(results)
    print("\nУсі перевірки пройдено" if is_ok else "\nЄ помилки, перегляньте звіт вище")
    return is_ok

# Виконується лише при прямому запуску файлу, а не під час імпорту
if __name__ == "__main__":
    verify(get_movies())