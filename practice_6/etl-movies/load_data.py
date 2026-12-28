"""Повне перезавантаження даних: очищення таблиць, вставка, запис у etl_log."""

from psycopg2.extras import execute_values
from connect_mongo import get_movies
from create_tables import get_pg_connection

# Поле в MongoDB, довідник, зв'язкова таблиця, колонка з id довідника
LISTS = [
    ("genres", "genres", "movie_genres", "genre_id"),
    ("directors", "directors", "movie_directors", "director_id"),
    ("cast", "actors", "movie_actors", "actor_id"),
    ("countries", "countries", "movie_countries", "country_id"),
]

def to_number(value):
    """Повертає число або None, якщо в полі текст."""
    return value if isinstance(value, (int, float)) else None

def truncate_tables(cur):
    """Очищає всі таблиці, крім etl_log: він накопичує історію."""
    # RESTART IDENTITY починає нумерацію id знову з 1
    cur.execute("""
        TRUNCATE
            movie_genres, movie_directors, movie_actors, movie_countries,
            genres, directors, actors, countries,
            movies
        RESTART IDENTITY
    """)

def write_log(cur, table_name, row_count):
    """Записує в etl_log, скільки рядків вставлено в таблицю."""
    cur.execute(
        "INSERT INTO etl_log (table_name, row_count) VALUES (%s, %s)",
        (table_name, row_count),
    )

def load_movies(cur, movies):
    """Заповнює таблицю movies."""
    rows = []
    for movie in movies:
        awards = movie.get("awards", {})
        imdb = movie.get("imdb", {})
        rows.append((
            str(movie["_id"]),
            movie["title"],
            # Іноді рік записано як '1981è', тому беремо перші 4 символи
            int(str(movie["year"])[:4]),
            # get() повертає None, якщо поля немає, і в базі буде NULL
            movie.get("runtime"),
            movie.get("rated"),
            movie.get("released"),
            movie.get("type"),
            movie.get("plot"),
            awards.get("wins"),
            awards.get("nominations"),
            awards.get("text"),
            imdb.get("id"),
            to_number(imdb.get("rating")),
            to_number(imdb.get("votes")),
        ))
    # execute_values вставляє рядки пачками, це швидше, ніж по одному
    execute_values(cur, """
        INSERT INTO movies (
            id, title, year, runtime, rated, released, type, plot,
            awards_wins, awards_nominations, awards_text,
            imdb_id, imdb_rating, imdb_votes
        ) VALUES %s
    """, rows)
    write_log(cur, "movies", len(rows))

def load_list(cur, movies, field, dim_table, link_table, link_column):
    """Заповнює довідник і зв'язкову таблицю для одного поля-списку."""
    # set прибирає повтори: кожна назва потрапить у довідник один раз
    names = set()
    for movie in movies:
        names.update(movie.get(field, []))
    execute_values(
        cur,
        f"INSERT INTO {dim_table} (name) VALUES %s",
        [(name,) for name in sorted(names)],
    )
    write_log(cur, dim_table, len(names))

    # Словник {назва: id}, щоб замінити назви на номери з довідника
    cur.execute(f"SELECT name, id FROM {dim_table}")
    ids = dict(cur.fetchall())

    # Пари «фільм + id з довідника», теж без повторів
    links = set()
    for movie in movies:
        for name in movie.get(field, []):
            links.add((str(movie["_id"]), ids[name]))
    execute_values(
        cur,
        f"INSERT INTO {link_table} (movie_id, {link_column}) VALUES %s",
        list(links),
    )
    write_log(cur, link_table, len(links))

def load_data(movies):
    """Очищає таблиці й заповнює їх заново."""
    conn = get_pg_connection()
    with conn.cursor() as cur:
        truncate_tables(cur)
        # Спершу movies: на неї посилаються зв'язкові таблиці
        load_movies(cur, movies)
        for field, dim_table, link_table, link_column in LISTS:
            load_list(cur, movies, field, dim_table, link_table, link_column)
    # Зберігаємо все разом: якщо станеться помилка, старі дані залишаться
    conn.commit()
    conn.close()

# Виконується лише при прямому запуску файлу, а не під час імпорту
if __name__ == "__main__":
    load_data(get_movies())
    print("Дані завантажено")