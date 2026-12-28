"""Створення таблиць у PostgreSQL. Дані тут не завантажуються."""

import os
import psycopg2
from dotenv import load_dotenv

# Параметри підключення зберігаються в .env, щоб пароль не потрапив у Git
load_dotenv()

# IF NOT EXISTS: повторний запуск не видаляє наявні таблиці й не дає помилки
DDL = """
-- Основна таблиця: один рядок на фільм, id береться з _id у MongoDB
CREATE TABLE IF NOT EXISTS movies (
    id                 TEXT PRIMARY KEY,
    title              TEXT NOT NULL,
    year               INT,
    runtime            INT,
    rated              TEXT,
    released           DATE,
    type               TEXT,
    plot               TEXT,
    awards_wins        INT,
    awards_nominations INT,
    awards_text        TEXT,
    imdb_id            INT,
    imdb_rating        NUMERIC(3, 1),
    imdb_votes         INT
);

-- Довідники: кожна назва записана один раз
CREATE TABLE IF NOT EXISTS genres (
    id   SERIAL PRIMARY KEY,
    name TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS directors (
    id   SERIAL PRIMARY KEY,
    name TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS actors (
    id   SERIAL PRIMARY KEY,
    name TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS countries (
    id   SERIAL PRIMARY KEY,
    name TEXT NOT NULL UNIQUE
);

-- Зв'язкові таблиці: які жанри, режисери, актори та країни має фільм
CREATE TABLE IF NOT EXISTS movie_genres (
    movie_id TEXT NOT NULL REFERENCES movies(id),
    genre_id INT  NOT NULL REFERENCES genres(id),
    PRIMARY KEY (movie_id, genre_id)
);

CREATE TABLE IF NOT EXISTS movie_directors (
    movie_id    TEXT NOT NULL REFERENCES movies(id),
    director_id INT  NOT NULL REFERENCES directors(id),
    PRIMARY KEY (movie_id, director_id)
);

CREATE TABLE IF NOT EXISTS movie_actors (
    movie_id TEXT NOT NULL REFERENCES movies(id),
    actor_id INT  NOT NULL REFERENCES actors(id),
    PRIMARY KEY (movie_id, actor_id)
);

CREATE TABLE IF NOT EXISTS movie_countries (
    movie_id   TEXT NOT NULL REFERENCES movies(id),
    country_id INT  NOT NULL REFERENCES countries(id),
    PRIMARY KEY (movie_id, country_id)
);

-- Журнал завантажень: накопичує історію всіх запусків
CREATE TABLE IF NOT EXISTS etl_log (
    id         SERIAL PRIMARY KEY,
    table_name TEXT NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    row_count  INT NOT NULL
);
"""

def get_pg_connection():
    """Повертає з'єднання з PostgreSQL."""
    return psycopg2.connect(
        host=os.getenv("PG_HOST"),
        port=os.getenv("PG_PORT"),
        dbname=os.getenv("PG_DB"),
        user=os.getenv("PG_USER"),
        password=os.getenv("PG_PASSWORD"),
    )

def create_tables():
    """Створює всі таблиці, якщо їх ще немає."""
    conn = get_pg_connection()
    with conn.cursor() as cur:
        cur.execute(DDL)
    # Без commit() зміни не збережуться в базі
    conn.commit()
    conn.close()

# Виконується лише при прямому запуску файлу, а не під час імпорту
if __name__ == "__main__":
    create_tables()
    print("Таблиці створено")