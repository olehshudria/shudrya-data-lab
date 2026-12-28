"""Читання колекції movies з MongoDB. Запис у PostgreSQL тут не виконується."""

import os
from pprint import pprint
from dotenv import load_dotenv
from pymongo import MongoClient

# Рядок підключення з паролем зберігається в .env, щоб не потрапити в Git
load_dotenv()

def get_movies():
    """Повертає всі документи колекції movies як список словників."""
    client = MongoClient(os.getenv("MONGO_URI"))
    collection = client["sample_mflix"]["movies"]
    # find() повертає курсор, тому забираємо всі дані до закриття з'єднання
    movies = list(collection.find())
    client.close()
    return movies

# Виконується лише при прямому запуску файлу, а не під час імпорту
if __name__ == "__main__":
    movies = get_movies()
    print(len(movies))
    # Переглядаємо один документ, щоб побачити структуру полів
    pprint(movies[0])