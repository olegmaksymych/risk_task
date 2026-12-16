import requests
import json

def fetch_and_filter_posts():
    # 1. GET-запит до API
    url = "https://jsonplaceholder.typicode.com/posts"
    response = requests.get(url)

    # Перевірка статусу відповіді
    if response.status_code != 200:
        raise Exception(f"Помилка запиту: {response.status_code}")

    # 2. Отримання JSON-відповіді
    posts = response.json()

    # 3. Фільтрація постів userId == 1
    user_1_posts = [post for post in posts if post.get("userId") == 1]

    # 4. Запис у файл
    with open("user_1_posts.json", "w", encoding="utf-8") as f:
        json.dump(user_1_posts, f, indent=4, ensure_ascii=False)

    print(f"Збережено {len(user_1_posts)} постів у 'user_1_posts.json'")

if __name__ == "__main__":
    fetch_and_filter_posts()
