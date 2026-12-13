import os
import time
import statistics
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import requests
from dotenv import load_dotenv

# Завантажуємо налаштування проєкту
PROJECT_DIR = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_DIR / ".env")

SERVICES = {
    "Shop": "http://127.0.0.1:8080/health",
    "Warehouse": os.getenv("WAREHOUSE_URL", "") + "/health",
    "Bank": os.getenv("BANK_URL", "") + "/health",
}

REQUESTS_PER_SERVICE = 30
MAX_WORKERS = 5


def check_service(service_name, url):
    start = time.perf_counter()

    try:
        response = requests.get(url, timeout=10)
        elapsed = (time.perf_counter() - start) * 1000

        return {
            "service": service_name,
            "success": response.status_code == 200,
            "status": response.status_code,
            "time": elapsed,
        }
    except requests.RequestException as error:
        elapsed = (time.perf_counter() - start) * 1000

        return {
            "service": service_name,
            "success": False,
            "status": str(error),
            "time": elapsed,
        }


def main():
    print("Початок навантажувального тестування")

    for service_name, url in SERVICES.items():
        if not url or url == "/health":
            print(f"Помилка: не налаштовано адресу сервісу {service_name}")
            return

        results = []

        print(f"\nТестування сервісу: {service_name}")
        print(f"Кількість запитів: {REQUESTS_PER_SERVICE}")

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = [
                executor.submit(check_service, service_name, url)
                for _ in range(REQUESTS_PER_SERVICE)
            ]

            for future in as_completed(futures):
                results.append(future.result())

        successful = [item for item in results if item["success"]]
        failed = len(results) - len(successful)

        if successful:
            times = [item["time"] for item in successful]
            print(f"Успішних запитів: {len(successful)}")
            print(f"Помилок: {failed}")
            print(f"Середній час відповіді: {statistics.mean(times):.2f} мс")
            print(f"Мінімальний час: {min(times):.2f} мс")
            print(f"Максимальний час: {max(times):.2f} мс")
        else:
            print("Усі запити завершилися помилкою")

        if failed:
            print("Приклади помилок:")
            for item in results:
                if not item["success"]:
                    print(item["status"])
                    break

    print("\nНавантажувальне тестування завершено")


if __name__ == "__main__":
    main()
