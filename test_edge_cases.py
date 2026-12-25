"""Скрипт тестування граничних станів та відмовостійкості центрального шлюзу (Варіант 16)."""

import argparse
import json
import socket
import struct
import sys
import time
import zlib
from datetime import datetime
from typing import Dict, Any


def configure_console_encoding() -> None:
    """Забезпечує коректне виведення UTF-8 при перенаправленні потоку в Windows."""
    if not sys.stdout.isatty() and hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")


def send_raw_frame(sock: socket.socket, payload: bytes) -> None:
    """Надсилає довільні байти з коректним 4-байтовим префіксом довжини."""
    sock.sendall(struct.pack("!I", len(payload)) + payload)


def send_json_frame(sock: socket.socket, data: Dict[str, Any]) -> None:
    """Серіалізує словник у JSON, стискає через zlib і надсилає по TCP."""
    compressed = zlib.compress(json.dumps(data, ensure_ascii=False).encode("utf-8"))
    send_raw_frame(sock, compressed)


def run_edge_case_tests(host: str, port: int) -> None:
    """Послідовно моделює аварійні й невалідні пакети для перевірки стійкості сервера."""
    print(f"[*] Запуск тестування граничних станів для {host}:{port}...\n")

    # 1. Тести пошкодженого zlib, битого JSON та невалідних даних в одній сесії
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(5.0)
        sock.connect((host, port))
        print("[+] Підключено до центрального шлюзу для серії тестів.\n")

        # Тест 1: Пошкоджені бінарні дані замість валідного zlib-потоку
        print("[TEST 1] Надсилання пошкодженого zlib-пакета (очікується zlib.error)...")
        send_raw_frame(sock, b"NOT_A_VALID_ZLIB_PAYLOAD_1234567890")
        time.sleep(0.3)

        # Тест 2: Коректний zlib, але обірваний JSON без закриваючої дужки
        print("[TEST 2] Надсилання пошкодженого JSON у zlib (очікується JSONDecodeError)...")
        broken_json = b'{"sensor_id": "Edge-BrokenJSON", "temperature": 22.5'
        send_raw_frame(sock, zlib.compress(broken_json))
        time.sleep(0.3)

        # Тест 3: Валідний JSON, але відсутні обов'язкові поля
        print("[TEST 3] Надсилання JSON без обов'язкових полів (очікується KeyError)...")
        send_json_frame(sock, {"sensor_id": "Edge-MissingFields", "temperature": 20.0})
        time.sleep(0.3)

        now_iso = datetime.now().isoformat(timespec="seconds")

        # Тест 4: Невалідна відстань dist_km = -5.0 (має бути > 0)
        print("[TEST 4] Надсилання невалідних даних: dist_km = -5.0 (очікується REJECTED)...")
        send_json_frame(
            sock,
            {
                "sensor_id": "Edge-InvalidDist",
                "timestamp": now_iso,
                "temperature": 21.0,
                "humidity": 65.0,
                "pressure": 750.0,
                "lightning_count": 3,
                "dist_km": -5.0,
            },
        )
        time.sleep(0.3)

        # Тест 5: Граничне значення dist_km = 0.0 (строго > 0)
        print("[TEST 5] Надсилання граничного значення: dist_km = 0.0 (очікується REJECTED)...")
        send_json_frame(
            sock,
            {
                "sensor_id": "Edge-ZeroDist",
                "timestamp": now_iso,
                "temperature": 21.0,
                "humidity": 65.0,
                "pressure": 750.0,
                "lightning_count": 1,
                "dist_km": 0.0,
            },
        )
        time.sleep(0.3)

        # Тест 6: Від'ємний лічильник ударів блискавки lightning_count = -2
        print("[TEST 6] Надсилання невалідних даних: lightning_count = -2 (очікується REJECTED)...")
        send_json_frame(
            sock,
            {
                "sensor_id": "Edge-NegLightning",
                "timestamp": now_iso,
                "temperature": 19.5,
                "humidity": 70.0,
                "pressure": 748.0,
                "lightning_count": -2,
                "dist_km": 12.5,
            },
        )
        time.sleep(0.3)

        # Тест 7: Аномальна температура temperature = 150.0 °C
        print("[TEST 7] Надсилання невалідних даних: temperature = 150.0 °C (очікується REJECTED)...")
        send_json_frame(
            sock,
            {
                "sensor_id": "Edge-HighTemp",
                "timestamp": now_iso,
                "temperature": 150.0,
                "humidity": 50.0,
                "pressure": 752.0,
                "lightning_count": 0,
                "dist_km": 18.0,
            },
        )
        time.sleep(0.3)

    # Тест 8: Обірваний TCP-кадр (оголошено 100 байт, передано лише 6 і розрив з'єднання)
    print("[TEST 8] Надсилання обірваного TCP-фрейма (очікується struct.error)...")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as trunc_sock:
        trunc_sock.settimeout(5.0)
        trunc_sock.connect((host, port))
        trunc_sock.sendall(struct.pack("!I", 100) + b"123456")
    time.sleep(0.4)

    # Тест 9: Контрольний валідний пакет з наближенням грози (< 10 км) для підтвердження живучості сервера
    print("[TEST 9] Надсилання контрольного валідного пакета з грозою dist_km = 6.2 (очікується STORED + ALERT)...")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as verify_sock:
        verify_sock.settimeout(5.0)
        verify_sock.connect((host, port))
        send_json_frame(
            verify_sock,
            {
                "sensor_id": "Edge-VerifyOK",
                "timestamp": datetime.now().isoformat(timespec="seconds"),
                "temperature": 18.4,
                "humidity": 88.5,
                "pressure": 741.2,
                "lightning_count": 7,
                "dist_km": 6.2,
            },
        )
        time.sleep(0.3)

    print("\n[+] Усі 9 тестів граничних станів успішно надіслано. Перевірте журнал консолі central_hub.py.")


if __name__ == "__main__":
    configure_console_encoding()
    parser = argparse.ArgumentParser(description="Тестування граничних станів центрального шлюзу")
    parser.add_argument("--host", type=str, default="127.0.0.1", help="Хост сервера")
    parser.add_argument("--port", type=int, default=9016, help="Порт сервера")
    args = parser.parse_args()

    try:
        run_edge_case_tests(args.host, args.port)
    except ConnectionRefusedError:
        print(f"[-] Не вдалося підключитися до {args.host}:{args.port}. Спочатку запустіть central_hub.py.")
        sys.exit(1)
