"""Центральний шлюз збору телеметрії, моніторингу грози та REST API Open-Meteo (Варіант 16)."""

import argparse
import json
import socket
import struct
import sys
import threading
import zlib
from typing import Any, Dict, Optional, Tuple

import requests

from models import TelemetryStorage, WeatherReading

# Мережеві налаштування за замовчуванням (Варіант 16)
HOST = "0.0.0.0"
PORT = 9016
MAX_FRAME_SIZE = 1024 * 1024  # Захист від пошкодженого заголовка довжини (ліміт 1 МБ)

# Координати еталонної метеостанції для м. Рівне (WGS-84)
CITY_NAME = "Рівне"
CITY_LAT = 50.6199
CITY_LON = 26.2516
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"

# Параметри моніторингу грозового фронту
STORM_ALERT_DISTANCE_KM = 10.0
API_POLL_INTERVAL_SEC = 15.0
STORM_WMO_CODES = {95, 96, 99}

# Довідник погодних кодів WMO (World Meteorological Organization)
WMO_WEATHER_CODES: Dict[int, str] = {
    0: "Ясно",
    1: "Переважно ясно",
    2: "Мінлива хмарність",
    3: "Похмуро",
    45: "Туман",
    48: "Паморозь / туман з інеєм",
    51: "Легка мряка",
    53: "Помірна мряка",
    55: "Щільна мряка",
    56: "Легка крижана мряка",
    57: "Сильна крижана мряка",
    61: "Невеликий дощ",
    63: "Помірний дощ",
    65: "Сильний дощ",
    66: "Невеликий крижаний дощ",
    67: "Сильний крижаний дощ",
    71: "Невеликий сніг",
    73: "Помірний сніг",
    75: "Сильний сніг",
    77: "Снігові зерна",
    80: "Невеликі зливові дощі",
    81: "Помірні зливові дощі",
    82: "Сильні зливові дощі",
    85: "Невеликий снігопад",
    86: "Сильний снігопад",
    95: "ГРОЗА (слабка або помірна)",
    96: "ГРОЗА зі слабким градом",
    99: "СИЛЬНА ГРОЗА з градом",
}

# Блокування для атомарного виводу багаторядкових повідомлень у консоль
console_lock = threading.Lock()


def configure_console_encoding() -> None:
    """Забезпечує коректне виведення UTF-8 при перенаправленні потоку в Windows."""
    if not sys.stdout.isatty() and hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if not sys.stderr.isatty() and hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")


def safe_print(message: str) -> None:
    """Потокобезпечне виведення тексту в консоль без перемішування рядків."""
    with console_lock:
        print(message, flush=True)


def decode_wmo_code(weather_code: Optional[int]) -> Tuple[str, bool]:
    """
    Розшифровує WMO weather_code в опис українською мовою та прапорець наявності грози.
    Коди 95, 96, 99 позначають грозу / грозу з градом.
    """
    if weather_code is None:
        return "Невідомий код погоди", False
    description = WMO_WEATHER_CODES.get(weather_code, f"Інший стан погоди (WMO {weather_code})")
    return description, (weather_code in STORM_WMO_CODES)


def recv_exact(sock: socket.socket, num_bytes: int) -> Optional[bytes]:
    """
    Надійно зчитує рівно num_bytes байтів із потокового TCP-сокета.
    Повертає None, якщо клієнт штатно закрив з'єднання до початку кадру.
    Викидає struct.error, якщо з'єднання обірвалося посередині кадру.
    """
    chunks = bytearray()
    while len(chunks) < num_bytes:
        chunk = sock.recv(num_bytes - len(chunks))
        if not chunk:
            if len(chunks) == 0:
                return None
            raise struct.error(
                f"Обірваний TCP-кадр: отримано {len(chunks)} із {num_bytes} очікуваних байтів"
            )
        chunks.extend(chunk)
    return bytes(chunks)


def parse_reading_payload(raw_json: Any) -> WeatherReading:
    """Перетворює десеріалізований JSON-словник в об'єкт WeatherReading із суворою типізацією."""
    if not isinstance(raw_json, dict):
        raise ValueError("JSON-пакет має бути об'єктом (dict)")

    lightning_raw = raw_json["lightning_count"]
    if isinstance(lightning_raw, bool) or isinstance(lightning_raw, float):
        raise ValueError(f"lightning_count має бути цілим числом, отримано: {lightning_raw!r}")

    return WeatherReading(
        sensor_id=str(raw_json["sensor_id"]),
        timestamp=str(raw_json["timestamp"]),
        temperature=float(raw_json["temperature"]),
        humidity=float(raw_json["humidity"]),
        pressure=float(raw_json["pressure"]),
        lightning_count=int(lightning_raw),
        dist_km=float(raw_json["dist_km"]),
    )


def emit_storm_push_alert(reading: WeatherReading) -> None:
    """Генерує помітне аварійне push-сповіщення у консоль сервера при наближенні грози < 10 км."""
    activity_note = (
        f"активна грозова діяльність (зафіксовано розрядів: {reading.lightning_count})"
        if reading.lightning_count > 0
        else "наближення грозової зони без зафіксованих розрядів"
    )
    alert_box = (
        "\n" + "!" * 72 + "\n"
        f"[ALERT / PUSH] УВАГА! Грозовий фронт наближається до зони сенсора '{reading.sensor_id}'!\n"
        f"  Відстань до фронту : {reading.dist_km:.1f} км (критичний поріг < {STORM_ALERT_DISTANCE_KM:.1f} км)\n"
        f"  Удари блискавки    : {reading.lightning_count} — {activity_note}\n"
        f"  Поточні параметри  : T={reading.temperature}°C, H={reading.humidity}%, P={reading.pressure} мм рт. ст.\n"
        f"  Час фіксації       : {reading.timestamp}\n"
        + "!" * 72
    )
    safe_print(alert_box)


def fetch_open_meteo_weather(lat: float, lon: float) -> Optional[Dict[str, Any]]:
    """Виконує HTTP GET запит до REST API Open-Meteo для отримання еталонної погоди в м. Рівне."""
    params = {
        "latitude": lat,
        "longitude": lon,
        "current": "temperature_2m,relative_humidity_2m,surface_pressure,weather_code",
        "timezone": "auto",
    }
    try:
        response = requests.get(OPEN_METEO_URL, params=params, timeout=5.0)
        response.raise_for_status()
        data = response.json()
        current = data.get("current", {})

        pressure_hpa = current.get("surface_pressure")
        # Переведення гектопаскалів (hPa) у мм рт. ст. (1 hPa ≈ 0.750062 мм рт. ст.)
        pressure_mmhg = round(pressure_hpa * 0.750062, 1) if pressure_hpa is not None else None
        weather_code = current.get("weather_code")
        weather_desc, is_storm = decode_wmo_code(weather_code)

        return {
            "time": current.get("time"),
            "temperature": current.get("temperature_2m"),
            "humidity": current.get("relative_humidity_2m"),
            "pressure_hpa": pressure_hpa,
            "pressure_mmhg": pressure_mmhg,
            "weather_code": weather_code,
            "weather_desc": weather_desc,
            "is_storm": is_storm,
        }
    except (requests.RequestException, ValueError) as err:
        safe_print(f"[API ERROR] Помилка отримання даних Open-Meteo для м. {CITY_NAME}: {err}")
        return None


def handle_client(
    client_socket: socket.socket,
    address: Tuple[str, int],
    storage: TelemetryStorage,
) -> None:
    """Багатопотокова обробка клієнтського TCP-з'єднання із фреймінгом та розпакуванням zlib."""
    client_label = f"{address[0]}:{address[1]}"
    safe_print(f"[+] Нове TCP-підключення від {client_label}")

    with client_socket:
        while True:
            try:
                # Крок 1: зчитування 4-байтового заголовка довжини стисненого пакета
                header = recv_exact(client_socket, 4)
                if header is None:
                    break

                (payload_len,) = struct.unpack("!I", header)
                if payload_len == 0 or payload_len > MAX_FRAME_SIZE:
                    safe_print(
                        f"[WARN] Некоректний розмір кадру ({payload_len} Б) від {client_label}. "
                        f"З'єднання буде закрито."
                    )
                    break

                # Крок 2: зчитування рівно payload_len байтів корисного навантаження
                compressed_data = recv_exact(client_socket, payload_len)
                if compressed_data is None:
                    break

                # Крок 3: розпакування zlib -> декодування UTF-8 -> парсинг JSON
                decompressed_bytes = zlib.decompress(compressed_data)
                raw_json = json.loads(decompressed_bytes.decode("utf-8"))
                reading = parse_reading_payload(raw_json)

                # Крок 4: валідація фізичних меж і потокобезпечний запис у CSV
                if storage.save_reading(reading):
                    safe_print(
                        f"[STORED] {reading.sensor_id} | "
                        f"T={reading.temperature}°C, H={reading.humidity}%, P={reading.pressure} мм, "
                        f"блискавки={reading.lightning_count}, dist={reading.dist_km} км | "
                        f"zlib: {payload_len}B -> {len(decompressed_bytes)}B"
                    )
                    # Крок 5: перевірка тригера аварійного push-сповіщення (< 10 км)
                    if reading.is_storm_approaching(STORM_ALERT_DISTANCE_KM):
                        emit_storm_push_alert(reading)
                else:
                    reasons = "; ".join(reading.validation_errors())
                    safe_print(
                        f"[REJECTED] Невалідні показники від '{reading.sensor_id}' ({client_label}): {reasons}"
                    )

            except zlib.error as err:
                safe_print(f"[WARN] Помилка розпакування zlib від {client_label}: {err}")
            except (json.JSONDecodeError, UnicodeDecodeError) as err:
                safe_print(f"[WARN] Помилка парсингу JSON від {client_label}: {err}")
            except (KeyError, ValueError, TypeError) as err:
                safe_print(f"[WARN] Некоректна структура або типи даних від {client_label}: {err}")
            except struct.error as err:
                safe_print(f"[WARN] Помилка фреймінгу TCP-потоку від {client_label}: {err}")
                break
            except (ConnectionResetError, BrokenPipeError, OSError):
                break

    safe_print(f"[-] Відключено клієнта {client_label}")


def periodic_comparison_task(
    storage: TelemetryStorage,
    stop_event: threading.Event,
    poll_interval: float,
) -> None:
    """
    Фоновий потік періодичного опитування Open-Meteo (м. Рівне) та
    зіставлення грозової обстановки з показниками локальних сенсорів.
    """
    while not stop_event.wait(poll_interval):
        api_data = fetch_open_meteo_weather(CITY_LAT, CITY_LON)
        if not api_data:
            continue

        recent_records = storage.get_latest_readings()
        storm_api_status = (
            "ТАК — ГРОЗОВИЙ ФРОНТ (код WMO 95/96/99!)"
            if api_data["is_storm"]
            else "НІ (грозовий код 95/96/99 відсутній)"
        )

        lines = [
            "",
            "=" * 74,
            f"--- ЗВЕДЕНИЙ ЗВІТ МЕТЕОДАНИХ ТА ГРОЗОВОГО МОНІТОРИНГУ (м. {CITY_NAME}) ---",
            f"Координати Open-Meteo : lat={CITY_LAT}, lon={CITY_LON} (час API: {api_data['time']})",
            (
                f"Open-Meteo API ({CITY_NAME}): "
                f"T={api_data['temperature']}°C, H={api_data['humidity']}%, "
                f"P={api_data['pressure_mmhg']} мм рт. ст. ({api_data['pressure_hpa']} hPa)"
            ),
            f"Погодний код WMO      : {api_data['weather_code']} — {api_data['weather_desc']}",
            f"Гроза за Open-Meteo   : {storm_api_status}",
        ]

        if not recent_records:
            lines.append("Локальні сенсори      : даних у сховищі ще немає.")
        else:
            sample = recent_records[-5:]
            avg_temp = sum(r.temperature for r in sample) / len(sample)
            avg_hum = sum(r.humidity for r in sample) / len(sample)
            avg_press = sum(r.pressure for r in sample) / len(sample)
            min_dist = min(r.dist_km for r in sample)
            total_lightning = sum(r.lightning_count for r in sample)
            active_sensors = sorted({r.sensor_id for r in sample})

            temp_diff = (
                avg_temp - api_data["temperature"]
                if api_data["temperature"] is not None
                else 0.0
            )
            press_diff = (
                avg_press - api_data["pressure_mmhg"]
                if api_data["pressure_mmhg"] is not None
                else 0.0
            )

            local_storm_detected = (min_dist < STORM_ALERT_DISTANCE_KM) or (total_lightning > 0)
            if api_data["is_storm"] and local_storm_detected:
                verdict = "ПІДТВЕРДЖЕНО: Грозу фіксують і Open-Meteo (WMO 95-99), і локальні датчики!"
            elif local_storm_detected and not api_data["is_storm"]:
                verdict = (
                    "РОЗБІЖНІСТЬ: Локальні сенсори фіксують грозову активність "
                    f"(мін. дистанція {min_dist:.1f} км, ударів: {total_lightning}), "
                    "тоді як Open-Meteo ще не показує грозовий WMO-код."
                )
            elif api_data["is_storm"] and not local_storm_detected:
                verdict = "УВАГА: Open-Meteo прогнозує грозу в регіоні, локальні сенсори поки спокійні."
            else:
                verdict = "СПОКІЙНО: Ознак грозового фронту немає ні в Open-Meteo, ні на локальних сенсорах."

            lines.extend([
                "-" * 74,
                f"Локальні сенсори (останні {len(sample)} записів, вузли: {', '.join(active_sensors)}):",
                f"  Середні показники   : T={avg_temp:.2f}°C, H={avg_hum:.1f}%, P={avg_press:.1f} мм рт. ст.",
                f"  Відхилення від API  : ΔT={temp_diff:+.2f}°C, ΔP={press_diff:+.1f} мм рт. ст.",
                f"  Грозова активність  : сума ударів={total_lightning}, мін. відстань={min_dist:.1f} км",
                f"Зіставлення грози     : {verdict}",
            ])

        lines.append("=" * 74 + "\n")
        safe_print("\n".join(lines))


def start_server(
    host: str = HOST,
    port: int = PORT,
    csv_file: str = "telemetry_log.csv",
    poll_interval: float = API_POLL_INTERVAL_SEC,
) -> None:
    """Ініціалізує сховище, запускає фоновий потік REST API та TCP-сервер."""
    storage = TelemetryStorage(csv_file)
    stop_event = threading.Event()

    api_thread = threading.Thread(
        target=periodic_comparison_task,
        args=(storage, stop_event, poll_interval),
        name="OpenMeteoMonitor",
        daemon=True,
    )
    api_thread.start()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((host, port))
        server_socket.listen(10)
        # Таймаут дозволяє коректно перехоплювати KeyboardInterrupt (Ctrl+C) у Windows
        server_socket.settimeout(1.0)

        safe_print(
            f"[*] Центральний шлюз запущено на {host}:{port} (TCP + zlib).\n"
            f"[*] Файл сховища: {csv_file} | Open-Meteo: м. {CITY_NAME} ({CITY_LAT}, {CITY_LON}) "
            f"кожні {poll_interval:.0f} с.\n"
            f"[*] Натисніть Ctrl+C для коректної зупинки сервера."
        )

        try:
            while True:
                try:
                    client_sock, addr = server_socket.accept()
                except socket.timeout:
                    continue

                client_thread = threading.Thread(
                    target=handle_client,
                    args=(client_sock, addr, storage),
                    daemon=True,
                )
                client_thread.start()
        except KeyboardInterrupt:
            safe_print("\n[!] Отримано сигнал зупинки (Ctrl+C). Завершення роботи сервера...")
        finally:
            stop_event.set()
            safe_print("[*] Центральний шлюз зупинено.")


def parse_args() -> argparse.Namespace:
    """Розбір необов'язкових аргументів CLI для запуску сервера."""
    parser = argparse.ArgumentParser(
        description="Центральний вузол моніторингу погоди та грозового фронту (Варіант 16)"
    )
    parser.add_argument("--host", type=str, default=HOST, help="Інтерфейс прослуховування")
    parser.add_argument("--port", type=int, default=PORT, help="TCP-порт прослуховування")
    parser.add_argument(
        "--csv",
        type=str,
        default="telemetry_log.csv",
        help="Шлях до CSV-файлу для збереження телеметрії",
    )
    parser.add_argument(
        "--api-interval",
        type=float,
        default=API_POLL_INTERVAL_SEC,
        help="Інтервал опитування Open-Meteo у секундах (за замовчуванням: 15)",
    )
    return parser.parse_args()


if __name__ == "__main__":
    configure_console_encoding()
    args = parse_args()
    start_server(
        host=args.host,
        port=args.port,
        csv_file=args.csv,
        poll_interval=args.api_interval,
    )
