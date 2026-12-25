<div align="center">

**Міністерство освіти та науки України**  
**Національний технічний університет**  
**«Харківський політехнічний інститут»**

**Кафедра «Комп'ютерного моделювання процесів та систем»**

<br><br>

# Звіт про виконання лабораторної роботи №6
### з курсу «Прикладне програмування на Python»

**Тема:** «Мережева взаємодія застосунків та REST API»  
**Варіант:** 16

</div>

<br>

<div align="right">

**Виконав:**  
ст. гр. ІКМ-724а  
Шевяков Євгеній Олександрович

**Перевірив:**  
Старший викладач  
Дмитро Григорович Караман

</div>

<br>

<div align="center">

**Харків 2026**

</div>

---

## Посилання на репозиторій GitHub

> **Посилання на GitHub:** `[ВСТАВИТИ ПОСИЛАННЯ НА РЕПОЗИТОРІЙ ТУТ]`

---

## 1. Мета роботи та індивідуальне завдання (Варіант 16)

### 1.1. Мета роботи
Опанувати методи організації міжпроцесної та мережевої взаємодії між окремо запущеними Python-застосунками за допомогою сокетів (TCP/UDP, модуль `socket`), навчитися серіалізувати дані у форматі JSON, застосовувати бінарне стиснення й кадрування (framing) у потоковому протоколі TCP, організовувати багатопотокову обробку клієнтських підключень із потокобезпечним збереженням даних (`threading.Thread`, `threading.Lock`) та виконувати HTTP-запити до зовнішніх вебсервісів через REST API (бібліотека `requests`).

### 1.2. Індивідуальне завдання (Варіант 16)
Необхідно розробити модульний програмний комплекс моніторингу локальної погоди та грозової активності відповідно до специфікації **Варіанта 16**:

| Компонент / Вимога | Специфікація Варіанта 16 |
| --- | --- |
| **Протокол та мережа** | **TCP**, порт **`9016`**, стиснення передаваних пакетів стандартною бібліотекою **`zlib`** із надійним бінарним фреймінгом (4-байтовий префікс довжини `struct.pack('!I', len)`). |
| **Параметри сенсора** | Базові: `sensor_id` (`str`), `timestamp` (ISO-8601), `temperature` (°C), `humidity` (%), `pressure` (мм рт. ст.). Додаткові: **`lightning_count`** (`int`, лічильник ударів блискавки) та **`dist_km`** (`float`, відстань до грозового фронту, км). |
| **Правила валідації (`is_valid()`)** | Температура: `[-60.0 .. 60.0]` °C; вологість: `[0.0 .. 100.0]` %; тиск: `[600.0 .. 850.0]` мм рт. ст.; **`dist_km > 0`** (строго більше нуля); **`lightning_count >= 0`** (відкидання від'ємних значень лічильника). |
| **Серверна обробка та сховище** | Багатопотокова обробка клієнтів (`threading.Thread`), стійкість до пошкоджених пакетів (`zlib.error`, `JSONDecodeError`, `KeyError`, `ValueError`, `struct.error`), потокобезпечне збереження у CSV-файл `telemetry_log.csv` через `threading.Lock()`. |
| **Інтеграція з REST API Open-Meteo** | Періодичне (кожні 15 с) опитування `https://api.open-meteo.com/v1/forecast` для **м. Рівне** (`latitude=50.6199`, `longitude=26.2516`) за полями `temperature_2m`, `relative_humidity_2m`, `surface_pressure`, `weather_code`. Розшифровка кодів **WMO** із фокусом на грозовий фронт (коди **`95`**, **`96`**, **`99`**) та зіставлення з локальними сенсорами. |
| **Аварійні push-сповіщення** | При надходженні валідного пакета з **`dist_km < 10.0`** км (у тому числі за наявності ударів блискавки) негайне виведення помітного аварійного попередження `[ALERT / PUSH]` у консоль сервера. |

---

## 2. Архітектурна схема системи та протокол обміну даними

### 2.1. Загальна архітектура комплексу

Програмний комплекс побудований за клієнт-серверною архітектурою з модульною структурою (`models.py`, `sensor_node.py`, `central_hub.py`, допоміжний тестовий скрипт `test_edge_cases.py`):

```text
+----------------------------------+        +----------------------------------+
|   Клієнтський вузол-сенсор №1    |        |   Клієнтський вузол-сенсор №2    |
|  sensor_node.py (--id North-01)  |        |  sensor_node.py (--id South-02)  |
|  * Генерація T, H, P, lightning  |        |  * Генерація T, H, P, lightning  |
|  * Імітація руху грози (dist_km) |        |  * Імітація руху грози (dist_km) |
|  * JSON -> zlib -> [!I len|data] |        |  * JSON -> zlib -> [!I len|data] |
+-----------------+----------------+        +-----------------+----------------+
                  |                                           |
                  |   TCP :9016 (бінарний фрейм + zlib)       |
                  +--------------------+----------------------+
                                       v
+------------------------------------------------------------------------------+
|                   ЦЕНТРАЛЬНИЙ ШЛЮЗ (central_hub.py)                          |
|                   Прослуховування TCP 0.0.0.0:9016                           |
|                                                                              |
|  +---------------------------------+    +---------------------------------+  |
|  | Потоки обробки клієнтів         |    | Фоновий потік REST-моніторингу  |  |
|  | (threading.Thread на клієнта)   |    | (кожні 15 с, daemon thread)     |  |
|  | 1. recv_exact(4) -> довжина !I  |    | 1. HTTPS GET -> Open-Meteo API  |  |
|  | 2. recv_exact(N) -> байти zlib  |    |    (м. Рівне: 50.6199, 26.2516) |  |
|  | 3. zlib.decompress -> json.loads|    | 2. Розшифровка WMO weather_code |  |
|  | 4. WeatherReading.is_valid()    |    |    (акцент на грозу: 95, 96, 99)|  |
|  +--------+---------------+--------+    +----------------+----------------+  |
|           |               |                              |                   |
|           | dist_km < 10  | threading.Lock()             | Зіставлення       |
|           v               v                              v                   |
|  +-----------------+  +-------------------------+  +----------------------+  |
|  | Консоль сервера |  | TelemetryStorage        |  | Зведений консольний  |  |
|  | [ALERT / PUSH]  |  | (models.py)             |  | звіт (Сенсори vs API)|  |
|  | Гроза < 10 км!  |  +------------+------------+  +----------------------+  |
|  +-----------------+               |                                         |
+------------------------------------+-----------------------------------------+
                                     | Потокобезпечний запис / читання (UTF-8)
                                     v
                         +------------------------+        +-------------------+
                         |   telemetry_log.csv    |        | Open-Meteo API    |
                         | (валідна телеметрія)   |        | api.open-meteo.com|
                         +------------------------+        | /v1/forecast      |
                                                           +-------------------+
```

```mermaid
flowchart LR
    S1["sensor_node.py<br/>(North-01)"] -->|"TCP :9016<br/>4B len + zlib(JSON)"| HUB["central_hub.py<br/>0.0.0.0:9016<br/>(threading.Thread)"]
    S2["sensor_node.py<br/>(South-02)"] -->|"TCP :9016<br/>4B len + zlib(JSON)"| HUB
    HUB -->|"threading.Lock()<br/>WeatherReading.is_valid()"| CSV[("telemetry_log.csv")]
    HUB -->|"dist_km < 10.0 км"| PUSH["Консоль:<br/>[ALERT / PUSH]"]
    HUB <-->|"HTTPS GET кожні 15 с<br/>(м. Рівне: 50.6199, 26.2516)"| API["Open-Meteo REST API<br/>/v1/forecast (WMO codes)"]
```

### 2.2. Протокол кадрування TCP + `zlib`
Оскільки протокол TCP є потоковим (не зберігає меж окремих повідомлень), а стиснені за допомогою `zlib` бінарні дані можуть містити довільні байти (зокрема байт переносу рядка `0x0A`), використання текстового роздільника `\n` є некоректним. Для гарантованого розділення повідомлень реалізовано протокол **Length-Prefixed Framing**:

```text
+-----------------------------------+------------------------------------------+
|  Префікс довжини N (4 байти, !I)  |   Стиснене навантаження zlib (N байтів)  |
|   Big-Endian unsigned 32-bit int  |     zlib.compress(json_utf8_bytes)       |
+-----------------------------------+------------------------------------------+
```

1. **Клієнт (`sensor_node.py`):** формує JSON у UTF-8, стискає його функцією `zlib.compress()`, обчислює довжину стисненого буфера `N`, упаковує префікс через `struct.pack('!I', N)` та відправляє єдиним викликом `sendall()`.
2. **Сервер (`central_hub.py`):** функцією `recv_exact(sock, 4)` зчитує рівно 4 байти заголовка, перевіряє ліміт `0 < N <= 1 МБ` (захист від пошкодженого заголовка), зчитує рівно `N` байтів через `recv_exact(sock, N)`, розпаковує `zlib.decompress()` і парсить `json.loads()`.

### 2.3. Формат JSON-пакета (JSON-схема)

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "WeatherReadingVariant16",
  "type": "object",
  "required": [
    "sensor_id",
    "timestamp",
    "temperature",
    "humidity",
    "pressure",
    "lightning_count",
    "dist_km"
  ],
  "properties": {
    "sensor_id":       { "type": "string",  "minLength": 1 },
    "timestamp":       { "type": "string",  "format": "date-time" },
    "temperature":     { "type": "number",  "minimum": -60.0, "maximum": 60.0 },
    "humidity":        { "type": "number",  "minimum": 0.0,   "maximum": 100.0 },
    "pressure":        { "type": "number",  "minimum": 600.0, "maximum": 850.0 },
    "lightning_count": { "type": "integer", "minimum": 0 },
    "dist_km":         { "type": "number",  "exclusiveMinimum": 0.0 }
  },
  "additionalProperties": false
}
```

**Приклад реального JSON-пакета до стиснення `zlib`:**

```json
{
  "sensor_id": "North-01",
  "timestamp": "2026-12-25T23:07:17",
  "temperature": 19.11,
  "humidity": 77.4,
  "pressure": 739.9,
  "lightning_count": 4,
  "dist_km": 7.3
}
```

**Особливі коди WMO `weather_code` для моніторингу грози (Open-Meteo):**
* **`95`** — Гроза (слабка або помірна);
* **`96`** — Гроза зі слабким градом;
* **`99`** — Сильна гроза з градом.

---

## 3. Лістинги вихідного коду

### 3.1. Модуль моделі даних та потокобезпечного сховища (`models.py`)

```python
"""Модуль об'єктної моделі телеметрії та потокобезпечного CSV-сховища (Варіант 16)."""

import csv
import math
import os
import threading
from dataclasses import dataclass
from typing import List


@dataclass
class WeatherReading:
    """Модель одиничного вимірювання погодного сенсора з грозовим модулем."""

    sensor_id: str
    timestamp: str
    temperature: float      # Температура повітря, °C [-60.0 .. 60.0]
    humidity: float         # Відносна вологість повітря, % [0.0 .. 100.0]
    pressure: float         # Атмосферний тиск, мм рт. ст. [600.0 .. 850.0]
    lightning_count: int    # Лічильник зафіксованих ударів блискавки (>= 0)
    dist_km: float          # Відстань до грозового фронту, км (> 0)

    def validation_errors(self) -> List[str]:
        """Повертає перелік порушень правил валідації (порожній список для валідних даних)."""
        errors: List[str] = []

        if not self.sensor_id or not isinstance(self.sensor_id, str):
            errors.append("порожній або некоректний sensor_id")

        if not self.timestamp or not isinstance(self.timestamp, str):
            errors.append("порожня або некоректна мітка часу timestamp")

        if not math.isfinite(self.temperature) or not (-60.0 <= self.temperature <= 60.0):
            errors.append(f"temperature={self.temperature} поза діапазоном [-60.0..60.0] °C")

        if not math.isfinite(self.humidity) or not (0.0 <= self.humidity <= 100.0):
            errors.append(f"humidity={self.humidity} поза діапазоном [0.0..100.0] %")

        if not math.isfinite(self.pressure) or not (600.0 <= self.pressure <= 850.0):
            errors.append(f"pressure={self.pressure} поза діапазоном [600.0..850.0] мм рт. ст.")

        if isinstance(self.lightning_count, bool) or not isinstance(self.lightning_count, int):
            errors.append(f"lightning_count={self.lightning_count!r} має бути цілим числом")
        elif self.lightning_count < 0:
            errors.append(f"lightning_count={self.lightning_count} не може бути від'ємним (< 0)")

        if not math.isfinite(self.dist_km) or self.dist_km <= 0.0:
            errors.append(f"dist_km={self.dist_km} має бути строго більшим за 0")

        return errors

    def is_valid(self) -> bool:
        """Перевірка фізичної коректності всіх параметрів згідно з Варіантом 16."""
        return len(self.validation_errors()) == 0

    def is_storm_approaching(self, alert_distance_km: float = 10.0) -> bool:
        """Перевіряє, чи наблизився грозовий фронт ближче критичного порогу (10 км)."""
        return self.dist_km < alert_distance_km


class TelemetryStorage:
    """Потокобезпечне сховище телеметрії у форматі CSV із синхронізацією через threading.Lock."""

    CSV_HEADERS = [
        "sensor_id",
        "timestamp",
        "temperature",
        "humidity",
        "pressure",
        "lightning_count",
        "dist_km",
    ]

    def __init__(self, filename: str = "telemetry_log.csv") -> None:
        self.filename = filename
        self.lock = threading.Lock()
        self._init_file()

    def _init_file(self) -> None:
        """Створює CSV-файл із заголовками колонок, якщо він ще не існує або порожній."""
        with self.lock:
            file_missing_or_empty = (
                not os.path.exists(self.filename)
                or os.path.getsize(self.filename) == 0
            )
            if file_missing_or_empty:
                with open(self.filename, mode="w", newline="", encoding="utf-8") as f:
                    writer = csv.writer(f)
                    writer.writerow(self.CSV_HEADERS)

    def save_reading(self, reading: WeatherReading) -> bool:
        """Потокобезпечний запис валідного вимірювання у CSV-файл."""
        if not reading.is_valid():
            return False

        with self.lock:
            with open(self.filename, mode="a", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow([
                    reading.sensor_id,
                    reading.timestamp,
                    reading.temperature,
                    reading.humidity,
                    reading.pressure,
                    reading.lightning_count,
                    reading.dist_km,
                ])
        return True

    def get_latest_readings(self) -> List[WeatherReading]:
        """Потокобезпечне зчитування всіх збережених записів телеметрії з CSV-файлу."""
        readings: List[WeatherReading] = []
        with self.lock:
            if not os.path.exists(self.filename):
                return readings

            with open(self.filename, mode="r", newline="", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    try:
                        readings.append(
                            WeatherReading(
                                sensor_id=row["sensor_id"],
                                timestamp=row["timestamp"],
                                temperature=float(row["temperature"]),
                                humidity=float(row["humidity"]),
                                pressure=float(row["pressure"]),
                                lightning_count=int(row["lightning_count"]),
                                dist_km=float(row["dist_km"]),
                            )
                        )
                    except (KeyError, ValueError, TypeError):
                        # Пропускаємо пошкоджений рядок у файлі без зупинки читання
                        continue
        return readings
```

### 3.2. Програма клієнтського вузла-сенсора (`sensor_node.py`)

```python
"""Клієнтський вузол метеосенсора та детектора блискавок (Варіант 16: TCP:9016 + zlib)."""

import argparse
import json
import random
import socket
import struct
import sys
import time
import zlib
from datetime import datetime
from typing import Dict, Any, Tuple


def configure_console_encoding() -> None:
    """Забезпечує коректне виведення UTF-8 при перенаправленні потоку в Windows."""
    if not sys.stdout.isatty() and hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if not sys.stderr.isatty() and hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")


def pack_compressed_frame(payload_dict: Dict[str, Any]) -> Tuple[bytes, int, int]:
    """
    Серіалізує словник у JSON, стискає алгоритмом zlib і додає 4-байтовий
    бінарний префікс довжини (network byte order, unsigned int '!I').

    Повертає кортеж: (готовий_кадр, розмір_до_стиснення, розмір_після_стиснення).
    """
    raw_bytes = json.dumps(payload_dict, ensure_ascii=False).encode("utf-8")
    compressed_bytes = zlib.compress(raw_bytes, level=zlib.Z_DEFAULT_COMPRESSION)
    header = struct.pack("!I", len(compressed_bytes))
    return header + compressed_bytes, len(raw_bytes), len(compressed_bytes)


class StormWeatherSimulator:
    """
    Імітатор локальної погоди та руху грозового фронту.
    Періодично наближає фронт ближче 10 км для демонстрації аварійних push-сповіщень.
    """

    def __init__(self, sensor_id: str) -> None:
        self.sensor_id = sensor_id
        # Початкова дистанція до грозового фронту (км) та напрямок руху (-1 = наближається)
        self.dist_km = round(random.uniform(11.0, 16.5), 1)
        self.approaching = True
        self.base_temp = random.uniform(17.0, 22.0)
        self.base_pressure = random.uniform(744.0, 756.0)

    def next_reading(self) -> Dict[str, Any]:
        """Генерує черговий реалістичний набір показників сенсора."""
        # Плавне переміщення грозового фронту (наближення до ~3 км, потім віддалення до ~24 км)
        step = random.uniform(2.0, 3.8)
        if self.approaching:
            self.dist_km -= step
            if self.dist_km <= 3.2:
                self.dist_km = round(random.uniform(2.5, 4.2), 1)
                self.approaching = False
        else:
            self.dist_km += step
            if self.dist_km >= 24.0:
                self.dist_km = round(random.uniform(20.0, 25.0), 1)
                self.approaching = True

        self.dist_km = round(max(1.2, self.dist_km), 1)

        # Чим ближчий грозовий фронт, тим вища вологість, нижчий тиск і частіші блискавки
        if self.dist_km < 10.0:
            lightning_count = random.randint(2, 14)
            humidity = round(random.uniform(76.0, 96.0), 1)
            pressure = round(self.base_pressure - random.uniform(4.0, 9.0), 1)
            temperature = round(self.base_temp - random.uniform(1.0, 3.5), 2)
        elif self.dist_km < 16.0:
            lightning_count = random.randint(0, 3)
            humidity = round(random.uniform(60.0, 79.0), 1)
            pressure = round(self.base_pressure - random.uniform(1.0, 4.0), 1)
            temperature = round(self.base_temp + random.uniform(-1.0, 1.5), 2)
        else:
            lightning_count = 0
            humidity = round(random.uniform(45.0, 64.0), 1)
            pressure = round(self.base_pressure + random.uniform(-1.5, 3.5), 1)
            temperature = round(self.base_temp + random.uniform(0.0, 2.5), 2)

        return {
            "sensor_id": self.sensor_id,
            "timestamp": datetime.now().isoformat(timespec="seconds"),
            "temperature": temperature,
            "humidity": humidity,
            "pressure": pressure,
            "lightning_count": lightning_count,
            "dist_km": self.dist_km,
        }


def run_sensor(sensor_id: str, host: str, port: int, interval: float) -> None:
    """Основний цикл роботи клієнтського сенсора з автоматичним перепідключенням."""
    simulator = StormWeatherSimulator(sensor_id)
    reconnect_delay = 3.0

    print(
        f"[*] Сенсор '{sensor_id}' запущено. "
        f"Цільовий шлюз: {host}:{port} (TCP + zlib), інтервал: {interval} с."
    )

    try:
        while True:
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as client_socket:
                    client_socket.settimeout(5.0)
                    client_socket.connect((host, port))
                    print(f"[+] Сенсор '{sensor_id}' підключився до центрального шлюзу {host}:{port}.")

                    while True:
                        reading_data = simulator.next_reading()
                        frame, raw_size, comp_size = pack_compressed_frame(reading_data)
                        client_socket.sendall(frame)

                        ratio = (1.0 - comp_size / raw_size) * 100.0 if raw_size else 0.0
                        storm_tag = " [ГРОЗА < 10 км!]" if reading_data["dist_km"] < 10.0 else ""
                        print(
                            f"[{sensor_id}] Надіслано: T={reading_data['temperature']}°C, "
                            f"H={reading_data['humidity']}%, P={reading_data['pressure']} мм, "
                            f"блискавки={reading_data['lightning_count']}, "
                            f"відстань={reading_data['dist_km']} км | "
                            f"zlib: {raw_size}B -> {comp_size}B ({ratio:+.1f}%){storm_tag}",
                            flush=True,
                        )
                        time.sleep(interval)

            except (
                ConnectionRefusedError,
                ConnectionResetError,
                BrokenPipeError,
                TimeoutError,
                OSError,
            ) as err:
                print(
                    f"[-] [{sensor_id}] Сервер недоступний або з'єднання розірвано ({err}). "
                    f"Повторна спроба через {reconnect_delay:.0f} с...",
                    flush=True,
                )
                time.sleep(reconnect_delay)

    except KeyboardInterrupt:
        print(f"\n[!] Отримано сигнал зупинки. Сенсор '{sensor_id}' коректно завершив роботу.")


def parse_args() -> argparse.Namespace:
    """Розбір аргументів командного рядка."""
    parser = argparse.ArgumentParser(
        description="Клієнтський вузол погодного сенсора з контролем грозової активності (Варіант 16)"
    )
    parser.add_argument(
        "--id",
        type=str,
        default="North-01",
        help="Унікальний ідентифікатор сенсора (за замовчуванням: North-01)",
    )
    parser.add_argument(
        "--host",
        type=str,
        default="127.0.0.1",
        help="IP-адреса або хост центрального шлюзу (за замовчуванням: 127.0.0.1)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=9016,
        help="TCP-порт центрального шлюзу (за замовчуванням: 9016)",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=2.5,
        help="Періодичність відправки телеметрії у секундах (за замовчуванням: 2.5)",
    )
    return parser.parse_args()


if __name__ == "__main__":
    configure_console_encoding()
    args = parse_args()
    run_sensor(args.id, args.host, args.port, args.interval)
```

### 3.3. Програма центрального шлюзу та REST-інтеграції (`central_hub.py`)

```python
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
```

---

## 4. Демонстрація працездатності

### 4.1. Скріншоти роботи програмного комплексу

> **[МІСЦЕ ДЛЯ СКРІНШОТУ №1: Одночасна робота центрального вузла та двох терміналів сенсорів]**

> **[МІСЦЕ ДЛЯ СКРІНШОТУ №2: Аварійні push-сповіщення при наближенні грози (< 10 км) та зведений звіт Open-Meteo API для м. Рівне]**

> **[МІСЦЕ ДЛЯ СКРІНШОТУ №3: Тестування граничних станів (обробка пошкодженого пакета, відхилення невалідних даних та авто-перепідключення сенсора)]**

> **[МІСЦЕ ДЛЯ СКРІНШОТУ №4: Фрагмент відповіді REST API Open-Meteo (JSON у браузері або консолі)]**

### 4.2. Фрагмент згенерованого файлу телеметрії (`telemetry_log.csv`)

Нижче наведено реальний фрагмент файлу `telemetry_log.csv` (заголовок та перші 15 валідних записів), отриманий під час одночасної роботи сенсорів `North-01` і `South-02` із перевіркою граничних станів. Жоден невалідний запис (`dist_km <= 0`, `lightning_count < 0`, `temperature = 150.0`) до сховища не потрапив:

```csv
sensor_id,timestamp,temperature,humidity,pressure,lightning_count,dist_km
South-02,2026-12-25T23:07:13,20.46,78.1,748.4,1,11.4
North-01,2026-12-25T23:07:15,20.98,77.6,744.0,3,10.8
South-02,2026-12-25T23:07:16,17.06,78.8,742.4,6,7.8
North-01,2026-12-25T23:07:17,19.11,77.4,739.9,4,7.3
North-01,2026-12-25T23:07:19,19.16,93.5,739.9,3,3.7
South-02,2026-12-25T23:07:19,17.32,94.3,745.1,13,5.5
North-01,2026-12-25T23:07:21,18.61,86.3,740.0,4,3.9
South-02,2026-12-25T23:07:22,16.17,91.1,744.3,4,3.1
North-01,2026-12-25T23:07:23,19.71,87.8,743.2,13,6.5
North-01,2026-12-25T23:07:25,19.99,75.2,746.7,2,10.0
South-02,2026-12-25T23:07:25,18.04,87.6,746.5,5,6.9
North-01,2026-12-25T23:07:27,20.81,64.8,744.1,3,12.5
South-02,2026-12-25T23:07:28,18.02,91.6,743.6,9,9.3
North-01,2026-12-25T23:07:29,22.3,76.6,746.2,1,15.7
North-01,2026-12-25T23:07:31,21.92,50.7,746.6,0,19.2
```

### 4.3. Перевірка інтеграції з REST API Open-Meteo (м. Рівне)

Запит до кінцевої точки `https://api.open-meteo.com/v1/forecast?latitude=50.6199&longitude=26.2516&current=temperature_2m,relative_humidity_2m,surface_pressure,weather_code&timezone=auto` під час тестування повернув коректну відповідь зі статусом `200 OK`:

```json
{
  "latitude": 50.63312,
  "longitude": 26.241566,
  "timezone": "Europe/Kyiv",
  "current": {
    "time": "2026-12-25T23:00",
    "interval": 900,
    "temperature_2m": 3.5,
    "relative_humidity_2m": 94,
    "surface_pressure": 1002.3,
    "weather_code": 51
  }
}
```

Центральний шлюз автоматично перерахував атмосферний тиск із гектопаскалів у міліметри ртутного стовпа (`1002.3 hPa × 0.750062 ≈ 751.8 мм рт. ст.`), розшифрував код `weather_code = 51` як *«Легка мряка»* (відсутність грозових кодів `95/96/99`) та виконав порівняння із середніми показниками локальних сенсорів.

---

## 5. Висновки

У ході виконання лабораторної роботи №6 було спроєктовано, реалізовано та комплексно протестовано модульний програмний комплекс моніторингу локальної погоди й грозової активності відповідно до **Варіанта 16**.

1. **Надійність зв'язку TCP + `zlib` та бінарного фреймінгу:** поєднання потокового протоколу TCP (порт `9016`) із 4-байтовим префіксом довжини (`struct.pack('!I', ...)`) та алгоритмом стиснення `zlib` забезпечило гарантовану доставку й точне розмежування бінарних пакетів без ризику помилкового розбиття за байтом `\n`. Навіть на компактних JSON-повідомленнях (~158–162 байти) стиснення `zlib` зменшувало корисний трафік до ~134–142 байтів (економія ~13–15%), а при збільшенні пакетів ефективність стиснення зростає ще більше.
2. **Багатопотоковість і потокобезпечність:** виділення окремого потоку (`threading.Thread`) на кожного клієнта дозволило центральному шлюзу одночасно обслуговувати декілька сенсорів (`North-01`, `South-02`) і тестові підключення без взаємного блокування. Використання примітива синхронізації `threading.Lock()` у класі `TelemetryStorage` та для консольного виводу повністю усунуло стан гонитви (*race condition*) при паралельному записі у `telemetry_log.csv` і читанні даних фоновим потоком REST-аналітики.
3. **Відмовостійкість та обробка граничних станів:** під час тестування за допомогою `test_edge_cases.py` підтверджено, що сервер стабільно перехоплює пошкоджені `zlib`-потоки (`zlib.error`), обірваний JSON (`json.JSONDecodeError`), неповні структури (`KeyError`), обірвані TCP-кадри (`struct.error`) та аномальні значення (`dist_km <= 0`, `lightning_count < 0`, `temperature = 150.0`), відкидаючи їх без зупинки обслуговування інших сенсорів. Клієнтський вузол продемонстрував коректне автоматичне перепідключення при недоступності сервера.
4. **Зіставлення локальних сенсорів із Open-Meteo REST API (м. Рівне):** інтеграція з Open-Meteo за координатами м. Рівне (`50.6199, 26.2516`) дозволила в реальному часі отримувати еталонні метеопараметри та коди WMO. Зіставлення показало практичну перевагу гібридного підходу: глобальний сервіс Open-Meteo оновлює дані з інтервалом 15 хвилин по сітці координат, тоді як локальні датчики блискавок забезпечують миттєве виявлення наближення грозового фронту (`dist_km < 10.0 км`) і негайну генерацію аварійних `[ALERT / PUSH]` сповіщень у консоль.
