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
