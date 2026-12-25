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
