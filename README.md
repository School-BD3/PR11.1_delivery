# Система моніторингу служби доставки на MQTT (Практична робота 11.1, Варіант 2)

Система реалізує моніторинг кур'єрських авто з використанням брокера **Eclipse Mosquitto** у Docker (`docker-compose.yml`), емулятора транспорту за реальним маршрутом з OpenStreetMap (`src/emulator.py`) та сервісу обробки геозон і звітності за зміну (`src/processor.py`).

## Архітектура системи

```mermaid
flowchart LR
    subgraph Emulators["Емулятор бортових трекерів (3+ авто)"]
        E1["VAN-101 / VAN-102 / VAN-103\n(Маршрут OSM, LWT)"]
    end

    subgraph Broker["Docker: Eclipse Mosquitto (:1883)"]
        B["MQTT Broker"]
    end

    subgraph Processor["Сервіс обробки (DeliveryProcessorService)"]
        P1["Геозони: Ray Casting (склад) та Гаверсинус (кола 30–50 м)"]
        P2["Події: geofence_enter / geofence_exit / delivery_confirmed (QoS 1)"]
        P3["Агрегація: пробіг, час у дорозі, звіт за зміну"]
    end

    subgraph Monitor["Контроль та візуалізація"]
        M1["MQTT Explorer / Логи"]
    end

    E1 -- "telemetry (QoS 0), status/LWT (QoS 1, retain)" --> B
    B -- "delivery/+/telemetry, delivery/+/status" --> P1
    P1 --> P2 --> P3
    P3 -- "events (QoS 1), shift/report (QoS 1, retain)" --> B
    B --> M1
```

## Обґрунтування ієрархії топіків

Обрано ієрархію `delivery/<vehicleId>/<channel>` для повідомлень конкретного авто та `delivery/shift/report` для агрегованого звіту:

* Префікс `delivery` задає домен системи та відокремлює топіки служби доставки від інших сервісів на брокері.
* Сегмент `<vehicleId>` (`VAN-101`, `VAN-102`, `VAN-103`) дозволяє зручно використовувати wildcard-підписки (`delivery/+/telemetry`, `delivery/+/status`, `delivery/+/events`).
* Канали `telemetry`, `status` та `events` розділяють координатну телеметрію, стан підключення (разом із Last Will and Testament) і бізнес-події з різними значеннями QoS і `retain`.

## Таблиця топіків

| Топік | Напрям | Формат даних (JSON) | QoS | Retain |
| :--- | :--- | :--- | :---: | :---: |
| `delivery/<vehicleId>/telemetry` | Емулятор $\rightarrow$ Брокер $\rightarrow$ Процесор | `{"vehicleId", "driverId", "timestamp" (ISO 8601 UTC), "lat", "lon", "speed", "heading", "state"}` | 0 | `false` |
| `delivery/<vehicleId>/status` | Емулятор / LWT $\rightarrow$ Брокер $\rightarrow$ Процесор | `{"vehicleId", "status": "online"\|"offline", "reason", "timestamp"}` | 1 | `true` |
| `delivery/<vehicleId>/events` | Процесор $\rightarrow$ Брокер $\rightarrow$ Підписники | `{"vehicleId", "event": "geofence_enter"\|"geofence_exit"\|"delivery_confirmed", "timestamp", ...}` | 1 | `false` |
| `delivery/shift/report` | Процесор $\rightarrow$ Брокер $\rightarrow$ Підписники | `{"reportGeneratedAt", "shiftDurationSec", "isFinal", "totals": {"deliveriesCount", "totalDistanceKm", "totalMovingTimeSec"}, "vehicles": [...]}` | 1 | `true` |

## Інструкція запуску

1. Запустіть брокер Eclipse Mosquitto через Docker Compose:

   ```bash
   docker compose up -d
   ```
2. Створіть та активуйте віртуальне середовище Python і встановіть залежності:

   ```bash
   python -m venv .venv
   # Windows CMD:
   .venv\Scripts\activate.bat
   python -m pip install -r requirements.txt
   ```
3. Запустіть сервіс обробки:

   ```bash
   python -m src.processor --report-interval 15
   ```
4. В окремому терміналі запустіть емулятор кур'єрських авто:

   ```bash
   python -m src.emulator
   ```
5. Для запуску тестів (модульних і MQTT smoke-перевірки) виконайте:

   ```bash
   python -m unittest discover -s tests -v
   set RUN_MQTT_SMOKE=1 && python -m tests.test_delivery_system
   ```

## Формули та вибрані пороги

* **Відстань між координатами (формула гаверсинуса):** застосовується для обчислення пробігу між сусідніми точками треку та перевірки потрапляння в круглу геозону точки доставки ($R_{\text{землі}} = 6\,371\,000\text{ м}$).
* **Геозона складу («точка в полігоні»):** реалізовано алгоритм *ray casting* (перевірка кількості перетинів горизонтального променя зі сторонами полігону складу `WH-01`).
* **Геозони точок доставки («точка в колі»):** точки `DEL-01`–`DEL-05` мають радіус `40–45 м` (у межах вимоги `30–50 м`); точка вважається в межах зони при `distance <= radius_m`.
* **Підтвердження доставки:** подія `delivery_confirmed` генерується, коли авто перебуває в геозоні точки доставки та є нерухомим (`speed <= 3.0 км/год` або `state == "dwelling"`) сумарно не менше `60 с`.
* **Час у дорозі:** підсумовується інтервал між послідовними точками телеметрії (з обмеженням розриву `<= 30 с`), якщо авто рухається (`speed > 3.0 км/год` або зміщення `> 1 м`).

## Приклади повідомлень, логів і скріншотів

Приклад телеметрії (`delivery/VAN-102/telemetry`):

```json
{
  "vehicleId": "VAN-102",
  "driverId": "DRV-02",
  "timestamp": "2026-12-10T12:27:21Z",
  "lat": 50.451044,
  "lon": 30.59795,
  "speed": 0.0,
  "heading": 0.0,
  "state": "dwelling"
}
```

Приклад події підтвердження доставки (`delivery/VAN-101/events`, QoS 1):

```json
{
  "vehicleId": "VAN-101",
  "event": "delivery_confirmed",
  "timestamp": "2026-12-10T12:27:09Z",
  "zoneId": "DEL-01",
  "zoneName": "Точка доставки №1 (пр. Соборності)",
  "dwellSeconds": 60.0,
  "totalConfirmedForVehicle": 1
}
```

Приклад звіту за зміну (`delivery/shift/report`, QoS 1, retain):

```json
{
  "reportGeneratedAt": "2026-12-10T12:27:16Z",
  "shiftDurationSec": 166.2,
  "isFinal": false,
  "totals": {
    "deliveriesCount": 2,
    "totalDistanceKm": 3.895,
    "totalMovingTimeSec": 67.0
  }
}
```

### Скріншоти роботи системи

* ![Журнал сервісу обробки](docs/processor-events.png) — журнал сервісу обробки з подіями `geofence_enter`/`geofence_exit`/`delivery_confirmed` та звітом за зміну.
* ![Результати тестів](docs/tests.png) — запуск і проходження модульних та інтеграційних тестів (`unittest`).
* ![Ієрархія топіків у MQTT Explorer](docs/mqtt-explorer-topics.png) — ієрархія топіків `delivery/VAN-101..103` та `delivery/shift/report` у MQTT Explorer.
* ![Звіт за зміну у MQTT Explorer](docs/mqtt-explorer-report.png) — перегляд JSON-повідомлення `delivery/shift/report` та історії оновлень у MQTT Explorer.

## Декларація використання ШІ

* **Назва інструменту ШІ:** Gemini.
* **Мета використання:** ШІ використовувався для перевірки та часткового виправлення коду, а також оформлення документації.
* **Текстовий запит (промпт):** «Перевір фрагмент коду розрахунку часу стоянки в геозоні доставки та виправ можливу помилку скидання лічильника при послідовних повідомленнях усередині тієї ж зони».
* **Які фрагменти згенерованого контенту увійшли до роботи:** виправлений фрагмент логіки накопичення часу стоянки в геозоні точки доставки в `src/processor.py`:

  ```python
  if current_zone is not None and current_zone[0] == "delivery_point":
      _, z_id, _ = current_zone
      if st["dwell_zone_id"] != z_id:
          st["dwell_zone_id"] = z_id
          st["dwell_elapsed_s"] = 0.0
  
      is_stationary = speed_kmh <= self.stationary_speed_kmh or data.get("state") == "dwelling"
      if is_stationary and dt_s > 0.0:
          st["dwell_elapsed_s"] += dt_s
  ```
