# ДЗ-1. ETL-пайплайн: землетрясения USGS → PostgreSQL

Пайплайн разово загружает каталог землетрясений из REST API в PostgreSQL. База работает в Docker, а все стадии ETL выполняет ноутбук [notebooks/etl.ipynb](notebooks/etl.ipynb).

## 1. Источник данных

| | |
| :--- | :--- |
| **Название** | USGS Earthquake Catalog (Геологическая служба США) |
| **Тип** | REST API, ответы в формате GeoJSON, ключ не нужен |
| **Документация** | <https://earthquake.usgs.gov/fdsnws/event/1/> |
| **Данные** | Землетрясения: время, место, магнитуда, глубина и другие параметры |
| **Фильтры** | Период с 2026-10-01 по 2026-11-01 (UTC), магнитуда от 2.5, только землетрясения (`eventtype=earthquake`) |
| **Объём** | **2625 событий** на 1 декабря 2026 года: 6 страниц, до 500 событий на каждой |

USGS уточняет и прошлые события, поэтому при новом запуске их число может немного отличаться.

**Почему этот источник.** API открытый и не требует регистрации, поэтому проект легко воспроизвести. При этом он подходит для полноценного ETL: данные приходят страницами во вложенном JSON и могут обновляться, а полноту загрузки можно сверить с `/count`.

### Эндпоинты

| Эндпоинт | Зачем нужен |
| :--- | :--- |
| `GET https://earthquake.usgs.gov/fdsnws/event/1/count` | Узнать количество событий и проверить полноту загрузки |
| `GET https://earthquake.usgs.gov/fdsnws/event/1/query` | Получить события постранично: `limit` — размер страницы, `offset` — номер первой записи (с 1) |

Пример запроса:

```bash
curl "https://earthquake.usgs.gov/fdsnws/event/1/query?format=geojson&starttime=2026-10-01&endtime=2026-11-01&minmagnitude=2.5&eventtype=earthquake&orderby=time-asc&limit=1&offset=1"
```

Пример ответа (показана часть полей):

```json
{
  "type": "FeatureCollection",
  "metadata": {"status": 200, "api": "2.8.4", "limit": 1, "offset": 1},
  "features": [
    {
      "type": "Feature",
      "id": "ci41341279",
      "properties": {
        "mag": 3.08,
        "place": "20 km ESE of Anza, CA",
        "time": 1790812919630,
        "updated": 1792544214040,
        "url": "https://earthquake.usgs.gov/earthquakes/eventpage/ci41341279",
        "felt": 8,
        "status": "reviewed",
        "tsunami": 0,
        "sig": 149,
        "net": "ci",
        "magType": "ml",
        "type": "earthquake"
      },
      "geometry": {
        "type": "Point",
        "coordinates": [-116.463333333333, 33.5023333333333, 5.13]
      }
    }
  ]
}
```

## 2. Схема данных источника

В таблице перечислены поля, которые использует пайплайн. Все примеры относятся к событию `ci41341279`.

| Поле в JSON | Тип | Описание | Пример |
| :--- | :--- | :--- | :--- |
| `id` | string | Идентификатор события | `ci41341279` |
| `properties.time` | integer | Время события, Unix-время в мс | `1790812919630` |
| `properties.updated` | integer | Время последнего изменения записи, Unix-время в мс | `1792544214040` |
| `properties.mag` | number / null | Магнитуда | `3.08` |
| `properties.magType` | string / null | Метод расчёта магнитуды | `ml` |
| `properties.place` | string / null | Описание места | `20 km ESE of Anza, CA` |
| `properties.felt` | integer / null | Число сообщений от людей, которые почувствовали землетрясение | `8` |
| `properties.sig` | integer / null | Оценка значимости события | `149` |
| `properties.tsunami` | integer | Флаг цунами: 0 или 1 | `0` |
| `properties.status` | string | Статус проверки | `reviewed` |
| `properties.net` | string | Код сети, предоставившей данные | `ci` |
| `properties.url` | string | Страница события | `https://earthquake.usgs.gov/earthquakes/eventpage/ci41341279` |
| `geometry.coordinates[0]` | number | Долгота, градусы | `-116.463333333333` |
| `geometry.coordinates[1]` | number | Широта, градусы | `33.5023333333333` |
| `geometry.coordinates[2]` | number / null | Глубина, км | `5.13` |

## 3. Схема целевой таблицы

Таблицу `seismic.earthquakes` создаёт скрипт [init/init.sql](init/init.sql).

| Поле | Тип | Источник или описание |
| :--- | :--- | :--- |
| `event_id` | `TEXT`, первичный ключ | `id` |
| `event_time` | `TIMESTAMPTZ NOT NULL` | `properties.time` |
| `updated_at` | `TIMESTAMPTZ NOT NULL` | `properties.updated` |
| `magnitude` | `NUMERIC(4, 2) NOT NULL` | `properties.mag` |
| `magnitude_type` | `TEXT` | `properties.magType` |
| `place` | `TEXT` | `properties.place` без пробелов по краям |
| `region` | `TEXT` | Часть `place` после последней запятой; если запятой нет — вся строка |
| `longitude` | `DOUBLE PRECISION NOT NULL` | `coordinates[0]`, от −180 до 180 |
| `latitude` | `DOUBLE PRECISION NOT NULL` | `coordinates[1]`, от −90 до 90 |
| `depth_km` | `DOUBLE PRECISION` | `coordinates[2]` |
| `felt_reports` | `INTEGER` | `properties.felt`; если значения нет — `NULL` |
| `significance` | `INTEGER` | `properties.sig` |
| `tsunami_flag` | `BOOLEAN NOT NULL` | `properties.tsunami = 1`; не означает, что цунами действительно было |
| `status` | `TEXT` | `properties.status` |
| `source_network` | `TEXT` | `properties.net` |
| `event_url` | `TEXT` | `properties.url` |
| `loaded_at` | `TIMESTAMPTZ NOT NULL` | Время вставки или последнего обновления строки |

## 4. Архитектура пайплайна

```mermaid
flowchart LR
    API["USGS REST API<br/>/count и /query"]
    subgraph NB["Jupyter Notebook: etl.ipynb"]
        E["Extract<br/>пагинация и повторы"] --> T["Transform<br/>типы и очистка"] --> L["Load<br/>вставка и обновление"]
    end
    subgraph DC["Docker Compose"]
        DB[("PostgreSQL 16.4<br/>seismic.earthquakes")]
    end
    API -->|GeoJSON| E
    L -->|SQL| DB
    INIT["init/init.sql"] -->|создаёт схему и таблицу| DB
    ENV[".env"] -.->|параметры| NB
    ENV -.->|параметры| DC
    NB -.->|логирование| LOG["logs/etl.log"]
```

- **Extract.** Ноутбук запрашивает количество событий, загружает все страницы и сверяет результат. Если числа не совпали, в лог попадает предупреждение.
- **Transform.** Вложенный JSON превращается в плоскую таблицу, поля переименовываются, типы приводятся к нужным, добавляется `region`. Записи без обязательных полей, с неверными координатами и дубли удаляются.
- **Load.** Данные записываются одной транзакцией через `INSERT ... ON CONFLICT (event_id) DO UPDATE`.

**Идемпотентность.** `event_id` — первичный ключ, поэтому повторный запуск не создаёт дубли. Строка обновляется, только если в источнике появилась более новая версия. Так в таблицу попадают уточнения USGS, которые `DO NOTHING` пропустил бы.

**Обработка ошибок.**

| Ситуация | Что происходит |
| :--- | :--- |
| Сетевая ошибка, таймаут, HTTP 429, 500, 502, 503 или 504 | До 4 попыток с паузами 1, 2 и 4 секунды, затем понятная ошибка |
| Другая ошибка HTTP, например 400 | Остановка без повторов, ответ API попадает в лог |
| Ответ не в формате JSON | Остановка с понятной ошибкой |
| База недоступна или пароль неверный | Остановка с подсказкой, что проверить |
| Ошибка при записи | Вся транзакция откатывается |
| Нет `.env` или одного из параметров | Остановка с указанием, чего не хватает |

**Логирование.** Ход каждой стадии, количество строк и ошибки выводятся в ноутбук и записываются в `logs/etl.log`. Пароль в лог не попадает. Уровень логирования задаёт `LOG_LEVEL`.

## 5. Как запустить

Понадобятся Git, Docker с Compose v2, **Python 3.12** и доступ в интернет. Команды приведены для macOS и Linux. В Windows их можно выполнить в WSL.

**1. Склонируйте репозиторий**, подставив его адрес:

```bash
git clone https://github.com/Eyvva/usgs-earthquakes-etl.git 
cd usgs-earthquakes-etl
```

**2. Создайте `.env`** и замените в нём значение `POSTGRES_PASSWORD`:

```bash
cp .env.example .env
```

Сделайте это до первого запуска базы: пароль сохраняется при её создании. По умолчанию используется порт 5433. Если он занят, измените `POSTGRES_PORT`.

**3. Запустите базу:**

```bash
docker compose up -d --wait
docker compose ps
```

Флаг `--wait` ждёт, пока база будет готова. В статусе контейнера должно быть `healthy`. Схема и таблица создаются автоматически.

**4. Установите зависимости:**

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

**5. Запустите ноутбук.** Можно выполнить его целиком из терминала:

```bash
jupyter nbconvert --to notebook --execute --inplace notebooks/etl.ipynb
```

Или открыть в браузере командой `jupyter notebook notebooks/etl.ipynb` и выбрать **Run → Run All Cells**.

**6. Проверьте количество строк:**

```bash
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT COUNT(*) FROM seismic.earthquakes;"'
```

**7. Проверьте идемпотентность.** Повторите шаги 5 и 6. Если данные в источнике не изменились, ноутбук покажет `добавлено 0`, а количество строк останется прежним.

**Остановка:**

```bash
docker compose down      # остановить, сохранив данные
docker compose down -v   # остановить и УДАЛИТЬ данные
```

Скрипт `init.sql` выполняется только для новой, пустой базы. Чтобы применить изменения в нём или новый пароль из `.env`, выполните `docker compose down -v` и повторите шаг 3. Все загруженные данные при этом удалятся, их нужно будет загрузить заново.

## 6. Результат

Последняя ячейка ноутбука после первой загрузки:

![Результат проверки: 2625 строк и первые пять записей](docs/result.png)

Лог загрузки при первом запуске:

```text
Load: добавлено 2625, обновлено 0, без изменений 0
Проверка: в таблице 2625 строк
```

При повторном запуске дубли не появились:

```text
Load: добавлено 0, обновлено 0, без изменений 2625
Проверка: в таблице 2625 строк
```

## 7. Структура репозитория

```text
hw-1/
├── README.md
├── .gitignore
├── .env.example
├── docker-compose.yml
├── init/
│   └── init.sql
├── notebooks/
│   └── etl.ipynb
├── docs/
│   └── result.png
└── requirements.txt
```

Папки `data/` нет, потому что данные загружаются напрямую из API. Файл `.env` создаётся на шаге 2, а папка `logs/` — при запуске ноутбука. В Git они не попадают.

## 8. Что можно улучшить

- **Загружать только изменения:** запоминать время последней загрузки и передавать его в параметр `updatedafter`.
- **Учитывать удаление и смену `id`:** событие могут удалить или присвоить ему другой основной `id`. Сейчас старая строка в таких случаях остаётся в таблице. Связать разные `id` одного события поможет поле `ids`.
- **Сохранять исходные ответы** в MinIO или таблицу с `JSONB`, чтобы повторять Transform без запросов к API.
- **Запускать по расписанию** через Airflow и получать уведомления об ошибках.
- **Добавить автотесты** для Transform и обработки ошибок, а также запускать их в CI.
- **Загружать большие периоды по частям:** разбивать их на интервалы и записывать каждую страницу отдельно, чтобы не держать все данные в памяти.
- **Улучшить `region`:** определять страну по координатам, потому что сейчас в этом поле встречаются и страны, и штаты, и океаны.
