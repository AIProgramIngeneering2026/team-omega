# Omega Rooms

Omega Rooms — сервис поиска и бронирования университетских аудиторий. Студент или сотрудник задаёт время встречи, число участников и нужное оборудование, а сервис показывает подходящие свободные аудитории. После выбора аудитории сервис повторно проверяет её доступность и сообщает результат бронирования.

## Проблема и пользователи

Без общего поиска приходится вручную сопоставлять вместимость аудиторий, оборудование, расписание занятий и уже созданные брони. Пользователи сервиса — студенты и сотрудники университета, которым нужна аудитория для встречи или занятия.

## Границы системы

В систему входят каталог аудиторий, поиск по времени, вместимости и оборудованию, проверка собственных броней и внешнего расписания, создание брони с повторной проверкой конфликта, получение её состояния и отмена. Внешнее расписание читается через отдельный адаптер; сервис не изменяет учебное расписание.

Не входят управление доступом в здания и аудитории, оплата, изменение расписания занятий и автоматическое подтверждение брони по решению ИИ. Пользователь сам выбирает аудиторию и подтверждает бронь.

Во втором семестре к поиску можно подключить LLM: она преобразует запрос на естественном языке в параметры поиска и объясняет, почему предложены аудитории. Проверка доступности и создание брони остаются за сервисом.

## Статус проекта

В практике 3 реализовано доменное ядро на Python 3.10+. Оно проверяет переходы Job, выбирает операции через Registry и выполняет поиск и бронирование аудиторий. Для хранилища есть реализации в памяти и SQLite; расписание доступно через HTTP-адаптер или реализацию в памяти для тестов.

## Тесты доменного ядра

Из корня репозитория выполните:

```sh
python3 -B -m unittest discover -s tests -v
```

### Покрытие кода

```sh
python3 -m pip install -r requirements-test.txt
python3 -B -m coverage run -m unittest discover -s tests -v
python3 -m coverage report --show-missing
```

GitHub Actions запускает те же проверки на каждом PR. Отчёт показывает пропущенные
строки в пакете `omega_rooms`. Если покрытие строк ниже 80%, проверка завершается
ошибкой. Порог задан в `.coveragerc`.
Активное [правило `Require CI on main`](https://github.com/AIProgramIngeneering2026/team-omega/rules/28881718)
требует успешного завершения проверки `coverage` от GitHub Actions для слияния
в `main`. Падение тестов, покрытие ниже порога или отсутствие успешной проверки
блокируют слияние. Результат проверки виден во вкладке Checks каждого PR.

## HTTP API

Установите зависимости API командой `pip install -r requirements.txt`. Соберите
`Dispatcher` с нужным `Repository` и зарегистрированными Tool, затем передайте
его и таблицу заранее выданных Bearer-токенов в `create_app`:

```python
from omega_rooms.api import create_app

app = create_app(dispatcher, {"token-value": "user-id"})
```

### Подключение внешнего расписания

Для `HttpScheduleAdapter` задайте URL операции проверки занятости через
переменную окружения `OMEGA_SCHEDULE_URL`. Поставщик принимает GET с
повторяющимися параметрами `room_id` и параметрами `start_at`/`end_at`, а
возвращает `200 OK`, `Content-Type: application/json` и объект
`{"busy_rooms": ["A-301"]}`. В тестах можно передать URL fake напрямую:

```python
from omega_rooms.schedule_adapter import HttpScheduleAdapter
from omega_rooms.tools import BookingTool, SearchRoomsTool

schedule = HttpScheduleAdapter()  # URL берётся из OMEGA_SCHEDULE_URL
booking_tool = BookingTool(repository, schedule)
search_tool = SearchRoomsTool(repository, schedule)
```

После HTTP `502`, `503` или `504` адаптер повторяет GET не более одного раза
в рамках общего бюджета 5 секунд. Каждая попытка ограничена 2 секундами.
Остальные нарушения HTTP-контракта завершаются `SCHEDULE_INVALID_RESPONSE`.
[Правила повторов и ошибок](docs/tool-contract.md#http-контракт-внешнего-расписания).

Для локального сервера передайте `app` в Uvicorn, например:
`uvicorn module_name:app --host 127.0.0.1 --port 8000`. Схемы и ответы API
описаны в [OpenAPI-контракте](docs/api/openapi.yaml).

Тесты используют стандартную библиотеку Python. Они проверяют жизненный цикл заявки, сценарии З1–З6, ошибки выбора операции и параметров, поиск, а также конфликт одновременных бронирований.

Для проверки восстановления незавершённые Job передаются в новый экземпляр хранилища в памяти. Перед обслуживанием новых запросов `Dispatcher.recover()` завершает такие заявки с кодом `PROCESSING_INTERRUPTED`.

После восстановления доступности хранилища вызывающая сторона также запускает `Dispatcher.recover()`. Вызов пропускает заявки, которые ещё проверяются активным обработчиком.

### События Job

В модуле запуска приложения включите `logging.basicConfig(level=logging.INFO,
format="%(message)s")`, чтобы видеть JSON-сообщения логгера `omega_rooms.dispatcher`.
Диспетчер пишет `job.started` при начале обработки новой заявки и `job.finished`
после попытки её выполнения. Обе записи содержат UTC-время, уровень, `job_id`
и имя операции. Завершение содержит `outcome` с состоянием Job, если оно
известно, и `error_code` при ошибке. Если хранилище не позволило получить итог,
код ошибки описывает попытку исполнения. Повтор с тем же ключом идемпотентности
не выполняет Job заново. Параметры запроса и тексты исключений в эти события
не записываются.

Каждый HTTP-запрос получает новый UUID в заголовке ответа `X-Correlation-ID`.
JSON-событие `http.request.completed` содержит этот идентификатор и безопасные
метаданные запроса. Для запросов к `/jobs` оно также содержит `job_id`;
`job.started` и `job.finished` включают correlation ID запроса, создавшего Job.
Запрос чтения Job получает другой correlation ID, а событие HTTP содержит тот
же `job_id`. Тела запросов, заголовки авторизации и ответы расписания не
записываются.

### PostgreSQL и перенос SQLite

Для постоянного хранения создайте `PostgresRepository` с DSN PostgreSQL и
передайте его инструментам так же, как `SQLiteRepository`. При инициализации
применяется миграция `omega_rooms/migrations/001_postgres.sql`. Установите
зависимости командой `pip install -r requirements.txt`.

```python
import os
from omega_rooms.postgres_repository import PostgresRepository

repository = PostgresRepository(os.environ["OMEGA_DATABASE_URL"], rooms)
```

Чтобы перенести существующие Job из SQLite, выполните:

```sh
python -m scripts.migrate_sqlite_to_postgres path/to/omega.sqlite3 --postgres-dsn "$OMEGA_DATABASE_URL"
```

Скрипт создаёт схему миграцией и копирует Job с сохранением идентификаторов,
состояний и ошибок. После переноса запустите приложение с тем же DSN и проверьте
тестовую Job запросом `GET /jobs/{job_id}` с токеном её владельца. В целевой базе
можно проверить число строк командой `SELECT count(*) FROM jobs;`.

### Проверки состояния сервиса (7.3)

Обе проверки доступны без токена и не кешируются:

| Маршрут | Правило |
|---|---|
| `GET /health/live` | `200 {"status":"alive"}`, если приложение отвечает. База не проверяется. |
| `GET /health/ready` | `200 {"status":"ready"}`, если хранилище доступно. При ошибке БД или без настроенной проверки — `503 {"status":"not_ready"}`. |

Для PostgreSQL передайте проверку от того же репозитория, который обслуживает
заявки: `create_app(dispatcher, token_owners, readiness_check=repository.is_ready)`.
Readiness при каждом запросе открывает новое соединение и проверяет доступность
таблицы `jobs`. Ошибка подключения или SQL не раскрывается в ответе.

#### Проверка с PostgreSQL

Из корня репозитория запустите тестовую БД и приложение в первом терминале
(команды для PowerShell, пароль только для локального теста):

```powershell
python -m pip install -r requirements.txt
docker run --name omega-p73-db -e POSTGRES_PASSWORD=omega-demo-password -e POSTGRES_DB=omega -p 127.0.0.1:55473:5432 -d postgres:17
docker exec omega-p73-db pg_isready -h 127.0.0.1 -U postgres -d omega
# Если БД ещё запускается, повторите pg_isready до accepting connections.
$env:OMEGA_DATABASE_URL = 'postgresql://postgres:omega-demo-password@127.0.0.1:55473/omega'
@'
import os
import uvicorn
from omega_rooms.api import create_app
from omega_rooms.dispatcher import Dispatcher, Registry
from omega_rooms.postgres_repository import PostgresRepository
from omega_rooms.repository import Room
from omega_rooms.tools import BookingTool, InMemorySchedule

repository = PostgresRepository(os.environ['OMEGA_DATABASE_URL'], [Room('A-301', 'A-301', 30, ())])
booking = BookingTool(repository, InMemorySchedule())
dispatcher = Dispatcher(repository, Registry([booking]))
app = create_app(dispatcher, {}, readiness_check=repository.is_ready)
uvicorn.run(app, host='127.0.0.1', port=8073)
'@ | python -B -
```

Во втором терминале, оставляя Uvicorn запущенным:

```powershell
curl.exe -i http://127.0.0.1:8073/health/ready
docker stop omega-p73-db
curl.exe -i http://127.0.0.1:8073/health/ready
curl.exe -i http://127.0.0.1:8073/health/live
docker start omega-p73-db
curl.exe -i http://127.0.0.1:8073/health/ready
# При 503 сразу после запуска БД повторите последний запрос до 200.
```

Результат прогона на PostgreSQL 17.11 с одним процессом Uvicorn (PID 15400):

| Состояние PostgreSQL | Маршрут | Ответ |
|---|---|---|
| Работает | `/health/ready` | `200 {"status":"ready"}` |
| Остановлен | `/health/ready` | `503 {"status":"not_ready"}` |
| Остановлен | `/health/live` | `200 {"status":"alive"}` |
| Снова принимает соединения | `/health/ready` | `200 {"status":"ready"}` |

После проверки остановите Uvicorn через `Ctrl+C` и удалите тестовую БД:
`docker rm -f -v omega-p73-db`.

### Запуск после клонирования

Требуется Docker с Compose v2. В Compose описаны API и PostgreSQL; приложение
ждёт успешной проверки БД перед запуском. Конфигурация для локального запуска
задана значениями по умолчанию в `compose.yaml`. Файл `.env.example` показывает
все доступные переменные; для локальной настройки можно скопировать его в `.env`.
В `.env` находятся только демонстрационные значения — не используйте их вне
локальной разработки и не коммитьте собственные секреты.

Из корня репозитория одна команда собирает приложение и запускает его вместе с
PostgreSQL:

```sh
docker compose up --build -d --wait
```

Проверьте готовность API и БД:

```sh
docker compose ps
curl -i http://127.0.0.1:8000/health/ready
curl -i http://127.0.0.1:8000/health/live
```

Обе проверки должны вернуть `200`; readiness отвечает `503`, пока PostgreSQL
недоступен. В локальной конфигурации демонстрационный Bearer-токен —
`local-demo-token`.

Тесты можно запустить в контейнере приложения:

```sh
docker compose exec app python -B -m unittest discover -s tests -v
```

Остановите приложение и БД, сохранив данные в именованном томе:

```sh
docker compose down
```

Для удаления также и локальных данных PostgreSQL выполните
`docker compose down --volumes`.
