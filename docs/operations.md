# Развёртывание и эксплуатация B24 Execution Radar

Требуются Python 3.11+, SQLite 3.37+ и `uv`. Команды выполняются из корня проекта. Сервис рассчитан на один процесс и локальный доступ по `127.0.0.1:8061`. У HTTP API нет отдельной аутентификации пользователей. Доступ к хосту, планам, базам и экспортам ограничивается средствами ОС.

## Windows · PowerShell

```powershell
$radarRoot = 'D:/B24Radar'
New-Item -ItemType Directory -Force "$radarRoot/temp" | Out-Null
$env:UV_PROJECT_ENVIRONMENT = "$radarRoot/venv"
$env:UV_CACHE_DIR = "$radarRoot/cache"
$env:UV_PYTHON_INSTALL_DIR = "$radarRoot/python"
$env:PYTHONPYCACHEPREFIX = "$radarRoot/pycache"
$env:RUFF_CACHE_DIR = "$radarRoot/ruff"
$env:MYPY_CACHE_DIR = "$radarRoot/mypy"
$env:TEMP = "$radarRoot/temp"
$env:TMP = "$radarRoot/temp"
uv sync --locked --no-install-project
uv run --no-env-file python -m app.main
```

По умолчанию базы находятся в `D:/B24Radar/var/emulator.sqlite3` и `D:/B24Radar/var/cloud.sqlite3`. Последняя создаётся при обращении к настроенному режиму.

## Linux · Bash

Выберите абсолютный путь к каталогу на локальном диске. Для установки системной службы используйте рабочий каталог проекта и отдельного пользователя ОС с доступом к каталогу данных.

```bash
export RADAR_ROOT="$HOME/.local/share/b24radar"
mkdir -p "$RADAR_ROOT/tmp"
export UV_PROJECT_ENVIRONMENT="$RADAR_ROOT/venv"
export UV_CACHE_DIR="$RADAR_ROOT/cache"
export UV_PYTHON_INSTALL_DIR="$RADAR_ROOT/python"
export PYTHONPYCACHEPREFIX="$RADAR_ROOT/pycache"
export RUFF_CACHE_DIR="$RADAR_ROOT/ruff"
export MYPY_CACHE_DIR="$RADAR_ROOT/mypy"
export TMPDIR="$RADAR_ROOT/tmp"
uv sync --locked --no-install-project
uv run --no-env-file python -c 'import os; from pathlib import Path; import uvicorn; from app.main import create_app; uvicorn.run(create_app(Path(os.environ["RADAR_ROOT"])), host="127.0.0.1", port=8061)'
```

Linux-команда передаёт абсолютный корень в фабрику, поскольку штатный модуль использует путь Windows. Базы располагаются в `$RADAR_ROOT/var`. Для cloud замените `--no-env-file` на `--env-file .env` после подготовки конфигурации.

## Режимы и .env

- **emulator** доступен без ключей. Встроенный план и REST-ответы синтетические.
- **cloud** становится доступен, когда заданы все четыре переменные ниже. Windows-команда для запуска — `uv run --env-file .env python -m app.main`. FastAPI сам файл `.env` не читает. Переменные, уже установленные в процессе, также влияют на доступные режимы.
- Храните `.env` и JSON плана локально с доступом только у оператора и пользователя сервиса. Контекст tenant/portal назначается оператором. После смены плана или окружения перезапустите процесс.

```dotenv
B24_RADAR_WEBHOOK_URL=https://portal.example.invalid/rest/<user_id>/<secret>/
B24_RADAR_TENANT_ID=<tenant>
B24_RADAR_PORTAL_ID=<portal>
B24_RADAR_CLOUD_PLAN=D:/B24Radar/var/cloud-plan.json
```

На Linux укажите абсолютный путь к плану в каталоге данных. Схему плана задаёт [CyclePlan](../core/orchestrator.py). Для воспроизводимого расчёта укажите `as_of` со смещением, часовой пояс IANA, ранги стадий, сделки и доступные привязки с ролями и жизненным циклом, закрытые когорты и период с кассовыми входами. E3 использует подтверждённые суммы и отдельные даты выручки и оплаты. Для отсутствующих календарных дней действует fallback 09:00–18:00 Пн–Пт по часовому поясу портала.

## Запуск цикла и скачивание

1. Проверьте `GET /health`. Ожидаются HTTP 200, `journal_mode=wal`, `schema_version=2` и нужный режим в `available_modes`.
2. Выполните `POST /api/v1/radar/run?mode=emulator&dry_run=true` с новым заголовком `Idempotency-Key`. Для живого прогона используйте `mode=cloud&dry_run=true`. В цикле со статусом 202 дождитесь `Retry-After` и повторите с тем же ключом и параметрами.
3. Возьмите `cycle_id` из ответа 200. Откройте `/dashboard?mode=emulator` или `/dashboard?mode=cloud`. Скачайте `execution_radar_report.xlsx` по `GET /api/v1/reports/excel/{cycle_id}?mode=<режим>`.

Пример скачивания после завершения цикла:

```bash
curl --fail --output execution_radar_report.xlsx "http://127.0.0.1:8061/api/v1/reports/excel/$cycle_id?mode=emulator"
```

## Диагностика и права Битрикс24

| Симптом | Действие |
| --- | --- |
| Cloud отсутствует, запуск цикла даёт 503 | Проверьте наличие переменных, доступ к плану и его JSON-схему. Сверьте имя вебхука в локальном файле, приложению нужен именно `B24_RADAR_WEBHOOK_URL`. |
| Health 503 | Проверьте SQLite, права на каталог базы и возможность создать WAL/SHM. Используйте штатный интерфейс резервного копирования SQLite для работающей базы. |
| 409 | Сверьте контекст ключа, режим и dry-run. Для нового расчёта используйте новый ключ. При потере аренды проверьте состояние исходного цикла. |
| 502, 429 или тайм-аут upstream | Проверьте DNS, TLS, доступность методов и общий бюджет запросов. Учитывайте `Retry-After`. Соблюдайте максимум 2 запроса/с на портал для всех приложений и процессов вместе. Встроенный диспетчер ограничивает вызовы внутри одного процесса. |
| 404 при скачивании | Проверьте ID завершённого цикла и режим базы. |
| `no_access` / `insufficient_evidence` | Проверьте право учётной записи вебхука на сделку и историю диалога, CRM-привязку, роли и полноту истории. Отсутствие доступа отражается как пробел. |

Cloud использует методы чтения CRM (`crm.stagehistory.list`, `crm.timeline.comment.list`), классические методы Открытых линий (`imopenlines.dialog.get`, `imopenlines.session.history.get`) и настройки Timeman (`timeman.settings`). Scope вебхука и права его пользователя должны разрешать конкретные операции и сущности. Даже отдельное успешное чтение диалога не подтверждает привязку к сделке. На проверенном портале `imopenlines.v2.*` оказались недоступны. Запись полей и задач проверена на эмуляторе. Живые прогоны проводятся с `dry_run=true`.

Штатная точка входа использует fallback E2. Интеграция поставщика моделей доступна через `create_app(gateway=…)`. Для поддержки собирайте коды, счётчики, ID цикла и режим. Храните оригиналы сообщений и секреты вне журналов, экспортов и Git. [QA](qa_report.md) · [Живой smoke](live_smoke_report.md) · [Контракты](contracts.md)
