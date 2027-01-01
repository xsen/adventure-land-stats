# adventure-land-stats

Небольшой приёмник статистики ботов Adventure Land: Node.js + Express + SQLite,
запускается через Docker Compose, снаружи проксируется nginx с HTTPS.

Данные шлёт клиентская библиотека из проекта `adventure-land` (`src/lib/stats.ts`):
батчи счётчиков (дельты) и гейджей (последние значения) раз в ~30 секунд и при закрытии вкладки.

## Запуск

1. Создайте/проверьте `.env` (шаблон — `.env.example`):
   - `STATS_TOKEN` — длинная случайная строка, общий секрет с игровым проектом;
   - `DASHBOARD_USER` / `DASHBOARD_PASSWORD` — Basic Auth для дашборда и read-API;
   - `STATS_ALLOWED_ORIGINS` — `https://adventure.land,http://adventure.land`;
   - `STATS_HOST_PORT` — порт на `127.0.0.1` хоста, куда смотрит nginx (по умолчанию 3000);
   - `DB_PATH` — для Docker `/data/stats.db` (переопределяется в `docker-compose.yml`);
     при локальном запуске `npm start` можно указать `./data/stats.db`;
   - `PORT` — порт прослушивания (Docker Compose переопределяет на 3000);
   - `STATS_RETENTION_DAYS` — сколько дней хранить семплы (по умолчанию 90, `0` — не чистить).
   - `STATS_INVENTORY_RETENTION_DAYS` — сколько дней хранить снапшоты/события инвентаря и банка (по умолчанию 3, `0` — не чистить).
2. Поднимите контейнер:

   ```bash
   docker compose up -d --build
   docker compose logs -f stats
   ```

3. Настройте nginx: пример конфига лежит в `nginx/adventure-land-stats.conf.example`.
   Он проксирует `https://<ваш-домен>/` на `http://127.0.0.1:3000`.
4. Проверьте:

   ```bash
   curl https://<ваш-домен>/health
   ```

SQLite-файл лежит в `./data/stats.db` (volume `./data:/data`).

## Дашборд

`GET /` (Basic Auth из `DASHBOARD_USER`/`DASHBOARD_PASSWORD`) — простая HTML-страница:

- фильтры по датам (UTC), персонажу, составу (`comp`) и споту (`spot`);
- карточка «Пати / Эффективность»: суммарные XP/h, Net/Gross Gold/h, Potion Cost/h,
  Merchant XP/h, Δ Gear Score, смерти и deaths/h, Focus Uptime % и разбивка по персонажам;
- таблица сумм счётчиков и последних значений гейджей за период;
- таблица сессий (по `sessionId` батчей; для старых данных без него — группа `legacy`);
- простые линейные графики (canvas, без внешних библиотек) по выбранной метрике
  для каждого персонажа.

## API

- `POST /api/ingest` — только `Authorization: Bearer <STATS_TOKEN>`.
- `GET /api/summary`, `GET /api/sessions`, `GET /api/series`, `GET /api/party`, `GET /api/trades`, `GET /api/inventory`, `GET /api/inventory/latest` — `Authorization: Bearer <STATS_TOKEN>`
  **или** Basic Auth (`DASHBOARD_USER`/`DASHBOARD_PASSWORD`).
- `POST /api/audit-relay/session` — только `Authorization: Bearer <STATS_TOKEN>`, возвращает `{ ok, id, token, expiresAt }`: временный id и узкий nonce (действует 10 минут, привязан к id).
- `POST /api/audit-relay` — `Authorization: Bearer <STATS_TOKEN>` или выданный session-nonce; временная передача отчёта (в памяти, TTL 10 минут, повторная загрузка по тому же id перезаписывает запись).
- `GET /api/audit-relay/:id` — `Authorization: Bearer <STATS_TOKEN>` **или** Basic Auth.
- `GET /health` — без авторизации.

### `GET /health`
Возвращает `{ "ok": true, "uptime_s": ... }`.

### `POST /api/ingest`

```json
{
  "batchId": "уникальный-id-батча",
  "sessionId": "id-сессии-запуска",
  "character": "xsen1",
  "scenario": "farm",
  "sentAt": 1767225600000,
  "counters": { "deaths": 1, "items_sold": 12, "gold_from_sales": 3400 },
  "gauges": { "gold": 12345, "level": 7, "free_slots": 8 },
  "tags": {
    "role": "leader",
    "ctype": "mage",
    "spot": "main:goo",
    "comp": "mage+priest+warrior"
  }
}
```

- `counters` — **дельты** (сервер хранит каждый батч отдельным семплом, сумму считает при запросе);
- `gauges` — последние значения на момент отправки;
- `tags` — опциональные метаданные (`role`, `ctype`, `spot`, `comp` сохраняются в
  `session_meta` по `(character, scenario, sessionId)` через COALESCE); до 16 ключей
  `[a-zA-Z0-9_.:-]{1,32}`, строковые значения после trim до 80 символов;
- `sessionId` — идентификатор запуска (клиент генерирует его при старте сценария);
- `batchId` используется для идемпотентности: повторный батч с тем же id игнорируется;
- лимит тела: 128 KB, до 200 метрик каждого типа, имя метрики `[a-zA-Z0-9_.:-]{1,80}`.

Ответ: `{ "ok": true, "ts": ..., "duplicate": false, "inserted": 14 }`.

### `GET /api/summary?character=&scenario=&from=&to=`

Агрегаты:
- `counters`: суммы по каждой метрике (`character`, `scenario`, `metric`, `total`, `samples`, `lastTs`);
- `gauges`: последнее значение каждой метрики (`character`, `scenario`, `metric`, `value`, `ts`).

Фильтры `character`, `scenario`, `from`, `to` (unix ms; `to` не включительно),
`comp`, `spot` опциональны; `comp`/`spot` фильтруют по `session_meta` через EXISTS.

### `GET /api/sessions?character=&scenario=&comp=&spot=&from=&to=`

Список сессий: `character`, `scenario`, `sessionId`, `startTs`, `endTs`, `sampleCount`,
`counters` (суммы за сессию), `gauges` (последние значения).

### `GET /api/series?metric=&character=&scenario=&kind=&comp=&spot=&from=&to=&limit=`

Сырые семплы для графиков (по возрастанию времени), `limit` от 1 до 5000 (по умолчанию 200).
`kind` — `counter` или `gauge`.

### `GET /api/party?scenario=&comp=&spot=&from=&to=`

Парти-wide агрегаты за период: `availableTags` (`comps`, `spots`), `totals` (`fighters`,
`xpPerHour`, `merchantXpPerHour`, `grossGoldPerHour`, `netGoldPerHour`,
`potionCostPerHour`, `deaths`, `deathsPerHour`, `gearScoreDelta`, `focusUptimePct`)
и `characters` с разбивкой по персонажам (`role`, `ctype`, `spot`, `comp`, XP/золото,
Δ Gear Score, смерти, focus mismatch, uptime, `lastTs`).

Примеры:

```bash
TOKEN=...  # из .env
BASE=https://<ваш-домен>

curl -u "$DASHBOARD_USER:$DASHBOARD_PASSWORD" "$BASE/api/summary?character=xsen1"
curl -u "$DASHBOARD_USER:$DASHBOARD_PASSWORD" "$BASE/api/series?metric=gold&character=xsen1&limit=100"
curl -H "Authorization: Bearer $TOKEN" "$BASE/api/sessions?character=xsen1"
```

## Настройка клиента в `adventure-land`

В `.env` проекта `adventure-land`:

```dotenv
STATS_ENABLED=true
STATS_URL=https://<ваш-домен>/api/ingest
STATS_TOKEN=<тот же токен>
```

Затем `npm run build` / `npm run deploy`. `STATS_*` подставляются в бандл при сборке
(через `esbuild define`); при `STATS_ENABLED=false` клиент не делает сетевых запросов.
После изменения настроек нужно пересобрать и задеплоить слоты.

## Обслуживание

- Бэкап: периодически копировать `./data/stats.db` (и `-wal`/`-shm` при необходимости,
  лучше через `sqlite3 data/stats.db ".backup backup.db"`).
- Очистка: автоматически раз в 6 часов по `STATS_RETENTION_DAYS`.
- CORS: настроен на `STATS_ALLOWED_ORIGINS`; если добавите другой origin — обновите `.env` и перезапустите контейнер.
