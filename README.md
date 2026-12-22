# HA MCP for Speakers (`ha_mcp_speakers`)

Аддон Home Assistant версии **1.5.0**:
- безопасный MCP-прокси (`:8765`) для Яндекс Станций (`quasar-bridge`) с жёстким allowlist доменов и сервисов;
- веб-панель управления **Quasar Panel** (`:8099`, Home Assistant Ingress);
- локальный гибридный движок **«Моя волна»** (`wave_engine.py`, SQLite `/data/wave.db`) для семьи (`Виталий`, `Алёна`, `Макс`, `Таня`, `Дом`) с бесплатным подбором похожих треков без ключей (**Deezer Public API + ListenBrainz/MusicBrainz**), опциональным Last.fm API и **Music Assistant 2.11+** (`ws://.../ws`);
- **live-состояние воспроизведения из Music Assistant**: реально играющий трек и активный плеер читаются из MA (`players/all`, `player_queues/all`), а не из устаревших локальных сессий;
- **автосинхронизация лайков/избранного из Music Assistant** (WS API v2.11.1): realtime-события + периодический pull-sync в локальную SQLite — без установки `ha_wave` внутрь контейнера MA;
- тонкий плагин-провайдер для Music Assistant (`ma_plugin/`).

## Структура

- `wave_engine.py` — SQLite WAL БД, профили, веса артистов, лайки/дизлайки/пропуски, плейлисты, сессии, бесплатные клиенты **Deezer Public API** и **ListenBrainz/MusicBrainz** (плюс опциональный Last.fm) с LRU-кэшем, таймаутами и санитизацией ошибок, персистентный single-reader WS-клиент Music Assistant (origin pinning для токена, circuit breaker, события `media_item_updated`/`media_item_added`/`media_item_deleted` в т.ч. `favorite: null` в MA 2.11 multi-user broadcast, debounced pull-sync `music/tracks/library_items`, таблица `ma_favorites_sync` / `SCHEMA_VERSION = 2`, защита локальных дизлайков и ручных лайков, точный откат `weight_delta`, защита от усечения и 2 пустых ответов подряд, проверка сломанного фильтра `favorite=true` и best-effort обратный проброс лайков через `music/favorites/add_item`); **live-статус**: чтение `players/all` (`playback_state`/`state`, `active_source`, `synced_to`, `group_members`, `current_media` без внешних `image_url`, URI через `is_safe_ma_uri`) и `player_queues/all` (`current_item.media_item`, `streamdetails.stream_title`) с graceful degradation на `current_media` при `ma_error`, ограниченный кэш live-состояния (`LIVE_CACHE_MAX_ENTRIES = 128`, семантический seq, очистка tombstones, сброс на `_ws_disconnected`), single-flight coalescing опроса (`_probe_lock`, таймаут 2 с, окно 2.0 с); `control_playback`, `add_track_to_playlist`, `remove_track_from_playlist`; **очередь воспроизведения**: `get_active_queue` / `get_queue_items` / `play_queue_index` (`player_queues/get_active_queue`, `player_queues/items`, `player_queues/play_index`, `limit 1..50`), `get_playback_queue` (окно `played`/`current`/`upcoming`, fallback на локальную историю + рекомендации без внешних вызовов в poll-режиме), предзагрузка пачки треков волны (`WAVE_QUEUE_PRELOAD_COUNT = 10`) в очередь MA при запуске; User-Agent `ha_mcp_speakers/1.5.0`.
- `panel.py` — веб-панель Ingress (`:8099`) с вкладками **«Колонки»**, **«Моя волна»** и **«Идентификация»** и HTTP API `/api/wave/*` и `/api/identity/*`: индикатор `❤️ MA → <профиль>`, кнопка `↻ Синхронизировать ❤️`, эндпоинт `POST /api/wave/sync_favorites` (`200` / `409` / `503` / `429`), поле `ma_sync` в `GET /api/wave/status`, селектор профиля и интервала синхронизации; блок **«Текущий трек»** показывает реально играющий трек из Music Assistant (локальная сессия помечается как «Последний трек волны», если в MA ничего не играет), селектор плеера (`onchange`) с иконками `▶`/`⏸`, авто-обновление статуса каждые 5 с (только на видимой вкладке «Моя волна», с `AbortController`, backoff и защитой от гонок), `Cache-Control: no-store` на `GET /`; кнопки `👍 Лайк` / `👎 Дизлайк` / `+ В выбранный плейлист` работают по актуальному live-треку (отключены для радиопотоков, при смене трека обрабатывается HTTP `409` с автообновлением); кликабельный блок **«Очередь воспроизведения»** под **«Текущий трек»** (`GET /api/wave/queue?profile=...&player_id=...&limit=...&recs=0|1`, `POST /api/wave/queue/play_index`, рендер строго через `createElement`/`textContent`, `▶ Играет` / `Было` / далее, `queueInFlight` + `AbortController`).
- `server.py` — MCP HTTP-сервер (`:8765`, `SECRET_PATH`), включая голосовые инструменты `ma_play`, `wave_status`, `wave_start`, `wave_feedback`, `wave_playlists`, `wave_play_playlist` (проксируют на локальную панель; при включённом `quasar-bridge 0.8.2-id3+` принимают HMAC-SHA256-подписанные opaque-заголовки `X-Quasar-*` с `/data/identity-hmac.key` и `/data/identity_map.json`; нераспознанный голос всегда пишет и читает профиль **«Дом»**).
- `ma_plugin/` — тонкий read-only провайдер `ha_wave` для Music Assistant ([инструкция](ma_plugin/README_MA_PLUGIN.md)).
- `tests/` — локальные unit-тесты (`pytest`, 55 тестов).

## Переключатель провайдера музыки и личность пользователя (1.3.0+)

Во вкладке **«Колонки»** для каждой колонки доступен выбор источника музыки:
- `yandex_music` — облако Алисы (по умолчанию);
- `music_assistant` — «Моя волна» и плейлисты Music Assistant (плюс выбор `ma_player_id`).

Совместимость и откат:
- в `config.json` колонок не добавляются неизвестные ключи (совместимо со штатным `v0.8.2`);
- правило `speaker_playback` остаётся строго до `music_assistant_provider`, а блоки `classifier.prompt` и `llm_system_prompt` управляются идемпотентными маркерами `# <<MA_BLOCK v1>>` и `[MA_ROUTE_v1]`;
- при ошибке `control.sh restart` откатываются и `config.json`, и `runtime.env`.

Проброс говорящего (`quasar-bridge 0.8.2-id3+`):
- передаются только opaque-атрибуты `X-Quasar-*` с HMAC-SHA256 подписью (`/data/identity-hmac.key` `0600`, маппинг `/data/identity_map.json`), без имён пользователей в заголовках и в промпте;
- `NoMatch` / `low_confidence` / отсутствие заголовков / unmapped ID всегда используют профиль **«Дом»**;
- опции `config.yaml`: `identity_forwarding_enabled` (по умолч. `true`), `allow_cross_profile` (по умолч. `false`);
- новые эндпоинты панели: `GET /api/wave/identity_status`, `GET /api/wave/playlists?include_ma=1`, `POST /api/wave/play`, `POST /api/wave/play_playlist`.

### Универсальный запуск музыки: `ma_play` и персональные токены MA

Любой запуск музыки (`track`, `artist`, `album`, `playlist`, `radio`, а не только «Моя волна») идёт через единый MCP-инструмент `ma_play` (`POST /api/wave/play`) от имени говорящего пользователя; при неопознанном голосе — от профиля **«Дом»**. Локальная статистика (`feedback action='play'`, `artist_weights`, `wave_sessions`) всегда атрибутируется профилю говорящего / **«Дом»**.

Опционально можно задать `/data/ma_user_tokens.json` (`0600`, обязательный `origin`):

```json
{
  "origin": "http://192.168.100.5:8095",
  "tokens": { "Виталий": "<LLAT>", "Таня": "<LLAT>", "Дом": "<LLAT>" }
}
```

При наличии токена `ma_play`, `wave_start`, `wave_play_playlist` и обратные лайки выполняются через `POST {ma_url}/api` от имени конкретного пользователя Music Assistant 2.11+ (история и избранное копятся в самом MA на каждого пользователя). При `401`/`403` от MA тихого отката на общий токен нет (`user_not_permitted`); при отсутствии файла или токена профиля используется общий токен (`token_scope: "shared_fallback"`). `GET /api/wave/identity_status` возвращает безопасную сводку `ma_user_tokens` без значений токенов, масок и имён.

### Идентификация: профили, ключ HMAC и проброс личности (1.4.0)

Вкладка **«Идентификация»** заменяет ручную настройку через терминал:

- **Сопоставление профилей** — связи `mcp_user_id` ↔ локальный профиль (`/data/identity_map.json`, режим `0600`). Если связи нет, всегда срабатывает fallback **«Дом»**. Список пользователей Music Assistant подтягивается best-effort из `auth/users`; при неадминских правах или недоступности API остаётся ручной ввод.
- **Колонки: ключ HMAC и проброс личности** — параллельный опрос колонок по SSH. В браузер отдаётся только allowlist `{name, profile, mcp_user_id, has_biometry}`, без чтения `runtime.env` и без сырых биометрических ID.
  - **«Синхронизировать ключ и включить проброс»** — доступно только для `quasar-bridge 0.8.2-id3+`. `QUASAR_MCP_IDENTITY_SECRET` передаётся через SSH stdin (не через `argv`/`ps`), сырые биометрические ID сохраняются на колонке, `forward_mcp_servers` сливается с `"home"`, затем проверяются `Bridge healthy` и `diagnostics/api/status`. При сбое — автоматический откат и очистка `.id_sync.bak`.
  - **«Отключить проброс»** — выключает заголовки, но оставляет HMAC-ключ на колонке для повторного включения.
- **Токены пользователей Music Assistant (LLAT)** — `/data/ma_user_tokens.json`, режим `0600`. `origin` жёстко привязан к `ma_url` из вкладки **«Моя волна»**. Поля ввода — write-only password (пустое поле сохраняет текущий токен, значения и маски сервер не возвращает), удаление — по профилю. Кнопка **«Проверить»** ходит в `auth/me` и возвращает чистые enum-статусы без тела ошибки.

Эндпоинты `/api/identity/*` (`GET /overview`, `GET /speakers`, `POST /map`, `DELETE /map/<uid>`, `POST /speakers/<id>/sync`, `POST /speakers/<id>/disable`, `POST /ma_tokens`, `POST /ma_tokens/test`, `DELETE /ma_tokens/<profile>`) все, включая `GET`, требуют `_is_authorized_mutation()`, `_is_allowed_host()`, `Sec-Fetch-Site != cross-site` и rate-limit; запись атомарная, под локами с защитой от symlink.

### Быстрая маршрутизация музыки без LLM (1.5.0, quasar-bridge 0.8.2-id4)

Команды управления музыкой обрабатываются без обращения к LLM — в два эшелона внутри `quasar-bridge 0.8.2-id4` (канарейка `mini3-cabinet`, без новых ключей в `config.json` / `user_identity.json`):

- **Эшелон 1 — локальный парсер** (`internal/music/parser.go`, 0 мс, без сети): детерминированный разбор волны, явного запуска музыки (`track`/`album`/`artist`/`radio`), плейлистов (`list`/`play`/`add`/`remove`), лайк/дизлайк и явных команд управления. Условные bare-команды (`пауза`, `стоп`, `хватит`, `продолжи`, `дальше`, `назад`, `тише`, `громче`, `громкость N`) срабатывают только при активном кэше Music Assistant. Жёсткие исключения: умный дом, таймеры, будильники, сказки, подкасты, новости, AirPlay, URL и отрицания.
- **Эшелон 2 — перехват `AliceResponse`** (`internal/bridge/native.go`): директивы `client_action:audio_play` / `music_play` перехватываются только при `matched: true` (`p.cloud`); при `matched: false`, alarm/timer/reminder, сказках, подкастах, новостях и радио без запроса радио — fail-open в Яндекс. Перед HTTP-вызовом отправляется `sendCancel`, действуют health-cooldown (`15s`, при ошибках авторизации `60s`) и гарантия непустой реплики (тишина исключена).
- **Шлюз в `server.py`** — статический HMAC-эндпоинт `POST /music/v1/<action>` (без `SECRET_PATH` в URL) с обязательной проверкой `X-Quasar-*`: `status`, `play`, `control`, `feedback`, `playlist_list`, `playlist_add`, `playlist_remove`. Ограничения: `MAX_MUSIC_BODY_BYTES=16384`, строгий JSON (запрет дубликатов ключей и глубины > 12), rate-limit (cap 512 ключей), `BoundedHTTPServer` (`timeout=15`, `daemon_threads=True`). Поля `player_id` и `profile` из тела игнорируются; `playlist_remove` без подтверждённой идентичности отвечает `403 identity_required`; при `NoMatch` / `low_confidence` / unmapped ID применяется fallback **«Дом»**. Существующие MCP `TOOLS_DEF` и `allowed_tools` не менялись.
- **Параметры `config.yaml` (kill-switch и allowlist):**
  ```yaml
  music_fastpath_enabled: true   # false — отключает fast-path (503 fastpath_disabled)
  music_fastpath_speakers: []    # пустой список = все колонки с music_provider == "music_assistant"
  ```
- **Внутренние эндпоинты панели (`panel.py`)**: `POST /api/wave/control`, `POST /api/wave/playlist_add`, `POST /api/wave/playlist_remove` (под `X-Internal-Token` / Ingress, `_WAVE_SEMAPHORE`, `_validate_known_player_id`).
- **Политика токенов и плейлистов (`wave_engine.py`)**: транспорт `control_playback` (`pause`/`resume`/`stop`/`next`/`prev`/`seek`) работает по shared device token; громкость (`volume_up`/`volume_down`/`volume_set`) и мутации MA-плейлистов — только по user LLAT (без silent fallback на `401`/`403`, либо профиль **«Дом»**); валидация `math.isfinite`, `0..100` и `0..86400`; `add_track_to_playlist` без автосоздания (`create_if_missing=False`), с дедупликацией и `uri_required` для MA-only без URI; `remove_track_from_playlist` — только свой профиль, `positions_to_remove` по убыванию.

## Настройка

Перед первым запуском задайте в настройках аддона (или `/data/options.json`):
- `secret_path` — уникальный секретный путь для MCP (в `config.yaml` репозитория указан плейсхолдер `/mcp_change_me`).
- `ma_url` — адрес Music Assistant (например, `http://192.168.100.5:8095`).
- `ma_token` *(опционально, но требуется для MA 2.11.1)* — Long-Lived Access Token из **Music Assistant → Settings → Profile → Security**.
- `ma_favorite_profile` *(опционально)* — целевой профиль в `wave.db`, в который импортируется избранное из Music Assistant; по умолчанию `"Дом"`.
- `ma_sync_interval_seconds` *(опционально)* — интервал фонового pull-sync избранного: `0` — только realtime по WS и вручную, иначе `30..3600` сек; по умолчанию `300`.
- `lastfm_api_key` *(необязательно)* — новые ключи Last.fm требуют подписку Pro, поэтому по умолчанию подбор похожих треков работает **без ключей** через **Deezer Public API + ListenBrainz/MusicBrainz** (и локальные лайки/плейлисты). Поле используется только если у вас уже есть старый ключ Last.fm.

### Избранное MA → «Моя волна»

Избранные треки из Music Assistant зеркалятся в `ma_favorites_sync` и записываются как лайки выбранного профиля `ma_favorite_profile`. Ручные/голосовые лайки и дизлайки защищены от перезаписи и случайного удаления, а откат веса выполняется точно по фактически применённой `weight_delta`. Ручной запуск — кнопка `↻ Синхронизировать ❤️` в панели или `POST /api/wave/sync_favorites` (`409` — уже выполняется, `503` — MA недоступен / проблема с токеном, `429` — превышен лимит запросов). Состояние доступно в `GET /api/wave/status` в поле `ma_sync`.

## Безопасность

- Существующий allowlist `allowed_read_domains` и `ALLOWED_SERVICES` для 5 Яндекс Станций сохранён без изменений.
- Токен MA привязан к origin (`scheme://host:port`) и автоматически сбрасывается при смене `ma_url`.
- Обратная запись в MA работает только как best-effort проброс локального лайка (`music/favorites/add_item`) по безопасным URI из библиотеки/провайдеров MA (server-side resolve, origin pinning); остальные URI отклоняются.
- GET `/api/wave/settings` возвращает только флаги наличия ключей (без значений и масок).
- Порт `8099` предназначен **только для доверенной локальной сети / Ingress**; мутирующие запросы (`POST`/`DELETE`) и все `/api/identity/*` (включая `GET`) требуют `X-Internal-Token` (`/data/internal-api.token` `0600`) либо доверенного Ingress-peer (`127.0.0.1`, `::1`, `172.30.32.0/23` + `X-Ingress-Path`), плюс CSRF-проверку `Origin`, `Sec-Fetch-Site != cross-site` и fail-closed проверку `player_id`. SSH-обращение к колонкам ограничено `_validate_ssh_target()` и `--` перед `user@host` в `_identity_ssh_run` и `POST /api/speakers`; при наличии `/data/known_hosts` host keys проверяются строго (при fallback выводится предупреждение). В audit-логах `mcp_user_id` хешируется (`mcp_user_id_hash`). Если `ma_plugin` не используется, можно удалить `8099/tcp: 8099` из `ports:` в `config.yaml`.
- Резервные копии Home Assistant включают `/data/wave.db` (в нём хранятся сохранённые настройки и токены).

## Локальные тесты

```sh
python -m pytest -v -c tests/pytest.ini tests/test_wave.py
```

55 тестов: синхронизация избранного MA, мультиплексирование single-reader WS-клиента, точный откат `weight_delta` при клампе, защита от усечённого и пустого ответа, несовпадение origin, CSRF/drain и HTTP API панели (включая одиночный HTTP-ответ без повторного `404`, подавление ошибок обрыва клиента и `node --check` на отрендеренном `<script>` из `GET /`), live-статус из Music Assistant, резолв трека в `feedback`, переключатель провайдера `yandex_music`/`music_assistant` с идемпотентными маркерами, плейлисты + дедупликация + cold-start fallback на «Дом», HMAC-проверка `X-Quasar-*` с защитой от replay/prompt-injection/spoofing `X-Ingress-Path` и fail-closed проверкой `player_id`, единый запуск `ma_play` и per-user токены MA (`_SecretStr`, origin pinning, `403` без fallback на общий токен, раздельная статистика прослушиваний и обратных лайков), вкладка «Идентификация» (`/api/identity/*`: авторизация включая `GET`, `Sec-Fetch-Site`, CRUD и конкурентность `identity_map`, safe-read и SSH stdin sync с rollback, write-only токены MA с `origin` pinning и `auth/me` enum, защита от SSH argument injection, symlink-проверки, хэширование `mcp_user_id` в audit-логах), 2-эшелонный fast-path (`control_playback` с `volume_set(0)`/`seek(0)`/`nan`/`inf`/`bool`, `add_track_to_playlist`/`remove_track_from_playlist` с изоляцией профилей, `uri_required` и descending `positions_to_remove`, статический HMAC-шлюз `POST /music/v1/*`, allowlist/kill-switch, fail-closed `playlist_remove`), очередь воспроизведения (`GET /api/wave/queue`, окно MA `current_index`, URI-матчинг, fallback `wave_local` без внешних вызовов при `recs=0`, `limit` clamp). Дополнительно в `quasar-bridge 0.8.2-id4`: `go vet` и `go test -count=1` (`internal/music`, `internal/identity`, `internal/bridge`, `cmd/quasar-bridge`).
