# HA MCP for Speakers (`ha_mcp_speakers`)

Аддон Home Assistant версии **1.3.0**:
- безопасный MCP-прокси (`:8765`) для Яндекс Станций (`quasar-bridge`) с жёстким allowlist доменов и сервисов;
- веб-панель управления **Quasar Panel** (`:8099`, Home Assistant Ingress);
- локальный гибридный движок **«Моя волна»** (`wave_engine.py`, SQLite `/data/wave.db`) для семьи (`Виталий`, `Алёна`, `Макс`, `Таня`, `Дом`) с бесплатным подбором похожих треков без ключей (**Deezer Public API + ListenBrainz/MusicBrainz**), опциональным Last.fm API и **Music Assistant 2.11+** (`ws://.../ws`);
- **live-состояние воспроизведения из Music Assistant**: реально играющий трек и активный плеер читаются из MA (`players/all`, `player_queues/all`), а не из устаревших локальных сессий;
- **автосинхронизация лайков/избранного из Music Assistant** (WS API v2.11.1): realtime-события + периодический pull-sync в локальную SQLite — без установки `ha_wave` внутрь контейнера MA;
- тонкий плагин-провайдер для Music Assistant (`ma_plugin/`).

## Структура

- `wave_engine.py` — SQLite WAL БД, профили, веса артистов, лайки/дизлайки/пропуски, плейлисты, сессии, бесплатные клиенты **Deezer Public API** и **ListenBrainz/MusicBrainz** (плюс опциональный Last.fm) с LRU-кэшем, таймаутами и санитизацией ошибок, персистентный single-reader WS-клиент Music Assistant (origin pinning для токена, circuit breaker, события `media_item_updated`/`media_item_added`/`media_item_deleted` в т.ч. `favorite: null` в MA 2.11 multi-user broadcast, debounced pull-sync `music/tracks/library_items`, таблица `ma_favorites_sync` / `SCHEMA_VERSION = 2`, защита локальных дизлайков и ручных лайков, точный откат `weight_delta`, защита от усечения и 2 пустых ответов подряд, проверка сломанного фильтра `favorite=true` и best-effort обратный проброс лайков через `music/favorites/add_item`); **live-статус**: чтение `players/all` (`playback_state`/`state`, `active_source`, `synced_to`, `group_members`, `current_media` без внешних `image_url`, URI через `is_safe_ma_uri`) и `player_queues/all` (`current_item.media_item`, `streamdetails.stream_title`) с graceful degradation на `current_media` при `ma_error`, ограниченный кэш live-состояния (`LIVE_CACHE_MAX_ENTRIES = 128`, семантический seq, очистка tombstones, сброс на `_ws_disconnected`), single-flight coalescing опроса (`_probe_lock`, таймаут 2 с, окно 2.0 с); User-Agent `ha_mcp_speakers/1.3.0`.
- `panel.py` — веб-панель Ingress (`:8099`) с вкладками **«Колонки»** и **«Моя волна»** и HTTP API `/api/wave/*`: индикатор `❤️ MA → <профиль>`, кнопка `↻ Синхронизировать ❤️`, эндпоинт `POST /api/wave/sync_favorites` (`200` / `409` / `503` / `429`), поле `ma_sync` в `GET /api/wave/status`, селектор профиля и интервала синхронизации; блок **«Текущий трек»** показывает реально играющий трек из Music Assistant (локальная сессия помечается как «Последний трек волны», если в MA ничего не играет), селектор плеера (`onchange`) с иконками `▶`/`⏸`, авто-обновление статуса каждые 5 с (только на видимой вкладке «Моя волна», с `AbortController`, backoff и защитой от гонок), `Cache-Control: no-store` на `GET /`; кнопки `👍 Лайк` / `👎 Дизлайк` / `+ В выбранный плейлист` работают по актуальному live-треку (отключены для радиопотоков, при смене трека обрабатывается HTTP `409` с автообновлением).
- `server.py` — MCP HTTP-сервер (`:8765`, `SECRET_PATH`), включая голосовые инструменты `ma_play`, `wave_status`, `wave_start`, `wave_feedback`, `wave_playlists`, `wave_play_playlist` (проксируют на локальную панель; при включённом `quasar-bridge 0.8.2-id3+` принимают HMAC-SHA256-подписанные opaque-заголовки `X-Quasar-*` с `/data/identity-hmac.key` и `/data/identity_map.json`; нераспознанный голос всегда пишет и читает профиль **«Дом»**).
- `ma_plugin/` — тонкий read-only провайдер `ha_wave` для Music Assistant ([инструкция](ma_plugin/README_MA_PLUGIN.md)).
- `tests/` — локальные unit-тесты (`pytest`, 48 тестов).

## Переключатель провайдера музыки и личность пользователя (подготовка к 1.3.0)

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
- Порт `8099` предназначен **только для доверенной локальной сети / Ingress**; мутирующие запросы (`POST`/`DELETE`) требуют `X-Internal-Token` (`/data/internal-api.token` `0600`) либо доверенного Ingress-peer (`127.0.0.1`, `::1`, `172.30.32.0/23` + `X-Ingress-Path`), плюс CSRF-проверку `Origin` и fail-closed проверку `player_id`. Если `ma_plugin` не используется, можно удалить `8099/tcp: 8099` из `ports:` в `config.yaml`.
- Резервные копии Home Assistant включают `/data/wave.db` (в нём хранятся сохранённые настройки и токены).

## Локальные тесты

```sh
python -m pytest -v -c tests/pytest.ini tests/test_wave.py
```

48 тестов: синхронизация избранного MA, мультиплексирование single-reader WS-клиента, точный откат `weight_delta` при клампе, защита от усечённого и пустого ответа, несовпадение origin, CSRF/drain и HTTP API панели (включая одиночный HTTP-ответ без повторного `404`, подавление ошибок обрыва клиента и `node --check` на отрендеренном `<script>` из `GET /`), live-статус из Music Assistant, резолв трека в `feedback`, переключатель провайдера `yandex_music`/`music_assistant` с идемпотентными маркерами, плейлисты + дедупликация + cold-start fallback на «Дом», HMAC-проверка `X-Quasar-*` с защитой от replay/prompt-injection/spoofing `X-Ingress-Path` и fail-closed проверкой `player_id`, единый запуск `ma_play` и per-user токены MA (`_SecretStr`, origin pinning, `403` без fallback на общий токен, раздельная статистика прослушиваний и обратных лайков).
