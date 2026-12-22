# Патч и файлы `quasar-bridge` (`0.8.2-id11-ma4`)

Эта папка содержит патч и документацию для модифицированного `quasar-bridge` (arm64), который работает в связке с аддоном `ha_mcp_speakers` **v1.6.4+**.

## Содержимое
- `quasar-bridge-0.8.2-id11.patch` (19 файлов, SHA-256: `b5ee58d10071271f008ff2622cc3543d772d1e1bd1f85e32ad9f8058a3dfc2a7`) — полный унифицированный патч поверх официального `skrashevich/quasar-bridge` **v0.8.2**:
  - `MatchedUser` (`TEventSource_VoiceprintMatch`) + локальный `user_identity.json` (см. [USER_IDENTITY.md](USER_IDENTITY.md));
  - проброс opaque `mcp_user_id` через HMAC-SHA256 (`X-Quasar-*`, `forward_mcp_headers`);
  - двухэшелонная быстрая маршрутизация музыки **без LLM**:
    - Эшелон 1 (`internal/music/parser.go`, 0 мс): волна, музыка, пауза/стоп/далее/назад, тише/громче/громкость, лайк/дизлайк, плейлисты (list/play/add/remove), защищённый `включи/поставь <название>` (с жёстким списком исключений умного дома/безопасности/комнат/режимов/таймеров/URI) через статический HMAC-шлюз `/music/v1/*`;
    - Эшелон 2 (`internal/bridge/native.go`): перехват облачного `AliceResponse` (`client_action:audio_play` / `music_play`) с подавлением Яндекс.Музыки и прямым вызовом `/music/v1/play`.
  - Изменения **`id5`** (поверх `id4`):
    - синхронный короткий `status`-запрос (`<= 700ms`, negative-cache backoff `8s`, single-flight ожидание) при bare-командах (`следующая`, `пауза`, `продолжи`, `назад`, `тише`, `громче`, `громкость N`), если кэш `maActive` пуст или протух (`> 60s`);
    - обновление `maActive = true` (с сохранением `paused`) при успешном `feedback` (`like`/`dislike`);
    - подавление `ShouldListen = false` для всех команд `music_fast` (Эшелон 1 и Эшелон 2, streaming и non-streaming) — колонка не держит микрофон ~10 с и не приглушает музыку после коротких ответов вида «Поставила лайк.»;
    - на стороне аддона: новый MCP-инструмент `ma_control` в `ha_mcp_speakers` (`server.py`, `panel.py` `WAVE_MCP_TOOLS`) и фикс изоляции плееров в `POST /music/v1/status`.
  - Изменения **`id6`** (поверх `id5`):
    - расширенные bare/явные формы переключения треков (`следующую`, `включи/поставь/давай следующую/следующий`, `переключи/переключись`, `предыдущую`, `верни предыдущую` и др.);
    - защищённый `включи/поставь <название>` (`Action: "play", SubAction: "media", MediaType: "auto"`) с Unicode-исключениями умного дома, безопасности, бытовой техники, комнат, режимов, таймеров, будильников, длительностей и URI-схем (`://`, `..`, `spotify:` и т.д.);
    - по умолчанию `включи/поставь/запусти/сыграй музыку`, `какую-нибудь музыку`, `что-нибудь послушать`, `музыку` → строго `wave_start` («Моя волна»);
    - фикс таймаута `wave_start`: `actionTimeout = 12s`, одиночный таймаут не включает `healthCooldown` (срабатывает после 3 подряд), а в `ha_mcp_speakers 1.6.2` (`wave_engine.py`) первый трек играет сразу, а остальные до 9 дозагружаются в фоне (`option="add"`).
  - Изменения **`id7`** (поверх `id6`):
    - быстрый выбор/перенос зоны воспроизведения без LLM (`all` / `floor1` / `floor2` / `local`): команды «играй/включи/перенеси везде», «... на первом/втором этаже», «играй локально/здесь/тут», «перенеси сюда», а также хвостовой модификатор на `play`/`wave_start`/`play_playlist` («включи мою волну везде», «поставь Кино на первом этаже»);
    - на стороне аддона `ha_mcp_speakers 1.6.4`: динамический поиск Sync Group Players (`1й_этаж`, `2й_этаж`, `Везде`) через `self.ma.get_players()`, перенос активной очереди через `player_queues/transfer` (`auto_play` если играла) или старт «Моей волны» на целевой зоне при `idle`, плюс `GET /api/wave/resolve_zone` для `POST /music/v1/play` с полем `zone`.
  - Изменения **`id8`** (поверх `id7`):
    - RE2-regex для зон `floor1`/`floor2` ловят и слова, и цифры от Яндекс ASR (`первом/втором этаже`, `1/2 этаже`, `1м/2м этаже`, `1-м/2-м этаже`, `1й/2й этаж`, `1-й/2-й этаж` со строгими границами слов — `11/12` не матчатся), плюс `reNegatedZone` для безопасного пропуска отрицаний вида «не на 2м этаже».
  - Изменения **`id9`** + **`ma4`**:
    - `internal/bridge/engine.go`: `MusicFastPath` проверяется **до** `airPlayMediaCommand` (команды «включи/выключи/статус airplay» остаются выше), поэтому при активном Music Assistant поверх AirPlay команды «стоп»/«пауза»/«следующий трек»/«тише»/«громче» уходят напрямую в `/music/v1/control`, а не падают в DACP AirPlay; при неактивном MA (например, iPhone) продолжает работать `airPlayMediaCommand`.
    - `station-airplay ma4`: default unity gain (`0 dB` / `gain 1.0`, отключается `QUASAR_AIRPLAY_UNITY_GAIN=0`) против принудительного `RTSP SET_PARAMETER volume: -20` от Music Assistant + безопасный лог входящей громкости.
  - Изменения **`id10`** (поверх `id9` + `ma4`):
    - быстрый запрос текущего трека (`Action: "status"` → `POST /music/v1/status`): точные фразы «кто играет», «кто поёт», «кто это поёт», «что играет», «что сейчас играет», «что за песня/трек/музыка», «какая песня/какой трек (играет)», «как называется (эта/этот) песня/трек», «назови песню/трек», «кто исполняет» — возвращает `speech` (или «Сейчас ничего не играет.»), обновляет кэш `maActive`/`maState`, не перехватывает длинные фразы и отрицания («кто играет в футбол», «не говори кто играет»);
    - запуск «Моей волны» аддона (`wave_start`) оставлен **только** на «поставь (мою) волну» (в т.ч. с настроением/зоной); «включи музыку», «поставь музыку», «запусти музыку», «сыграй музыку», «включи какую-нибудь музыку», «поставь что-нибудь послушать», «включи мою волну», «мой микс» и др. **не перехватываются** ни в Эшелоне 1, ни в Эшелоне 2 (`ShouldInterceptCloudAudio`), чтобы запускалась родная «Моя волна» из Яндекса.
  - Изменения **`id11`** (поверх `id10` + `ma4`):
    - **внешний hot-reloadable `music_rules.json`** (`internal/music/rules.go`) рядом с `config.json` (например, `/data/opt/quasar-bridge/music_rules.json`): все списки фраз, regex (RE2) и флаг `intercept_cloud_audio` вынесены наружу, можно менять фразы и роутинг **без пересборки и без рестарта**;
    - если файла нет — используются встроенные дефолты `id10`; поддерживаются частичные переопределения (`""` отключает regex, `[]` очищает список, отсутствующие поля берут дефолт);
    - безопасность: `O_NOFOLLOW`, только регулярный файл `<= 128 КБ`, строгий JSON (`DisallowUnknownFields` + проверка хвоста), проверка RE2 и лимитов, при ошибке парсинга/удалении файла сохраняется last-known-good и пишется `slog.Warn`;
    - потокобезопасный `atomic.Pointer[compiledRules]` (без блокировки `Parse`), hot-reload по **`SIGHUP`** и фоновый опрос `mtime`/`size` каждые **2 секунды** (`Watch`);
    - в `diagnostics/api/status` добавлен флаг `music_rules_custom`.
- `music_rules.example.json` — полный пример `music_rules.json` со всеми встроенными дефолтами `id10` (можно скопировать в `/data/opt/quasar-bridge/music_rules.json` и править только нужные поля).
- `quasar-bridge-0.8.2-id10.patch`, `quasar-bridge-0.8.2-id9.patch`, `quasar-bridge-0.8.2-id8.patch`, `quasar-bridge-0.8.2-id7.patch`, `quasar-bridge-0.8.2-id6.patch`, `quasar-bridge-0.8.2-id5.patch`, `quasar-bridge-0.8.2-id4.patch` — предыдущие патчи (оставлены для истории/отката).
- `USER_IDENTITY.md` — схема `user_identity.json`, политика PII, диагностика и настройка.
- `SHA256SUMS.txt` — контрольные суммы сборок `0.8.2-ma2`, `0.8.2-id4-ma2`–`0.8.2-id10-ma4`, **`0.8.2-id11-ma4`** и патчей.
- `quasar-bridge-0.8.2-id11-ma4-arm64` *(локальный файл в scratch, исключён из git, `28 997 661` байт, stripped `-s -w`, встроен `station-pcm-package -arch arm64`)* — актуальный объединённый бинарник:
  - включает `quasar-bridge-0.8.2-id11.patch` (и всё из `id4`–`id10`),
  - **и** `station-airplay` (`ma4`: мультирум + unity gain `0 dB` + лог `RTSP SET_PARAMETER volume`).
  - SHA-256: `244a98d7f85c68d598d8e6fd9124cea7e46fa94e8de23cba539a26e05b0b1715`
- Предыдущие сборки (`0.8.2-id10-ma4`, `0.8.2-id9-ma4`, `0.8.2-id8-ma4`, `0.8.2-id8-ma3`, `0.8.2-id8-ma2`, `0.8.2-id7-ma2`, `0.8.2-id6-ma2`, `0.8.2-id5-ma2`, `0.8.2-id4-ma2`) зафиксированы в [SHA256SUMS.txt](SHA256SUMS.txt) для отката.

## Выкат и откат (на примере `mini3-cabinet`)
При обновлении заменяйте **только бинарник** `/data/opt/quasar-bridge/app/bin/quasar-bridge` — не перезаписывайте `config.json` (там настройки AirPlay), `user_identity.json` и `runtime.env`:

```sh
# 1. Бэкап на колонке
cp -p /data/opt/quasar-bridge/app/bin/quasar-bridge /data/opt/quasar-bridge/app/bin/quasar-bridge.bak

# 2. Замена бинарника и проверка версии
mv -f /data/opt/quasar-bridge/app/bin/quasar-bridge.new /data/opt/quasar-bridge/app/bin/quasar-bridge
chmod 0755 /data/opt/quasar-bridge/app/bin/quasar-bridge
/data/opt/quasar-bridge/app/bin/quasar-bridge -v   # ожидается 0.8.2-id11-ma4

# 3. Перезапуск и проверка
sh /data/opt/quasar-bridge/app/control.sh restart
sh /data/opt/quasar-bridge/app/control.sh status
wget -qO- http://127.0.0.1:2704/diagnostics/api/status
```

Откат: вернуть `quasar-bridge.bak` на место `quasar-bridge` и выполнить `sh /data/opt/quasar-bridge/app/control.sh restart`.
