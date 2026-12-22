# Патч и файлы `quasar-bridge` (`0.8.2-id5-ma2`)

Эта папка содержит патч и документацию для модифицированного `quasar-bridge` (arm64), который работает в связке с аддоном `ha_mcp_speakers` **v1.5.0**.

## Содержимое
- `quasar-bridge-0.8.2-id5.patch` (17 файлов, SHA-256: `10ad52981ad9bc83ca4b9057eefd7df3bf19bcf370d5a4dd61c8219667893eb7`) — полный унифицированный патч поверх официального `skrashevich/quasar-bridge` **v0.8.2**:
  - `MatchedUser` (`TEventSource_VoiceprintMatch`) + локальный `user_identity.json` (см. [USER_IDENTITY.md](USER_IDENTITY.md));
  - проброс opaque `mcp_user_id` через HMAC-SHA256 (`X-Quasar-*`, `forward_mcp_headers`);
  - двухэшелонная быстрая маршрутизация музыки **без LLM**:
    - Эшелон 1 (`internal/music/parser.go`, 0 мс): волна, музыка, пауза/стоп/далее/назад, тише/громче/громкость, лайк/дизлайк, плейлисты (list/play/add/remove) через статический HMAC-шлюз `/music/v1/*`;
    - Эшелон 2 (`internal/bridge/native.go`): перехват облачного `AliceResponse` (`client_action:audio_play` / `music_play`) с подавлением Яндекс.Музыки и прямым вызовом `/music/v1/play`.
  - Изменения **`id5`** (поверх `id4`):
    - синхронный короткий `status`-запрос (`<= 700ms`, negative-cache backoff `8s`, single-flight ожидание) при bare-командах (`следующая`, `пауза`, `продолжи`, `назад`, `тише`, `громче`, `громкость N`), если кэш `maActive` пуст или протух (`> 60s`);
    - обновление `maActive = true` (с сохранением `paused`) при успешном `feedback` (`like`/`dislike`);
    - подавление `ShouldListen = false` для всех команд `music_fast` (Эшелон 1 и Эшелон 2, streaming и non-streaming) — колонка не держит микрофон ~10 с и не приглушает музыку после коротких ответов вида «Поставила лайк.»;
    - на стороне аддона: новый MCP-инструмент `ma_control` в `ha_mcp_speakers` (`server.py`) и фикс изоляции плееров в `POST /music/v1/status` (не отдаёт трек/состояние чужого плеера).
- `quasar-bridge-0.8.2-id4.patch` — предыдущий патч (оставлен для истории/отката).
- `USER_IDENTITY.md` — схема `user_identity.json`, политика PII, диагностика и настройка.
- `SHA256SUMS.txt` — контрольные суммы сборок `0.8.2-ma2`, **`0.8.2-id4-ma2`**, **`0.8.2-id5-ma2`** и патча `0.8.2-id5.patch`.
- `quasar-bridge-0.8.2-id5-ma2-arm64` *(локальный файл в scratch, исключён из git, `28 932 124` байт, stripped `-s -w`, встроен `station-pcm-package -arch arm64`)* — актуальный объединённый бинарник:
  - включает `quasar-bridge-0.8.2-id5.patch` (и всё из `id4`),
  - **и** фикс `station-airplay` (`ma2`) для мультирума в Music Assistant.
  - SHA-256: `1a241bef70fd253f5519e677173e170e6f41d6bf03d90bad3b8a53827fa52805`
- `quasar-bridge-0.8.2-id4-ma2-arm64` *(локальный файл, исключён из git, `28 932 124` байт)* — предыдущая сборка для отката.
  - SHA-256: `c0751473494d04ddd28fa271e4e170f5eb96cae33c773c7b5cc4b999b8cce64d`

## Выкат и откат (на примере `mini3-cabinet`)
При обновлении заменяйте **только бинарник** `/data/opt/quasar-bridge/app/bin/quasar-bridge` — не перезаписывайте `config.json` (там настройки AirPlay), `user_identity.json` и `runtime.env`:

```sh
# 1. Бэкап на колонке
cp -p /data/opt/quasar-bridge/app/bin/quasar-bridge /data/opt/quasar-bridge/app/bin/quasar-bridge.bak

# 2. Замена бинарника и проверка версии
mv -f /data/opt/quasar-bridge/app/bin/quasar-bridge.new /data/opt/quasar-bridge/app/bin/quasar-bridge
chmod 0755 /data/opt/quasar-bridge/app/bin/quasar-bridge
/data/opt/quasar-bridge/app/bin/quasar-bridge -v   # ожидается 0.8.2-id5-ma2

# 3. Перезапуск и проверка
sh /data/opt/quasar-bridge/app/control.sh restart
sh /data/opt/quasar-bridge/app/control.sh status
wget -qO- http://127.0.0.1:2704/diagnostics/api/status
```

Откат: вернуть `quasar-bridge.bak` на место `quasar-bridge` и выполнить `sh /data/opt/quasar-bridge/app/control.sh restart`.
