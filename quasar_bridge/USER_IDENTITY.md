# User Identity — определение говорящего по голосу (`quasar-bridge 0.8.2-id4`)

Пассивное определение говорящего (`owner`/`guest`) и классификации голоса по биометрии Яндекса (`MatchedUser`), плюс безопасный проброс opaque HMAC-заголовков `X-Quasar-*` в `ha_mcp_speakers` для персонализации музыки и плейлистов.

Патч прозрачен для Яндекса: исходные клиентские кадры `MatchedUser` всегда пробрасываются upstream без изменений.

## Как это работает

- `quasar-bridge` перехватывает клиентские кадры `MatchedUser` (`TEventSource_VoiceprintMatch`).
- Корреляция строгая: по `VoiceInputMessageId` **и** `Application.DeviceId` (пустой/несовпадающий `DeviceId` отклоняется). Защита: TTL `15s` после `AsrResult(EndOfUtt=true)`, лимит `8` кадров `MatchedUser` на запрос, лимит `64 КБ` на обработку кадра, `recover()` с усечённым стеком (`<= 2048` байт).
- Снимок `identity.Identity` иммутабельный (`atomic.Pointer`). `Engine.Decide` (классификатор маршрутизации) **не получает** identity в контексте.
- `DeviceOwner.Puid` хранится отдельно от `Speaker` и **никогда** не считается доказательством того, кто говорит; не попадает в промпт, логи и JSON.
- **`0.8.2-id3+` (`MCPIdentityForRequest`)**: для разрешённых LAN MCP-серверов (`forward_mcp_servers`) отправляет только opaque HMAC-SHA256 заголовки `X-Quasar-*` (без имён пользователей и сырых биометрических ID). При `NoMatch` / `low_confidence` / unmapped ID заголовки не добавляются, и сервер использует профиль **«Дом»**.
- **`0.8.2-id4` (`FastPathIdentityHeaders`)**: для прямого музыкального шлюза `POST /music/v1/*` всегда подписывает запрос `SpeakerID` + HMAC; при `NoMatch` / `low_confidence` / unmapped ID поля пользователя остаются пустыми, и сервер строго использует профиль **«Дом»** (для `playlist_remove` — fail-closed `403 identity_required`).

## Конфигурация

Отдельный файл `user_identity.json` рядом с `config.json` (**`config.json` не меняется** — совместим со штатным `v0.8.2`). Неизвестные поля отклоняются (`RejectUnknownMembers(true)`), файл открывается с `O_NOFOLLOW` + проверкой `fstat` (обычный файл `<= 64 КБ`).

| Поле | Тип | По умолч. | Назначение |
|---|---|---|---|
| `enabled` | bool | `true` | Пассивный сбор в `context` + безопасный лог `native_matched_user` |
| `inject_prompt` | bool | `false` | Блок `<untrusted_reference source="alice_biometry">…</untrusted_reference>` в системный промпт LLM |
| `inject_classification` | bool | `false` | При `NoMatch` — вероятностные пол/возраст в промпт |
| `allow_low_confidence` | bool | `false` | Только для `guest`; для `owner` всегда fail-closed |
| `min_confidence_level_10` | int `0..10` | `5` | Порог уверенности |
| `journal_user` | bool | `false` | В журнал: `"owner"` или `"guest:<user_tag>"` |
| `journal_biometry` | bool | `false` | В журнал: `"male/adult"` и т.п. |
| `forward_mcp_headers` | bool | `false` | Включить HMAC-подписанный проброс `X-Quasar-*` |
| `forward_mcp_servers` | array `<=8` | — | Allowlist имён MCP-серверов (например `["home"]`) |
| `mcp_identity_secret_env` | str | — | Имя env-переменной с общим HMAC-секретом (`QUASAR_MCP_IDENTITY_SECRET` в `runtime.env`) |
| `speaker_id` | str | — | ID колонки, совпадающий с `speakers.json` |
| `profiles` | array `<=32` | — | Сопоставление биометрии с профилями |

Запись `profiles`:

```json
{
  "name": "Иван",
  "profile": "Иван",
  "mcp_user_id": "u_ivan",
  "person_id": "<redacted>",
  "pers_id": "<redacted>",
  "yandex_uid": "<redacted>",
  "scoring_user_id": "<redacted>"
}
```

Правила:
- ID и `mcp_user_id` не могут дублироваться между записями `profiles`.
- При конфликте разных ID в одном `MatchedUser` матч отклоняется (`match_reason: "ambiguous_profile"`).
- Настройка профилей, HMAC-ключа и `forward_mcp_headers` выполняется через вкладку **«Идентификация»** в веб-панели `ha_mcp_speakers`.

## Соль, SIGHUP и PII-политика

- `user_identity.salt` рядом с `config.json`: 16 байт случайных hex, права `0600` (`O_CREAT|O_EXCL` + `rename`). При невозможности записи используется ephemeral-соль, `journal_user` отключается.
- `Reload()` (`SIGHUP`) атомарно обновляет только флаги; изменение `profiles` или пересоздание `MusicFastPath` требует рестарта.
- В `slog` логируются только безопасные поля (`user_tag` = 12 hex с солью, бакет `high`/`med`/`low`). Никогда не логируются raw `PUID`, `PersonID`, `PersID`, `YandexUID`, `DisplayName`, `SECRET_PATH`, HMAC-ключ, `X-Quasar-*`.

## Диагностика

- Входящие пакеты `MatchedUser`: `127.0.0.1:2704/diagnostics/` (через SSH-туннель).
- `/healthz` — `user_identity_enabled`.
- `diagnostics/api/status` — `version` (`0.8.2-id4`), `user_identity`, `airplay`.
