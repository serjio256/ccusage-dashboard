# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Что это

Почасовой дашборд расхода Claude Code, Codex, opencode, Kimi Code, Devin CLI, ZCode,
DeepSeek Harness, Qwen Code и Antigravity
в долларах (self-contained HTML, только stdlib, без зависимостей; график — inline-SVG,
Chart.js в шаблоне больше нет). Токены — плохой прокси для денег: у разных
типов (input/output/cache-write/cache-read) цена различается в десятки раз,
поэтому дашборд считает именно стоимость, а не объём.

Причина существования — `ccusage` не даёт нужных разрезов (почасовая шкала +
проект + агент одновременно), сканирует все логи целиком независимо от
`--since` (49 с против ~1.3 с у своего парсера) и вообще не знает про opencode,
Kimi Code, Devin CLI, ZCode, DeepSeek Harness, Qwen Code и Antigravity.

Нет git-репозитория в проекте — это плоская директория скриптов, не
инициализированная как репо.

## Команды

```bash
./pricing.py --refresh                       # собрать ставки моделей (нужно один раз / при новых моделях)
./report.py --since 20260801 --open          # дашборд за период, открыть в браузере

./report.py --since 2026-08-01 --until 2026-08-03 --out dash.html
./report.py --since 20260801 --tool codex    # только один инструмент
                                             # (claude | codex | opencode | kimi | devin | zcode | dsh | qwen | antigravity, --tool можно повторять)

./parse.py --stats                           # сводка в терминал, без HTML
./parse.py --since 20260801 --json           # плоские записи в JSON

./pricing.py --show                          # текущие ставки и их источник
./verify.py --since 20260802 --until 20260803   # сверка с ccusage (медленно, минуты — вызывает ccusage подпроцессом)
```

Даты — `YYYYMMDD` или `YYYY-MM-DD`, границы включительно. Никакой системы
сборки, тестов или линтера нет — файлы исполняемые (`chmod +x`), запускаются
напрямую через shebang `#!/usr/bin/env python3`.

## Архитектура

Конвейер: `parse.py` (сбор) → `pricing.py` (ставки) → `report.py` (агрегация +
рендер). `verify.py` использует `parse` и `pricing` как библиотеки для сверки
с `ccusage`.

- **`parse.py`** — параллельный парсер (`ProcessPoolExecutor`, до 8 воркеров).
  Источники: `~/.claude/projects/**/*.jsonl`, `~/.codex/sessions/**/rollout-*.jsonl`,
  общая база opencode `~/.local/share/opencode/opencode.db` (SQLite, только чтение),
  `~/.kimi-code/sessions/**/agents/*/wire.jsonl` (плюс такой же хоум Kimi Desktop
  в `%APPDATA%/kimi-desktop/daimon-share/daimon/runtime/kimi-code/home/sessions`),
  база Devin CLI
  `<APPDATA>/Devin/cli/sessions.db` (SQLite, только чтение), база ZCode
  `~/.zcode/cli/db/db.sqlite`, логи DeepSeek Harness
  `~/.dsh/sessions/**/session.v*.jsonl.zstd`, логи Qwen Code
  `~/.qwen/projects/**/*.jsonl` и транскрипты Antigravity
  `~/.gemini/antigravity/brain/<cascade>/.system_generated/logs/transcript.jsonl`
  (проект — из `conversation_summaries.db` рядом). Каждая запись превращается
  в `Row` (`NamedTuple`): час, инструмент, модель, агент, проект, 4 типа токенов.
  `collect()` — главная точка входа как библиотека, возвращает `list[Row]`;
  инструменты по умолчанию — `parse.DEFAULT_TOOLS`
  (claude/codex/opencode/kimi/devin/zcode/dsh/qwen/antigravity).

- **`pricing.py`** — таблица ставок `dict[model] -> Rates`, кэшируется в
  `rates.json`. Источники ставок, в порядке приоритета (см. `NO_FIT`,
  `from_litellm`, `fit_rates`, `FALLBACK`, `canonical_name`):
  1. LiteLLM (`fetch_litellm`) — с учётом TTL кэша (1h дороже 5m). Алиасы/варианты
     (glm-5.2:cloud, deepseek-v4-flash:cloud) сводятся к каноническому имени через
     `ALIASES` → `canonical_name` (явная таблица, не срез `:suffix` — он ломает deepseek).
  2. Фоллбэк-список `FALLBACK` — цены для моделей, которых нет в LiteLLM под именами
     из `PREFIXES` (glm-5.2 — в LiteLLM она только под `cloudflare/@cf/zai-org/glm-5.2`).
     Детерминированная цена идёт перед подгонкой.
  3. МНК-подгонка из `ccusage` (`fit_rates`) — только для моделей вне LiteLLM,
     **никогда** для моделей Anthropic (`NO_FIT`), там подгонка даёт абсурд.
  4. `$0` — только если нет цены в LiteLLM И `ccusage` стабильно (3+ дня)
     отдаёт ноль. Модель без прайса не считается бесплатной: её объём уходит
     в отдельную строку «без прайсинга», а не смешивается с `$0`.

- **`report.py`** — строит JSON-payload (`build_payload`, `build_dimension`)
  по пяти измерениям (`DIMENSIONS`: tool/model/provider/agent/project) и вшивает
  его в `TEMPLATE` (строковый HTML/JS; график рисуется inline-SVG, внешних
  зависимостей нет). Серии ограничены `MAX_SERIES` (=
  длина `PALETTE`), остальное схлопывается в «Прочее». **Порядок цветов в
  `PALETTE` менять нельзя** — он подобран для различимости при дальтонизме и
  обеспечивает разделение соседних серий.

  `provider` — технический id из лога (`parse.Row.provider`): Codex берёт его
  из `session_meta.model_provider`, ZCode — из `model_usage.provider_id`,
  opencode — из `data.providerID`, остальные источники пишут `unknown`, потому
  что их лог backend не фиксирует. Подписи (`provider_labels`) читаются только
  из полей `name` конфигураций (`~/.codex/config.toml`,
  `~/.zcode/v2/config.json`); секреты, ключи и URL в payload не попадают, а
  неизвестный id показывается как есть.

- **`verify.py`** — гоняет `ccusage` подпроцессом (`run_ccusage`) и сравнивает
  с результатом `parse.collect()` + `pricing.load()` по каждому компоненту
  токенов (`COMPONENTS`) и по стоимости, с порогом расхождения в процентах.

## Не наступать на грабли парсинга

Всё ниже — источник тихих искажений цифр, уже отловленных на реальных данных
(подробности и цифры расхождений — в README.md, раздел «Ловушки парсинга»):

1. Группировка по часам — **локальная таймзона** (`astimezone()`), не UTC.
2. Claude: дедуп записей по `requestId` (fallback `message.id`), берётся
   максимум — стриминг пишет и промежуточную, и финальную запись одного events.
3. Claude: сабагенты лежат в `<проект>/<sessionId>/subagents/agent-*.jsonl` —
   нужен **рекурсивный** glob, иначе теряется ~70% файлов. Имя агента — только
   в поле `attributionAgent` этих файлов.
4. Codex: `total_token_usage` кумулятивен, суммировать нужно
   `last_token_usage`; дедуп — по кумулятивному (монотонно растущему) ключу.
5. Codex: `input_tokens` уже включает `cached_input_tokens` — при разбивке по
   компонентам кэш нужно вычитать, иначе он учтётся дважды.
6. Anthropic: кэш с TTL 1h тарифицируется иначе, чем 5m (у sonnet-5 $4.00
   против $2.50 за Mtok) — TTL смотрится в
   `usage.cache_creation.ephemeral_1h_input_tokens`.
7. Codex: модель — не в `session_meta`, а в первой записи `turn_context`.
8. Codex: `payload.source` у сабагентов бывает объектом
   (`{"subagent": {"other": "..."}}`), а не только строкой.
9. Worktree-воркеры оркестратора (`<worktrees>/<проект>/<проект>-NN`)
   схлопываются к родительскому проекту **по пути**, не отрезанием суффикса
   `-NN` (иначе ломаются проекты вида `project-3310`).
10. opencode 1.x и opencode2 (2.x) делят одну базу, но пишут в разные таблицы
   (`session` + `message` против `session_v2` + `session_message`), и при
   переходе на 2.x история была **скопирована** (10 636 из 13 833 id сообщений
   в обеих таблицах) — нужен дедуп по id сообщения, иначе суммы задваиваются.
11. opencode: `input` **не включает** `cache.read`, а `reasoning` тарифицируется
   как output. Проверка — сверка с полем `cost`, которое opencode пишет сам для
   провайдеров с известным прайсом (совпадение до цента).
12. opencode: внутренние имена (`openspec3:glm-5.3`, `kilocode5:k3`,
   `aigw:zai/glm-5.2`) сводятся к публичным явной таблицей `parse.OPENCODE_MODELS`;
   незнакомое имя остаётся как есть и уходит в «без прайсинга».
13. Kimi Code: расход — записи `usage.record` в
   `<sessions>/<wd>/<sessionId>/agents/<агент>/wire.jsonl`; проект лежит только
   в `session_index.jsonl`. Хоумов ДВА: CLI (`~/.kimi-code/sessions`) и Kimi
   Desktop (свой `KIMI_CODE_HOME` в
   `%APPDATA%/kimi-desktop/daimon-share/daimon/runtime/kimi-code/home/sessions`) —
   формат одинаковый, парсер один, корни разные.
14. `report.project_name` режет и `/`, и `\` — на Windows пути приходят с
   обратными слешами, иначе «проектом» становится весь путь.
15. Devin CLI: статистика **кумулятивна на сессию** (`metadata.response_dimensions`
   в `sessions.db`), поэтому берётся снимок целиком — одна запись на сессию;
   `input` не включает cached, cache-write не отдаётся вовсе, час — по
   `last_activity_at`. Уровень ризонинга (`claude-opus-5-xhigh`) снимается перед
   поиском ставки.
16. DeepSeek Harness: логи сжаты zstd, и схем **две** — `session.v3` и
   `session.v4`; у одной сессии могут лежать оба файла с пересечением сообщений,
   поэтому дедуп по `message.id` делается глобально по корню `~/.dsh/sessions`,
   а парсер получает корень, не файл. Заголовок сессии держит поля на верхнем
   уровне (`id`, `cwd`, `delegationDepth`, `origin`), расход — в
   `assistant/message` → `data.usage`, где `inputTokens` НЕ включает кэш
   (`totalTokens = in + out + cacheRead + cacheWrite`), а cache-write всегда 0.
   Модель бывает полным URI: Yandex Cloud пишет
   `gpt://<folder>/<model>/<version>`, поэтому `parse.dsh_model()` разворачивает
   URI до имени модели — иначе оно не находит ставку.
17. Qwen Code (`~/.qwen/projects/**/*.jsonl`) — формат Gemini CLI: расход в
   `type: assistant` → `usageMetadata`, где `promptTokenCount` **включает**
   `cachedContentTokenCount` (вход = prompt − cached), а `candidatesTokenCount`
   **не включает** `thoughtsTokenCount` — «мысли» тарифицируются как output и
   прибавляются вручную. `totalTokenCount` = prompt + candidates, то есть мысли
   в готовой сумме не учтены: суммировать по нему нельзя. Cache-write Qwen не
   сообщает (0). В system-записях есть свои `uiEvent.*_token_count` — это
   дублирующая бухгалтерия интерфейса, брать её нельзя. Дедуп — по `uuid`
   записи (максимум по токенам), сабагенты — в
   `projects/<проект>/subagents/<sessionId>/agent-*.jsonl` (имя агента только
   в поле `agentName`), поэтому glob рекурсивный.
18. Antigravity: один и тот же поток лежит **трижды** — `transcript.jsonl`,
   `transcript_full.jsonl` (без обрезки полей) и `chunks/transcript/*.jsonl`
   (тот же файл по 100 КБ). Суммировать нельзя: расход задваивается вдвое.
   Читается `transcript.jsonl`, дедуп по `(каскад, step_index)`. У шага
   компакции (`type: CHECKPOINT`, `source: SYSTEM`) токены есть, а `model` нет
   (~6% стоимости беседы) — модель наследуется от каскада. Проект лежит не в
   транскрипте, а в `conversation_summaries.db`; `workspace_uris` — file-URI с
   percent-encoding (`%3A`), его надо раскодировать и снять слэш перед буквой
   диска. Уровень ризонинга (`gemini-4-neon-xhigh`) снимается, ставки Gemini 4
   находятся через префикс `gemini/` в `pricing.PREFIXES`.

## Границы применимости

- Gemini (CLI) не поддерживается (логи не содержат usage-данных); при этом
  Antigravity пишет расход в свои транскрипты и поддержан отдельным источником.
- Antigravity — предпросмотр с лимитами, а не API-биллинг: `input_tokens` /
  `output_tokens` / `cache_read_tokens` есть, cache-write не сообщается (0),
  отдельного счётчика «мыслей» нет (полагаются внутри `output_tokens`). Стоимость
  считается по публичному прайсу Gemini 4 (`gemini-4-neon`, `gemini-4-hydrogen`),
  то есть отвечает на вопрос «сколько стоил бы API», а не «что списано».
- opencode считается по публичному прайсу моделей: внутренние шлюзы
  (`kilocode*`, `openspec*`, `aigw`) своей цены не отдают, поэтому имена сводятся
  к публичным моделям. `deepseek-v4.1-flash` — по рублёвому прайсу провайдера
  (курс зафиксирован в `pricing.RUB_PER_USD`). Модели без публичной цены
  (`Atria-Dawn-Preview`, `default`, `*-free`) уходят в «без прайсинга».
- Kimi Code считается по ставке подписочного тарифа. Одна модель приходит под
  тремя именами — `kimi-for-coding` (план), `k2d8-preview` (Kimi Desktop) и
  `kimi-k2.8-preview` (прайс), это K2.8 Preview; они сведены через
  `parse.KIMI_MODELS`. У десктопа остаются свои имена (`k3-agent`, `k3d1-agent`,
  `k2d6-agent`) — ставок на них нет, поэтому их объём уходит в «без прайсинга».
- Devin CLI (наследник Windsurf) отдаёт `input`/`output`/`cached_input`, но не
  сообщает cache-write (считается нулём) и не хранит почасовую разбивку внутри
  сессии — вся сессия относится к часу последней активности. Сам Windsurf IDE
  недоступен: `~/.codeium/cascade/*.pb` зашифрованы, а `GetUserStatus` отдаёт
  только проценты квоты.
- `verify.py` сверяет только `claude` и `codex`: `ccusage` про opencode,
  Kimi Code, Devin CLI, ZCode, DeepSeek Harness, Qwen Code и Antigravity не знает.
- Qwen Code (`~/.qwen/projects`) у пользователя идёт по подписке
  (`settings.json` → `auth.selectedType: qwen-subscription`, Bailian Coding Plan,
  куплена 01.12.2026), но считается по прайсу API Model Studio в юанях
  (`CNY_PER_USD`), чтобы видеть «сколько это стоило бы»; кэш — по правилу прайса
  (попадание 10% входа, запись 125%). Исключение — `coder-model`: бесплатный
  OAuth-тариф, публичной цены нет, поэтому `$0` с источником `subscription`.
  Ставки Qwen **ступенчатые** (`pricing.QWEN_TARIFFS`): цена зависит от размера
  одного запроса, поэтому стоимость записи считается через
  `pricing.rate_for(model, prompt_tokens)`, а не по одной ставке на модель.
- Стоимость считается по прайс-листу API, а не «сколько списано с карты» —
  если модель идёт по подписке, дашборд честно показывает её отдельно, а не
  как $0, смешанный с реальными нулями.
- Fast-режим Codex не воспроизводится локально (нет признака speed в
  rollout-логах) — расчёт соответствует `--speed standard`.
