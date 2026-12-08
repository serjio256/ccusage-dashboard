#!/usr/bin/env python3
"""
parse.py — быстрый сбор расхода токенов из локальных логов Claude Code, Codex,
opencode, Kimi Code, Devin CLI, ZCode, DeepSeek Harness, Qwen Code и Antigravity.

Зачем не ccusage: он сканирует все логи целиком (~6 ГБ) независимо от --since —
49 с за два дня, больше двух минут за полный период. Этот парсер читает всю
историю Claude за ~1.3 с и Codex за ~1.7 с, поэтому кэш не нужен: пересчёт
с нуля дешевле чтения кэша. opencode, Kimi Code и Devin CLI ccusage не знает вообще.

Ловушки, из-за которых цифры разъезжаются (все проверены на реальных данных,
подробности в README):
  1. Часы и дни считаются в ЛОКАЛЬНОЙ таймзоне. По UTC расхождение с ccusage
     было -17.5%, по локальной — +0.1%.
  2. Claude дедуплицируется по requestId: 64% id встречаются 2+ раз (стриминг),
     без дедупа завышение в 1.58 раза.
  3. Подагенты Claude лежат в отдельных файлах <session>/subagents/agent-*.jsonl —
     это 1932 из 2856 файлов, поэтому glob обязан быть рекурсивным.
  4. У Codex total_token_usage кумулятивен, суммировать нужно last_token_usage,
     но и он дублируется — дедуп по кумулятивному ключу.
  5. Модель Codex лежит в turn_context, а не в session_meta.
  6. payload.source у Codex бывает объектом (подагенты guardian/review).
  7. opencode 1.x и opencode2 (2.x) пишут в ОДНУ базу, но в разные таблицы
     (session/message против session_v2/session_message), причём при переходе
     на 2.x история была скопирована — дедуп по id сообщения обязателен.
  8. У opencode input НЕ включает cache.read (проверено сверкой с полем cost,
     которое opencode пишет сам), а reasoning входит в output.
  9. У Kimi Code usage лежит в wire.jsonl внутри agents/<агент>/, по записи
     usage.record на вызов модели. Хоумов ДВА: CLI (~/.kimi-code) и Kimi Desktop
     (свой KIMI_CODE_HOME внутри %APPDATA%) — формат один, корни разные.
 10. У Devin CLI статистика КУМУЛЯТИВНА на сессию (одна строка в sessions.db),
     поэтому берётся снимок целиком; складывать снимки нельзя — задвоится.
     С 10.2026 счётчики токенов ушли из metadata в transcripts/<session>.json
     (final_metrics), причём total_prompt_tokens включает кэш.
 11. У Devin CLI input НЕ включает cached_input_tokens, а cache-write он не
     отдаёт вовсе.
 12. Логи DeepSeek Harness сжаты zstd и бывают двух схем — session.v3 и
     session.v4. Одна и та же сессия может лежать в ДВУХ файлах (миграция схемы),
     поэтому дедуп по id сообщения делается глобально по всем файлам.
 13. У DSH usage.inputTokens НЕ включает кэш: totalTokens = input + output +
     cacheRead + cacheWrite (проверено на всех записях), cache-write нулевой.
 14. У Qwen Code расход в usageMetadata (Gemini-имена): promptTokenCount
     ВКЛЮЧАЕТ cachedContentTokenCount, а totalTokenCount = prompt + candidates —
     «мысли» (thoughtsTokenCount) в нём не учтены, но тарифицируются как output.
 15. У Antigravity один и тот же поток лежит ТРИЖДЫ (transcript.jsonl,
     transcript_full.jsonl и chunks/transcript/*.jsonl) — суммировать их нельзя,
     расход задваивается; у шага компакции (CHECKPOINT) поля model нет, а токены
     есть, поэтому модель наследуется от каскада (ловушки 17–19 в README).

Только stdlib, Python 3.9+.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import re
import sqlite3
import sys
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime
from pathlib import Path
from typing import Iterable, NamedTuple
from urllib.parse import unquote

HOME = Path.home()
CLAUDE_GLOB = str(HOME / ".claude/projects/**/*.jsonl")
CODEX_GLOB = str(HOME / ".codex/sessions/**/rollout-*.jsonl")
# Codex сжимает отработавшие сессии в rollout-*.jsonl.zst (свежие лежат
# несжатыми). Без второго глоба из отчёта молча выпадает вся история старше
# нескольких дней: файлы на месте, но `rollout-*.jsonl` их не матчит.
CODEX_ARCHIVE_GLOB = str(HOME / ".codex/sessions/**/rollout-*.jsonl.zst")
# Совсем старые сессии Codex уезжают в отдельный корень archived_sessions/:
# глоб по sessions/ его не видит, файлы живут только в сжатом виде.
CODEX_ARCHIVED_GLOB = str(HOME / ".codex/archived_sessions/**/rollout-*.jsonl.zst")
# opencode 1.x и 2.x делят одну базу; Kimi Code раскладывает сессии по каталогам.
OPENCODE_DB = HOME / ".local/share/opencode/opencode.db"
KIMI_ROOT = HOME / ".kimi-code/sessions"
# У Kimi Desktop СВОЙ KIMI_CODE_HOME: ядро kimi-code-v2 внутри Electron-приложения
# резолвит корень как `KIMI_CODE_HOME`, а десктоп подставляет свой каталог в
# %APPDATA%. Схема wire.jsonl там ровно та же, что у CLI, поэтому парсер общий —
# отличается только корень. Без второго корня все десктопные сессии выпадают.
KIMI_DESKTOP_HOME_CANDIDATES = (
    Path(os.environ["APPDATA"]) / "kimi-desktop/daimon-share/daimon/runtime/kimi-code/home"
    if os.environ.get("APPDATA")
    else None,
    HOME / "Library/Application Support/kimi-desktop/daimon-share/daimon/runtime/kimi-code/home",  # macOS
    HOME / ".config/kimi-desktop/daimon-share/daimon/runtime/kimi-code/home",  # Linux
)
KIMI_ROOTS = (
    KIMI_ROOT,
    *(p / "sessions" for p in KIMI_DESKTOP_HOME_CANDIDATES if p),
)
# Devin CLI (наследник Windsurf) держит сессии в SQLite рядом с приложением.
DEVIN_DB_CANDIDATES = (
    Path(os.environ["APPDATA"]) / "Devin/cli/sessions.db" if os.environ.get("APPDATA") else None,
    HOME / "Library/Application Support/Devin/cli/sessions.db",  # macOS
    HOME / ".local/share/devin/cli/sessions.db",  # Linux
)
DEVIN_DB = next((p for p in DEVIN_DB_CANDIDATES if p and p.exists()), DEVIN_DB_CANDIDATES[0])
# ZCode держит расход не в jsonl, а в SQLite: таблица model_usage. Внутри
# home-каталога путь к базе фиксирован, а самих домашних каталогов может быть
# несколько: ZCODE_HOME задаёт их списком через запятую (как в ccusage).
ZCODE_DB = HOME / ".zcode/cli/db/db.sqlite"
ZCODE_DB_RELATIVE = "cli/db/db.sqlite"
# DeepSeek Harness пишет по файлу на сессию, сжатым zstd. Схем две (v3 и v4),
# и у одной сессии могут оказаться оба файла — дедуп нужен глобальный.
DSH_ROOT = HOME / ".dsh/sessions"
# Qwen Code — формат Claude/Gemini: по файлу на сессию плюс сабагенты рядом.
QWEN_GLOB = str(HOME / ".qwen/projects/**/*.jsonl")
# Antigravity (Google) раскладывает беседы по brain/<cascade>/ и пишет расход в
# .system_generated/logs/transcript.jsonl. Проекта в транскрипте нет — он в
# conversation_summaries.db, поэтому парсер получает КОРЕНЬ, как DSH.
ANTIGRAVITY_BRAIN = HOME / ".gemini/antigravity/brain"

DEFAULT_TOOLS = (
    "claude",
    "codex",
    "opencode",
    "kimi",
    "devin",
    "zcode",
    "dsh",
    "qwen",
    "antigravity",
)
# verify.py берёт список допустимых --tool отсюда (имя из общей ветки); это тот же
# набор, что DEFAULT_TOOLS, — отдельная константа, чтобы не ломать оба имени.
TOOLS = DEFAULT_TOOLS

WORKERS = min(8, (os.cpu_count() or 4))


def zcode_databases() -> list[Path]:
    """Существующие базы ZCode. Пусто, если ZCode не установлен."""
    raw = os.environ.get("ZCODE_HOME", "")
    # dict.fromkeys — дедуп с сохранением порядка: один и тот же каталог, дважды
    # названный в ZCODE_HOME, иначе удвоил бы весь расход ZCode.
    named = dict.fromkeys(p.strip() for p in raw.split(",") if p.strip())
    homes = [Path(p).expanduser() for p in named] or [HOME / ".zcode"]
    found = [home / ZCODE_DB_RELATIVE for home in homes]
    # без ZCODE_HOME опираемся на ZCODE_DB: там же лежит путь по умолчанию
    return [db for db in (found or [ZCODE_DB]) if db.is_file()]


class Row(NamedTuple):
    """Одна запись расхода, уже приведённая к локальному времени."""

    hour: str  # "YYYY-MM-DDTHH" в локальной TZ
    date: str  # "YYYY-MM-DD" в локальной TZ
    tool: str  # claude | codex | opencode | kimi | devin | zcode | dsh | qwen | antigravity
    model: str
    provider: str  # id провайдера из лога либо "unknown"
    agent: str  # main / имя подагента
    project: str  # абсолютный cwd либо "unknown"
    session: str  # каталог сессии (идентичность уникальна в рамках инструмента)
    input: int
    output: int
    cache_create: int
    cache_read: int
    cache_create_1h: int = 0  # часть cache_create, записанная с TTL 1h — она дороже

    @property
    def total(self) -> int:
        return self.input + self.output + self.cache_create + self.cache_read


def _local_parts(ts: str) -> tuple[str, str] | None:
    """ISO-строка с Z -> (час, дата) в локальной таймзоне. Ловушка 1."""
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone()
    except ValueError:
        return None
    return dt.strftime("%Y-%m-%dT%H"), dt.strftime("%Y-%m-%d")


def _local_parts_ms(ms) -> tuple[str, str] | None:
    """epoch-миллисекунды -> (час, дата) в локальной таймзоне. Ловушка 1."""
    if not ms:
        return None
    try:
        dt = datetime.fromtimestamp(ms / 1000).astimezone()
    except (OverflowError, OSError, ValueError, TypeError):
        return None
    return dt.strftime("%Y-%m-%dT%H"), dt.strftime("%Y-%m-%d")


def _local_parts_s(ts) -> tuple[str, str] | None:
    """epoch-секунды -> (час, дата) в локальной таймзоне. Ловушка 1."""
    if not ts:
        return None
    try:
        dt = datetime.fromtimestamp(float(ts)).astimezone()
    except (OverflowError, OSError, ValueError, TypeError):
        return None
    return dt.strftime("%Y-%m-%dT%H"), dt.strftime("%Y-%m-%d")


def _session_id(path: str, marker: str, offset: int) -> str:
    """Идентификатор сессии из пути лога — компонент, отстоящий на `offset` от маркера.

    Claude:  основные файлы ~/.claude/projects/<проект>/<sessionId>.jsonl (плоские),
             сабагенты  <проект>/<sessionId>/subagents/agent-*.jsonl -> "projects", offset 2
    Основной Claude-файл приносит сессию с суффиксом «.jsonl», а сабагент — без,
    поэтому срезаем расширение, чтобы оба отображались на одну сессию.
    Codex не использует этот хелпер: его сессия — сам rollout-файл (см. parse_codex)."""
    parts = path.split(os.sep)
    # Якорь — каталог ".claude": "projects" идёт сразу после него, а не первый
    # "projects" в пути. Иначе домашний каталог, сам названный projects
    # (например /Users/projects/axisrow/...), сдвигал бы индекс и схлопывал все
    # Claude-сессии в одно значение ".claude".
    if ".claude" in parts:
        i = parts.index(".claude") + 1
        if i < len(parts) and parts[i] == marker:
            j = i + offset
            if j < len(parts):
                return os.path.splitext(parts[j])[0]
    return "unknown"


# --------------------------------------------------------------------------- #
# Claude
# --------------------------------------------------------------------------- #


def parse_claude(path: str) -> list[Row]:
    """
    Воркер для одного .jsonl Claude Code.

    Дедуп по requestId делается ПОФАЙЛОВО и это корректно: requestId никогда не
    пересекается между файлами (проверено на 11623 записях). Дубли всегда несут
    одинаковые значения, поэтому берём максимум — ранние стрим-записи бывают
    частичными.
    """
    best: dict[str, tuple[int, Row]] = {}
    # сессия одна на весь файл — вычислить до цикла, а не на каждую строку
    session = _session_id(path, "projects", 2)
    try:
        fh = open(path, errors="ignore")
    except OSError:
        return []

    with fh:
        for line in fh:
            # дешёвый префильтр до json.loads — ради него весь парсинг и укладывается в секунды
            if '"usage"' not in line:
                continue
            try:
                rec = json.loads(line)
            except ValueError:
                continue

            msg = rec.get("message")
            if not isinstance(msg, dict):
                continue
            usage = msg.get("usage")
            if not isinstance(usage, dict):
                continue

            parts = _local_parts(rec.get("timestamp") or "")
            if parts is None:
                continue
            hour, date = parts

            inp = usage.get("input_tokens", 0) or 0
            out = usage.get("output_tokens", 0) or 0
            cc = usage.get("cache_creation_input_tokens", 0) or 0
            cr = usage.get("cache_read_input_tokens", 0) or 0
            total = inp + out + cc + cr
            if total == 0:
                continue

            # запись кэша с TTL 1h тарифицируется дороже 5m (у sonnet-5 $4.00 против
            # $2.50 за Mtok) — без этого расчёт стоимости занижается примерно на 9%
            detail = usage.get("cache_creation")
            cc_1h = (detail or {}).get("ephemeral_1h_input_tokens", 0) or 0

            # ловушка 3: attributionAgent есть только в subagents-файлах
            agent = rec.get("attributionAgent")
            if not agent:
                agent = "sidechain" if rec.get("isSidechain") else "main"

            row = Row(
                hour=hour,
                date=date,
                tool="claude",
                model=msg.get("model") or "unknown",
                # usage-лог Claude не фиксирует backend: модель Anthropic могли
                # отдать напрямую, через Bedrock или через шлюз
                provider="unknown",
                agent=agent,
                project=rec.get("cwd") or "unknown",
                session=session,
                input=inp,
                output=out,
                cache_create=cc,
                cache_read=cr,
                cache_create_1h=cc_1h,
            )

            key = rec.get("requestId") or msg.get("id") or rec.get("uuid") or ""
            prev = best.get(key)
            if prev is None or total > prev[0]:
                best[key] = (total, row)

    return [row for _, row in best.values()]


# --------------------------------------------------------------------------- #
# Codex
# --------------------------------------------------------------------------- #


def _codex_agent(source: object, originator: str | None) -> str:
    """
    payload.source бывает строкой ("cli"/"vscode"/"exec") либо объектом для
    подагентов. Логика повторяет ccusage-scripts/codex_breakdown.py. Ловушка 6.
    """
    if isinstance(source, dict):
        sub = source.get("subagent")
        if isinstance(sub, str):
            return f"subagent:{sub}"
        if isinstance(sub, dict):
            if "other" in sub:
                return f"subagent:{sub['other']}"
            spawn = sub.get("thread_spawn")
            if isinstance(spawn, dict):
                p = spawn.get("agent_path") or spawn.get("agent_nickname")
                return f"subagent:{os.path.basename(p) if p else '?'}"
        return "subagent:?"
    if isinstance(source, str) and source:
        return source
    return originator or "unknown"


def parse_codex(path: str) -> list[Row]:
    """
    Воркер для одного rollout-*.jsonl или rollout-*.jsonl.zst (архив Codex).

    total_token_usage кумулятивен, поэтому складываем дельты last_token_usage.
    Но и они дублируются — последняя запись повторяется, — поэтому дедуп идёт по
    кумулятивному ключу: он монотонно растёт и уникален для каждого turn.
    Ловушка 4.
    """
    rows: list[Row] = []
    seen: set[tuple] = set()
    # сессия одна на весь файл — вычислить до цикла, а не на каждую строку.
    # Codex-сессия — это сам rollout-файл: layout ~/.codex/sessions/YYYY/MM/DD/rollout-*.jsonl,
    # поэтому идентичность берём из имени файла (в нём UUID), а не из каталога (там год).
    # У архивных копий имя оканчивается на .jsonl.zst — снимаем оба расширения,
    # иначе одна и та же сессия считалась бы разной в сжатом и несжатом виде.
    name = os.path.basename(path)
    if name.endswith(".zst"):
        name = name[:-4]
    session = os.path.splitext(name)[0]
    cwd = "unknown"
    source: object = None
    originator: str | None = None
    model: str | None = None
    provider = "unknown"

    try:
        if path.endswith(".zst"):
            try:
                from compression import zstd  # stdlib только с Python 3.14
            except ImportError:
                return []
            fh = zstd.open(path, "rt", encoding="utf-8", errors="ignore")
        else:
            fh = open(path, errors="ignore")
    except (OSError, ValueError):
        return []

    with fh:
        for line in fh:
            # session_meta — всегда первая строка; base_instructions в ней огромный,
            # но json.loads одной строки дешевле, чем городить ручной разбор
            if '"session_meta"' in line and cwd == "unknown":
                try:
                    rec = json.loads(line)
                except ValueError:
                    continue
                if rec.get("type") == "session_meta":
                    p = rec.get("payload") or {}
                    cwd = p.get("cwd") or "unknown"
                    source = p.get("source")
                    originator = p.get("originator")
                    # backend Codex: local shell, ollama, облачный провайдер —
                    # единственное место, где он вообще упомянут в rollout-логе
                    provider = p.get("model_provider") or "unknown"
                continue

            # ловушка 5: модель только здесь, в session_meta её нет
            if model is None and '"turn_context"' in line:
                try:
                    rec = json.loads(line)
                except ValueError:
                    continue
                if rec.get("type") == "turn_context":
                    model = (rec.get("payload") or {}).get("model")
                continue

            if '"token_count"' not in line:
                continue
            try:
                rec = json.loads(line)
            except ValueError:
                continue

            payload = rec.get("payload") or {}
            if payload.get("type") != "token_count":
                continue
            info = payload.get("info") or {}
            last = info.get("last_token_usage") or {}
            total_usage = info.get("total_token_usage") or {}
            if not last:
                continue

            key = (
                total_usage.get("input_tokens"),
                total_usage.get("output_tokens"),
                total_usage.get("total_tokens"),
            )
            if key in seen:
                continue
            seen.add(key)

            parts = _local_parts(rec.get("timestamp") or "")
            if parts is None:
                continue
            hour, date = parts

            inp = last.get("input_tokens", 0) or 0
            cached = last.get("cached_input_tokens", 0) or 0
            out = last.get("output_tokens", 0) or 0
            if inp + out == 0:
                continue

            # input_tokens у Codex ВКЛЮЧАЕТ cached_input_tokens — раскладываем,
            # чтобы не посчитать кэш дважды при суммировании компонентов
            rows.append(
                Row(
                    hour=hour,
                    date=date,
                    tool="codex",
                    model=model or "unknown",
                    provider=provider,
                    agent=_codex_agent(source, originator),
                    project=cwd,
                    session=session,
                    input=max(inp - cached, 0),
                    output=out,
                    cache_create=last.get("cache_write_input_tokens", 0) or 0,
                    cache_read=cached,
                )
            )

    return rows


# --------------------------------------------------------------------------- #
# opencode (1.x и 2.x) — одна база, разные таблицы
# --------------------------------------------------------------------------- #

# Шлюзовые префиксы внутренних прокси: kilocode23:glm-5.2, openspec3:glm-5.3,
# aigw:zai/glm-5.3, litellm:qwen3.6-27b, ccodetest:claude-haiku-4-5.
_OPENCODE_GATEWAY = re.compile(r"^(?:aigw|litellm|ccodetest|openspec\d*|kilocode\d*):")

# Имя после снятия шлюза -> каноническое имя, у которого есть ставка (pricing.py).
# Незнакомое имя остаётся как есть: подставлять ему чужую цену нельзя, его объём
# должен попасть в строку «без прайсинга».
OPENCODE_MODELS = {
    "glm-5.2": "glm-5.2",
    "glm-5.3": "glm-5.3",
    "glm-5.3-flash": "glm-5.3-flash",
    "k3": "kimi-k3",  # Kimi K3 под внутренними шлюзами
    "k3-256k": "kimi-k3",
    "kimi-k3": "kimi-k3",
    # кило-шлюз отдаёт plan-модель Kimi под именем самого плана
    # (`kilocode5:kimi-for-coding`), это K2.8 Preview — см. KIMI_MODELS
    "kimi-for-coding": "kimi-k2.8-preview",
    "deepseek-v4.1-flash": "deepseek-v4.1-flash",
    # шлюз дописывает к имени дату истечения доступа — это тот же deepseek-v4.1-flash
    "deepseek-v4.1-flash-expires-on-0910": "deepseek-v4.1-flash",
    # -pro у luna — не отдельная модель, а максимальный уровень ризонинга:
    # ставка та же, разница только в объёме output-токенов (он учтён в логах)
    "gpt-6-luna-pro": "gpt-6-luna",
    "gpt-5.6-luna-pro": "gpt-5.6-luna",
    # L3/pro — внутреннее имя GLM-5.3 на шлюзе diasoft2 (подтверждено владельцем
    # логов). Ставка GLM-5.3 в прайсе OpenCode Go (in $1.40 / out $4.40 /
    # cache read $0.26 за Mtok) совпадает с той, что даёт LiteLLM под zai/glm-5.3.
    "L3/pro": "glm-5.3",
    # L3/flash/fast/vl — тот же шлюз diasoft2, имя содержит flash: это GLM-5.3-Flash
    # (18 записей, ~0.7 млн токенов). Предположение по имени, не подтверждено.
    "L3/flash/fast/vl": "glm-5.3-flash",
    # провайдер пишет имя с точкой, каноническое (и тарифицируемое) — с дефисами
    "claude-opus-5.5": "claude-opus-5-5",
    "claude-haiku-5.5": "claude-haiku-5-5",
    "deepseek-v4-flash-0731": "deepseek-v4-flash",  # датированный снимок той же модели
    "deepseek-v4-pro-0813": "deepseek-v4-pro",
    "deepseek-flash": "deepseek-v4-flash",
    "qwen3.8-max": "qwen3.8-max",
    "qwen3.8-max-preview": "qwen3.8-max",
    "qwen3.8-flash": "qwen3.8-flash",
    "mimo-v2.6-pro": "mimo-v2.6-pro",
    "muse-spark-1.3-contributor": "muse-spark-1.3-contributor",
    "hy4-preview": "hy4-preview",
}

_OPENCODE_QUERIES = (
    # opencode 1.x: модель строкой, cwd — в самом сообщении
    """SELECT id, session_id, time_created AS ts,
              json_extract(data,'$.modelID')            AS model,
              json_extract(data,'$.tokens.input')       AS inp,
              json_extract(data,'$.tokens.output')      AS out,
              json_extract(data,'$.tokens.reasoning')   AS reasoning,
              json_extract(data,'$.tokens.cache.read')  AS cr,
              json_extract(data,'$.tokens.cache.write') AS cw,
              json_extract(data,'$.agent')              AS agent,
              json_extract(data,'$.providerID')         AS provider,
              json_extract(data,'$.path.cwd')           AS cwd
       FROM message WHERE json_extract(data,'$.role')='assistant'""",
    # opencode2 (2.x): модель объектом, cwd в сообщении не лежит — берём из сессии
    """SELECT id, session_id, time_created AS ts,
              json_extract(data,'$.model.id')           AS model,
              json_extract(data,'$.tokens.input')       AS inp,
              json_extract(data,'$.tokens.output')      AS out,
              json_extract(data,'$.tokens.reasoning')   AS reasoning,
              json_extract(data,'$.tokens.cache.read')  AS cr,
              json_extract(data,'$.tokens.cache.write') AS cw,
              json_extract(data,'$.agent')              AS agent,
              json_extract(data,'$.providerID')         AS provider,
              NULL                                      AS cwd
       FROM session_message WHERE type='assistant'""",
)


def opencode_model(name: str) -> str:
    """Сырое имя модели opencode -> каноническое (тарифицируемое)."""
    n = _OPENCODE_GATEWAY.sub("", (name or "").strip())
    if "/" in n:
        tail = n.rsplit("/", 1)[1]
        # вендорский путь снимаем, только если хвост — известная модель
        if tail in OPENCODE_MODELS:
            n = tail
    return OPENCODE_MODELS.get(n, n or "unknown")


def parse_opencode(path: str = "") -> list[Row]:
    """
    Расход из общей базы opencode (SQLite, только чтение).

    Ловушка 7: 1.x пишет в session/message, opencode2 (2.x) — в
    session_v2/session_message, причём при переходе на 2.x история была
    СКОПИРОВАНА: 10 636 из 13 833 id сообщений лежат в обеих таблицах. Поэтому
    дедуп по id сообщения обязателен — иначе суммы задваиваются. Расхождений по
    токенам между копиями нет (проверено), поэтому берём первую встреченную.

    Ловушка 8: input НЕ включает cache.read, а reasoning тарифицируется как
    output — та же раскладка на 4 компонента, что у Claude/Codex. Подтверждено
    сверкой с полем cost, которое opencode пишет сам для провайдеров с известным
    прайсом: на kimi-k3, claude-opus-5-5, glm-5.3 и mimo-v2.6-pro расхождение $0.00.
    """
    db = path or str(OPENCODE_DB)
    if not os.path.exists(db):
        return []
    try:
        con = sqlite3.connect(f"file:{Path(db).as_posix()}?mode=ro", uri=True, timeout=30)
    except sqlite3.Error as exc:
        print(f"  opencode: база недоступна ({exc})", file=sys.stderr)
        return []
    con.row_factory = sqlite3.Row

    rows: list[Row] = []
    seen: set[str] = set()
    try:
        dirs: dict[str, str] = {}
        for table in ("session", "session_v2"):
            for rec in con.execute(f"SELECT id, directory FROM {table}"):
                dirs.setdefault(rec["id"], rec["directory"] or "")
        for query in _OPENCODE_QUERIES:
            for rec in con.execute(query):
                if rec["id"] in seen:
                    continue
                seen.add(rec["id"])
                parts = _local_parts_ms(rec["ts"])
                inp = rec["inp"] or 0
                out = (rec["out"] or 0) + (rec["reasoning"] or 0)
                cr = rec["cr"] or 0
                cw = rec["cw"] or 0
                if parts is None or inp + out + cr + cw == 0:
                    continue
                hour, date = parts
                rows.append(
                    Row(
                        hour=hour,
                        date=date,
                        tool="opencode",
                        model=opencode_model(rec["model"]),
                        provider=(rec["provider"] or "unknown").strip(),
                        agent=rec["agent"] or "main",
                        project=rec["cwd"] or dirs.get(rec["session_id"]) or "unknown",
                        session=rec["session_id"] or "unknown",
                        input=inp,
                        output=out,
                        cache_create=cw,
                        cache_read=cr,
                    )
                )
    except sqlite3.Error as exc:
        print(f"  opencode: ошибка чтения базы ({exc})", file=sys.stderr)
    finally:
        con.close()
    return rows


# --------------------------------------------------------------------------- #
# Kimi Code
# --------------------------------------------------------------------------- #


def _kimi_workdirs(index: Path) -> dict[str, str]:
    """session_index.jsonl: sessionId -> workDir (он же проект)."""
    out: dict[str, str] = {}
    try:
        with index.open(encoding="utf-8", errors="ignore") as fh:
            for line in fh:
                try:
                    rec = json.loads(line)
                except ValueError:
                    continue
                if rec.get("sessionId"):
                    out[rec["sessionId"]] = rec.get("workDir") or "unknown"
    except OSError:
        pass
    return out


# Внутренние имена Kimi -> канонические, у которых есть ставка.
# Одна и та же модель K2.8 Preview приходит под тремя именами: план зовёт её
# `kimi-for-coding` (в config.toml CLI стоит display_name = "K2.8 Preview"),
# Kimi Desktop пишет `k2d8-preview`, а в прайсе она `kimi-k2.8-preview`
# (ставка — в pricing.FALLBACK).
# Dotted-имена десктопа читается как «k<мажор>d<минор>»: k2d8 = K2.8,
# k2d6 = K2.6, k3d1 = K3.1. Имена K3-семейства сведены на канонические
# записи LiteLLM (moonshot/kimi-k3, moonshot/kimi-k3.1-pro): CLI пишет
# `k3.1-pro` (modelAlias `kimi-code/k3.1-pro` в profile.bind), десктоп —
# `k3-agent`.
KIMI_MODELS = {
    "kimi-for-coding": "kimi-k2.8-preview",
    "k2d8-preview": "kimi-k2.8-preview",
    "k3.1-pro": "kimi-k3.1-pro",
    "k3-agent": "kimi-k3",
    # Десктопный «K3.1» — это K3.1 Pro (подтверждено пользователем 26.11:
    # отдельной строки «просто K3.1» в прайсе Moonshot нет).
    "k3d1-agent": "kimi-k3.1-pro",
    "k2d6-agent": "kimi-k2.6",
}


def kimi_model(name: str) -> str:
    """kimi-code/kimi-for-coding и k2d8-preview -> kimi-k2.8-preview."""
    raw = name.rsplit("/", 1)[-1] if "/" in name else (name or "unknown")
    return KIMI_MODELS.get(raw, raw)


def parse_kimi(root: str = "") -> list[Row]:
    """
    Расход Kimi Code: <sessions>/<wd>/<sessionId>/agents/<агент>/wire.jsonl.

    Ловушка 9: расход лежит в записях usage.record — по одной на вызов модели, с
    полями inputOther (вход без кэша), output, inputCacheRead, inputCacheCreation.
    Модель указана там же, проект — только в session_index.jsonl рядом с sessions/.

    Вызывается дважды: для CLI-хоума и для хоума Kimi Desktop (KIMI_ROOTS).
    У десктопа собственный KIMI_CODE_HOME, но формат тот же. Сессии десктопа
    делятся на `conv-*` (разговор) и `ctitle-*` (генерация заголовка) — это
    отдельные прогоны модели, то есть настоящий расход, а не дубли.
    """
    base = Path(root) if root else KIMI_ROOT
    if not base.exists():
        return []
    workdirs = _kimi_workdirs(base.parent / "session_index.jsonl")

    rows: list[Row] = []
    seen: set[tuple] = set()
    for path in glob.glob(str(base / "**/agents/*/wire.jsonl"), recursive=True):
        parts = Path(path).parts
        session = parts[-4] if len(parts) >= 4 else "unknown"
        agent = parts[-2] if len(parts) >= 2 else "main"
        try:
            fh = open(path, encoding="utf-8", errors="ignore")
        except OSError:
            continue
        with fh:
            for line in fh:
                if '"usage.record"' not in line:
                    continue
                try:
                    rec = json.loads(line)
                except ValueError:
                    continue
                if rec.get("type") != "usage.record":
                    continue
                usage = rec.get("usage") or {}
                inp = usage.get("inputOther") or 0
                out = usage.get("output") or 0
                cr = usage.get("inputCacheRead") or 0
                cw = usage.get("inputCacheCreation") or 0
                key = (session, agent, rec.get("time"), rec.get("model"))
                if key in seen or inp + out + cr + cw == 0:
                    continue
                seen.add(key)
                ts = _local_parts_ms(rec.get("time"))
                if ts is None:
                    continue
                hour, date = ts
                rows.append(
                    Row(
                        hour=hour,
                        date=date,
                        tool="kimi",
                        model=kimi_model(rec.get("model") or ""),
                        provider="unknown",
                        agent=agent,
                        project=workdirs.get(session, "unknown"),
                        session=session,
                        input=inp,
                        output=out,
                        cache_create=cw,
                        cache_read=cr,
                    )
                )
    return rows


# --------------------------------------------------------------------------- #
# Devin CLI — наследник Windsurf
# --------------------------------------------------------------------------- #

# Devin CLI — тот же вендор и тот же биллинг, что у Windsurf, но статистику он
# пишет в открытую SQLite (в отличие от зашифрованных protobuf у Windsurf IDE).
# Имя модели хранится вместе с уровнем ризонинга (claude-opus-5-xhigh — это
# «Claude Opus 5 XHigh»), а ставка за токен от ризонинга не зависит, поэтому
# суффикс снимается до поиска цены.
_EFFORT_SUFFIX = re.compile(r"-(?:minimal|low|medium|high|xhigh|max|slow)$")

# Сырое имя (уже без уровня) -> каноническое, у которого есть ставка.
# Незнакомое имя остаётся как есть и уходит в «без прайсинга».
DEVIN_MODELS = {
    "claude-opus-5": "claude-opus-5",
    "claude-opus-5-5": "claude-opus-5-5",
}


def devin_model(name: str) -> str:
    """claude-opus-5-xhigh -> claude-opus-5: уровень ризонинга на ставку не влияет."""
    n = _EFFORT_SUFFIX.sub("", (name or "").strip().lower())
    return DEVIN_MODELS.get(n, n or "unknown")


def _devin_usage(meta_raw) -> tuple[int, int, int] | None:
    """(input, output, cached_input) из sessions.metadata; None — статистики нет."""
    if not meta_raw:
        return None
    try:
        meta = json.loads(meta_raw)
    except (TypeError, ValueError):
        return None
    usage: dict[str, int] = {}
    for dim in meta.get("response_dimensions") or ():
        if not isinstance(dim, dict):
            continue
        cum = (dim.get("kind") or {}).get("CumulativeMetric")
        if isinstance(cum, dict) and dim.get("uid"):
            usage[str(dim["uid"])] = int(cum.get("value") or 0)
    if not any(usage.get(k) for k in ("input_tokens", "output_tokens", "cached_input_tokens")):
        return None
    return (
        usage.get("input_tokens", 0),
        usage.get("output_tokens", 0),
        usage.get("cached_input_tokens", 0),
    )


def _devin_transcript_usage(root: Path) -> dict[str, tuple[int, int, int]]:
    """
    session_id -> (input, output, cached) из transcripts/<session>.json:final_metrics.

    С версии CLI от октября 2026 в sessions.metadata больше нет
    response_dimensions: там остались только total_credit_cost/total_acu_cost, и оба
    нулевые. Статистика токенов переехала в транскрипт сессии, и там она тоже
    кумулятивна на сессию (total_steps рядом).

    total_prompt_tokens ВКЛЮЧАЕТ кэш: prompt ≈ cached × 1.08, тогда как в старой
    записи БД кэш лежал отдельно и был вдесятеро больше входа. Поэтому вход —
    это prompt - cached, иначе кэш посчитается дважды.
    """
    out: dict[str, tuple[int, int, int]] = {}
    if not root.is_dir():
        return out
    for name in glob.glob(str(root / "*.json")):
        try:
            data = json.loads(Path(name).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        metrics = data.get("final_metrics") if isinstance(data, dict) else None
        if not isinstance(metrics, dict):
            continue
        prompt = int(metrics.get("total_prompt_tokens") or 0)
        output = int(metrics.get("total_completion_tokens") or 0)
        cached = int(metrics.get("total_cached_tokens") or 0)
        if not (prompt or output):
            continue  # сессия ещё открыта — счётчики не заполнены
        fresh = prompt - cached if prompt >= cached else prompt
        out[str(data.get("session_id") or Path(name).stem)] = (fresh, output, cached)
    return out


def parse_devin(path: str = "") -> list[Row]:
    """
    Расход Devin CLI: <appdata>/Devin/cli/sessions.db (SQLite, только чтение).

    Ловушка 10: статистика КУМУЛЯТИВНА на сессию, поэтому берётся снимок целиком —
    одна запись на сессию; складывать снимки нельзя, расход задвоится. Источника
    два: sessions.metadata.response_dimensions (старый формат, до 10.2026) и
    transcripts/<session>.json:final_metrics (новый, см. _devin_transcript_usage).
    Сначала берётся БД, транскрипт — только если счётчиков в metadata нет.

    Ловушка 11: input НЕ включает cached_input_tokens (иначе кэша не могло бы быть
    в 14 раз больше входа) — кэш не вычитается, он и так отдельный компонент.
    Cache-write Devin не отдаёт вовсе, поэтому cache_create = 0.

    Час — по last_activity_at: у сессии, живущей неделю, created_at уезжает к её
    началу, а промежуточных снимков в базе нет.
    """
    db = path or str(DEVIN_DB)
    if not os.path.exists(db):
        return []
    transcripts = _devin_transcript_usage(Path(db).parent / "transcripts")
    try:
        con = sqlite3.connect(f"file:{Path(db).as_posix()}?mode=ro", uri=True, timeout=30)
    except sqlite3.Error as exc:
        print(f"  devin: база недоступна ({exc})", file=sys.stderr)
        return []
    con.row_factory = sqlite3.Row

    rows: list[Row] = []
    try:
        for rec in con.execute(
            "SELECT id, working_directory, model, created_at, last_activity_at, metadata"
            " FROM sessions"
        ):
            usage = _devin_usage(rec["metadata"])
            if usage is None:
                usage = transcripts.get(rec["id"])
            if usage is None:
                continue
            inp, out, cached = usage
            ts = _local_parts_s(rec["last_activity_at"] or rec["created_at"])
            if ts is None:
                continue
            hour, date = ts
            rows.append(
                Row(
                    hour=hour,
                    date=date,
                    tool="devin",
                    model=devin_model(rec["model"]),
                    provider="unknown",
                    agent="main",
                    project=rec["working_directory"] or "unknown",
                    session=rec["id"],
                    input=inp,
                    output=out,
                    cache_create=0,
                    cache_read=cached,
                )
            )
    except sqlite3.Error as exc:
        print(f"  devin: ошибка чтения базы ({exc})", file=sys.stderr)
    finally:
        con.close()
    return rows


# --------------------------------------------------------------------------- #
# ZCode
# --------------------------------------------------------------------------- #


def parse_zcode(path: str = "") -> list[Row]:
    """
    Расход ZCode: ~/.zcode/cli/db/db.sqlite (SQLite, только чтение), model_usage.

    Ловушка 18: input_tokens ВКЛЮЧАЕТ обе части кэша — и cache_read, и
    cache_creation, — поэтому свежий вход добывается вычитанием, иначе кэш
    посчитается дважды. reasoning_tokens уже входит в output_tokens, прибавлять
    его нельзя. started_at — epoch-миллисекунды, а model_id пишется в верхнем
    регистре («GLM-5.3»), тогда как ставки в rates.json лежат под нижним.
    """
    db = path or str(ZCODE_DB)
    if not os.path.exists(db):
        return []
    try:
        con = sqlite3.connect(f"file:{Path(db).as_posix()}?mode=ro", uri=True, timeout=30)
    except sqlite3.Error as exc:
        print(f"  zcode: база недоступна ({exc})", file=sys.stderr)
        return []
    con.row_factory = sqlite3.Row

    rows: list[Row] = []
    try:
        # Старые базы ZCode могли не иметь provider_id. Не теряем весь источник:
        # такие строки остаются фильтруемыми как «Не указан в логе».
        columns = {row[1] for row in con.execute("PRAGMA table_info(model_usage)")}
        provider_col = "m.provider_id" if "provider_id" in columns else "'unknown'"
        for rec in con.execute(
            "SELECT m.started_at, m.session_id, m.model_id, m.agent, m.input_tokens,"
            " m.output_tokens, m.cache_creation_input_tokens, m.cache_read_input_tokens,"
            f" {provider_col} AS provider_id, s.directory"
            " FROM model_usage m LEFT JOIN session s ON s.id = m.session_id"
        ):
            ts = _local_parts_ms(rec["started_at"])
            if ts is None:
                continue
            inp = int(rec["input_tokens"] or 0)
            out = int(rec["output_tokens"] or 0)
            cc = int(rec["cache_creation_input_tokens"] or 0)
            cr = int(rec["cache_read_input_tokens"] or 0)
            fresh = max(inp - cc - cr, 0)
            if not (fresh or out or cc or cr):
                continue
            hour, date = ts
            rows.append(
                Row(
                    hour=hour,
                    date=date,
                    tool="zcode",
                    model=(rec["model_id"] or "unknown").strip().lower(),
                    provider=(rec["provider_id"] or "unknown").strip(),
                    agent=rec["agent"] or "main",
                    project=rec["directory"] or "unknown",
                    session=rec["session_id"] or "",
                    input=fresh,
                    output=out,
                    cache_create=cc,
                    cache_read=cr,
                )
            )
    except sqlite3.Error as exc:
        print(f"  zcode: ошибка чтения базы ({exc})", file=sys.stderr)
    finally:
        con.close()
    return rows


# --------------------------------------------------------------------------- #
# DeepSeek Harness (DSH)
# --------------------------------------------------------------------------- #


# Yandex Cloud отдаёт модели полным URI: gpt://<folder>/<model>/<version>.
# Для отчёта это обычная модель, поэтому URI разворачивается до имени модели —
# иначе `gpt://b1g8…/deepseek-v4.1-flash/latest` не находит ставку и его объём
# уезжает в «без прайсинга» (на 10.11.2026 это 221 млн токенов).
_DSH_YANDEX_URI = re.compile(r"^gpt://[^/]+/([^/]+)(?:/.*)?$")


def dsh_model(name: str) -> str:
    """Нормализовать имя модели DSH: Yandex-URI -> имя модели."""
    n = (name or "").strip()
    m = _DSH_YANDEX_URI.match(n)
    return m.group(1) if m else (n or "unknown")


def _dsh_header(rec: dict) -> tuple[str, str, int]:
    """Заголовок сессии DSH -> (id, cwd, delegationDepth).

    В обеих схемах (v3 и v4) поля лежат на верхнем уровне записи `session`,
    а не в `data` — в отличие от остальных записей лога.
    """
    return (
        rec.get("id") or "",
        rec.get("cwd") or "unknown",
        int(rec.get("delegationDepth") or 0),
    )


def parse_dsh(root: str = "") -> list[Row]:
    """
    Расход DeepSeek Harness: ~/.dsh/sessions/<проект>/<сессия>/session.v*.jsonl.zstd.

    Воркер получает КОРЕНЬ, а не отдельный файл: дедуп по id сообщения должен быть
    глобальным (ловушка 12). У сессии `b3b67b04` одновременно лежат session.v3
    (30.10) и session.v4 (08.11) с пересечением сообщений — пофайловый дедуп
    посчитал бы их дважды.

    Учёт ведётся по `assistant/message`: там `data.usage` с inputTokens,
    outputTokens, cacheReadTokens, cacheWriteTokens и `time` в epoch-мс.
    inputTokens НЕ включает кэш (ловушка 13), cache-write у DeepSeek всегда ноль.
    Субагенты — отдельные сессии (`origin: subagent`, `parentSession`), поэтому
    расход не задваивается; в измерении «агент» они помечены как `subagent`.
    """
    base = Path(root) if root else DSH_ROOT
    if base.is_dir():
        files = sorted(
            glob.glob(str(base / "**/session.v*.jsonl.zstd"), recursive=True)
            + glob.glob(str(base / "**/session.v*.jsonl"), recursive=True)
        )
    elif base.exists():
        files = [str(base)]
    else:
        return []

    # id сообщения -> (сумма токенов, всё остальное для Row). Берём максимум: при
    # миграции схемы копия в старом файле может быть неполной.
    best: dict[str, tuple] = {}
    for path in files:
        try:
            if path.endswith((".zstd", ".zst")):
                try:
                    from compression import zstd  # stdlib только с Python 3.14
                except ImportError:
                    return []
                fh = zstd.open(path, "rt", encoding="utf-8", errors="ignore")
            else:
                fh = open(path, errors="ignore")
        except (OSError, ValueError):
            continue

        session, cwd, depth = "", "unknown", 0
        head_left = 8  # заголовок — первая содержательная запись файла
        with fh:
            for line in fh:
                if head_left:
                    head_left -= 1
                    if '"session"' in line:
                        try:
                            rec = json.loads(line)
                        except ValueError:
                            continue
                        if rec.get("type") == "session":
                            session, cwd, depth = _dsh_header(rec)
                            head_left = 0
                            continue
                # единственные записи с расходом; отсекаем тяжёлые request/header
                if '"assistant/message"' not in line:
                    continue
                try:
                    rec = json.loads(line)
                except ValueError:
                    continue
                data = rec.get("data") or {}
                usage = data.get("usage")
                if not isinstance(usage, dict):
                    continue
                ts = _local_parts_ms(rec.get("time"))
                if ts is None:
                    continue
                inp = int(usage.get("inputTokens") or 0)
                out = int(usage.get("outputTokens") or 0)
                cr = int(usage.get("cacheReadTokens") or 0)
                cw = int(usage.get("cacheWriteTokens") or 0)
                if not (inp or out or cr or cw):
                    continue
                msg = data.get("message") or {}
                mid = msg.get("id") or f"{path}:{rec.get('seq')}"
                total = inp + out + cr + cw
                prev = best.get(mid)
                if prev is not None and prev[0] >= total:
                    continue
                model = dsh_model((msg.get("source") or {}).get("model") or "unknown")
                best[mid] = (total, ts, model, cwd, depth, session, inp, out, cw, cr)

    rows: list[Row] = []
    for total, ts, model, cwd, depth, session, inp, out, cw, cr in best.values():
        hour, date = ts
        rows.append(
            Row(
                hour=hour,
                date=date,
                tool="dsh",
                model=model,
                provider="unknown",
                agent="main" if depth == 0 else "subagent",
                project=cwd,
                session=session,
                input=inp,
                output=out,
                cache_create=cw,
                cache_read=cr,
            )
        )
    return rows


# --------------------------------------------------------------------------- #
# Qwen Code
# --------------------------------------------------------------------------- #

# Раскладка как у Claude Code: projects/<проект>/chats/<sessionId>.jsonl, а
# сабагенты — projects/<проект>/subagents/<sessionId>/agent-*.jsonl. Без
# рекурсивного glob теряются сабагенты (та же ловушка 3, что у Claude).
# Поля расхода — из Gemini-API, а не Anthropic/Codex:
#   promptTokenCount        вход ЦЕЛИКОМ, ВКЛЮЧАЯ кэш (ловушка 5 в их редакции);
#   cachedContentTokenCount закэшированная часть, подмножество promptTokenCount;
#   candidatesTokenCount    ответ без «мыслей»;
#   thoughtsTokenCount      «мысли» (reasoning) — тарифицируются как output.
# totalTokenCount = prompt + candidates, то есть мысли в нём НЕ учтены: поэтому
# сумму токенов собираем сами, а не берём готовую из лога.
_QWEN_VENDOR = re.compile(r"^qwen/", re.I)


def qwen_model(name: str) -> str:
    """Сырое имя модели Qwen Code -> каноническое: снимается вендорский путь."""
    return _QWEN_VENDOR.sub("", (name or "").strip()) or "unknown"


def parse_qwen(path: str) -> list[Row]:
    """
    Воркер для одного .jsonl Qwen Code.

    Расход лежит в записях `type: assistant` -> `usageMetadata`; в system-записях
    есть свои `uiEvent.*_token_count`, но это другая (дублирующая) бухгалтерия
    интерфейса — она не используется, иначе одна и та же генерация считалась бы
    дважды. Дедуп — по `uuid` записи (в логах он уникален), берётся максимум:
    стрим-записи того же ответа бывают частичными.
    """
    best: dict[str, tuple[int, Row]] = {}
    fallback_session = os.path.splitext(os.path.basename(path))[0]
    try:
        fh = open(path, errors="ignore")
    except OSError:
        return []

    with fh:
        for line in fh:
            if '"usageMetadata"' not in line:
                continue
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            if rec.get("type") != "assistant":
                continue
            usage = rec.get("usageMetadata")
            if not isinstance(usage, dict):
                continue

            parts = _local_parts(rec.get("timestamp") or "")
            if parts is None:
                continue
            hour, date = parts

            prompt = usage.get("promptTokenCount") or 0
            cached = usage.get("cachedContentTokenCount") or 0
            inp = max(prompt - cached, 0)
            out = (usage.get("candidatesTokenCount") or 0) + (usage.get("thoughtsTokenCount") or 0)
            total = inp + out + cached
            if total == 0:
                continue

            # сабагент: agentName есть только в файлах subagents/, как
            # attributionAgent у Claude (ловушка 3)
            agent = rec.get("agentName")
            if not agent:
                agent = "sidechain" if rec.get("isSidechain") else "main"

            row = Row(
                hour=hour,
                date=date,
                tool="qwen",
                model=qwen_model(rec.get("model")),
                provider="unknown",
                agent=agent,
                project=rec.get("cwd") or "unknown",
                session=rec.get("sessionId") or fallback_session,
                input=inp,
                output=out,
                cache_create=0,  # Qwen Code не сообщает запись кэша
                cache_read=cached,
            )

            key = rec.get("uuid") or ""
            prev = best.get(key)
            if prev is None or total > prev[0]:
                best[key] = (total, row)

    return [row for _, row in best.values()]


# --------------------------------------------------------------------------- #
# Antigravity (Google)
# --------------------------------------------------------------------------- #

# Транскрипт каскада: brain/<cascade>/.system_generated/logs/transcript.jsonl.
# Рядом лежат transcript_full.jsonl (те же записи без обрезки полей) и
# chunks/transcript/*.jsonl (тот же файл, порезанный по 100 КБ) — три копии
# одного потока.
_ANTIGRAVITY_URI = re.compile(r"^file://", re.I)
_ANTIGRAVITY_DRIVE = re.compile(r"^/[A-Za-z]:/")


def antigravity_model(name: str) -> str:
    """gemini-4-neon-xhigh -> gemini-4-neon: уровень ризонинга на ставку не влияет."""
    return _EFFORT_SUFFIX.sub("", (name or "").strip().lower()) or "unknown"


def _antigravity_uri_path(uri: str) -> str:
    """file:///c%3A/work/x -> c:/work/x. URI percent-encoded, иначе проект — весь URI."""
    path = _ANTIGRAVITY_URI.sub("", unquote(uri or ""))
    return path[1:] if _ANTIGRAVITY_DRIVE.match(path) else path


def _antigravity_cascades(db: Path) -> dict[str, tuple[str, str]]:
    """cascade_id -> (проект, агент) из conversation_summaries.db.

    База живая (Antigravity держит её открытой в WAL): обычный `mode=ro` требует
    доступа к -shm, а под песочницей только для чтения падает с «unable to open
    database file». Поэтому второй заход — `immutable=1`: он читает основную базу
    без WAL, зато работает всегда.
    """
    out: dict[str, tuple[str, str]] = {}
    if not db.exists():
        return out
    records = None
    for suffix in ("?mode=ro", "?mode=ro&immutable=1"):
        try:
            con = sqlite3.connect(f"file:{db.as_posix()}{suffix}", uri=True, timeout=30)
        except sqlite3.Error:
            continue
        try:
            records = con.execute(
                "SELECT conversation_id, workspace_uris, nesting_depth,"
                " parent_conversation_id FROM conversation_summaries"
            ).fetchall()
            break
        except sqlite3.Error:
            continue
        finally:
            con.close()
    if records is None:
        print("  antigravity: база проектов недоступна", file=sys.stderr)
        return out
    for cid, uris, depth, parent in records:
        try:
            first = (json.loads(uris or "[]") or [""])[0]
        except (TypeError, ValueError):
            first = ""
        project = _antigravity_uri_path(first) if isinstance(first, str) else ""
        # у подагента есть родительская беседа (или ненулевая глубина вложенности)
        agent = "subagent" if (parent or depth) else "main"
        out[str(cid)] = (project or "unknown", agent)
    return out


def _antigravity_logs(cascade_dir: Path) -> list[Path]:
    """Основной транскрипт; chunks — только если он ещё не слился в один файл."""
    logs = cascade_dir / ".system_generated/logs"
    main = logs / "transcript.jsonl"
    if main.exists():
        return [main]
    return [Path(p) for p in sorted(glob.glob(str(logs / "chunks/transcript/*.jsonl")))]


def parse_antigravity(root: str = "") -> list[Row]:
    """
    Расход Antigravity (Google): одна запись на вызов модели по всем каскадам.

    Ловушка 17: поток лежит ТРИЖДЫ — transcript.jsonl, transcript_full.jsonl и
    chunks/transcript/*.jsonl. Складывать их нельзя: расход задваивается ровно
    вдвое. Читается transcript.jsonl; chunks — запасной вариант на случай, если
    основной файл не успел слиться. Дедуп по (каскад, step_index) закрывает и
    пересечение, и повторный проход по chunks.

    Ловушка 18: у записи SYSTEM/CHECKPOINT (компакция беседы) поля model нет,
    хотя токены есть. Модель наследуется от каскада: беседа ходит в одну модель,
    а выбросить вызов компакции — занизить расход.

    Ловушка 19: workspace_uris — file-URI с percent-encoding (`%3A` вместо `:`),
    поэтому путь надо раскодировать, иначе «проектом» становится весь URI.

    Час — по created_at (UTC -> локальная TZ). Cache-write Antigravity не сообщает
    (0). Поле thinking идёт текстом, отдельного счётчика «мыслей» нет: они
    полагаются уже включёнными в output_tokens.
    """
    brain = Path(root) if root else ANTIGRAVITY_BRAIN
    if not brain.is_dir():
        return []
    cascades = _antigravity_cascades(brain.parent / "conversation_summaries.db")

    rows: list[Row] = []
    for cascade_dir in sorted(p for p in brain.iterdir() if p.is_dir()):
        cascade = cascade_dir.name
        project, agent = cascades.get(cascade, ("unknown", "main"))
        seen: set = set()
        model = ""
        for path in _antigravity_logs(cascade_dir):
            try:
                fh = open(path, encoding="utf-8", errors="replace")
            except OSError:
                continue
            with fh:
                for line in fh:
                    if '"input_tokens"' not in line:
                        continue
                    try:
                        rec = json.loads(line)
                    except ValueError:
                        continue
                    if not isinstance(rec, dict) or "input_tokens" not in rec:
                        continue
                    step = rec.get("step_index")
                    if step is not None:
                        if step in seen:
                            continue
                        seen.add(step)
                    model = rec.get("model") or model
                    parts = _local_parts(rec.get("created_at") or "")
                    if parts is None:
                        continue
                    hour, date = parts
                    rows.append(
                        Row(
                            hour=hour,
                            date=date,
                            tool="antigravity",
                            model=antigravity_model(model),
                            provider="unknown",
                            agent=agent,
                            project=project,
                            session=cascade,
                            input=rec.get("input_tokens") or 0,
                            output=rec.get("output_tokens") or 0,
                            cache_create=0,  # Antigravity не сообщает запись кэша
                            cache_read=rec.get("cache_read_tokens") or 0,
                        )
                    )
    return rows


# --------------------------------------------------------------------------- #
# Сбор
# --------------------------------------------------------------------------- #


def collect(
    since: str | None = None,
    until: str | None = None,
    tools: Iterable[str] = DEFAULT_TOOLS,
) -> list[Row]:
    """Собрать все записи за период. since/until — 'YYYY-MM-DD', границы включительно."""
    tools = set(tools)
    jobs: list[tuple] = []
    if "claude" in tools:
        jobs.append((parse_claude, glob.glob(CLAUDE_GLOB, recursive=True)))
    if "codex" in tools:
        # и свежие несжатые rollout-*.jsonl, и архив rollout-*.jsonl.zst на месте,
        # и отдельный корень archived_sessions/ (см. ловушку 15)
        files = list(
            dict.fromkeys(
                glob.glob(CODEX_GLOB, recursive=True)
                + glob.glob(CODEX_ARCHIVE_GLOB, recursive=True)
                + glob.glob(CODEX_ARCHIVED_GLOB, recursive=True)
            )
        )
        jobs.append((parse_codex, files))
    # opencode, Kimi и Devin — по одному «файлу» на источник: база, корень сессий,
    # база сессий CLI.
    if "opencode" in tools:
        jobs.append((parse_opencode, [str(OPENCODE_DB)]))
    if "kimi" in tools:
        # CLI и Kimi Desktop — РАЗНЫЕ хоумы (см. KIMI_ROOTS): один парсер на оба,
        # несуществующий корень просто вернёт пусто
        jobs.append((parse_kimi, [str(r) for r in KIMI_ROOTS]))
    if "devin" in tools:
        jobs.append((parse_devin, [str(DEVIN_DB)]))
    if "dsh" in tools:
        # один job на весь корень: дедуп по id сообщения обязан быть глобальным,
        # пофайловый не поймает сессию, лежащую в v3- и v4-файлах (ловушка 12)
        jobs.append((parse_dsh, [str(DSH_ROOT)]))
    if "qwen" in tools:
        # по файлу на сессию/сабагента — рекурсивный glob ради subagents/
        jobs.append((parse_qwen, glob.glob(QWEN_GLOB, recursive=True)))
    if "antigravity" in tools:
        # один job на весь корень: проект лежит не в транскрипте, а в
        # conversation_summaries.db рядом с brain/
        jobs.append((parse_antigravity, [str(ANTIGRAVITY_BRAIN)]))

    rows: list[Row] = []
    # ZCode мимо пула: это база (иногда несколько, см. ZCODE_HOME), а
    # sqlite-соединение через ProcessPoolExecutor не переживёт пикла.
    if "zcode" in tools:
        for db in zcode_databases():
            rows.extend(parse_zcode(str(db)))
    before_pool = len(rows)  # граница, за которой начинается вклад пула

    try:
        with ProcessPoolExecutor(max_workers=WORKERS) as pool:
            for fn, files in jobs:
                if not files:
                    continue
                for chunk in pool.map(fn, files, chunksize=20):
                    rows.extend(chunk)
    except RuntimeError:
        # collect() вызвали при импорте модуля (вне if __name__ == "__main__"):
        # на spawn-платформах пул стартовать нельзя. Считаем последовательно —
        # медленнее в разы, но результат идентичен. Пул мог успеть отдать часть
        # чанков — отбрасываем ровно их, по границе, а не по признаку инструмента.
        del rows[before_pool:]
        for fn, files in jobs:
            for path in files:
                rows.extend(fn(path))

    if since:
        rows = [r for r in rows if r.date >= since]
    if until:
        rows = [r for r in rows if r.date <= until]
    return rows


def normalize_date(value: str | None) -> str | None:
    """Принять и 20260801, и 2026-08-01."""
    if not value:
        return None
    v = value.strip()
    if len(v) == 8 and v.isdigit():
        return f"{v[:4]}-{v[4:6]}-{v[6:]}"
    return v


def _stats(rows: list[Row], elapsed: float) -> None:
    if not rows:
        print("Записей не найдено.")
        return

    print(f"записей: {len(rows):,}   время: {elapsed:.1f} с")
    print(f"токенов: {sum(r.total for r in rows):,}")
    print(f"период:  {min(r.date for r in rows)} .. {max(r.date for r in rows)}")

    for title, key in (
        ("инструмент", lambda r: r.tool),
        ("модель", lambda r: r.model),
        ("агент", lambda r: r.agent),
        ("проект", lambda r: os.path.basename(r.project.rstrip("/")) or r.project),
    ):
        counter: Counter[str] = Counter()
        for r in rows:
            counter[key(r)] += r.total
        print(f"\nпо {title}:")
        for name, value in counter.most_common(8):
            print(f"  {name[:44]:<44} {value:>18,}")


def main() -> None:
    ap = argparse.ArgumentParser(
        description="Сбор расхода токенов из логов Claude Code, Codex, opencode, "
        "Kimi Code, Devin CLI, ZCode, DeepSeek Harness, Qwen Code и Antigravity"
    )
    ap.add_argument("--since", help="дата начала, YYYY-MM-DD или YYYYMMDD")
    ap.add_argument("--until", help="дата конца, включительно")
    ap.add_argument("--tool", choices=list(DEFAULT_TOOLS), action="append", help="ограничить инструментом")
    ap.add_argument("--stats", action="store_true", help="показать сводку вместо JSON")
    ap.add_argument("--json", action="store_true", help="выгрузить записи в JSON")
    args = ap.parse_args()

    started = time.time()
    rows = collect(
        since=normalize_date(args.since),
        until=normalize_date(args.until),
        tools=args.tool or DEFAULT_TOOLS,
    )
    elapsed = time.time() - started

    if args.json:
        print(json.dumps([r._asdict() for r in rows], ensure_ascii=False))
    else:
        _stats(rows, elapsed)


if __name__ == "__main__":
    main()
