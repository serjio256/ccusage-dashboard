#!/usr/bin/env python3
"""
parse.py — быстрый сбор расхода токенов из локальных логов Claude Code, Codex,
opencode и Kimi Code.

Зачем не ccusage: он сканирует все логи целиком (~6 ГБ) независимо от --since —
49 с за два дня, больше двух минут за полный период. Этот парсер читает всю
историю Claude за ~1.3 с и Codex за ~1.7 с, поэтому кэш не нужен: пересчёт
с нуля дешевле чтения кэша. opencode и Kimi Code ccusage не знает вообще.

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
     usage.record на вызов модели.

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

HOME = Path.home()
CLAUDE_GLOB = str(HOME / ".claude/projects/**/*.jsonl")
CODEX_GLOB = str(HOME / ".codex/sessions/**/rollout-*.jsonl")
# opencode 1.x и 2.x делят одну базу; Kimi Code раскладывает сессии по каталогам.
OPENCODE_DB = HOME / ".local/share/opencode/opencode.db"
KIMI_ROOT = HOME / ".kimi-code/sessions"

DEFAULT_TOOLS = ("claude", "codex", "opencode", "kimi")

WORKERS = min(8, (os.cpu_count() or 4))


class Row(NamedTuple):
    """Одна запись расхода, уже приведённая к локальному времени."""

    hour: str  # "YYYY-MM-DDTHH" в локальной TZ
    date: str  # "YYYY-MM-DD" в локальной TZ
    tool: str  # claude | codex | opencode | kimi
    model: str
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
    Воркер для одного rollout-*.jsonl.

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
    session = os.path.splitext(os.path.basename(path))[0]
    cwd = "unknown"
    source: object = None
    originator: str | None = None
    model: str | None = None

    try:
        fh = open(path, errors="ignore")
    except OSError:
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
    "deepseek-v4.1-flash": "deepseek-v4.1-flash",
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


def kimi_model(name: str) -> str:
    """kimi-code/kimi-for-coding -> kimi-for-coding (ставка — в pricing.FALLBACK)."""
    return name.rsplit("/", 1)[-1] if "/" in name else (name or "unknown")


def parse_kimi(root: str = "") -> list[Row]:
    """
    Расход Kimi Code: <sessions>/<wd>/<sessionId>/agents/<агент>/wire.jsonl.

    Ловушка 9: расход лежит в записях usage.record — по одной на вызов модели, с
    полями inputOther (вход без кэша), output, inputCacheRead, inputCacheCreation.
    Модель указана там же, проект — только в session_index.jsonl рядом с sessions/.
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
        jobs.append((parse_codex, glob.glob(CODEX_GLOB, recursive=True)))
    # opencode и Kimi — по одному «файлу» на источник: база и корень сессий.
    if "opencode" in tools:
        jobs.append((parse_opencode, [str(OPENCODE_DB)]))
    if "kimi" in tools:
        jobs.append((parse_kimi, [str(KIMI_ROOT)]))

    rows: list[Row] = []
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
        # медленнее в разы, но результат идентичен.
        rows = []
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
        description="Сбор расхода токенов из логов Claude Code, Codex, opencode и Kimi Code"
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
