# -*- coding: utf-8 -*-
"""astrbot_plugin_heartbeat · 心跳 · 主动回复

到点先看睡眠联动总线，没睡着才唤醒 AI，由 AI 自己决定此刻要不要主动发一条。
想发就发，不想发就跳过。作者：夕小柠
"""
from __future__ import annotations

import asyncio
import difflib
import json
import os
import random
import sqlite3
import re
import time as _time
from dataclasses import dataclass, field, asdict
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple

from astrbot.api import logger, AstrBotConfig
from astrbot.api.event import filter, AstrMessageEvent, MessageChain
from astrbot.api.star import Context, Star, register

try:
    from astrbot.api.star import StarTools
    HAS_STARTOOLS = True
except ImportError:
    HAS_STARTOOLS = False

try:
    from astrbot.core.message.message_event_result import ResultContentType
    HAS_RESULT_CT = True
except ImportError:
    HAS_RESULT_CT = False

try:
    from astrbot.core.agent.message import (
        AssistantMessageSegment,
        UserMessageSegment,
        TextPart,
    )
    HAS_NEW_MESSAGE_API = True
except ImportError:
    HAS_NEW_MESSAGE_API = False

# 官方 Agent Pipeline（用于走合规的主动消息发送）
try:
    from astrbot.core.cron.events import CronMessageEvent
    from astrbot.core.astr_main_agent import build_main_agent, MainAgentBuildConfig
    from astrbot.core.provider.entities import ProviderRequest
    from astrbot.core.platform.message_session import MessageSession
    from astrbot.core.pipeline.context_utils import call_event_hook
    from astrbot.core.pipeline.context import PipelineContext
    from astrbot.core.pipeline.result_decorate.stage import ResultDecorateStage
    from astrbot.core.pipeline.respond.stage import RespondStage
    from astrbot.core.star.star_handler import EventType
    HAS_AGENT_PIPELINE = True
except ImportError:
    HAS_AGENT_PIPELINE = False

PLUGIN_ID = "heartbeat"
DEFAULT_SKIP = "[[SKIP]]"
DEFAULT_BUS_DIR = "/opt/astrbot/data/plugin_data/_companion_bus"
DEFAULT_BUS_FILE = "sleep_sense.json"
DEFAULT_ENHANCE_PROMPT = (
    "[心跳接话请求：你刚回复完她，过了一小会儿她还没回你。"
    "可以顺手再补一句、顺着刚才的话题追问一句，或分享一点你此刻的想法，像真人聊天一样自然。"
    "用你平时的口吻，简短、自然，不要提到这条提示。"
    "如果你觉得没必要补充，就只回复 {skip_token}，不要附带其它内容。如果要主动发消息，请在开头加〔发QQ〕或〔发微信〕选择平台；不加默认QQ。标签会被插件去掉，用户看不到。]"
)

DEFAULT_WAKE_PROMPTS_SILENCE = [
    (
        "现在是 {now}，你们已经 {time_since}没说话了。像平时一样自然地问一句"
        "她刚才在忙什么，或者分享一点你此刻想到的事；一两句话就好，不要质问，"
        "不要像查岗。如果不想打扰，就只回复 {skip_token}。"
    ),
    (
        "有一阵没听到她说话了。你可以轻轻找她一下，问问她刚在干嘛、"
        "有没有顾上休息；语气自然一点，别连续追问。不想发就回 {skip_token}。"
    ),
    (
        "距离上次聊天过去 {time_since}了。顺着你们上次的话题，或者关心一下"
        "她是不是在忙；不要提“多久没说话”，也别像查岗。"
    ),
    (
        "你忽然想起她，想跟她说句话。可以问问她刚才在忙什么，或者讲讲你这边"
        "的一点小事；短一点，别太刻意。"
    ),
]

DEFAULT_WAKE_PROMPTS_UNFINISHED = [
    (
        "上次你们的话还没接完。自然地把话头接回来，问问后来怎么样了；"
        "不要提“记录”“上次”这些词，也别连珠炮一样追问。"
    ),
    (
        "你想起刚才聊到一半的事，可以顺着问一句进展；"
        "如果她明显不想聊，就回 {skip_token}。"
    ),
    (
        "刚才她说到一半，你还惦记着。可以轻轻接一句，别重复她已经说过的话，"
        "也别追问太紧。"
    ),
]

DEFAULT_ROUTE_HINT = (
    "如果要主动发消息，请在开头加〔发QQ〕或〔发微信〕选择平台；"
    "不加默认发最近聊过的平台。标签会被插件去掉，用户看不到。"
)


DEFAULT_QQ_UMO = ""
DEFAULT_WECHAT_UMO = ""
ROUTE_TAG_RE = re.compile(
    r"^\s*[\[〔【(（]\s*(?:发|发送|send)\s*[:：]?\s*(QQ|qq|微信|wechat|wecom)\s*[\]〕】)）]\s*"
)


def _now(tz: Optional[str] = None) -> datetime:
    if tz:
        try:
            from zoneinfo import ZoneInfo
            return datetime.now(ZoneInfo(tz))
        except Exception:
            try:
                from backports.zoneinfo import ZoneInfo
                return datetime.now(ZoneInfo(tz))
            except Exception:
                pass
    return datetime.now()


def _parse_hhmm(s: str) -> Optional[Tuple[int, int]]:
    try:
        a, b = str(s).strip().split(":")
        h, m = int(a), int(b)
        if 0 <= h <= 23 and 0 <= m <= 59:
            return h, m
    except Exception:
        pass
    return None


def _in_quiet(now: datetime, quiet: str) -> bool:
    if not quiet:
        return False
    try:
        a, b = quiet.split("-")
        t1 = _parse_hhmm(a.strip())
        t2 = _parse_hhmm(b.strip())
        if not t1 or not t2:
            return False
        cur = now.hour * 60 + now.minute
        s = t1[0] * 60 + t1[1]
        e = t2[0] * 60 + t2[1]
        if s <= e:
            return s <= cur < e
        return cur >= s or cur < e
    except Exception:
        return False


def _fmt_delta(seconds: float) -> str:
    seconds = int(max(0, seconds))
    if seconds < 60:
        return f"{seconds} 秒"
    m = seconds // 60
    if m < 60:
        return f"{m} 分钟"
    h, m = divmod(m, 60)
    if h < 24:
        return f"{h} 小时 {m} 分钟" if m else f"{h} 小时"
    d, h = divmod(h, 24)
    return f"{d} 天 {h} 小时" if h else f"{d} 天"


def _clean_text(text: str) -> str:
    t = (text or "").strip()
    for p in ("[heartbeat 主动发起对话]", "[心跳主动发起对话]"):
        if t.startswith(p):
            t = t[len(p):].strip()
    return t


def _too_similar(a: str, b: str, threshold: float = 0.88) -> bool:
    """接话不要复用上一条助手回复。"""
    na = re.sub(r"\[\[.*?\]\]", "", str(a or ""), flags=re.S)
    nb = re.sub(r"\[\[.*?\]\]", "", str(b or ""), flags=re.S)
    na = re.sub(r"[\[［【〔][^\]］】〕]*[\]］】〕]", "", na)
    nb = re.sub(r"[\[［【〔][^\]］】〕]*[\]］】〕]", "", nb)
    na = re.sub(r"\s+", "", na)
    nb = re.sub(r"\s+", "", nb)
    if not na or not nb:
        return False
    if na == nb:
        return True
    if len(na) < 8 or len(nb) < 8:
        return False
    try:
        return difflib.SequenceMatcher(None, na, nb).ratio() >= threshold
    except Exception:
        return False


ALARM_RE = re.compile(
    r"[（(]\s*(\d+)\s*(分钟|小时|min|minute|minutes|hour|hours|h)\s*后"
    r"\s*(?:[:：]\s*(.*?))?\s*[）)]",
    re.IGNORECASE,
)

NEXT_RE = re.compile(
    r"[\[［【]{2}\s*(?:NEXT|下次)\s*[:：]\s*(\d{1,3})\s*(?:分钟|min|m)?\s*[\]］】]{2}",
    re.IGNORECASE,
)

UNFINISHED_RE = re.compile(
    r"(晚点|等下|等会|回头|稍后|明天再|下次再|待会|一会儿|等会儿|等我|再说|再聊)"
)

ZWSP = "\u200b"
REMINDER_TAG_RE = re.compile(
    r"[\[［【〔]{1,2}\s*提醒\s*[:：]\s*([^\]］】〕]*?)\s*[\]］】〕]{1,2}"
)
REMINDER_CANCEL_RE = re.compile(
    r"[\[［【〔]{1,2}\s*提醒取消\s*[:：]\s*([^\]］】〕]*?)\s*[\]］】〕]{1,2}"
)


def _period_hour(period: str, hour: int) -> int:
    period = period or ""
    if period == "晚上" and hour == 12:
        return 0
    if period in ("下午", "晚上", "傍晚") and hour < 12:
        return hour + 12
    if period == "中午" and hour < 11:
        return hour + 12
    if period in ("凌晨", "上午") and hour == 12:
        return 0
    return hour


def _parse_reminder_when(text: str, now: datetime) -> Optional[datetime]:
    """解析提醒时间：10分钟后 / 2小时后 / 明天下午3点 / 21:30 / 2026-11-18 15:00。"""
    s = str(text or "").strip()
    if not s:
        return None
    s = s.replace("今晚", "今天晚上").replace("明晚", "明天晚上").replace("明早", "明天早上")

    # 相对时间
    m = re.fullmatch(
        r"(\d+)\s*(分钟|分|min|minute|minutes|小时|钟头|hour|hours|h|天|day|days)"
        r"\s*(?:后|以后|之后)?",
        s,
        re.IGNORECASE,
    )
    if m:
        n = int(m.group(1))
        unit = (m.group(2) or "").lower()
        if unit in ("分钟", "分") or unit.startswith("min"):
            return now + timedelta(minutes=n)
        if unit in ("小时", "钟头") or unit.startswith("h") or unit.startswith("hour"):
            return now + timedelta(hours=n)
        return now + timedelta(days=n)
    if s in ("半小时后", "半个小时后", "半小时以后"):
        return now + timedelta(minutes=30)
    # 绝对日期
    for fmt in (
        "%Y-%m-%d %H:%M", "%Y/%m/%d %H:%M",
        "%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M:%S",
    ):
        try:
            dt = datetime.strptime(s, fmt)
            return dt.replace(tzinfo=now.tzinfo) if now.tzinfo else dt
        except ValueError:
            pass
    # 明天/后天 + 时段 + 点数
    m = re.fullmatch(
        r"(今天|明天|后天)?\s*(上午|下午|晚上|中午|凌晨|早上)?\s*"
        r"(\d{1,2})\s*[:点时]\s*(\d{0,2})\s*分?",
        s,
    )
    if m:
        day, period, hour_s, minute_s = m.groups()
        hour = int(hour_s)
        minute = int(minute_s or 0)
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            return None
        hour = _period_hour(period or "", hour)
        if not (0 <= hour <= 23):
            return None
        base = now
        if day == "明天":
            base = base + timedelta(days=1)
        elif day == "后天":
            base = base + timedelta(days=2)
        dt = base.replace(hour=hour, minute=minute, second=0, microsecond=0)
        if not day and dt <= now:
            dt += timedelta(days=1)
        return dt
    # 纯 HH:MM
    m = re.fullmatch(r"(\d{1,2})\s*[:：]\s*(\d{2})", s)
    if m:
        hour, minute = int(m.group(1)), int(m.group(2))
        if 0 <= hour <= 23 and 0 <= minute <= 59:
            dt = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
            if dt <= now:
                dt += timedelta(days=1)
            return dt
    if s in ("明天", "明天早上"):
        return (now + timedelta(days=1)).replace(hour=9, minute=0, second=0, microsecond=0)
    if s == "后天":
        return (now + timedelta(days=2)).replace(hour=9, minute=0, second=0, microsecond=0)
    return None


def _parse_reminder_repeat(when: str, extra: str, now: datetime,
                           default_times: int = 3):
    """返回 (首次时间, 重复秒数, 总次数)。重复秒数为 0 表示一次性。"""
    due = _parse_reminder_when(when, now)
    repeat_secs = 0
    m = re.fullmatch(
        r"每\s*(\d+)\s*(分钟|分|小时|钟头|min|minute|minutes|h|hour|hours)",
        str(when or "").strip(),
        re.IGNORECASE,
    )
    if m:
        n = int(m.group(1))
        unit = (m.group(2) or "").lower()
        repeat_secs = n * 60 if (unit in ("分钟", "分") or unit.startswith("min")) else n * 3600
        due = now + timedelta(seconds=repeat_secs)
    remaining = 1
    m2 = re.search(r"(\d+)\s*次", str(extra or ""))
    if m2:
        remaining = max(1, min(int(m2.group(1)), 99))
        if repeat_secs == 0 and due is not None and ("后" in str(when or "") or "以后" in str(when or "")):
            repeat_secs = max(60, int((due - now).total_seconds()))
    elif repeat_secs > 0:
        remaining = max(1, int(default_times or 3))
    if repeat_secs <= 0:
        remaining = 1
    elif remaining <= 1:
        repeat_secs = 0
    return due, repeat_secs, remaining


@dataclass
class SessionState:
    last_user_ts: float = 0.0
    next_wake_ts: float = 0.0
    last_proactive_ts: float = 0.0
    day_key: str = ""
    count_today: int = 0
    enhancement_chain_count: int = 0
    last_enhancement_ts: float = 0.0
    unanswered_count: int = 0
    paused: bool = False
    last_source: str = ""
    last_proactive_text: str = ""
    last_prompt_key: str = ""
    stats: dict = field(default_factory=dict)
    alarms: List[dict] = field(default_factory=list)
    reminders: List[dict] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "SessionState":
        d = d or {}
        return cls(
            last_user_ts=float(d.get("last_user_ts", 0) or 0),
            next_wake_ts=float(d.get("next_wake_ts", 0) or 0),
            last_proactive_ts=float(d.get("last_proactive_ts", 0) or 0),
            day_key=d.get("day_key", "") or "",
            count_today=int(d.get("count_today", 0) or 0),
            enhancement_chain_count=int(d.get("enhancement_chain_count", 0) or 0),
            last_enhancement_ts=float(d.get("last_enhancement_ts", 0) or 0),
            unanswered_count=int(d.get("unanswered_count", 0) or 0),
            paused=bool(d.get("paused", False)),
            last_source=str(d.get("last_source", "") or ""),
            last_proactive_text=str(d.get("last_proactive_text", "") or ""),
            last_prompt_key=str(d.get("last_prompt_key", "") or ""),
            stats=dict(d.get("stats") or {}),
            alarms=(d.get("alarms", []) or []),
            reminders=(d.get("reminders", []) or []),
        )


@register(
    "heartbeat",
    "夕小柠",
    "心跳 · 主动回复：到点先看睡眠联动总线，没睡着才唤醒 AI，由 AI 自己决定此刻要不要主动发一条消息；支持私聊接话、自定闹钟与轻提醒。",
    "1.6.0",
    "https://github.com/hex530/astrbot_plugin_heartbeat",
)
class Heartbeat(Star):

    def __init__(self, context: Context, config: AstrBotConfig):
        super().__init__(context)
        self.cfg: AstrBotConfig = config
        global DEFAULT_QQ_UMO, DEFAULT_WECHAT_UMO
        _qq_umo = str(self._cfg("basic_settings", "default_qq_umo", "") or "").strip()
        _wx_umo = str(self._cfg("basic_settings", "default_wechat_umo", "") or "").strip()
        if _qq_umo:
            DEFAULT_QQ_UMO = _qq_umo
        if _wx_umo:
            DEFAULT_WECHAT_UMO = _wx_umo
        self._stopped = False
        self._loop_task: Optional[asyncio.Task] = None
        self._states: Dict[str, SessionState] = {}
        self._agent_sent = False
        self._enhancement_tasks: Dict[str, asyncio.Task] = {}
        self._send_fail_until: Dict[str, float] = {}
        self._platform_last_state: Dict[str, str] = {}

        if HAS_STARTOOLS:
            try:
                self._data_dir = str(StarTools.get_data_dir() / "astrbot_plugin_heartbeat")
            except Exception:
                self._data_dir = os.path.join(os.getcwd(), "data", "plugin_data", "astrbot_plugin_heartbeat")
        else:
            self._data_dir = os.path.join(os.getcwd(), "data", "plugin_data", "astrbot_plugin_heartbeat")
        os.makedirs(self._data_dir, exist_ok=True)
        self._state_path = os.path.join(self._data_dir, "state.json")
        self._load_state()

    # ---------- 配置 ----------
    def _cfg(self, group: str, key: str, default=None):
        g = self.cfg.get(group)
        if not isinstance(g, dict):
            return default
        v = g.get(key, default)
        return default if v is None else v

    def _random_delay(self) -> float:
        lo = int(self._cfg("basic_settings", "idle_min_minutes", 45) or 0)
        hi = int(self._cfg("basic_settings", "idle_max_minutes", 0) or 0)
        lo = max(1, lo)
        if hi <= lo:
            minutes = lo
        else:
            minutes = random.randint(lo, hi)
        return minutes * 60.0

    @staticmethod
    def _bump(st: "SessionState", key: str, amount: int = 1) -> None:
        try:
            st.stats[key] = int(st.stats.get(key, 0) or 0) + amount
        except Exception:
            st.stats[key] = amount

    def _unanswered_multiplier(self, st: "SessionState") -> float:
        count = max(0, int(st.unanswered_count or 0))
        return min(3.0, 1.0 + 0.5 * count)

    def _candidate_source(self, st: "SessionState", last_user: str, last_ai: str, nowts: float):
        """返回 (来源, 原因, 基础分)；目前只做提醒/闹钟、未说完、太久没说话。"""
        text = f"{last_user or ''}\n{last_ai or ''}".strip()
        if text and UNFINISHED_RE.search(text):
            return "unfinished", "上次话题还没说完", 70
        idle = nowts - float(st.last_user_ts or 0) if st.last_user_ts else 0
        if idle > 0:
            return "silence", f"已经 {_fmt_delta(idle)}没说话", 30
        return "silence", "按节奏看看", 30

    def _prompt_pool(self, source: str) -> List[str]:
        """按来源取提示词池；列表为空时回退旧 wake_prompt，再回退内置。"""
        key = (
            "wake_prompts_unfinished"
            if source == "unfinished"
            else "wake_prompts_silence"
        )
        raw = self._cfg("proactive_settings", key, None)
        if isinstance(raw, str):
            raw = raw.splitlines()
        pool = [str(x).strip() for x in (raw or []) if str(x).strip()]
        if pool:
            return pool
        legacy = str(self._cfg("proactive_settings", "wake_prompt", "") or "").strip()
        if legacy:
            return [legacy]
        if source == "unfinished":
            return list(DEFAULT_WAKE_PROMPTS_UNFINISHED)
        return list(DEFAULT_WAKE_PROMPTS_SILENCE)

    @staticmethod
    def _choose_prompt(pool: List[str], st: "SessionState") -> str:
        if not pool:
            return ""
        if len(pool) == 1:
            return pool[0]
        candidates = [p for p in pool if p != st.last_prompt_key]
        if not candidates:
            candidates = list(pool)
        return random.choice(candidates)

    @staticmethod
    def _render_prompt(
        template: str,
        now: datetime,
        delta: float,
        last_user: str,
        last_ai: str,
        skip: str,
        reason: str,
    ) -> str:
        try:
            return template.format(
                now=now.strftime("%Y-%m-%d %H:%M"),
                time_since=_fmt_delta(delta),
                last_user=last_user or "（无）",
                last_ai=last_ai or "（无）",
                skip_token=skip,
                source_reason=reason,
            )
        except Exception:
            return template

    # ---------- 平台状态 ----------
    def _platform_health(self, only_if_problem: bool = False) -> str:
        """给模型看的平台状态；only_if_problem 时两边都正常就返回空。"""
        now = _time.time()
        parts = []
        bad = []
        for label, umo in (("QQ", DEFAULT_QQ_UMO), ("微信", DEFAULT_WECHAT_UMO)):
            state = "未知"
            try:
                pid = str(umo).split(":", 1)[0]
                inst = self.context.get_platform_inst(pid)
                st = getattr(inst, "status", None) if inst is not None else None
                val = str(getattr(st, "value", st or "")).lower()
                state = {
                    "running": "在线",
                    "error": "掉线",
                    "stopped": "掉线",
                    "pending": "待启动",
                }.get(val, "未知")
            except Exception:
                state = "未知"
            failed = self._send_fail_until.get(umo, 0) > now
            if failed:
                state += "（最近发送失败）"
            text = f"{label}{state}"
            parts.append(text)
            if state != "在线" or failed:
                bad.append(text)
        if only_if_problem and not bad:
            return ""
        return "；".join(parts)

    def _platform_online_check(self) -> bool:
        return bool(self._cfg("basic_settings", "platform_online_check", True))

    def _offline_retry_secs(self) -> float:
        minutes = int(self._cfg("basic_settings", "offline_retry_minutes", 5) or 5)
        return float(max(60, minutes * 60))

    def _umo_offline_state(self, umo: str) -> Optional[bool]:
        """单个会话的平台状态：True=掉线，False=在线，None=判断不了。"""
        try:
            if self._send_fail_until.get(str(umo), 0) > _time.time():
                return True
            pid = str(umo or "").split(":", 1)[0].strip()
            if not pid:
                return None
            inst = self.context.get_platform_inst(pid)
            if inst is None:
                return None
            status = getattr(inst, "status", None)
            val = str(getattr(status, "value", status or "")).strip().lower()
            if val == "running":
                return False
            if val in ("error", "stopped", "pending"):
                return True
        except Exception:
            return None
        return None

    def _all_targets_offline(self, umo: str) -> bool:
        """会话本身和可兜底平台是否全部确定掉线；判断不了的不算掉线。"""
        cands: List[str] = [umo]
        try:
            cands.extend(self._subscribed())
        except Exception:
            pass
        cands.extend((DEFAULT_QQ_UMO, DEFAULT_WECHAT_UMO))
        seen: List[str] = []
        for u in cands:
            if u and u not in seen:
                seen.append(u)
        states = [
            s for s in (self._umo_offline_state(u) for u in seen)
            if s is not None
        ]
        return bool(states) and all(states)

    def _platform_status(self, pid: str) -> str:
        try:
            inst = self.context.get_platform_inst(pid)
            if inst is None:
                return ""
            status = getattr(inst, "status", None)
            return str(getattr(status, "value", status or "")).strip().lower()
        except Exception:
            return ""

    def _tracked_platform_ids(self) -> List[str]:
        pids: List[str] = []
        cands = list(self._subscribed()) + list(self._states.keys()) + [
            DEFAULT_QQ_UMO,
            DEFAULT_WECHAT_UMO,
        ]
        for u in cands:
            pid = str(u or "").split(":", 1)[0].strip()
            if pid and pid not in pids:
                pids.append(pid)
        return pids

    def _refresh_platform_health(self) -> None:
        """平台从掉线恢复时清掉旧的失败标记，并让顺延的闹钟/提醒马上重试。"""
        now = _time.time()
        recovered: List[str] = []
        for pid in self._tracked_platform_ids():
            val = self._platform_status(pid)
            if not val:
                continue
            prev = self._platform_last_state.get(pid)
            self._platform_last_state[pid] = val
            if prev in ("error", "stopped", "pending") and val == "running":
                recovered.append(pid)
        if not recovered:
            return
        for umo in list(self._send_fail_until.keys()):
            pid = str(umo).split(":", 1)[0].strip()
            if pid in recovered:
                self._send_fail_until.pop(umo, None)
        for st in self._states.values():
            for a in st.alarms:
                if isinstance(a, dict) and int(a.get("attempts", 0) or 0) > 0:
                    if float(a.get("ts", 0) or 0) > now:
                        a["ts"] = now
            for r in st.reminders:
                if isinstance(r, dict) and int(r.get("offline_attempts", 0) or 0) > 0:
                    if float(r.get("due_ts", 0) or 0) > now:
                        r["due_ts"] = now
        self._save_state()
        logger.info(
            f"[heartbeat] 平台已恢复（{', '.join(recovered)}），恢复正常发送"
        )

    def _mark_send_fail(self, umo: str):
        try:
            self._send_fail_until[str(umo)] = _time.time() + 600
        except Exception:
            pass

    def _clear_send_fail(self, umo: str):
        try:
            self._send_fail_until.pop(str(umo), None)
        except Exception:
            pass

    def _other_target(self, failed_umo: str) -> str:
        """换一个订阅平台兜底，优先换平台、优先最近没失败的。"""
        try:
            subs = [u for u in self._subscribed() if u != failed_umo]
        except Exception:
            return ""
        if not subs:
            return ""
        pid = str(failed_umo).split(":", 1)[0].strip()
        cross = [u for u in subs if str(u).split(":", 1)[0].strip() != pid]
        subs = cross or subs
        now = _time.time()
        healthy = [u for u in subs if self._send_fail_until.get(u, 0) <= now]
        pool = healthy or subs

        def ts(u):
            st = self._states.get(u)
            return float(getattr(st, "last_user_ts", 0) or 0) if st else 0.0

        return max(pool, key=ts)

    async def _fallback_send(self, failed_umo: str, text: str) -> bool:
        """一个平台发不出去时，改发另一个订阅平台。"""
        self._mark_send_fail(failed_umo)
        alt = self._other_target(failed_umo)
        if not alt:
            return False
        try:
            for seg in self._segments(text):
                await self.context.send_message(alt, MessageChain().message(seg))
            self._clear_send_fail(alt)
            logger.info(f"[heartbeat] 发送失败，改发 {alt}: {text[:30]}")
            return True
        except Exception as e:
            self._mark_send_fail(alt)
            logger.error(f"[heartbeat] 改发也失败({alt}): {e}", exc_info=True)
            return False

    # ---------- 状态持久化 ----------
    def _load_state(self):
        try:
            if not os.path.exists(self._state_path):
                return
            with open(self._state_path, "r", encoding="utf-8") as f:
                raw = json.load(f)
            if isinstance(raw, dict):
                for umo, d in raw.items():
                    self._states[umo] = SessionState.from_dict(d)
        except Exception as e:
            logger.warning(f"[heartbeat] 读取状态失败: {e}")

    def _save_state(self):
        try:
            tmp = self._state_path + ".tmp"
            data = {umo: st.to_dict() for umo, st in self._states.items()}
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            os.replace(tmp, self._state_path)
        except Exception as e:
            logger.debug(f"[heartbeat] 保存状态失败: {e}")

    # ---------- 睡眠联动总线 ----------
    def _bus_path(self) -> str:
        bus_dir = str(self._cfg("proactive_settings", "bus_dir", DEFAULT_BUS_DIR) or DEFAULT_BUS_DIR)
        fname = str(self._cfg("proactive_settings", "sleep_bus_file", DEFAULT_BUS_FILE) or DEFAULT_BUS_FILE)
        return os.path.join(bus_dir, fname)

    def _is_asleep(self) -> Optional[bool]:
        """读睡眠总线：True=免打扰(睡着)，False=清醒，None=读不到/已过期"""
        try:
            p = self._bus_path()
            if not os.path.exists(p):
                return None
            with open(p, "r", encoding="utf-8") as f:
                data = json.load(f)
            exp = data.get("expires_at")
            if exp and _time.time() > float(exp):
                return None
            return bool(data.get("do_not_disturb", False))
        except Exception as e:
            logger.debug(f"[heartbeat] 读取睡眠总线失败: {e}")
            return None

    def _is_in_call(self) -> bool:
        """读通话宿主的 call_route.json：正在通话时不要发主动消息。"""
        try:
            path = str(
                self._cfg(
                    "proactive_settings",
                    "call_route_file",
                    "/opt/astrbot/napcat/config/qqvcb-host/call_route.json",
                )
                or ""
            )
            if not path or not os.path.exists(path):
                return False
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, dict) or not bool(data.get("active")):
                return False
            phase = str(data.get("phase") or "").strip().lower()
            if phase in ("ended", "error"):
                return False
            room = str(data.get("room_state") or "").strip().lower()
            if room in ("", "idle", "ended", "error"):
                return False
            updated = float(data.get("updated_at") or 0)
            if updated and _time.time() - updated > 3600:
                return False
            return True
        except Exception as e:
            logger.debug(f"[heartbeat] 读取通话状态失败: {e}")
            return False

    # ---------- 订阅 ----------
    def _mode(self) -> str:
        return str(self._cfg("basic_settings", "subscribe_mode", "manual") or "manual")

    def _subscribed(self) -> List[str]:
        if self._mode() == "auto":
            return list(self._states.keys())
        lst = self._cfg("basic_settings", "subscribed_users", []) or []
        if isinstance(lst, str):
            lst = [lst]
        return [x for x in lst if isinstance(x, str) and x]

    def _last_active_target(self, fallback: str) -> str:
        """最近聊过的平台：从订阅会话里取 last_user_ts 最大的那个。"""
        try:
            subs = self._subscribed()
        except Exception:
            return fallback
        if not subs:
            return fallback

        def ts(umo: str) -> float:
            st = self._states.get(umo)
            return float(getattr(st, "last_user_ts", 0) or 0) if st else 0.0

        best = max(subs, key=ts)
        return best if ts(best) > 0 else fallback

    def _is_subscribed(self, umo: str) -> bool:
        return umo in self._subscribed()

    def _set_subscribed(self, lst: List[str]):
        try:
            if not isinstance(self.cfg.get("basic_settings"), dict):
                self.cfg["basic_settings"] = {}
            self.cfg["basic_settings"]["subscribed_users"] = lst
            try:
                self.cfg.save_config()
            except Exception:
                pass
        except Exception as e:
            logger.warning(f"[heartbeat] 写入订阅列表失败: {e}")

    # ---------- 生命周期 ----------
    async def initialize(self):
        self._stopped = False
        self._loop_task = asyncio.create_task(self._loop())
        logger.info("[heartbeat] 调度器已启动")

    async def terminate(self):
        self._stopped = True
        if self._loop_task and not self._loop_task.done():
            self._loop_task.cancel()
            try:
                await self._loop_task
            except asyncio.CancelledError:
                pass
        for _t in list(self._enhancement_tasks.values()):
            if _t and not _t.done():
                _t.cancel()
        self._enhancement_tasks.clear()
        self._save_state()
        logger.info("[heartbeat] 已停止")

    # ---------- 调度 ----------
    async def _loop(self):
        try:
            while not self._stopped:
                interval = int(self._cfg("basic_settings", "check_interval", 60) or 60)
                await asyncio.sleep(max(10, interval))
                if self._stopped:
                    break
                try:
                    await self._tick()
                except Exception as e:
                    logger.error(f"[heartbeat] tick 出错: {e}", exc_info=True)
        except asyncio.CancelledError:
            pass
        finally:
            logger.info("[heartbeat] 调度器已退出")

    async def _tick(self):
        if self._stopped:
            return
        if not self.cfg.get("enable", True):
            return

        try:
            self._refresh_platform_health()
        except Exception as e:
            logger.debug(f"[heartbeat] 刷新平台状态失败: {e}")

        try:
            await self._check_alarms()
        except Exception as e:
            logger.error(f"[heartbeat] 闹钟检查出错: {e}", exc_info=True)

        try:
            await self._check_reminders()
        except Exception as e:
            logger.error(f"[heartbeat] 提醒检查出错: {e}", exc_info=True)

        tz = self._cfg("basic_settings", "timezone", "") or None
        now = _now(tz)
        nowts = now.timestamp()

        quiet = str(self._cfg("basic_settings", "quiet_hours", "") or "")
        if _in_quiet(now, quiet):
            return

        if bool(self._cfg("proactive_settings", "require_awake", True)):
            asleep = self._is_asleep()
            if asleep is True:
                logger.debug("[heartbeat] 睡眠总线显示免打扰，本轮整体跳过")
                return

        if bool(self._cfg("proactive_settings", "require_not_in_call", True)):
            if self._is_in_call():
                logger.debug("[heartbeat] 正在通话，本轮主动消息整体跳过")
                return

        changed = False
        ordered = sorted(
            self._subscribed(),
            key=lambda u: float(
                getattr(self._states.get(u), 'last_user_ts', 0) or 0
            ),
            reverse=True,
        )
        for umo in ordered:
            try:
                if ("Group" in umo or "group" in umo) and not bool(
                    self._cfg("proactive_settings", "group_proactive_enabled", False)
                ):
                    continue
                st = self._states.get(umo)
                if st is None:
                    st = SessionState(next_wake_ts=nowts + self._random_delay())
                    self._states[umo] = st
                    changed = True
                    continue
                if st.paused:
                    continue
                if st.next_wake_ts <= 0:
                    st.next_wake_ts = nowts + self._random_delay()
                    changed = True
                    continue
                if nowts < st.next_wake_ts:
                    continue
                before_proactive = st.last_proactive_ts
                await self._decide_and_send(umo, st, now, tz)
                sent = st.last_proactive_ts > before_proactive
                if st.paused:
                    st.next_wake_ts = 0
                elif st.next_wake_ts <= nowts + 60:
                    # 模型没有写 [[NEXT:...]] 时才用默认节奏；没回就自动降速
                    mult = self._unanswered_multiplier(st) if sent else 1.0
                    st.next_wake_ts = nowts + self._random_delay() * mult
                if sent:
                    # 两个平台共享一个主动节奏：任意一边发过，另一边也一起重置
                    for other in ordered:
                        if other == umo:
                            continue
                        ost = self._states.get(other)
                        if ost is not None:
                            ost.next_wake_ts = nowts + self._random_delay() * self._unanswered_multiplier(ost)
                changed = True
                break
            except Exception as e:
                logger.error(f"[heartbeat] 处理 {umo} 出错: {e}", exc_info=True)
        if changed:
            self._save_state()

    async def _decide_and_send(self, umo: str, st: SessionState, now: datetime, tz: Optional[str]):
        # 每日上限 / 共享预算
        day_key = now.strftime("%Y-%m-%d")
        if st.day_key != day_key:
            st.day_key = day_key
            st.count_today = 0
        # 平台全部掉线时不叫模型，避免白花额度；过一会儿再看
        if self._platform_online_check() and self._all_targets_offline(umo):
            nowts = now.timestamp()
            st.next_wake_ts = nowts + self._offline_retry_secs()
            self._bump(st, "platform_offline_skips")
            logger.info(
                f"[heartbeat] {umo} 平台全部掉线，本轮不唤醒，"
                f"{int(self._offline_retry_secs() // 60)} 分钟后再看"
            )
            return
        self._bump(st, "wake_attempts")
        max_day = int(self._cfg("proactive_settings", "max_per_day", 0) or 0)
        if max_day > 0 and st.count_today >= max_day:
            self._bump(st, "wake_skips")
            logger.debug(f"[heartbeat] {umo} 已达每日上限，跳过")
            return
        shared_limit = int(self._cfg("proactive_settings", "shared_daily_limit", 6) or 0)
        if shared_limit > 0:
            total_today = sum(
                int(s.count_today or 0)
                for s in self._states.values()
                if s.day_key == day_key
            )
            if total_today >= shared_limit:
                self._bump(st, "shared_budget_skips")
                logger.debug(f"[heartbeat] 今日共享预算已用完（{total_today}/{shared_limit}），跳过")
                return

        # 连续没回：暂停，等用户先说话
        max_unanswered = int(self._cfg("proactive_settings", "max_unanswered", 3) or 0)
        if max_unanswered > 0 and st.unanswered_count >= max_unanswered:
            st.paused = True
            self._bump(st, "paused_skips")
            logger.info(f"[heartbeat] {umo} 连续 {st.unanswered_count} 次未回，暂停主动消息")
            return

        # 组装唤醒提示
        delta = (now.timestamp() - st.last_user_ts) if st.last_user_ts > 0 else 0
        skip = str(self._cfg("proactive_settings", "skip_token", DEFAULT_SKIP) or DEFAULT_SKIP)
        last_user, last_ai = await self._last_messages(umo)
        source, reason, _score = self._candidate_source(
            st, last_user, last_ai, now.timestamp()
        )
        prev_source = st.last_source
        source_cooldown = int(
            self._cfg("proactive_settings", "same_source_cooldown_minutes", 120) or 0
        ) * 60
        if (
            source_cooldown > 0
            and prev_source == source
            and st.last_proactive_ts > 0
            and now.timestamp() - st.last_proactive_ts < source_cooldown
        ):
            self._bump(st, "source_cooldown_skips")
            logger.debug(f"[heartbeat] {umo} 来源 {source} 还在冷却，跳过")
            return

        pool = self._prompt_pool(source)
        chosen = self._choose_prompt(pool, st)
        if chosen:
            prompt = self._render_prompt(
                chosen, now, delta, last_user, last_ai, skip, reason
            )
        else:
            prompt = f"现在是 {now.strftime('%Y-%m-%d %H:%M')}，距离上次对话已经过去 {_fmt_delta(delta)}。此刻要不要主动给她发一条消息？想发就自然地说，不想发就只回复 {skip}。"
        if "发QQ" not in prompt and "发微信" not in prompt:
            prompt += f"\n\n{DEFAULT_ROUTE_HINT}"
        prompt += f"\n\n[主动来源] {reason}。如果此刻不想打扰她，就只回复 {skip}，不用勉强。"
        prompt += (
            "\n如果你希望下次晚点/早点再来找她，可以在回复最后写 "
            "[[NEXT:90]]（30-360 分钟）；不写就按默认节奏。"
        )
        self._bump(st, "source_" + source)
        health = self._platform_health(only_if_problem=True)
        if health:
            prompt += (f"\n\n[平台状态] {health}。优先发在线的一边；"
                       "如果一边掉线或最近发送失败，就改发另一边。")
            logger.debug(f"[heartbeat] 平台状态: {health}")

        logger.info(f"[heartbeat] 唤醒 {umo}（来源={source}），询问是否主动发消息")
        text, send_event, conv = await self._run_agent(umo, prompt, tz)
        text = _clean_text(text or "")
        if not text:
            self._bump(st, "wake_skips")
            logger.info(f"[heartbeat] {umo} 本轮无产出，跳过")
            return
        # 判断是否选择不发
        if skip and text.strip() == skip.strip():
            self._bump(st, "wake_skips")
            logger.info(f"[heartbeat] {umo} 选择本轮不打扰")
            return
        if skip and skip in text and len(text) <= len(skip) + 8:
            self._bump(st, "wake_skips")
            logger.info(f"[heartbeat] {umo} 选择本轮不打扰")
            return

        hist_body, _ = self._split_route_tag(text, umo)
        if st.last_proactive_text and _too_similar(hist_body, st.last_proactive_text, 0.75):
            self._bump(st, "duplicate_skips")
            logger.info(f"[heartbeat] {umo} 与上次主动内容太像，跳过")
            return

        sent = await self._send(umo, text, send_event)
        if not sent:
            self._bump(st, "send_failures")
            logger.warning(f"[heartbeat] {umo} 发送未确认成功，跳过记账")
            return
        st.count_today += 1
        st.last_proactive_ts = now.timestamp()
        st.last_source = source
        st.last_proactive_text = hist_body[:500]
        st.last_prompt_key = chosen
        st.unanswered_count += 1
        max_unanswered = int(self._cfg("proactive_settings", "max_unanswered", 3) or 0)
        if max_unanswered > 0 and st.unanswered_count >= max_unanswered:
            st.paused = True
            logger.info(f"[heartbeat] {umo} 连续 {st.unanswered_count} 次未回，之后暂停主动消息")
        self._bump(st, "wake_sent")
        route = ""
        if send_event is not None:
            route = str(send_event.get_extra("heartbeat_route_umo") or "")
        _tgt = self._flow_target(route) if route else None
        _plat = (_tgt[0] if _tgt else "") or ""
        if "wecom" in route or _plat == "wecom":
            label = "微信"
        elif _plat == "aiocqhttp" or "aiocqhttp" in route:
            label = "QQ"
        else:
            label = ""
        hist_text = (f"[主动→{label}] " if label else "[主动] ") + hist_body
        await self._save_history(umo, hist_text, conv, route or umo)
        logger.info(f"[heartbeat] 已主动发送给 {umo}: {text[:40]}")

    # ---------- 执行 Agent（合规路径） ----------
    async def _run_agent(self, umo: str, prompt: str, tz: Optional[str] = None):
        if not HAS_AGENT_PIPELINE:
            return await self._run_plain(umo, prompt)
        self._agent_sent = False
        try:
            session = MessageSession.from_str(umo)
            cron_event = CronMessageEvent(
                context=self.context,
                session=session,
                message=prompt,
                extras={
                    "heartbeat_proactive": True,
                    "internal_prompt": True,
                },
            )
            try:
                target_platform = self.context.get_platform_inst(
                    session.platform_id
                )
                if target_platform:
                    # 让主动回复走目标平台的完整链路（上下文/工具/画像）
                    cron_event.platform_meta = target_platform.meta()
            except Exception as exc:
                logger.debug(f"[heartbeat] 目标平台元信息设置失败: {exc}")
            astr_conf = self.context.get_config(umo=umo)
            # 主动事件继承当前会话用户的身份；是管理员就按管理员角色走，
            # 电话等只对主人开放的动作才会被插件放行。
            sender_id = str(getattr(session, "session_id", "") or "")
            if not sender_id:
                try:
                    sender_id = str(umo).rsplit(":", 1)[-1]
                except Exception:
                    sender_id = ""
            try:
                admins = {str(x) for x in ((astr_conf or {}).get("admins_id") or [])}
            except Exception:
                admins = set()
            if sender_id and sender_id in admins:
                try:
                    cron_event.role = "admin"
                except Exception:
                    pass
            ps = (astr_conf or {}).get("provider_settings", {}) or {}
            fields = getattr(MainAgentBuildConfig, "__dataclass_fields__", {})
            kwargs = {
                "tool_call_timeout": ps.get("tool_call_timeout", 120),
                "tool_schema_mode": ps.get("tool_schema_mode", "full"),
                "streaming_response": False,
                "sanitize_context_by_modalities": ps.get("sanitize_context_by_modalities", False),
                "context_limit_reached_strategy": ps.get("context_limit_reached_strategy", "truncate_by_turns"),
                "llm_compress_instruction": ps.get("llm_compress_instruction", ""),
                "llm_compress_provider_id": ps.get("llm_compress_provider_id", ""),
                "max_context_length": ps.get("max_context_length", -1),
                "dequeue_context_length": ps.get("dequeue_context_length", 1),
                "llm_safety_mode": False,
                "safety_mode_strategy": ps.get("safety_mode_strategy", "system_prompt"),
                "computer_use_runtime": ps.get("computer_use_runtime", "local"),
                "sandbox_cfg": ps.get("sandbox", {}),
                "provider_settings": ps,
                "timezone": (astr_conf or {}).get("timezone") or tz,
                "max_quoted_fallback_images": ps.get("max_quoted_fallback_images", 20),
            }
            if "llm_compress_keep_recent_ratio" in fields:
                kwargs["llm_compress_keep_recent_ratio"] = ps.get("llm_compress_keep_recent_ratio", 0.15)
            elif "llm_compress_keep_recent" in fields:
                kwargs["llm_compress_keep_recent"] = ps.get("llm_compress_keep_recent", 4)

            config = MainAgentBuildConfig(**{k: v for k, v in kwargs.items() if k in fields})

            fixed = str(self._cfg("advanced", "fixed_provider", "") or "")
            provider = self.context.get_provider_by_id(fixed) if fixed else None

            persona = str(self._cfg("advanced", "persona_override", "") or "").strip()
            req = None
            if persona:
                req = ProviderRequest()
                req.prompt = prompt
                req.system_prompt = persona

            result = await build_main_agent(
                event=cron_event,
                plugin_context=self.context,
                config=config,
                provider=provider,
                req=req,
                apply_reset=False,
            )
            if not result or not result.agent_runner:
                logger.warning(f"[heartbeat] build_main_agent 返回空: {umo}")
                return None, None, None

            if await call_event_hook(cron_event, EventType.OnLLMRequestEvent, result.provider_request):
                if result.reset_coro:
                    result.reset_coro.close()
                logger.debug(f"[heartbeat] OnLLMRequestEvent 终止本轮: {umo}")
                return None, None, None

            if result.reset_coro:
                await result.reset_coro

            runner = result.agent_runner
            async for _ in runner.step_until_done(30):
                pass
            resp = runner.get_final_llm_resp()
            if not resp or not resp.completion_text:
                return None, None, None
            self._agent_sent = bool(getattr(cron_event, "_has_send_oper", False))
            conv = getattr(result.provider_request, "conversation", None)
            return _clean_text(resp.completion_text), cron_event, conv
        except Exception as e:
            logger.error(f"[heartbeat] 执行 Agent 失败({umo}): {e}", exc_info=True)
            return None, None, None

    async def _run_plain(self, umo: str, prompt: str):
        """降级：框架过于老旧、没有 Agent Pipeline 时裸调模型"""
        try:
            fixed = str(self._cfg("advanced", "fixed_provider", "") or "")
            provider = self.context.get_provider_by_id(fixed) if fixed else None
            if not provider:
                provider = self.context.get_using_provider(umo=umo)
            if not provider:
                return None, None, None
            r = await provider.text_chat(prompt=prompt, session_id=None)
            txt = getattr(r, "completion_text", "") or ""
            return (_clean_text(txt) or None), None, None
        except Exception as e:
            logger.error(f"[heartbeat] 降级调用失败({umo}): {e}", exc_info=True)
            return None, None, None

    # ---------- 发送 ----------
    def _split_route_tag(self, text: str, umo: str) -> Tuple[str, str]:
        raw = str(text or "")
        match = ROUTE_TAG_RE.match(raw)
        tag = ""
        if match:
            tag = (match.group(1) or "").strip().lower()
            raw = raw[match.end():].lstrip()
        if tag == "qq":
            target = DEFAULT_QQ_UMO
        elif tag in ("微信", "wechat", "wecom"):
            target = DEFAULT_WECHAT_UMO
        else:
            target = self._last_active_target(umo)
        return raw, target or umo

    async def _send(self, umo: str, text: str, event: Optional[AstrMessageEvent] = None) -> bool:
        failed_target = umo
        try:
            route_umo = ""
            if event is not None:
                route_umo = str(event.get_extra("heartbeat_route_umo") or "")
            if route_umo:
                text = str(text or "").strip()
            else:
                text, route_umo = self._split_route_tag(text, umo)
            failed_target = route_umo or umo
            if event is not None and self._agent_sent:
                # Agent Pipeline 已经自己发出去了，不能再补发
                self._clear_send_fail(failed_target)
                return True
            skip = str(self._cfg("proactive_settings", "skip_token", DEFAULT_SKIP) or DEFAULT_SKIP)
            if skip and skip in str(text or ""):
                text = str(text or "").replace(skip, "").strip()
                if not text:
                    logger.info("[heartbeat] 跳过发送：只有 SKIP 标记")
                    return False
            # 发送前先检测：目标平台确定掉线就换在线的平台，避免白失败
            if self._platform_online_check() \
                    and self._umo_offline_state(failed_target) is True:
                alt = self._other_target(failed_target)
                if alt and self._umo_offline_state(alt) is not True:
                    logger.info(f"[heartbeat] {failed_target} 掉线，改发 {alt}: {text[:30]}")
                    for seg in self._segments(text):
                        await self.context.send_message(alt, MessageChain().message(seg))
                    self._clear_send_fail(alt)
                    return True
            if route_umo and route_umo != umo:
                for seg in self._segments(text):
                    await self.context.send_message(route_umo, MessageChain().message(seg))
                self._clear_send_fail(failed_target)
                logger.info(f"[heartbeat] 按标签改发 {route_umo}: {text[:30]}")
                return True
            if event is not None:
                if self._agent_sent:
                    self._clear_send_fail(failed_target)
                    return True
                result = event.plain_result(text)
                if HAS_RESULT_CT:
                    try:
                        result.set_result_content_type(ResultContentType.LLM_RESULT)
                    except Exception:
                        pass
                event.set_result(result)
                setattr(event, "__is_llm_reply", True)
                ok = await self._run_send_stages(event)
                if ok:
                    self._clear_send_fail(failed_target)
                    return True
                return await self._fallback_send(failed_target, text)
            for seg in self._segments(text):
                await self.context.send_message(umo, MessageChain().message(seg))
            self._clear_send_fail(failed_target)
            return True
        except Exception as e:
            logger.error(f"[heartbeat] 发送失败({failed_target}): {e}", exc_info=True)
            return await self._fallback_send(failed_target, text)

    async def _run_send_stages(self, event: AstrMessageEvent) -> bool:
        """复用框架的 ResultDecorateStage / RespondStage，保留正则分段、TTS 等行为"""
        plugin_manager = getattr(self.context, "_star_manager", None)
        if not plugin_manager:
            result = event.get_result()
            if result and result.chain:
                await event.send(result)
                event.clear_result()
                return True
            event.clear_result()
            return False

        pipe_ctx = PipelineContext(
            self.context.get_config(umo=event.unified_msg_origin),
            plugin_manager,
            event.get_platform_id(),
        )
        old_meta = event.platform_meta
        platform = self.context.get_platform_inst(event.get_platform_id())
        if platform:
            event.platform_meta = platform.meta()

        send_count = 0
        original_send = event.send

        async def tracked_send(*args, **kwargs):
            nonlocal send_count
            r = await original_send(*args, **kwargs)
            send_count += 1
            return r

        event.send = tracked_send
        try:
            for stage_cls in (ResultDecorateStage, RespondStage):
                stage = stage_cls()
                await stage.initialize(pipe_ctx)
                processed = stage.process(event)
                if hasattr(processed, "__aiter__"):
                    async for _ in processed:
                        pass
                else:
                    await processed
                if event.is_stopped():
                    break
            return send_count > 0
        except Exception as e:
            logger.error(f"[heartbeat] 发送阶段失败: {e}", exc_info=True)
            return False
        finally:
            event.send = original_send
            event.platform_meta = old_meta

    def _segments(self, text: str) -> List[str]:
        try:
            seg_config = (self.context.get_config() or {}).get("platform_settings", {}).get("segmented_reply", {})
            if not seg_config.get("enable", False):
                return [text]
            words_threshold = int(seg_config.get("words_count_threshold", 1000))
            pattern = seg_config.get("regex", r"[^。！？\n]+[。！？\n]?")
            if len(text) > words_threshold:
                return [text]
            segs = re.findall(pattern, text, re.DOTALL | re.MULTILINE)
            out = [s for s in (x.strip() for x in segs) if s]
            return out if out else [text]
        except Exception:
            return [text]

    # ---------- 历史 ----------
    def _platform_alias(self) -> Dict[str, str]:
        """平台 ID 到统一平台名的映射，格式如 机器人ID=aiocqhttp，逗号分隔。"""
        raw = str(self._cfg("basic_settings", "platform_alias", "") or "")
        out: Dict[str, str] = {}
        for chunk in re.split(r"[,，;；\s]+", raw):
            if "=" not in chunk:
                continue
            k, v = chunk.split("=", 1)
            if k.strip() and v.strip():
                out[k.strip()] = v.strip()
        return out

    def _flow_target(self, umo: str):
        """把 heartbeat 的 umo 映射成 bridge 统一流的平台/用户。"""
        try:
            parts = str(umo or "").split(":")
            if len(parts) < 2:
                return None
            pid = parts[0].strip()
            uid = parts[-1].strip()
            if "GroupMessage" in umo or "group" in umo.lower():
                return None
            platform = self._platform_alias().get(pid) or {
                "qq": "aiocqhttp",
                "wecom": "wecom", "douyin": "douyin",
                "webchat": "webchat", "bilibili": "bilibili",
            }.get(pid, pid)
            if not uid:
                return None
            return platform, uid
        except Exception:
            return None

    def _append_flow(self, target_umo: str, text: str):
        """主动发出的消息也写进统一流，别的平台才能接上这段。"""
        tgt = self._flow_target(target_umo)
        if not tgt:
            return
        platform, uid = tgt
        body = re.sub(r"^\s*\[主动[^\]]*\]\s*", "", str(text or "")).strip()
        if not body:
            return
        owner = "夕小柠"
        bridge_dir = "/AstrBot/data/plugin_data/astrbot_plugin_bridge"
        try:
            pcfg = json.load(open("/AstrBot/data/config/astrbot_plugin_platform_policy_config.json",
                                  encoding="utf-8-sig"))
            owner = str(pcfg.get("owner_unified_id") or owner)
            bridge_dir = str(pcfg.get("bridge_data_dir") or bridge_dir)
        except Exception:
            pass
        db_path = os.path.join(bridge_dir, "flow.db")
        if not os.path.isfile(db_path):
            return
        try:
            ts = int(_time.time())
            created = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            with sqlite3.connect(db_path, timeout=5) as conn:
                conn.execute(
                    "INSERT INTO unified_flow "
                    "(unified_uid, platform, user_id, role, content, ts, created_at) "
                    "VALUES (?, ?, ?, 'assistant', ?, ?, ?)",
                    (owner, platform, uid, body[:8000], ts, created))
                conn.execute(
                    "DELETE FROM unified_flow WHERE unified_uid=? AND id NOT IN ("
                    "SELECT id FROM unified_flow WHERE unified_uid=? "
                    "ORDER BY id DESC LIMIT 500)", (owner, owner))
                conn.commit()
        except Exception as e:
            logger.warning(f"[heartbeat] 写统一流失败: {e}")

    async def _save_history(self, umo: str, text: str, conversation=None,
                            target_umo=None, user_prompt="[心跳主动发起对话]"):
        try:
            conv_mgr = self.context.conversation_manager
            if conversation is None:
                cid = await conv_mgr.get_curr_conversation_id(umo)
                if not cid:
                    return
                conversation = await conv_mgr.get_conversation(umo, cid)
            if not conversation:
                return
            cid = getattr(conversation, "cid", None)
            if not cid:
                return
            user_prompt = str(user_prompt or "[心跳主动发起对话]")
            if HAS_NEW_MESSAGE_API:
                try:
                    um = UserMessageSegment(content=[TextPart(text=user_prompt)])
                    am = AssistantMessageSegment(content=[TextPart(text=text)])
                    await conv_mgr.add_message_pair(cid=cid, user_message=um, assistant_message=am)
                    return
                except Exception as e:
                    logger.debug(f"[heartbeat] add_message_pair(segment) 失败: {e}")
            await conv_mgr.add_message_pair(
                cid=cid,
                user_message={"role": "user", "content": user_prompt},
                assistant_message={"role": "assistant", "content": text},
            )
        except Exception as e:
            logger.warning(f"[heartbeat] 保存主动回复历史失败: {e}")
        try:
            self._append_flow(target_umo or umo, text)
        except Exception as e:
            logger.warning(f"[heartbeat] 主动消息写统一流失败: {e}")

    async def _last_messages(self, umo: str, depth: int = 3) -> Tuple[str, str]:
        """取最近的 user / assistant 消息，供唤醒提示使用"""
        last_user = ""
        last_ai = ""
        try:
            conv_mgr = self.context.conversation_manager
            cid = await conv_mgr.get_curr_conversation_id(umo)
            if not cid:
                return last_user, last_ai
            conversation = await conv_mgr.get_conversation(umo, cid)
            if not conversation or not conversation.history:
                return last_user, last_ai
            hist = conversation.history
            if isinstance(hist, str):
                hist = json.loads(hist)
            if not isinstance(hist, list):
                return last_user, last_ai
            for msg in reversed(hist):
                if not isinstance(msg, dict):
                    continue
                role = msg.get("role", "")
                content = msg.get("content", "")
                if isinstance(content, list):
                    content = " ".join(
                        p.get("text", "") for p in content
                        if isinstance(p, dict) and p.get("type") == "text"
                    )
                content = str(content)[:200]
                if role == "user" and not last_user and not content.startswith("[心跳"):
                    last_user = content
                elif role == "assistant" and not last_ai:
                    last_ai = content
                if last_user and last_ai:
                    break
        except Exception as e:
            logger.debug(f"[heartbeat] 取最近消息失败: {e}")
        return last_user, last_ai

    # ---------- 消息监听：记录沉寂起点 ----------
    @filter.event_message_type(filter.EventMessageType.ALL)
    async def _on_message(self, event: AstrMessageEvent):
        if self._stopped or not self.cfg.get("enable", True):
            return
        try:
            umo = event.unified_msg_origin
            if not umo:
                return
            if self._mode() != "auto" and umo not in self._subscribed():
                return
            st = self._states.get(umo)
            if st is None:
                st = SessionState()
                self._states[umo] = st
            # 真实消息（非插件自己发起的）才刷新沉寂起点与接话链计数
            is_real = bool((event.message_str or "").strip()) and not event.get_extra("heartbeat_proactive")
            if is_real:
                old = self._enhancement_tasks.pop(umo, None)
                if old and not old.done():
                    old.cancel()
                st.enhancement_chain_count = 0
                tz = self._cfg("basic_settings", "timezone", "") or None
                nowts = _now(tz).timestamp()
                # 两个平台按“同一个人”算活跃：任意一边说话，两边一起重新计时
                targets = set(self._subscribed())
                targets.add(umo)
                for target in targets:
                    ust = self._states.get(target)
                    if ust is None:
                        ust = SessionState()
                        self._states[target] = ust
                    ust.last_user_ts = nowts
                    ust.next_wake_ts = nowts + self._random_delay()
                    ust.unanswered_count = 0
                    ust.paused = False
                    ust.last_source = ""
            self._save_state()
        except Exception as e:
            logger.debug(f"[heartbeat] 记录消息失败: {e}")

    # ---------- 私聊接话 ----------
    def _should_trigger_enhancement(self, umo: str) -> bool:
        try:
            if not self.cfg.get("enable", True):
                return False
            if not bool(self._cfg("enhancement", "enable_enhancement", False)):
                return False
            # 仅私聊生效，群聊不接话
            if "Group" in umo or "group" in umo:
                return False
            if self._mode() != "auto" and umo not in self._subscribed():
                return False
            if umo in self._enhancement_tasks and not self._enhancement_tasks[umo].done():
                return False
            st = self._states.get(umo)
            if st is None:
                return False
            base_prob = float(self._cfg("enhancement", "enhancement_probability", 25) or 0)
            decay_rate = float(self._cfg("enhancement", "enhancement_decay_rate", 0.1) or 0.1)
            effective = base_prob * (decay_rate ** st.enhancement_chain_count)
            roll = random.random() * 100
            triggered = roll < effective
            if triggered:
                logger.info(
                    f"[heartbeat] 接话触发: {umo} (概率={effective:.2f}%, chain={st.enhancement_chain_count}, roll={roll:.2f})"
                )
            return triggered
        except Exception as e:
            logger.debug(f"[heartbeat] 接话判断失败: {e}")
            return False

    def _schedule_enhancement(self, umo: str):
        lo = int(self._cfg("enhancement", "enhancement_min_delay", 120) or 0)
        hi = min(int(self._cfg("enhancement", "enhancement_max_delay", 600) or 0), 1800)
        if lo < 0:
            lo = 0
        delay = lo if hi <= lo else random.randint(lo, hi)
        logger.info(f"[heartbeat] 已排接话: {umo}, {delay} 秒后判断")
        st = self._states.get(umo)
        if st is not None:
            self._bump(st, "enhancement_scheduled")
        task = asyncio.create_task(self._delayed_enhancement(umo, delay))
        self._enhancement_tasks[umo] = task

    async def _delayed_enhancement(self, umo: str, delay: int):
        try:
            st = self._states.get(umo)
            if st is None:
                return
            trigger_ts = st.last_user_ts
            await asyncio.sleep(delay)
            st = self._states.get(umo)
            if st is None:
                return
            if st.last_user_ts > trigger_ts:
                logger.debug(f"[heartbeat] 接话取消: {umo} 用户在等待期间发了新消息")
                return
            if self._mode() != "auto" and umo not in self._subscribed():
                return
            tz = self._cfg("basic_settings", "timezone", "") or None
            now = _now(tz)
            quiet = str(self._cfg("basic_settings", "quiet_hours", "") or "")
            if _in_quiet(now, quiet):
                logger.debug(f"[heartbeat] 接话取消: {umo} 免打扰时段")
                return
            if bool(self._cfg("proactive_settings", "require_awake", True)):
                asleep = self._is_asleep()
                if asleep is True:
                    logger.debug(f"[heartbeat] 接话取消: {umo} 睡眠免打扰")
                    return
            if bool(self._cfg("proactive_settings", "require_not_in_call", True)):
                if self._is_in_call():
                    logger.debug(f"[heartbeat] 接话取消: {umo} 正在通话")
                    return
            if self._platform_online_check() and self._all_targets_offline(umo):
                logger.debug(f"[heartbeat] 接话取消: {umo} 平台全部掉线")
                return
            templates = self._cfg("enhancement", "enhancement_prompt_templates") or []
            if isinstance(templates, str):
                templates = [templates]
            templates = [t for t in templates if isinstance(t, str) and t.strip()]
            tmpl = random.choice(templates) if templates else DEFAULT_ENHANCE_PROMPT
            skip = str(self._cfg("proactive_settings", "skip_token", DEFAULT_SKIP) or DEFAULT_SKIP)
            delta = (now.timestamp() - st.last_user_ts) if st.last_user_ts > 0 else 0
            last_user, last_ai = await self._last_messages(umo)
            try:
                prompt = tmpl.format(
                    now=now.strftime("%Y-%m-%d %H:%M"),
                    time_since=_fmt_delta(delta),
                    time_since_last_chat=_fmt_delta(delta),
                    last_user=last_user or "（无）",
                    last_ai=last_ai or "（无）",
                    umo=umo,
                    skip_token=skip,
                )
            except Exception:
                prompt = tmpl
            health = self._platform_health(only_if_problem=True)
            if health:
                prompt += (f"\n\n[平台状态] {health}。优先发在线的一边；"
                           "如果一边掉线或最近发送失败，就改发另一边。")
                logger.debug(f"[heartbeat] 平台状态: {health}")
            logger.info(f"[heartbeat] 执行接话: {umo}")
            text, send_event, conv = await self._run_agent(umo, prompt, tz)
            text = _clean_text(text or "")
            if not text:
                return
            if skip and skip in text:
                text = text.replace(skip, "").strip()
                if not text:
                    logger.info(f"[heartbeat] {umo} 本轮不接话（SKIP）")
                    return
            if _too_similar(text, last_ai):
                logger.info(f"[heartbeat] 接话跳过：与上一条回复太像 {umo}")
                return
            sent = await self._send(umo, text, send_event)
            if not sent:
                logger.warning(f"[heartbeat] {umo} 接话发送未确认成功")
                return
            st.enhancement_chain_count += 1
            self._bump(st, "enhancement_sent")
            st.last_enhancement_ts = now.timestamp()
            route = str(send_event.get_extra("heartbeat_route_umo") or "") if send_event is not None else ""
            await self._save_history(umo, text, conv, route or umo)
            self._save_state()
            logger.info(f"[heartbeat] 已接话发送给 {umo}: {text[:40]}")
        except asyncio.CancelledError:
            logger.debug(f"[heartbeat] 接话任务被取消: {umo}")
        except Exception as e:
            logger.error(f"[heartbeat] 接话执行失败({umo}): {e}", exc_info=True)
        finally:
            self._enhancement_tasks.pop(umo, None)

    # ---------- 自定闹钟 ----------
    def _parse_alarms(self, event: AstrMessageEvent, _response):
        if not bool(self._cfg("alarm_settings", "enable_alarm", True)):
            return
        umo = event.unified_msg_origin
        if not umo or _response is None:
            return
        text = getattr(_response, "completion_text", None)
        if not text:
            return
        matches = list(ALARM_RE.finditer(text))
        if not matches:
            return
        nowts = _time.time()
        st = self._states.get(umo) or SessionState()
        self._states[umo] = st
        maxp = int(self._cfg("alarm_settings", "max_pending", 5) or 5)
        for m in matches:
            amount = int(m.group(1))
            unit = (m.group(2) or "").lower()
            note = re.sub(r"\s+", " ", (m.group(3) or "")).strip()[:200]
            secs = amount * 3600 if ("小" in unit or unit.startswith("h") or "hour" in unit) else amount * 60
            st.alarms.append({"ts": nowts + secs, "note": note})
            self._bump(st, "alarms_set")
        if maxp > 0 and len(st.alarms) > maxp:
            st.alarms = st.alarms[-maxp:]
        new_text = ALARM_RE.sub("", text)
        new_text = re.sub(r"[ \t]+\n", "\n", new_text)
        new_text = re.sub(r"\n{3,}", "\n\n", new_text).strip()
        try:
            _response.completion_text = new_text
        except Exception:
            pass
        self._save_state()
        logger.info(f"[heartbeat] 解析到 {len(matches)} 个自定闹钟 - {umo}")

    async def _check_alarms(self):
        nowts = _time.time()
        changed = False
        check_online = self._platform_online_check()
        retry_secs = self._offline_retry_secs()
        max_retries = max(
            0, int(self._cfg("basic_settings", "offline_max_retries", 12) or 0)
        )
        for umo in list(self._states.keys()):
            st = self._states.get(umo)
            if not st or not st.alarms:
                continue
            due = [a for a in st.alarms if float((a or {}).get("ts", 0) or 0) <= nowts]
            if not due:
                continue
            changed = True
            if check_online and self._all_targets_offline(umo):
                # 平台掉线：不叫模型，整批顺延重试，避免一直空耗额度
                kept = [
                    a for a in st.alarms
                    if float((a or {}).get("ts", 0) or 0) > nowts
                ]
                for a in due:
                    if not isinstance(a, dict):
                        continue
                    attempts = int(a.get("attempts", 0) or 0) + 1
                    a["attempts"] = attempts
                    if max_retries > 0 and attempts > max_retries:
                        self._bump(st, "alarm_offline_dropped")
                        logger.warning(f"[heartbeat] 平台一直掉线，放弃闹钟 {umo}")
                        continue
                    a["ts"] = nowts + retry_secs
                    kept.append(a)
                    self._bump(st, "alarm_offline_defer")
                    logger.info(
                        f"[heartbeat] 闹钟到点但平台掉线，"
                        f"{int(retry_secs // 60)} 分钟后重试 {umo}"
                    )
                st.alarms = kept
                continue
            st.alarms = [
                a for a in st.alarms
                if float((a or {}).get("ts", 0) or 0) > nowts
            ]
            due_alarms = [a for a in due if isinstance(a, dict)]
            if due_alarms:
                try:
                    await self._fire_alarms(umo, due_alarms)
                except Exception as e:
                    logger.error(f"[heartbeat] 闹钟触发失败 {umo}: {e}", exc_info=True)
        if changed:
            self._save_state()

    @staticmethod
    def _alarm_note(alarm: dict) -> str:
        note = str((alarm or {}).get("note") or "").strip()
        return re.sub(r"\s+", " ", note)[:200]

    def _build_alarm_prompt(self, alarms: List[dict]) -> str:
        default_base = (
            "这是你之前给自己定的一个闹钟，现在到点了。"
            "请就当时想提醒的事情，自然地给她发一条消息。"
        )
        base = str(self._cfg("alarm_settings", "alarm_prompt", "") or "").strip()
        if not base:
            base = default_base
        notes = [self._alarm_note(a) for a in alarms]
        notes = [n for n in notes if n]
        note_text = "\n".join(f"{i}. {n}" for i, n in enumerate(notes, 1))
        if len(alarms) <= 1:
            prompt = base
            note = notes[0] if notes else ""
            if note:
                if "{note}" in prompt:
                    prompt = prompt.replace("{note}", note)
                else:
                    prompt += f"\n\n当时记的备注：{note}"
            return prompt
        if not self._cfg("alarm_settings", "alarm_prompt", ""):
            base = "这是你之前给自己定的几个闹钟，现在都到点了。"
        prompt = base + f"\n\n这次一起到点的闹钟有 {len(alarms)} 个。"
        if note_text:
            prompt += f"\n各自记的事：\n{note_text}"
        else:
            prompt += "\n它们都没写具体备注，按你当时定闹钟的心情自然地提一句就好。"
        prompt += (
            "\n请把它们合成一条自然的消息，不要分条罗列，也不要提到“闹钟”“几个”"
            "这些词；只说你到点想跟她说的事。"
        )
        return prompt

    async def _fire_alarms(self, umo: str, alarms: List[dict]):
        if not alarms:
            return
        tz = self._cfg("basic_settings", "timezone", "") or None
        prompt = self._build_alarm_prompt(alarms)
        logger.info(f"[heartbeat] 闹钟到点（{len(alarms)} 个），唤醒 {umo}")
        text, send_event, conv = await self._run_agent(umo, prompt, tz)
        text = _clean_text(text or "")
        if not text:
            logger.info(f"[heartbeat] 闹钟唤醒 {umo} 无产出")
            return
        sent = await self._send(umo, text, send_event)
        if sent:
            nowts = _time.time()
            st = self._states.get(umo)
            if st is not None:
                self._bump(st, "alarms_fired", len(alarms))
                st.last_proactive_ts = nowts
            # 闹钟也算一次主动消息：把心跳的下次唤醒一起往后延，
            # 避免刚闹完又马上主动找她。
            for u in self._subscribed():
                s = self._states.get(u)
                if s is not None:
                    s.next_wake_ts = nowts + self._random_delay()
            route = str(send_event.get_extra("heartbeat_route_umo") or "") if send_event is not None else ""
            await self._save_history(umo, text, conv, route or umo)
            logger.info(
                f"[heartbeat] 闹钟消息已发送 {umo}（{len(alarms)} 个）: {text[:40]}"
            )

    # ---------- 轻提醒 ----------
    def _is_wecom_event(self, event) -> bool:
        try:
            name = str(event.get_platform_name() or "").lower()
            umo = str(event.unified_msg_origin or "").lower()
            return (
                "wecom" in name or "wechat" in name
                or umo.startswith("wecom:") or umo.startswith("wechat:")
            )
        except Exception:
            return False

    def _reminder_enabled(self) -> bool:
        return bool(self._cfg("reminder_settings", "enable_reminder", True))

    def _reminder_hint(self, reminder_on: bool = True, alarm_on: bool = True) -> str:
        tz = self._cfg("basic_settings", "timezone", "") or None
        now = _now(tz).strftime("%Y-%m-%d %H:%M")
        lines = [f"现在时间：{now}。"]
        if reminder_on:
            lines.extend([
                "当对方提到未来要做的事、约定、需要被提醒的事（例如“明天叫我起床”"
                "“10分钟后提醒我喝水”“记得后天交表”），你可以在回复末尾追加一个标签："
                "[[提醒:时间|内容]]。",
                "时间写法：10分钟后、2小时后、2026-11-18 15:00；"
                "重复提醒写 [[提醒:每30分钟|喝水|6次]]。",
                "要取消提醒时用 [[提醒取消:关键词]]。",
                "一条回复最多一个标签；标签发送前会被系统抹掉，对方看不到，"
                "不要解释标签，也不要提提醒这件事。",
                "只有确实需要提醒时才写；日常闲聊、已经说过的事不要重复写。",
            ])
        if alarm_on:
            lines.extend([
                "也可以给自己定闹钟：在回复里写（30分钟后）或（2小时后），"
                "到点你会被唤醒给她发消息。",
                "想记得到点要说什么，可以带备注：（30分钟后：提醒她吃药）。"
                "闹钟标记同样会被系统抹掉，用户看不到。",
                "不用频繁给自己定闹钟；只是普通聊天就不要写。",
            ])
        return "<heartbeat_instruction>\n" + "\n".join(lines) + "\n</heartbeat_instruction>"

    @filter.on_llm_request()
    async def inject_reminder_hint(self, event: AstrMessageEvent, req=None):
        try:
            if req is None:
                return
            if not self.cfg.get("enable", True):
                return
            if event.get_extra("heartbeat_proactive") or event.get_extra("internal_prompt"):
                return
            if event.get_extra("tool_relay_back"):
                return
            reminder_on = self._reminder_enabled()
            alarm_on = bool(self._cfg("alarm_settings", "enable_alarm", True))
            if not (reminder_on or alarm_on):
                return
            if bool(self._cfg("reminder_settings", "private_only", True)) \
                    and not event.is_private_chat():
                return
            if reminder_on and self._is_wecom_event(event) and not bool(
                self._cfg("reminder_settings", "handle_wecom", False)
            ):
                reminder_on = False
            if not (reminder_on or alarm_on):
                return
            if event.get_extra("heartbeat_reminder_hint_injected"):
                return
            event.set_extra("heartbeat_reminder_hint_injected", True)
            hint = self._reminder_hint(reminder_on, alarm_on)
            parts = getattr(req, "extra_user_content_parts", None)
            if HAS_NEW_MESSAGE_API and isinstance(parts, list):
                try:
                    part = TextPart(text=hint)
                    mark = getattr(part, "mark_as_temp", None)
                    if callable(mark):
                        part = mark() or part
                    parts.append(part)
                    return
                except Exception:
                    pass
            req.system_prompt = (req.system_prompt or "") + "\n\n" + hint
        except Exception as e:
            logger.debug(f"[heartbeat] 提醒提示注入失败: {e}")

    def _parse_reminders(self, event: AstrMessageEvent, _response):
        if _response is None or not self._reminder_enabled():
            return
        if not self.cfg.get("enable", True):
            return
        if bool(self._cfg("reminder_settings", "private_only", True)) \
                and not event.is_private_chat():
            return
        if self._is_wecom_event(event) and not bool(
            self._cfg("reminder_settings", "handle_wecom", False)
        ):
            return
        raw = getattr(_response, "completion_text", "") or ""
        if not raw or "提醒" not in raw:
            return
        umo = event.unified_msg_origin
        if not umo:
            return
        tz = self._cfg("basic_settings", "timezone", "") or None
        now = _now(tz)
        nowts = now.timestamp()
        st = self._states.get(umo) or SessionState()
        self._states[umo] = st
        changed = False

        for m in list(REMINDER_CANCEL_RE.finditer(raw)):
            keyword = (m.group(1) or "").strip()
            if not keyword:
                continue
            before = len(st.reminders)
            st.reminders = [
                r for r in st.reminders
                if keyword not in str(r.get("content", ""))
            ]
            removed = before - len(st.reminders)
            if removed:
                changed = True
            logger.info(f"[heartbeat] 取消提醒 {removed} 条 - {umo}: {keyword}")

        cleaned = REMINDER_CANCEL_RE.sub("", raw)
        default_times = int(
            self._cfg("reminder_settings", "default_repeat_times", 3) or 3
        )
        for m in list(REMINDER_TAG_RE.finditer(cleaned)):
            body = (m.group(1) or "").strip()
            if not body:
                continue
            parts = [p.strip() for p in re.split(r"[|｜]", body)]
            if len(parts) >= 2:
                when, content = parts[0], parts[1]
                extra = parts[2] if len(parts) > 2 else ""
            else:
                only = parts[0]
                if _parse_reminder_when(only, now) is not None or only.startswith("每"):
                    when, content, extra = only, "", ""
                else:
                    when, content, extra = "", only, ""
            due, repeat_secs, remaining = _parse_reminder_repeat(
                when, extra, now, default_times
            )
            if due is None:
                if not when:
                    delay = int(
                        self._cfg("reminder_settings", "default_delay_minutes", 10) or 10
                    )
                    due = now + timedelta(minutes=max(1, delay))
                else:
                    logger.info(f"[heartbeat] 提醒时间没看懂，已忽略 - {umo}: {when}")
                    continue
            if due <= now:
                logger.info(f"[heartbeat] 提醒时间已经过去，已忽略 - {umo}: {when}")
                continue
            content = (content or "提醒你一下").strip()[:200]
            st.reminders.append({
                "id": f"rem-{int(nowts)}-{random.randint(1000, 9999)}",
                "content": content,
                "due_ts": due.timestamp(),
                "created_ts": nowts,
                "repeat_secs": int(repeat_secs),
                "remaining": int(remaining),
                "attempts": 0,
                "source": (getattr(event, "message_str", "") or "")[:200],
            })
            self._bump(st, "reminders_set")
            changed = True
            logger.info(
                f"[heartbeat] 记下提醒 - {umo}: {content} @ "
                f"{due.strftime('%Y-%m-%d %H:%M')} 重复={repeat_secs}s x{remaining}"
            )

        cleaned = REMINDER_TAG_RE.sub("", cleaned)
        cleaned = re.sub(
            r"[\[［【〔]{1,2}\s*提醒(?:取消)?[^\]］】〕]*[\]］】〕]{1,2}?\s*$", "", cleaned
        ).strip()
        cleaned = re.sub(r"[ \t]+\n", "\n", cleaned)
        cleaned = re.sub(r"\n{3,}", "\n\n", cleaned).strip()
        if changed:
            maxp = int(self._cfg("reminder_settings", "max_pending", 20) or 20)
            if maxp > 0 and len(st.reminders) > maxp:
                st.reminders = sorted(
                    st.reminders,
                    key=lambda r: float(r.get("created_ts", 0) or 0),
                )[-maxp:]
            self._save_state()
        if cleaned != raw:
            try:
                _response.completion_text = cleaned or ZWSP
            except Exception:
                pass

    async def _check_reminders(self):
        if not self._reminder_enabled():
            return
        tz = self._cfg("basic_settings", "timezone", "") or None
        now = _now(tz)
        nowts = now.timestamp()
        changed = False
        for umo in list(self._states.keys()):
            st = self._states.get(umo)
            if not st or not st.reminders:
                continue
            due = [
                r for r in st.reminders
                if float((r or {}).get("due_ts", 0) or 0) <= nowts
            ]
            if not due:
                continue
            st.reminders = [
                r for r in st.reminders
                if float((r or {}).get("due_ts", 0) or 0) > nowts
            ]
            changed = True
            for r in due:
                try:
                    status = await self._fire_reminder(umo, r, tz)
                except Exception as e:
                    logger.error(
                        f"[heartbeat] 提醒触发失败 {umo}: {e}", exc_info=True
                    )
                    status = "failed"
                if status == "offline":
                    attempts = int(r.get("offline_attempts", 0) or 0) + 1
                    r["offline_attempts"] = attempts
                    max_offline = max(
                        0,
                        int(
                            self._cfg("basic_settings", "offline_max_retries", 12) or 0
                        ),
                    )
                    if max_offline > 0 and attempts > max_offline:
                        self._bump(st, "reminder_offline_dropped")
                        logger.warning(
                            f"[heartbeat] 平台一直掉线，放弃提醒 {umo}: "
                            f"{str(r.get('content', ''))[:30]}"
                        )
                    else:
                        r["due_ts"] = nowts + self._offline_retry_secs()
                        st.reminders.append(r)
                        self._bump(st, "reminder_offline_defer")
                        logger.info(
                            f"[heartbeat] 平台掉线，"
                            f"{int(self._offline_retry_secs() // 60)} 分钟后重试提醒 {umo}"
                        )
                    continue
                if status in ("sent", "skipped"):
                    repeat_secs = int(r.get("repeat_secs", 0) or 0)
                    remaining = int(r.get("remaining", 1) or 1)
                    if repeat_secs > 0 and remaining > 1:
                        r["remaining"] = remaining - 1
                        r["due_ts"] = nowts + repeat_secs
                        r["attempts"] = 0
                        st.reminders.append(r)
                    if status == "sent":
                        st.last_proactive_ts = nowts
                        self._bump(st, "reminders_fired")
                        for u in self._subscribed():
                            s = self._states.get(u)
                            if s is not None:
                                s.next_wake_ts = nowts + self._random_delay()
                        logger.info(
                            f"[heartbeat] 提醒已发送 {umo}: "
                            f"{str(r.get('content', ''))[:30]}"
                        )
                else:
                    attempts = int(r.get("attempts", 0) or 0) + 1
                    r["attempts"] = attempts
                    if attempts < 3:
                        r["due_ts"] = nowts + 300
                        st.reminders.append(r)
                        logger.warning(
                            f"[heartbeat] 提醒发送失败，5 分钟后重试 {umo}: "
                            f"{str(r.get('content', ''))[:30]}"
                        )
                    else:
                        logger.warning(
                            f"[heartbeat] 提醒连续失败，放弃 {umo}: "
                            f"{str(r.get('content', ''))[:30]}"
                        )
        if changed:
            self._save_state()

    async def _fire_reminder(self, umo: str, reminder: dict, tz: Optional[str]):
        if self._platform_online_check() and self._all_targets_offline(umo):
            logger.info(f"[heartbeat] 提醒到点但平台掉线，稍后重试 {umo}")
            return "offline"
        content = str(reminder.get("content") or "提醒你一下").strip()
        last_user, last_ai = await self._last_messages(umo)
        skip = str(
            self._cfg("proactive_settings", "skip_token", DEFAULT_SKIP) or DEFAULT_SKIP
        )
        now = _now(tz).strftime("%Y-%m-%d %H:%M")
        tmpl = str(
            self._cfg("reminder_settings", "reminder_prompt", "") or ""
        ).strip()
        if not tmpl:
            tmpl = (
                "这是你之前答应提醒她的事，现在到点了。\n"
                "提醒内容：{content}\n"
                "现在是 {now}。最近她说：{last_user}\n你上次说：{last_ai}\n"
                "请结合你们的聊天，用你平时的口吻自然地提醒她，一两句话即可；"
                "不要提“提醒”“系统”“标签”，不要说教。"
                "如果她已经在最近对话里做过或说过这件事，就只回复 {skip_token}。"
            )
        try:
            prompt = tmpl.format(
                content=content,
                now=now,
                last_user=last_user or "（无）",
                last_ai=last_ai or "（无）",
                skip_token=skip,
            )
        except Exception:
            prompt = tmpl
        logger.info(f"[heartbeat] 提醒到点 {umo}: {content}")
        text, send_event, conv = await self._run_agent(umo, prompt, tz)
        text = _clean_text(text or "")
        if not text:
            logger.info(f"[heartbeat] 提醒 {umo} 无产出")
            return "failed"
        if skip and (
            text.strip() == skip.strip()
            or (skip in text and len(text) <= len(skip) + 8)
        ):
            logger.info(f"[heartbeat] 提醒 {umo} 判断已经处理，跳过")
            return "skipped"
        sent = await self._send(umo, text, send_event)
        if not sent:
            logger.warning(f"[heartbeat] 提醒发送未确认成功 {umo}")
            return "failed"
        route = (
            str(send_event.get_extra("heartbeat_route_umo") or "")
            if send_event is not None else ""
        )
        await self._save_history(
            umo, text, conv, route or umo, user_prompt="[心跳提醒]"
        )
        logger.info(f"[heartbeat] 提醒消息已发送 {umo}: {text[:40]}")
        return "sent"

    def _parse_next(self, event: AstrMessageEvent, _response=None):
        """解析 [[NEXT:90]] / [[下次:90]]，由模型自己约下一次。"""
        if _response is None:
            return
        text = getattr(_response, "completion_text", None)
        if not text:
            return
        matches = list(NEXT_RE.finditer(text))
        if not matches:
            return
        umo = event.unified_msg_origin
        if not umo:
            return
        try:
            minutes = int(matches[-1].group(1) or 90)
        except Exception:
            minutes = 90
        minutes = max(30, min(360, minutes))
        st = self._states.get(umo) or SessionState()
        self._states[umo] = st
        st.next_wake_ts = _time.time() + minutes * 60
        self._bump(st, "next_set")
        cleaned = NEXT_RE.sub("", text)
        cleaned = re.sub(r"[ \t]+\n", "\n", cleaned)
        cleaned = re.sub(r"\n{3,}", "\n\n", cleaned).strip()
        try:
            _response.completion_text = cleaned
        except Exception:
            pass
        self._save_state()
        logger.info(f"[heartbeat] 模型自己约下次 {umo}: {minutes} 分钟后")

    @filter.on_llm_response(priority=95)
    async def _on_llm_response(self, event: AstrMessageEvent, _response=None):
        """AI 正常回复后：解析轻提醒、自定闹钟、下次时间和接话。"""
        try:
            if event.get_extra("heartbeat_proactive") and _response is not None:
                raw = getattr(_response, "completion_text", "") or ""
                cleaned, route = self._split_route_tag(
                    raw, event.unified_msg_origin
                )
                if route:
                    event.set_extra("heartbeat_route_umo", route)
                if cleaned != raw:
                    _response.completion_text = cleaned
                self._parse_next(event, _response)
                return
            if self._stopped or not self.cfg.get("enable", True):
                return
            self._parse_reminders(event, _response)
            self._parse_alarms(event, _response)
            self._parse_next(event, _response)
            if event.get_extra("heartbeat_proactive"):
                return
            umo = event.unified_msg_origin
            if not umo:
                return
            if self._should_trigger_enhancement(umo):
                self._schedule_enhancement(umo)
        except Exception as e:
            logger.debug(f"[heartbeat] 接话检查异常: {e}")

    # ---------- 命令 /heartbeat ----------
    @filter.command("heartbeat")
    async def _cmd(self, event: AstrMessageEvent):
        umo = event.unified_msg_origin
        raw = (event.message_str or "").strip()
        tokens = raw.replace("\u3000", " ").split()
        sub = tokens[1].lower() if len(tokens) > 1 else "status"

        if sub in ("on", "watch", "subscribe"):
            if self._mode() == "auto":
                yield event.plain_result("当前是自动订阅模式，只要说话就会纳入，无需手动开关。")
                return
            lst = list(self._subscribed())
            if umo not in lst:
                lst.append(umo)
                self._set_subscribed(lst)
            st = self._states.get(umo) or SessionState()
            st.next_wake_ts = _time.time() + self._random_delay()
            self._states[umo] = st
            self._save_state()
            yield event.plain_result("已订阅本会话，我会在合适的时候自己来找你。")
            return

        if sub in ("off", "unwatch", "unsubscribe"):
            lst = [x for x in self._subscribed() if x != umo]
            self._set_subscribed(lst)
            if umo in self._states:
                self._states[umo].next_wake_ts = 0
                self._states[umo].last_user_ts = 0
                self._save_state()
            yield event.plain_result("已取消订阅本会话，不会再主动打扰。")
            return

        if sub in ("统计", "stats"):
            keys = [
                "wake_attempts", "wake_sent", "wake_skips", "shared_budget_skips",
                "paused_skips", "source_cooldown_skips", "duplicate_skips",
                "platform_offline_skips", "alarm_offline_defer",
                "alarm_offline_dropped", "reminder_offline_defer",
                "reminder_offline_dropped",
                "next_set", "alarms_set", "alarms_fired", "reminders_set",
                "reminders_fired", "enhancement_scheduled", "enhancement_sent",
                "send_failures",
            ]
            totals = {key: 0 for key in keys}
            for state in self._states.values():
                for key in keys:
                    totals[key] += int((state.stats or {}).get(key, 0) or 0)
            lines = ["心跳统计（累计）："]
            for key in keys:
                lines.append(f"- {key}: {totals[key]}")
            st = self._states.get(umo)
            if st is not None:
                lines.append(
                    f"本会话：未回 {st.unanswered_count} 次，"
                    f"暂停={'是' if st.paused else '否'}，"
                    f"上次来源={st.last_source or '-'}"
                )
            yield event.plain_result("\n".join(lines))
            return

        if sub in ("提示词", "prompt", "prompts"):
            lines = ["心跳提示词（配置里可以直接改）："]

            def _show_pool(title: str, key: str, defaults: List[str]):
                raw = self._cfg("proactive_settings", key, None)
                if isinstance(raw, str):
                    raw = raw.splitlines()
                pool = [str(x).strip() for x in (raw or []) if str(x).strip()]
                if not pool:
                    pool = list(defaults)
                    note = "（配置为空，当前用内置默认）"
                else:
                    note = ""
                lines.append(f"\n【{title}】{note}")
                for i, p in enumerate(pool, 1):
                    lines.append(f"{i}. {p}")

            _show_pool(
                "太久没说话", "wake_prompts_silence",
                DEFAULT_WAKE_PROMPTS_SILENCE,
            )
            _show_pool(
                "未说完的话题", "wake_prompts_unfinished",
                DEFAULT_WAKE_PROMPTS_UNFINISHED,
            )
            silence_raw = self._cfg(
                "proactive_settings", "wake_prompts_silence", None
            )
            if isinstance(silence_raw, str):
                silence_raw = silence_raw.splitlines()
            silence_pool = [
                str(x).strip() for x in (silence_raw or []) if str(x).strip()
            ]
            legacy = str(
                self._cfg("proactive_settings", "wake_prompt", "") or ""
            ).strip()
            if legacy and legacy not in silence_pool:
                lines.append("\n【旧版兜底 wake_prompt】")
                lines.append(legacy)
            alarm = str(
                self._cfg("alarm_settings", "alarm_prompt", "") or ""
            ).strip()
            lines.append("\n【闹钟】")
            lines.append(
                alarm
                or "内置默认：这是你之前给自己定的一个闹钟，现在到点了。"
                "请就当时想提醒的事情，自然地给她发一条消息。"
            )
            lines.append("可用占位符：{note}（多个闹钟同时到点时会合并成一段备注）")
            reminder = str(
                self._cfg("reminder_settings", "reminder_prompt", "") or ""
            ).strip()
            lines.append("\n【提醒】")
            lines.append(
                reminder
                or "内置默认：结合最近聊天，用平时的口吻自然提醒她；"
                "不要提“提醒”“系统”“标签”。"
            )
            templates = self._cfg(
                "enhancement", "enhancement_prompt_templates"
            ) or []
            if isinstance(templates, str):
                templates = [templates]
            templates = [str(t).strip() for t in templates if str(t).strip()]
            lines.append("\n【接话】")
            if templates:
                for i, p in enumerate(templates, 1):
                    lines.append(f"{i}. {p}")
            else:
                lines.append(DEFAULT_ENHANCE_PROMPT)
            lines.append(
                "\n【代码自动追加】主动来源、[[NEXT:90]]、平台掉线提示，"
                "这些不用手写。"
            )
            lines.append(
                "【可用占位符】{now} {time_since} {last_user} {last_ai} "
                "{skip_token} {source_reason}"
            )
            yield event.plain_result("\n".join(lines))
            return

        # status
        asleep = self._is_asleep()
        sleep_txt = "未知" if asleep is None else ("免打扰中" if asleep else "清醒")
        subs = self._subscribed()
        lines = [
            f"心跳插件：{'开启' if self.cfg.get('enable', True) else '关闭'}",
            f"订阅模式：{self._mode()}，已订阅 {len(subs)} 个会话",
            f"睡眠总线：{sleep_txt}",
            f"平台：{self._platform_health() or '未知'}",
            f"沉寂区间：{self._cfg('basic_settings', 'idle_min_minutes', 45)} - {self._cfg('basic_settings', 'idle_max_minutes', 0)} 分钟",
            f"私聊接话：{'开启' if self._cfg('enhancement', 'enable_enhancement', False) else '关闭'}（概率 {self._cfg('enhancement', 'enhancement_probability', 25)}%）",
        ]
        st = self._states.get(umo)
        if st and st.alarms:
            lines.append(f"挂起闹钟：{len(st.alarms)} 条")
        if st and st.reminders:
            lines.append(f"挂起提醒：{len(st.reminders)} 条")
        if st and st.next_wake_ts > 0:
            delta = int(st.next_wake_ts - _time.time())
            lines.append(f"本会话下次唤醒：{'已到点' if delta <= 0 else _fmt_delta(delta) + '后'}")
            lines.append(f"今日已主动发送：{st.count_today} 次")
            lines.append(f"接话链计数：{st.enhancement_chain_count}")
        yield event.plain_result("\n".join(lines))