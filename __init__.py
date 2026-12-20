"""Scheduled weather context for active conversations and on-demand local forecasts."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from hashlib import sha256
from typing import Annotated

import httpx
from pydantic import BaseModel, ConfigDict, Field
from zoneinfo import ZoneInfo

from len_bot.plugin import Invocation, Plugin, PluginContext, tool

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ZONE = ZoneInfo("Asia/Shanghai")
WATCH_SECONDS = 60
DAY_START, DAY_END = 7, 22
PRIVATE_MINUTES, GROUP_MINUTES = 30, 10
OUTLOOK_HOURS = 6
CURRENT_MAX_MINUTES = 30
DUE_GRACE_MINUTES = 10
MAX_SLOT_ATTEMPTS = 3
FORECAST_DAYS = 2
REQUEST_TIMEOUT = 15.0
KEEP_SLOTS = 12

CONDITIONS = {
    0: "晴", 1: "晴间多云", 2: "多云", 3: "阴", 45: "有雾", 48: "有雾凇",
    51: "有小毛毛雨", 53: "有毛毛雨", 55: "有大毛毛雨", 56: "有冻毛毛雨", 57: "有强冻毛毛雨",
    61: "有小雨", 63: "有中雨", 65: "有大雨", 66: "有冻雨", 67: "有强冻雨",
    71: "有小雪", 73: "有中雪", 75: "有大雪", 77: "有米雪",
    80: "有小阵雨", 81: "有阵雨", 82: "有强阵雨", 85: "有小阵雪", 86: "有强阵雪",
    95: "有雷阵雨", 96: "有雷阵雨伴冰雹", 99: "有强雷暴伴冰雹",
}
# A high chance of drizzle does not imply heavy precipitation.
SEVERE_CODES = frozenset({56, 57, 65, 66, 67, 75, 82, 86, 95, 96, 99})


def _local_time(value: object) -> datetime | None:
    if not isinstance(value, str) or "T" not in value:
        return None
    try:
        stamp = datetime.fromisoformat(value)
    except ValueError:
        return None
    return stamp.astimezone(ZONE) if stamp.tzinfo else stamp.replace(tzinfo=ZONE)


def _at(section: dict, key: str, index: int) -> float | None:
    values = section.get(key)
    if isinstance(values, list) and index < len(values) and type(values[index]) in (int, float):
        return values[index]
    return None


class ForecastRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    days: int = Field(default=1, ge=1, le=3, description="从今天起要看几天，1 表示今天，2 包括明天，3 包括后天")


def _number(value: object, default: float) -> float:
    try:
        return float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return default


class Weather(Plugin):
    def __init__(self, ctx: PluginContext) -> None:
        super().__init__(ctx)
        self._client: httpx.AsyncClient | None = None
        self._pending_sent: dict | None = None

    async def start(self) -> None:
        self._client = httpx.AsyncClient(timeout=REQUEST_TIMEOUT, follow_redirects=True)
        if self.check_times:
            self.ctx.start_task("天气巡检", self._watch())

    async def stop(self) -> None:
        client = self._client
        self._client = None
        if client is not None:
            await client.aclose()

    # ---- 配置 ----

    @property
    def place(self) -> str:
        value = self.ctx.config.get("place")
        return value.strip() if isinstance(value, str) and value.strip() else "杭州"

    @property
    def latitude(self) -> float:
        return _number(self.ctx.config.get("latitude"), 30.2741)

    @property
    def longitude(self) -> float:
        return _number(self.ctx.config.get("longitude"), 120.1551)

    @property
    def check_times(self) -> list[tuple[int, int]]:
        value = self.ctx.config.get("check_times")
        if not isinstance(value, str):
            return []
        result = []
        for item in value.split(","):
            piece = item.strip()
            if not piece or ":" not in piece:
                continue
            hour, _, minute = piece.partition(":")
            try:
                h, m = int(hour), int(minute)
            except ValueError:
                continue
            if 0 <= h <= 23 and 0 <= m <= 59:
                result.append((h, m))
        return result

    @property
    def limits(self) -> dict[str, float]:
        return {
            "max_temp": _number(self.ctx.config.get("max_temp"), 35.0),
            "min_temp": _number(self.ctx.config.get("min_temp"), 0.0),
            "rain": _number(self.ctx.config.get("rain_probability"), 60.0),
            "wind": _number(self.ctx.config.get("wind_speed"), 10.8),
            "swing": _number(self.ctx.config.get("temp_swing"), 10.0),
        }

    # ---- 数据 ----

    async def _forecast(self, days: int = FORECAST_DAYS) -> dict:
        client = self._client
        if client is None:
            raise RuntimeError("天气插件尚未启动")
        response = await client.get(FORECAST_URL, params={
            "latitude": self.latitude,
            "longitude": self.longitude,
            "daily": "weather_code,temperature_2m_max,temperature_2m_min,"
                     "precipitation_probability_max,wind_speed_10m_max",
            "current": "weather_code,temperature_2m,wind_speed_10m",
            "hourly": "weather_code,precipitation_probability,temperature_2m,wind_speed_10m",
            "wind_speed_unit": "ms",
            "timezone": "Asia/Shanghai",
            "forecast_days": max(days, FORECAST_DAYS),
        })
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or not isinstance(payload.get("daily"), dict):
            raise ValueError("天气接口没有返回 daily 数据")
        return payload

    @staticmethod
    def _series(daily: dict, key: str) -> list:
        value = daily.get(key)
        return value if isinstance(value, list) else []

    @staticmethod
    def _current(payload: dict, now: datetime) -> dict | None:
        raw = payload.get("current")
        if not isinstance(raw, dict):
            return None
        stamp = _local_time(raw.get("time"))
        if stamp is None or not timedelta(0) <= now - stamp <= timedelta(minutes=CURRENT_MAX_MINUTES):
            return None
        code = raw.get("weather_code")
        return {
            "time": raw["time"],
            "weather": CONDITIONS.get(code, "未知") if isinstance(code, int) else "未知",
            "temperature_celsius": raw.get("temperature_2m"),
            "wind_speed_ms": raw.get("wind_speed_10m"),
        }

    def _issues(self, payload: dict, now: datetime) -> list[tuple[str, str]]:
        """Only fresh current conditions, upcoming hourly risks and dated day-to-day changes."""
        limit = self.limits
        found: dict[str, str] = {}

        def add(period, code, temp, wind, *, current=False, probability=None):
            if (isinstance(code, int) and code in SEVERE_CODES and
                    (current or (probability is not None and probability >= limit["rain"]))):
                found.setdefault("rain", period + CONDITIONS[code])
            if isinstance(temp, (int, float)):
                if temp >= limit["max_temp"]:
                    found.setdefault("heat", period + "有高温")
                if temp <= limit["min_temp"]:
                    found.setdefault("cold", period + "有低温")
            if isinstance(wind, (int, float)) and wind >= limit["wind"]:
                found.setdefault("wind", period + "有大风")

        current = self._current(payload, now)
        if current:
            add("当前天气数据：", payload["current"].get("weather_code"),
                current["temperature_celsius"], current["wind_speed_ms"], current=True)

        hourly = payload.get("hourly")
        if isinstance(hourly, dict):
            for i, value in enumerate(self._series(hourly, "time")):
                stamp = _local_time(value)
                if (stamp is None or stamp.date() != now.date() or
                        not now < stamp <= now + timedelta(hours=OUTLOOK_HOURS)):
                    continue
                add(f"今天{stamp.hour}点前后预报可能", _at(hourly, "weather_code", i),
                    _at(hourly, "temperature_2m", i), _at(hourly, "wind_speed_10m", i),
                    probability=_at(hourly, "precipitation_probability", i))

        daily = payload["daily"]
        dates = self._series(daily, "time")
        if dates[:2] == [now.date().isoformat(), (now.date() + timedelta(days=1)).isoformat()]:
            for key, label in (("temperature_2m_max", "最高温"), ("temperature_2m_min", "最低温")):
                today, tomorrow = _at(daily, key, 0), _at(daily, key, 1)
                if today is None or tomorrow is None:
                    continue
                delta = tomorrow - today
                if delta and abs(delta) >= limit["swing"]:
                    change = "下降" if delta < 0 else "上升"
                    found["swing"] = f"预报明天{label}比今天明显{change}"
                    break
        return list(found.items())

    def _compose(self, issues: list[tuple[str, str]]) -> str:
        facts = "；".join(text for _, text in issues)
        return (f"可选天气背景（{self.place}）：{facts}。不是提问，不必转述。"
                "只在和眼下的话题直接相关、对方用得上时顺口提一句，否则不提。"
                "不要默认对方在当地，不要把预报说成正在发生。")

    def _active(self, scene: str, now: datetime) -> bool:
        minutes = PRIVATE_MINUTES if ":private:" in scene else GROUP_MINUTES
        return any(
            not m.is_self and not m.recalled and m.send_status == "received"
            and 0 <= now.timestamp() - m.time <= minutes * 60
            for m in self.ctx.recent_messages(scene, limit=8)
        )

    # ---- 巡检 ----

    def _due_slot(self, now: datetime) -> str | None:
        """The planned check that just came due, so a restart inside the window does not skip it."""
        if not DAY_START <= now.hour < DAY_END:
            return None
        for hour, minute in self.check_times:
            if not DAY_START <= hour < DAY_END:
                continue
            planned = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
            if 0 <= (now - planned).total_seconds() < DUE_GRACE_MINUTES * 60:
                return f"{now.date().isoformat()} {hour:02d}:{minute:02d}"
        return None

    async def _watch(self) -> None:
        checked = [item for item in await self.ctx.get_kv("checked", []) if isinstance(item, str)]
        retry_slot, attempts = None, 0
        while True:
            try:
                now = datetime.now(ZONE)
                slot = self._due_slot(now)
                if slot != retry_slot:
                    retry_slot, attempts = slot, 0
                if slot is not None and slot not in checked and attempts < MAX_SLOT_ATTEMPTS:
                    attempts += 1
                    await self._check(now)
                    updated = (checked + [slot])[-KEEP_SLOTS:]
                    await self.ctx.set_kv("checked", updated)
                    checked = updated
            except asyncio.CancelledError:
                raise
            except Exception as error:  # noqa: BLE001 - a failed check must not stop the loop
                self.ctx.log.warning("天气检查失败：%s", error)
            await asyncio.sleep(WATCH_SECONDS)

    async def _flush_sent(self) -> None:
        # If saving fails after an event, retry the write before another handoff.
        if self._pending_sent is not None:
            await self.ctx.set_kv("sent", self._pending_sent)
            self._pending_sent = None

    async def _check(self, now: datetime) -> None:
        if not DAY_START <= now.hour < DAY_END:
            return
        await self._flush_sent()
        payload = await self._forecast()
        today = now.date().isoformat()
        sent = await self.ctx.get_kv("sent", {})
        records = sent.get(today) if isinstance(sent, dict) else None
        # Earlier versions recorded a single list for every scene.
        if isinstance(records, list):
            records = {"*": records}
        done = {k: [v for v in values if isinstance(v, str)]
                for k, values in records.items() if isinstance(values, list)} if isinstance(records, dict) else {}
        now = datetime.fromtimestamp(self.ctx.now(), ZONE)
        if not DAY_START <= now.hour < DAY_END or now.date().isoformat() != today:
            return
        issues = self._issues(payload, now)
        if not issues:
            return
        failures = []
        for scene in self.ctx.scenes:
            key = sha256(scene.encode()).hexdigest()
            seen = done.get("*", []) + done.get(key, [])
            fresh = [(kind, text) for kind, text in issues if kind not in seen]
            if not fresh:
                continue
            try:
                stamp = datetime.fromtimestamp(self.ctx.now(), ZONE)
                if stamp.date() != now.date() or not DAY_START <= stamp.hour < DAY_END:
                    break
                if not self._active(scene, stamp):
                    continue
                await self.ctx.emit_event(scene, self._compose(fresh))
            except Exception as error:  # let other scenes proceed before the bounded slot retry
                failures.append(type(error).__name__)
                continue
            done[key] = done.get(key, []) + [kind for kind, _ in fresh]
            self._pending_sent = {today: done}
            await self._flush_sent()
        if failures:
            raise RuntimeError(f"{len(failures)} 个场景未完成天气检查：{', '.join(sorted(set(failures)))}")

    # ---- 工具 ----

    @tool("weather", "查询设置地点（默认杭州）的当前天气和逐日预报。"
                     "有人问今天或明天天气、要不要带伞、穿什么、会不会下雨时调用。",
          summary="查询当地天气")
    async def weather_now(self, ctx: Invocation,
                          request: Annotated[ForecastRequest, Field(description="要看几天的预报")]) -> dict:
        payload = await self._forecast(request.days)
        daily = payload["daily"]
        codes = self._series(daily, "weather_code")
        highs = self._series(daily, "temperature_2m_max")
        lows = self._series(daily, "temperature_2m_min")
        probs = self._series(daily, "precipitation_probability_max")
        winds = self._series(daily, "wind_speed_10m_max")
        dates = self._series(daily, "time")
        days = []
        for index in range(min(request.days, len(dates))):
            code = codes[index] if index < len(codes) else None
            days.append({
                "date": dates[index],
                "weather": CONDITIONS.get(code, "未知") if isinstance(code, int) else "未知",
                "high_celsius": highs[index] if index < len(highs) else None,
                "low_celsius": lows[index] if index < len(lows) else None,
                "rain_probability": probs[index] if index < len(probs) else None,
                "wind_speed_ms": winds[index] if index < len(winds) else None,
            })
        now = datetime.fromtimestamp(self.ctx.now(), ZONE)
        return {"place": self.place, "timezone": "Asia/Shanghai", "days": days,
                "current": self._current(payload, now),
                "notable": [text for _, text in self._issues(payload, now)]}
