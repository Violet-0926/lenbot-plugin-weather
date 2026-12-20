"""Offline only. Weather scheduling and activity checks."""
import importlib.util
import sys
import shutil
import tempfile
import unittest
from copy import deepcopy
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("offline_weather", ROOT / "__init__.py")
w = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = w
spec.loader.exec_module(w)
P, G = "onebot:private:1", "onebot:group:2"
NOW = datetime(2026, 12, 17, 16, 30, tzinfo=w.ZONE)
TODAY = NOW.date().isoformat()


def msg(age=1, **extra):
    return NS(**(dict(time=NOW.timestamp()-age*60, is_self=False, recalled=False,
                      send_status="received") | extra))


def data(code=51, hourly=51, **changes):
    daily = dict(time=[TODAY, "2026-12-18"], weather_code=[code, 0],
                 temperature_2m_max=[29, 27], temperature_2m_min=[16, 15],
                 precipitation_probability_max=[100, 5], wind_speed_10m_max=[4, 3])
    daily.update(changes)
    return dict(daily=daily, current=dict(time=TODAY+"T16:15", weather_code=0, temperature_2m=23,
                                        wind_speed_10m=4),
                hourly=dict(time=[TODAY+"T15:00", TODAY+"T17:00", TODAY+"T23:00"],
                            weather_code=[95, hourly, 95], precipitation_probability=[100, 80, 100],
                            temperature_2m=[39, 24, -1], wind_speed_10m=[15, 3, 15]))


class WeatherTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.kv = {}
        self.recent = {P: [msg()], G: [msg()]}
        self.ctx = NS(scenes=(P,G), config={"check_times": "07:30,16:30"}, log=Mock(),
                      now=Mock(return_value=NOW.timestamp()), start_task=Mock(side_effect=lambda n,t: t.close()),
                      recent_messages=Mock(side_effect=lambda scene,limit:self.recent[scene][-limit:]),
                      emit_event=AsyncMock(), get_kv=AsyncMock(side_effect=lambda k,d:deepcopy(self.kv.get(k,d))),
                      set_kv=AsyncMock(side_effect=lambda k,v:self.kv.update({k:deepcopy(v)})))
        self.bot = w.Weather(self.ctx)
        self.bot._forecast = AsyncMock(return_value=data(65, 65))

    async def test_no_startup_check(self):
        with patch.object(w.httpx, "AsyncClient", return_value=AsyncMock()):
            await self.bot.start()
            await self.bot.stop()
        self.assertEqual([c.args[0] for c in self.ctx.start_task.call_args_list], ["天气巡检"])

    async def test_disabled_schedule_starts_no_kv_reader(self):
        self.ctx.config["check_times"] = ""
        with patch.object(w.httpx, "AsyncClient", return_value=AsyncMock()):
            await self.bot.start()
            await self.bot.stop()
        self.ctx.start_task.assert_not_called()
        self.ctx.get_kv.assert_not_awaited()

    async def test_empty_schedule_and_night(self):
        self.ctx.config["check_times"] = ""
        self.assertIsNone(self.bot._due_slot(NOW))
        self.ctx.config["check_times"] = "00:18,06:55,07:00,22:00"
        for h,m in [(0,18),(6,59),(22,0)]:
            t = NOW.replace(hour=h, minute=m)
            self.assertIsNone(self.bot._due_slot(t))
            await self.bot._check(t)
        self.assertEqual(self.bot._due_slot(NOW.replace(hour=7,minute=0)), TODAY+" 07:00")
        self.bot._forecast.assert_not_awaited()

    async def test_late_response_at_night(self):
        self.ctx.now.return_value = NOW.replace(hour=22).timestamp()
        t = NOW.replace(hour=21,minute=59)
        self.recent[P] = [msg(time=t.timestamp())]
        await self.bot._check(t)
        self.ctx.emit_event.assert_not_awaited()

    async def test_drizzle_probability_past_and_distant_storm_do_not_wake(self):
        for code in (0,45,51,55,61,63,80,81,95):
            self.bot._forecast.return_value = data(code,51)
            await self.bot._check(NOW)
        self.ctx.emit_event.assert_not_awaited()
        self.ctx.recent_messages.assert_not_called()

    async def test_future_rain_is_not_current_and_no_temperature_range(self):
        await self.bot._check(NOW)
        self.assertEqual(self.ctx.emit_event.await_count,2)
        text = self.ctx.emit_event.await_args.args[1]
        for word in ("预报","大雨","不提"):
            self.assertIn(word,text)
        for word in ("外面","在下","16~29","℃"):
            self.assertNotIn(word,text)

    async def test_hourly_probability_and_current(self):
        self.ctx.config["rain_probability"] = 90
        await self.bot._check(NOW)
        self.ctx.emit_event.assert_not_awaited()
        self.bot._forecast.return_value["current"]["weather_code"] = 95
        await self.bot._check(NOW)
        self.assertIn("当前",self.ctx.emit_event.await_args.args[1])
        self.assertIn("雷阵雨",self.ctx.emit_event.await_args.args[1])

    async def test_real_inbound_only(self):
        self.recent[P] = [msg(31),msg(1,is_self=True),msg(1,recalled=True),msg(-2),msg(1,send_status="sent")]
        self.recent[G] = [msg(11)]
        await self.bot._check(NOW)
        self.ctx.emit_event.assert_not_awaited()
        self.recent[P] = [msg(29)]
        self.recent[G] = []
        await self.bot._check(NOW)
        self.assertEqual([x.args[0] for x in self.ctx.emit_event.await_args_list],[P])
        self.recent[G] = [msg(9)]
        await self.bot._check(NOW)
        await self.bot._check(NOW)
        self.assertEqual([x.args[0] for x in self.ctx.emit_event.await_args_list],[P,G])

    async def test_failed_scene_and_retry(self):
        self.ctx.emit_event.side_effect = [None, RuntimeError("offline"),None]
        with self.assertRaises(RuntimeError):
            await self.bot._check(NOW)
        await self.bot._check(NOW)
        self.assertEqual([x.args[0] for x in self.ctx.emit_event.await_args_list],[P,G,G])

    async def test_legacy_dedup(self):
        self.kv["sent"] = {TODAY:["rain"]}
        await self.bot._check(NOW)
        self.ctx.emit_event.assert_not_awaited()
        self.bot._forecast.return_value["daily"]["temperature_2m_min"][1] = 5
        await self.bot._check(NOW)
        text = self.ctx.emit_event.await_args.args[1]
        self.assertIn("最低",text)
        self.assertNotIn("大雨",text)
        await self.bot._check(NOW)
        self.assertEqual(self.ctx.emit_event.await_count,2)

    async def test_kv_retry_does_not_wake_twice(self):
        save = self.ctx.set_kv
        self.ctx.set_kv = AsyncMock(side_effect=OSError("synthetic"))
        with self.assertRaises(OSError):
            await self.bot._check(NOW)
        self.ctx.set_kv = save
        await self.bot._check(NOW)
        self.assertEqual([x.args[0] for x in self.ctx.emit_event.await_args_list],[P,G])

    async def test_three_day_query_compatible(self):
        client = AsyncMock()
        payload = data()
        payload["daily"]["time"].append("2026-12-19")
        client.get.return_value = Mock(json=Mock(return_value=payload))
        bot = w.Weather(self.ctx)
        bot._client = client
        result = await bot.weather_now(None,w.ForecastRequest(days=3))
        self.assertEqual(client.get.await_args.kwargs["params"]["forecast_days"],3)
        self.assertEqual(len(result["days"]),3)

    async def test_plugin_host_offline(self):
        from len_bot.next.plugins.host import PluginHost
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            shutil.copytree(ROOT,path/"plugins/weather",ignore=shutil.ignore_patterns("__pycache__", ".git", ".pytest_cache", ".venv", "tests"))
            settings = NS(configured={"weather":{}}, paths=[path/"plugins"],
                          data_directory=path/"data",disabled=[],disabled_rules={})
            cfg = NS(plugins=settings,logging=NS(directory=path/"logs"),
                     scenes={s:NS(plugins=["weather"]) for s in (P,G)})
            host = PluginHost(cfg,core_tools=set(),now=lambda:NOW.timestamp())
            record = host.plugins["weather"]
            self.assertEqual(record.status,"loaded",record.error)
            self.assertIn("可选天气背景",record.instructions)
            self.assertIn("weather",record.tools)
            self.assertEqual(set(record.manifest.permissions),{"events","history"})
            self.assertEqual(record.manifest.reload,"plugin")
            self.assertEqual(record.instance.check_times,[(7,30),(16,30)])
            host.runtime = NS(store=NS(recent=Mock(return_value=[msg()])),
                              runners={G:NS(state=NS(closed=True))})
            host.emit_event = Mock()
            record.instance._forecast = AsyncMock(return_value=data(95,95))
            await record.instance._check(NOW)
            await record.instance._check(NOW)
            host.runtime.store.recent.assert_called_once_with(P,8)
            host.emit_event.assert_called_once()
            self.assertEqual(host.emit_event.call_args.args[:2],("weather",P))

    async def test_swing_and_upcoming_temperature_and_wind(self):
        for key,val,term in [("temperature_2m",36,"高温"),("temperature_2m",-1,"低温"),("wind_speed_10m",12,"大风")]:
            payload = data()
            payload["hourly"][key][1] = val
            self.assertIn(term,str(self.bot._issues(payload,NOW)))
        self.assertIn("最高",str(self.bot._issues(data(temperature_2m_max=[29,17]),NOW)))

    async def test_explicit_query_night(self):
        self.ctx.now.return_value = NOW.replace(hour=23).timestamp()
        self.bot._forecast.return_value = data()
        result = await self.bot.weather_now(None,w.ForecastRequest(days=2))
        self.assertIsNone(result["current"])
        self.assertEqual(len(result["days"]),2)
        self.assertIn("毛毛雨",result["days"][0]["weather"])
        self.assertEqual(result["days"][0]["rain_probability"],100)
        self.ctx.recent_messages.assert_not_called()
        self.ctx.emit_event.assert_not_awaited()

    async def test_fresh_current_and_stale_or_missing_data(self):
        payload = data()
        self.bot._forecast.return_value = payload
        result = await self.bot.weather_now(None,w.ForecastRequest())
        self.assertEqual(result["current"]["weather"],"晴")
        self.assertEqual(result["current"]["temperature_celsius"],23)
        payload["current"]["weather_code"] = 95
        for timestamp in ("bad", TODAY+"T10:30",TODAY+"T17:00",None):
            payload["current"]["time"] = timestamp
            await self.bot._check(NOW)
        del payload["current"]
        del payload["hourly"]
        await self.bot._check(NOW)
        self.ctx.emit_event.assert_not_awaited()

    async def test_request_fields(self):
        client = AsyncMock()
        client.get.return_value = Mock(json=Mock(return_value=data()))
        self.bot._client = client
        await w.Weather._forecast(self.bot)
        params = client.get.await_args.kwargs["params"]
        self.assertIn("weather_code",params["current"])
        self.assertIn("temperature_2m",params["hourly"])
        self.assertEqual(params["wind_speed_unit"],"ms")


if __name__ == "__main__":
    unittest.main(verbosity=2)
