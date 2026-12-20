"""Weather plugin checks without any real network, model requests or deliveries."""
import json
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
from len_bot.plugin_testing import PluginTest

PACKAGE = Path(__file__).parents[1]
NOW = datetime(2026, 11, 28, 8, tzinfo=ZoneInfo('Asia/Shanghai'))


async def fake_weather(bot, *, rain):
    instance = bot.host.plugins['weather'].instance
    await instance._client.aclose()

    def forecast(request):
        assert request.url.host == 'api.open-meteo.com'
        assert request.url.params['timezone'] == 'Asia/Shanghai'
        return httpx.Response(200, json={'daily': {
            'time': ['2026-11-28', '2026-11-29'],
            'weather_code': [61 if rain else 0, 0],
            'temperature_2m_max': [22, 22], 'temperature_2m_min': [18, 18],
            'precipitation_probability_max': [90 if rain else 0, 0], 'wind_speed_10m_max': [2, 2],
        }})

    instance._client = httpx.AsyncClient(transport=httpx.MockTransport(forecast))
    return instance


async def test_forecast_tool_and_normal_weather_does_not_emit():
    async with PluginTest(PACKAGE, config={'check_times': ''}) as bot:
        instance = await fake_weather(bot, rain=False)
        reply = await bot.tool('weather', {'request': {'days': 2}})
        weather = json.loads(reply) if isinstance(reply, str) else reply
        assert len(weather['days']) == 2
        assert weather['notable'] == []
        await instance._check(NOW)
        assert bot.events() == []
        assert bot.deliveries == []


async def test_daily_rain_alone_does_not_trigger():
    async with PluginTest(PACKAGE, config={'check_times': ''}) as bot:
        instance = await fake_weather(bot, rain=True)
        await instance._check(NOW)
        await instance._check(NOW)
        assert bot.events() == []
        assert bot.deliveries == []
