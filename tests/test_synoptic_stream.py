import asyncio
import json
from types import SimpleNamespace

import pytest

from src import synoptic_stream


def test_latest_poller_deduplicates_and_forwards_push_compatible_records(monkeypatch):
    definition = {"type": "stream", "config": {
        "url": "https://api.synopticdata.com/v2/stations/latest?stid=QUTTC&token=saved-token",
        "poll_interval_s": 0.001,
        "token_env": "SYNOPTIC_TOKEN",
    }}
    source = SimpleNamespace(id="quttc-latest", definition=definition)
    monkeypatch.setenv("SYNOPTIC_TOKEN", "current-token")
    timestamps = iter(["2026-12-17T18:00:00Z", "2026-12-17T18:00:00+00:00", "2026-12-17T19:00:00Z"])
    requests = []
    emitted = []
    stop_event = asyncio.Event()

    class LatestSession:
        status = 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            pass

        def get(self, url, **kwargs):
            requests.append((url, kwargs))
            return self

        async def json(self):
            return {"SUMMARY": {"RESPONSE_CODE": 1}, "STATION": [{"STID": "QUTTC", "OBSERVATIONS": {
                "PM_25_concentration_value_1": {"date_time": next(timestamps), "value": 4.2},
            }}]}

    monkeypatch.setattr(synoptic_stream.aiohttp, "ClientSession", lambda **_: LatestSession())

    async def forward_message(payload):
        emitted.append(json.loads(payload))
        if len(emitted) == 2:
            stop_event.set()

    async def mark_inactive(**kwargs):
        pytest.fail(f"Unexpected inactive source: {kwargs}")

    asyncio.run(asyncio.wait_for(synoptic_stream.consume_synoptic_latest(
        source=source, url=synoptic_stream.synoptic_latest_url(definition), stop_event=stop_event,
        forward_message=forward_message, mark_inactive=mark_inactive,
    ), timeout=1))

    assert requests == [("https://api.synopticdata.com/v2/stations/latest", {
        "params": [("stid", "QUTTC"), ("token", "current-token")], "allow_redirects": False,
    })] * 3
    assert [event["timestamp"] for event in emitted] == ["2026-12-17T18:00:00Z", "2026-12-17T19:00:00Z"]
    assert emitted[0]["value"] == 4.2
    assert emitted[0]["payload"] == {"type": "data", "data": [{
        "stid": "QUTTC", "sensor": "PM_25_concentration", "set": 1, "date": "2026-12-17T18:00:00Z", "value": 4.2,
    }]}
