"""Feed Synoptic REST observations into the forecast app's derived streams."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator, Mapping
from datetime import datetime, timezone
import json
import logging
import math
import os
import re
from typing import Any
from urllib.parse import parse_qsl, urlsplit

import aiohttp
from scidx_streaming_v2.streams.creation import base, common
from scidx_streaming_v2.streams.creation.types import kafka
from scidx_streaming_v2.streams.runtime.handlers.api_stream import _apply_mapping
from scidx_streaming_v2.streams.runtime.producer import DerivedProducer

logger = logging.getLogger(__name__)

LATEST_ENDPOINT = "https://api.synopticdata.com/v2/stations/latest"
_DEFAULT_INTERVAL_SECONDS = 300
_OBSERVATION_FIELD = re.compile(r"(.+)_value_(\d+)d?")


def synoptic_latest_url(definition: Mapping[str, Any]) -> str | None:
    """Recognize the legacy catalog URL and normalized API resources."""
    config = definition.get("config")
    url = config.get("url") if isinstance(config, Mapping) else None
    url = definition.get("url") or url
    if not isinstance(url, str):
        return None
    url = url.strip()
    if url.split("?", 1)[0].rstrip("/") == LATEST_ENDPOINT:
        return url
    return None


def _observations(payload: Mapping[str, Any]) -> Iterator[tuple[tuple[str, str], datetime, dict]]:
    for station in payload.get("STATION") or []:
        if not isinstance(station, Mapping) or not station.get("STID"):
            continue
        stid = station["STID"]
        observations = station.get("OBSERVATIONS")
        if not isinstance(observations, Mapping):
            continue
        for field, reading in observations.items():
            match = _OBSERVATION_FIELD.fullmatch(field)
            if not match or not isinstance(reading, Mapping) or reading.get("value") is None:
                continue
            try:
                observed = datetime.fromisoformat(reading["date_time"])
            except (KeyError, TypeError, ValueError):
                continue
            if observed.tzinfo is None:
                observed = observed.replace(tzinfo=timezone.utc)
            observed = observed.astimezone(timezone.utc)
            timestamp = observed.isoformat().replace("+00:00", "Z")
            sensor, sensor_set = match.groups()
            value = reading["value"]
            row = {"stid": stid, "sensor": sensor, "set": int(sensor_set), "date": timestamp, "value": value}
            if "qc" in reading:
                row["qc"] = reading["qc"]
            yield (stid, field), observed, {
                "timestamp": timestamp,
                "msg_type": "data",
                "stid": stid,
                "sensor": sensor,
                "value": value,
                "payload": {"type": "data", "data": [row]},
            }


async def consume_synoptic_latest(
    *, source: base.SourceResource, url: str, stop_event: asyncio.Event, forward_message, mark_inactive,
) -> None:
    definition = source.definition
    config = definition.get("config")
    config = config if isinstance(config, Mapping) else {}
    try:
        interval = float(config.get("poll_interval_s", definition.get("poll_interval", _DEFAULT_INTERVAL_SECONDS)))
        if not math.isfinite(interval) or interval <= 0:
            raise ValueError("poll interval must be finite and positive")
    except (TypeError, ValueError):
        logger.warning("Invalid Synoptic poll interval for source %s", source.id)
        await mark_inactive(reason="invalid_source_definition")
        return

    params = parse_qsl(urlsplit(url).query)
    if config.get("station_id") and not any(name == "stid" for name, _ in params):
        params.append(("stid", str(config["station_id"])))
    # Use the deployment credential for legacy catalog entries that name it.
    token = os.getenv("SYNOPTIC_TOKEN") if config.get("token_env") == "SYNOPTIC_TOKEN" else None
    if token:
        params = [(name, value) for name, value in params if name != "token"]
        params.append(("token", token))
    mapping = definition.get("mapping")
    last_seen: dict[tuple[str, str], datetime] = {}

    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
        while not stop_event.is_set():
            try:
                async with session.get(LATEST_ENDPOINT, params=params, allow_redirects=False) as response:
                    if response.status in {401, 403}:
                        logger.warning("Synoptic Latest denied access for source %s (HTTP %s)", source.id, response.status)
                        await mark_inactive(reason="synoptic_access_denied")
                        return
                    payload = await response.json() if response.status == 200 else None
                    if response.status != 200:
                        logger.warning("Synoptic Latest returned HTTP %s for source %s", response.status, source.id)
            except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
                logger.warning("Synoptic Latest polling failed for source %s (%s)", source.id, type(exc).__name__)
                payload = None

            if isinstance(payload, Mapping):
                summary = payload.get("SUMMARY")
                response_code = str(summary.get("RESPONSE_CODE")) if isinstance(summary, Mapping) else None
                if response_code == "200":
                    logger.warning("Synoptic Latest rejected authentication for source %s", source.id)
                    await mark_inactive(reason="synoptic_access_denied")
                    return
                if response_code == "1":
                    for key, observed, record in _observations(payload):
                        if stop_event.is_set():
                            return
                        last = last_seen.get(key)
                        if last is not None and observed <= last:
                            continue
                        output = _apply_mapping(record, mapping) if mapping else record
                        await forward_message(json.dumps(output).encode("utf-8"))
                        last_seen[key] = observed

            if not stop_event.is_set():
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=interval)
                except TimeoutError:
                    pass


class SynopticDerivedProducer(DerivedProducer):
    """Use the app's poller for Latest resources in a derived stream."""

    def _handler_for_source(self, source: base.SourceResource):
        if synoptic_latest_url(source.definition):
            return self._consume_synoptic_latest
        return super()._handler_for_source(source)

    async def _consume_synoptic_latest(self, source: base.SourceResource) -> None:
        url = synoptic_latest_url(source.definition)
        if url is None:
            raise ValueError("Synoptic Latest source has no supported endpoint")
        await consume_synoptic_latest(
            source=source, url=url, stop_event=self._stop_event,
            forward_message=self._forward_message, mark_inactive=self._mark_inactive,
        )


def create_synoptic_stream(streaming, selectors, *, filters, server: str) -> str:
    """Allocate and register a derived topic using SciDx's existing Kafka helpers."""
    sources = base.resolve_sources_by_name(streaming, selectors, server=server)
    source_types = {(source.definition.get("type") or source.raw.get("format") or "").lower() for source in sources}
    unknown_types = source_types - common.SUPPORTED_INPUT_TYPES
    if unknown_types:
        raise NotImplementedError(f"Stream creation for types {sorted(unknown_types)} is not implemented yet.")

    result = kafka.create_kafka_stream(streaming, sources=sources, filters=filters, server=server)
    resource_id = result.resource.get("id") if result.resource else None
    try:
        producer = SynopticDerivedProducer(
            streaming_client=streaming, topic=result.topic, sources=sources, filters=tuple(filters),
            resource_id=resource_id, server=result.scope,
        )
        producer.start_background()
        streaming._derived_producers[result.topic] = producer
    except Exception as exc:
        problems = kafka.rollback_kafka_stream(
            streaming, topic=result.topic, created_topic=result.created_topic,
            resource_id=resource_id, server=result.scope,
        )
        kafka.add_rollback_note(exc, result.topic, problems)
        raise
    return result.topic
