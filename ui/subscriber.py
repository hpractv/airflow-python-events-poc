"""
Event Hub subscriber for the harness UI.
Connects to the emulator (or Azure) and pushes received CloudEvents
onto per-job asyncio queues for SSE delivery.
"""
from __future__ import annotations
import asyncio
import json
import logging
import os

log = logging.getLogger(__name__)

_subscribers: dict[str, list[asyncio.Queue]] = {}


def subscribe(job_id: str) -> asyncio.Queue:
    """Register an SSE client for a job. Returns a queue for that client."""
    q: asyncio.Queue = asyncio.Queue(maxsize=500)
    _subscribers.setdefault(job_id, []).append(q)
    return q


def unsubscribe(job_id: str, q: asyncio.Queue) -> None:
    subs = _subscribers.get(job_id, [])
    if q in subs:
        subs.remove(q)
        if not subs:
            _subscribers.pop(job_id, None)


def _dispatch(job_id: str, payload: dict) -> None:
    """Push payload onto all queues subscribed to this job_id (thread-safe)."""
    subs = _subscribers.get(job_id, [])
    for q in list(subs):
        try:
            q.put_nowait(payload)
        except asyncio.QueueFull:
            log.warning("SSE queue full for job %s, dropping event.", job_id)


async def start_subscriber(loop: asyncio.AbstractEventLoop) -> None:
    """Background async task: consume from Event Hub and dispatch to SSE queues."""
    target = os.environ.get("EVENTHUB_TARGET", "local")
    eh_name = os.environ.get("EVENTHUB_NAME", "poc-events")
    retry_delay = 1.0

    async def on_event(partition_context, event):
        try:
            props = event.properties or {}
            attributes: dict[str, str] = {}
            for k, v in props.items():
                key_str = k.decode() if isinstance(k, bytes) else str(k)
                if key_str.startswith("cloudEvents:"):
                    attr = key_str[len("cloudEvents:"):]
                    attributes[attr] = v.decode() if isinstance(v, bytes) else str(v)

            body_str = event.body_as_str()
            data = json.loads(body_str) if body_str else {}

            job_id = data.get("import_job_id")
            if not job_id:
                return

            payload = {"attributes": attributes, "data": data}
            loop.call_soon_threadsafe(_dispatch, job_id, payload)

            await partition_context.update_checkpoint(event)
        except Exception as exc:
            log.warning("Error processing event: %s", exc)

    try:
        from azure.eventhub.aio import EventHubConsumerClient

        while True:
            try:
                if target == "azure":
                    from azure.identity.aio import DefaultAzureCredential

                    fqdn = os.environ["EVENTHUB_FQDN"]
                    client = EventHubConsumerClient(
                        fully_qualified_namespace=fqdn,
                        eventhub_name=eh_name,
                        consumer_group="$Default",
                        credential=DefaultAzureCredential(),
                    )
                else:
                    conn_str = os.environ.get(
                        "EVENTHUB_CONNECTION_STRING",
                        "Endpoint=sb://eventhub-emulator;SharedAccessKeyName=RootManageSharedAccessKey;"
                        "SharedAccessKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OteiomfmkbI=;"
                        "UseDevelopmentEmulator=true;EntityPath=poc-events",
                    )
                    client = EventHubConsumerClient.from_connection_string(
                        conn_str, consumer_group="$Default", eventhub_name=eh_name
                    )

                log.info("Starting Event Hub subscriber (target=%s, hub=%s)", target, eh_name)
                async with client:
                    await client.receive(on_event=on_event, starting_position="-1")

                retry_delay = 1.0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.error("Event Hub subscriber failed: %s", exc)
                log.info("Retrying Event Hub subscriber in %.1f seconds.", retry_delay)
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2.0, 30.0)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        log.error("Event Hub subscriber failed to start: %s", exc)
