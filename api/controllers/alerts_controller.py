import asyncio

from fastapi import APIRouter, Query, Request
from fastapi.responses import StreamingResponse

from api.utils.sse import format_sse, parse_last_event_id
from core.models.enums import Rule

router = APIRouter()


@router.get("/alerts/recent")
async def recent_alerts(
    request: Request,
    limit: int = Query(50, ge=1, le=500),
    rule: Rule | None = None,
    min_score: float = Query(0.0, ge=0),
) -> list[dict]:
    hub = request.app.state.hub
    return hub.recent(limit, rule.value if rule else None, min_score)


@router.get("/stream/alerts")
async def stream_alerts(
    request: Request,
    rule: Rule | None = None,
    min_score: float = Query(0.0, ge=0),
) -> StreamingResponse:
    hub = request.app.state.hub
    heartbeat = request.app.state.settings.sse_heartbeat_seconds
    rule_value = rule.value if rule else None
    last_id = parse_last_event_id(request.headers.get("last-event-id"))

    async def event_stream():
        # abonnement AVANT le rattrapage, sans await entre les deux : pas de trou
        queue = hub.subscribe()
        try:
            sent_up_to = last_id or 0
            yield "retry: 3000\n\n"

            if last_id is not None:
                for seq, alert in hub.replay_after(last_id, rule_value, min_score):
                    yield format_sse(seq, alert)
                    sent_up_to = max(sent_up_to, seq)

            while True:
                if await request.is_disconnected():
                    break
                try:
                    seq, alert = await asyncio.wait_for(queue.get(), timeout=heartbeat)
                except asyncio.TimeoutError:
                    yield ": ping\n\n"
                    continue
                if seq <= sent_up_to:
                    continue  # déjà envoyé pendant le rattrapage
                if rule_value and alert["rule"] != rule_value:
                    continue
                if alert["score"] < min_score:
                    continue
                sent_up_to = seq
                yield format_sse(seq, alert)
        finally:
            hub.unsubscribe(queue)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )