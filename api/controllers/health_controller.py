from fastapi import APIRouter, Request

from api.models.responses import HealthOut

router = APIRouter()


@router.get("/health", response_model=HealthOut)
async def health(request: Request) -> HealthOut:
    consumer = request.app.state.alert_consumer
    table = request.app.state.profile_table
    hub = request.app.state.hub

    healthy = consumer.running and table.running and table.ready
    return HealthOut(
        status="ok" if healthy else "degraded",
        alert_consumer=consumer.running,
        profile_table_ready=table.ready,
        profiles=table.size,
        sse_clients=hub.client_count,
    )