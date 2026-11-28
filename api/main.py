import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI

from api.config.settings import get_api_settings
from api.controllers import (
    accounts_controller,
    alerts_controller,
    benchmarks_controller,
    health_controller,
    stats_controller,
)
from api.middlewares.cors import setup_cors
from api.middlewares.error_handler import setup_error_handlers
from api.repositories.alert_consumer import AlertConsumer
from api.repositories.lag_reader import LagReader
from api.repositories.profile_table import ProfileTable
from api.services.alert_service import AlertHub
from api.services.profile_service import ProfileService
from api.services.stats_service import StatsService
from core.utils.logging import get_logger

log = get_logger("api")


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_api_settings()

    hub = AlertHub(settings.recent_alerts_max, settings.sse_queue_size, settings.latency_samples_max)
    table = ProfileTable()
    alert_consumer = AlertConsumer(hub.publish)
    reader = LagReader()
    stats = StatsService(hub, table, reader, settings.stats_interval_seconds)

    app.state.settings = settings
    app.state.hub = hub
    app.state.profile_table = table
    app.state.profile_service = ProfileService(table)
    app.state.alert_consumer = alert_consumer
    app.state.stats_service = stats

    tasks = [
        asyncio.create_task(alert_consumer.run(), name="alert-consumer"),
        asyncio.create_task(table.run(), name="profile-table"),
        asyncio.create_task(stats.run(), name="stats-sampler"),
    ]
    log.info("API démarrée")
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        reader.close()
        log.info("API arrêtée")


def create_app() -> FastAPI:
    settings = get_api_settings()
    app = FastAPI(title="StreamGuard API", version="0.1.0", lifespan=lifespan)

    setup_cors(app, settings.cors_origins)
    setup_error_handlers(app)

    app.include_router(health_controller.router)
    app.include_router(alerts_controller.router)
    app.include_router(accounts_controller.router)
    app.include_router(stats_controller.router)
    app.include_router(benchmarks_controller.router)
    return app


app = create_app()