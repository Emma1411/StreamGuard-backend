from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from core.utils.logging import get_logger

log = get_logger("api")


def setup_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(Exception)
    async def unhandled(request: Request, exc: Exception) -> JSONResponse:
        log.exception("erreur non gérée sur %s", request.url.path)
        return JSONResponse(status_code=500, content={"detail": "erreur interne"})