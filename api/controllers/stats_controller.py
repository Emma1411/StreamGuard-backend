from fastapi import APIRouter, Request

router = APIRouter()


@router.get("/stats")
async def stats(request: Request) -> dict:
    return request.app.state.stats_service.snapshot()