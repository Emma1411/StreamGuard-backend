import json

from fastapi import APIRouter, Request

from core.utils.logging import get_logger

router = APIRouter()
log = get_logger("api.benchmarks")


@router.get("/benchmarks")
async def benchmarks(request: Request) -> dict:
    directory = request.app.state.settings.benchmarks_dir
    results = []
    if directory.exists():
        for file in sorted(directory.glob("*.json")):
            try:
                results.append({"file": file.name, "data": json.loads(file.read_text(encoding="utf-8"))})
            except json.JSONDecodeError:
                log.warning("fichier de benchmark illisible : %s", file.name)
    return {"count": len(results), "results": results}