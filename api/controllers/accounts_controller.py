from fastapi import APIRouter, HTTPException, Query, Request

router = APIRouter()


@router.get("/accounts/{account_id}/profile")
async def account_profile(account_id: str, request: Request) -> dict:
    profile = request.app.state.profile_service.get(account_id)
    if profile is None:
        raise HTTPException(status_code=404, detail="compte inconnu")
    return profile


@router.get("/accounts/{account_id}/alerts")
async def account_alerts(
    account_id: str,
    request: Request,
    limit: int = Query(50, ge=1, le=500),
) -> list[dict]:
    return request.app.state.hub.recent(limit, account_id=account_id)