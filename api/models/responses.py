from pydantic import BaseModel


class HealthOut(BaseModel):
    status: str
    alert_consumer: bool
    profile_table_ready: bool
    profiles: int
    sse_clients: int