from datetime import datetime

from pydantic import BaseModel


class Ping(BaseModel):
    ping_id: int  # (device_idx << 32) | (day << 20) | seq; see services/generator/pings.ping_ids
    device_id: str
    tenant_id: str
    ts: datetime
    lat: float
    lng: float
    accuracy_m: float
    speed_mps: float | None = None
    platform: str
    sdk_version: str
    is_spoofed: bool = False
