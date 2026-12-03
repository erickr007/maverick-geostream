import pyarrow as pa

PING_SCHEMA = pa.schema([
    ("ping_id",     pa.int64()),
    ("device_id",   pa.string()),
    ("tenant_id",   pa.string()),
    ("ts",          pa.timestamp("ms", tz="UTC")),
    ("lat",         pa.float64()),
    ("lng",         pa.float64()),
    ("accuracy_m",  pa.float32()),
    ("speed_mps",   pa.float32()),
    ("platform",    pa.string()),
    ("sdk_version", pa.string()),
    ("is_spoofed",  pa.bool_()),
])