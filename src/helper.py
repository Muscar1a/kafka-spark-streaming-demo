import json
from typing import Any

def default_serializer(payload: Any) -> bytes:
    return json.dumps(payload, ensure_ascii=False).encode('utf-8')