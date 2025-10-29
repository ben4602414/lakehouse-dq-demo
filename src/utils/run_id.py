import uuid
from datetime import datetime

def generate_run_id(pipeline_name: str | None = None) -> str:
    """
    生成唯一的 run_id。
    結構: {pipeline}_{yyyyMMdd_HHmmss}_{uuid4前4碼}
    """
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    short_uuid = uuid.uuid4().hex[:4]
    if pipeline_name:
        return f"{pipeline_name}_{timestamp}_{short_uuid}"
    return f"{timestamp}_{short_uuid}"
