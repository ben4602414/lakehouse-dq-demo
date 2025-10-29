import logging
from pathlib import Path
import sys

def get_logger(name: str, log_filename: str = "pipeline.log") -> logging.Logger:
    """
    建立並回傳一個標準化 logger。
    - name: 模組名稱（通常傳入 __name__）
    - log_filename: log 檔案名稱
    """
    log_dir = Path(__file__).resolve().parents[2] / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / log_filename

    # 若 logger 已存在，直接回傳（避免重複 handler）
    if logging.getLogger(name).handlers:
        return logging.getLogger(name)

    # 建立 logger
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)

    # Formatter：顯示時間、層級、模組與行號
    formatter = logging.Formatter(
        fmt="%(asctime)s [%(levelname)s] [%(filename)s:%(lineno)d] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    # 檔案輸出
    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setFormatter(formatter)

    # 終端機輸出
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)

    # 加入 handlers
    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

    return logger
