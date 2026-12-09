"""事务状态持久化：每个事件后落盘 JSON，重启时从快照恢复。

这里模拟真实 broker 的事务日志（transaction log）与分区日志复制：
数据只保存在本地单个 JSON 文件中，通过"临时文件 + 原子替换"
保证快照不会写到一半。
"""

import json
import os
import tempfile
from typing import Optional


class JsonStateStore:
    """把 broker 全量状态读写到一个 JSON 文件。"""

    def __init__(self, path: str):
        self.path = path

    def save(self, snapshot: dict) -> None:
        directory = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(directory, exist_ok=True)
        fd, tmp_path = tempfile.mkstemp(
            prefix=".txn-state-", suffix=".tmp", dir=directory
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(snapshot, handle, ensure_ascii=False, indent=2)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, self.path)
        except BaseException:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise

    def load(self) -> Optional[dict]:
        if not os.path.exists(self.path):
            return None
        with open(self.path, "r", encoding="utf-8") as handle:
            return json.load(handle)

    def clear(self) -> None:
        if os.path.exists(self.path):
            os.unlink(self.path)
