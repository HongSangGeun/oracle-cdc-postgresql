"""JSON 파일 기반 체크포인트 저장소 (원자적 쓰기).

체크포인트를 JSON 파일로 저장합니다.
파일 손상을 방지하기 위해 원자적 쓰기(atomic write) 패턴을 사용합니다:
    1. 임시 파일(.ckpt_XXXX.tmp)에 먼저 내용을 씁니다.
    2. os.replace()로 임시 파일을 최종 파일로 원자적으로 교체합니다.
    3. 이렇게 하면 쓰기 도중 프로세스가 죽어도 기존 파일이 손상되지 않습니다.

저장 형식 예시 (checkpoint.json):
    {
      "last_scn": 12345678,
      "last_timestamp": "2024-01-15 10:30:00",
      "last_xid": "0A001B003C"
    }

제한 사항:
    DML 적용과 별도의 파일 쓰기이므로 at-least-once 전달만 보장합니다.
    exactly-once가 필요하면 PGCheckpointStore를 사용하세요.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
from pathlib import Path

from oracle_cdc.checkpoint.base import CheckpointStore
from oracle_cdc.errors import CheckpointError
from oracle_cdc.models import Checkpoint

logger = logging.getLogger(__name__)


class FileCheckpointStore(CheckpointStore):
    """Persists checkpoint to a JSON file using atomic write (temp + rename)."""

    def __init__(self, file_path: str | Path):
        self._path = Path(file_path)
        self._path.parent.mkdir(parents=True, exist_ok=True)

    def load(self) -> Checkpoint | None:
        if not self._path.exists():
            logger.info("No checkpoint file found at %s", self._path)
            return None

        try:
            with open(self._path) as f:
                data = json.load(f)
            cp = Checkpoint.from_dict(data)
            logger.info("Loaded checkpoint: SCN=%d", cp.last_scn)
            return cp
        except (json.JSONDecodeError, KeyError) as e:
            raise CheckpointError(
                f"Corrupt checkpoint file {self._path}: {e}"
            ) from e

    def save(self, checkpoint: Checkpoint) -> None:
        """Atomic write: write to temp file, then rename."""
        try:
            dir_path = self._path.parent
            fd, tmp_path = tempfile.mkstemp(
                dir=str(dir_path), suffix=".tmp", prefix=".ckpt_"
            )
            try:
                with os.fdopen(fd, "w") as f:
                    json.dump(checkpoint.to_dict(), f, indent=2)
                os.replace(tmp_path, self._path)
            except Exception:
                # Clean up temp file on error
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
                raise

            logger.debug("Checkpoint saved: SCN=%d", checkpoint.last_scn)
        except OSError as e:
            raise CheckpointError(f"Failed to save checkpoint: {e}") from e

    def close(self) -> None:
        pass  # No resources to release
