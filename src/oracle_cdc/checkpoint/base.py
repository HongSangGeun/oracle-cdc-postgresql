"""체크포인트 저장소 추상 인터페이스.

체크포인트는 CDC가 마지막으로 성공적으로 처리한 SCN을 기록하여,
프로세스 재시작 시 중단 지점부터 이어서 처리할 수 있게 합니다.

이 모듈은 저장소 구현체의 공통 인터페이스(ABC)를 정의합니다.
구현체:
    - FileCheckpointStore (file_store.py): JSON 파일 저장. 간단하지만 at-least-once.
    - PGCheckpointStore (pg_store.py): PostgreSQL 테이블 저장. exactly-once 가능.

exactly-once vs at-least-once:
    - PGCheckpointStore는 DML 적용과 같은 트랜잭션에서 체크포인트를 갱신할 수 있어,
      "DML 적용 성공 + 체크포인트 미갱신" 상황을 방지합니다 (exactly-once).
    - FileCheckpointStore는 DML 적용 후 별도로 파일에 쓰므로,
      쓰기 전에 프로세스가 죽으면 동일 이벤트가 재처리됩니다 (at-least-once).
      단, INSERT ON CONFLICT DO UPDATE로 멱등성이 보장되어 데이터 정합성은 유지됩니다.
"""

from __future__ import annotations

from abc import ABC, abstractmethod

from oracle_cdc.models import Checkpoint


class CheckpointStore(ABC):
    """Abstract base for checkpoint persistence."""

    @abstractmethod
    def load(self) -> Checkpoint | None:
        """Load the last saved checkpoint.

        Returns:
            The Checkpoint if one exists, else None.
        """

    @abstractmethod
    def save(self, checkpoint: Checkpoint) -> None:
        """Persist the checkpoint.

        Args:
            checkpoint: The checkpoint state to save.
        """

    @abstractmethod
    def close(self) -> None:
        """Release any resources."""
