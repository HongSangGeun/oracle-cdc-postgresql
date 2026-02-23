"""Oracle CDC to PostgreSQL CLI 진입점.

이 모듈은 `python -m oracle_cdc` 명령으로 실행되는 CLI 인터페이스를 제공합니다.

실행 모드:
    1. CDC 모드 (기본):
       python -m oracle_cdc --config config/cdc_config.yaml
       → CDCApp을 생성하고 메인 폴링 루프를 시작합니다.
       → SIGINT(Ctrl+C) 또는 SIGTERM 시 graceful shutdown을 수행합니다.

    2. 검증 모드 (--check):
       python -m oracle_cdc --config config/cdc_config.yaml --check
       → Oracle 사전 조건(ARCHIVELOG, supplemental logging, 권한)만 검증하고 종료합니다.
       → 종료 코드: 0=통과, 1=실패.

종료 코드:
    0: 정상 종료 또는 검증 통과.
    1: CDC 오류 또는 검증 실패.
    2: 예상치 못한 치명적 오류.

시그널 핸들링:
    SIGINT(Ctrl+C)와 SIGTERM을 캡처하여 CDCApp.stop()을 호출합니다.
    현재 처리 중인 배치를 완료한 후 안전하게 종료됩니다.
"""

from __future__ import annotations

import argparse
import logging
import signal
import sys

from oracle_cdc.app import CDCApp
from oracle_cdc.config import load_config
from oracle_cdc.errors import CDCError, PrerequisiteError
from oracle_cdc.source.oracle_conn import OracleConnectionPool
from oracle_cdc.source.prereq_checker import PrereqChecker


def _setup_logging(level: str, fmt: str) -> None:
    logging.basicConfig(level=getattr(logging, level.upper(), logging.INFO), format=fmt)


def _run_check(config_path: str) -> int:
    """Run Oracle prerequisite checks and exit."""
    config = load_config(config_path)
    _setup_logging(config.logging.level, config.logging.format)

    logger = logging.getLogger(__name__)
    logger.info("Running Oracle prerequisite checks...")

    pool = OracleConnectionPool(config.oracle)
    try:
        pool.connect()
        conn = pool.acquire()
        try:
            checker = PrereqChecker(conn)
            owners = list({t.owner for t in config.tables})
            checker.check_all(table_owners=owners)
            logger.info("All prerequisite checks PASSED")
            return 0
        except PrerequisiteError as e:
            logger.error("Prerequisite check FAILED: %s", e)
            return 1
        finally:
            pool.release(conn)
    except CDCError as e:
        logger.error("Connection failed: %s", e)
        return 1
    finally:
        pool.close()


def _run_cdc(config_path: str) -> int:
    """Run the main CDC loop."""
    config = load_config(config_path)
    _setup_logging(config.logging.level, config.logging.format)

    logger = logging.getLogger(__name__)

    app = CDCApp(config)

    # Signal handling for graceful shutdown
    def _signal_handler(signum, frame):
        sig_name = signal.Signals(signum).name
        logger.info("Received %s, initiating graceful shutdown...", sig_name)
        app.stop()

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    try:
        app.start()
        return 0
    except CDCError as e:
        logger.error("CDC error: %s", e)
        return 1
    except Exception:
        logger.exception("Fatal error")
        return 2


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="oracle-cdc",
        description="Oracle LogMiner CDC to PostgreSQL replication",
    )
    parser.add_argument(
        "--config", "-c",
        required=True,
        help="Path to YAML configuration file",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Run Oracle prerequisite checks and exit",
    )

    args = parser.parse_args()

    if args.check:
        sys.exit(_run_check(args.config))
    else:
        sys.exit(_run_cdc(args.config))


if __name__ == "__main__":
    main()
