# -*- coding: utf-8 -*-
"""公募基金全量页预计算快照的持久化读写。"""

from __future__ import annotations

import json
import logging
from datetime import datetime

from src.storage import DatabaseManager, PublicFundSnapshot

logger = logging.getLogger(__name__)

PUBLIC_FUND_SNAPSHOT_NAV_OVERVIEW = "nav_overview"
PUBLIC_FUND_SNAPSHOT_NAV_DEVIATION = "nav_deviation"
PUBLIC_FUND_SNAPSHOT_TYPES = frozenset({
    PUBLIC_FUND_SNAPSHOT_NAV_OVERVIEW,
    PUBLIC_FUND_SNAPSHOT_NAV_DEVIATION,
})
PUBLIC_FUND_SNAPSHOT_KEEP = 7


def load_latest_public_fund_snapshot(snapshot_type: str) -> dict | None:
    """读取指定类型的最新快照；表缺失或快照损坏时返回 None 以允许旧链路回退。"""
    if snapshot_type not in PUBLIC_FUND_SNAPSHOT_TYPES:
        raise ValueError(f"unsupported public fund snapshot type: {snapshot_type}")
    db = DatabaseManager()
    try:
        with db.get_session() as session:
            row = (
                session.query(PublicFundSnapshot)
                .filter(PublicFundSnapshot.snapshot_type == snapshot_type)
                .order_by(
                    PublicFundSnapshot.as_of_date.desc(),
                    PublicFundSnapshot.computed_at.desc(),
                )
                .first()
            )
            if row is None:
                return None
            payload = json.loads(row.payload_json)
            return {
                "snapshot_type": row.snapshot_type,
                "as_of_date": row.as_of_date,
                "computed_at": row.computed_at,
                "payload": payload,
            }
    except Exception as exc:
        logger.warning("Failed to load public fund snapshot type=%s: %s", snapshot_type, exc)
        return None


def save_public_fund_snapshot(
    snapshot_type: str,
    as_of_date: str,
    payload: dict,
    *,
    keep: int = PUBLIC_FUND_SNAPSHOT_KEEP,
) -> None:
    """UPSERT 一份类型+净值日的快照，并仅保留最近 keep 个日期。"""
    if snapshot_type not in PUBLIC_FUND_SNAPSHOT_TYPES:
        raise ValueError(f"unsupported public fund snapshot type: {snapshot_type}")
    if keep < 1:
        raise ValueError("keep must be >= 1")
    payload_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    db = DatabaseManager()
    with db.get_session() as session:
        row = (
            session.query(PublicFundSnapshot)
            .filter(
                PublicFundSnapshot.snapshot_type == snapshot_type,
                PublicFundSnapshot.as_of_date == as_of_date,
            )
            .one_or_none()
        )
        if row is None:
            session.add(PublicFundSnapshot(
                snapshot_type=snapshot_type,
                as_of_date=as_of_date,
                payload_json=payload_json,
                computed_at=datetime.now(),
            ))
        else:
            row.payload_json = payload_json
            row.computed_at = datetime.now()
        session.flush()

        stale_ids = [
            row_id
            for (row_id,) in (
                session.query(PublicFundSnapshot.id)
                .filter(PublicFundSnapshot.snapshot_type == snapshot_type)
                .order_by(
                    PublicFundSnapshot.as_of_date.desc(),
                    PublicFundSnapshot.computed_at.desc(),
                )
                .offset(keep)
                .all()
            )
        ]
        if stale_ids:
            session.query(PublicFundSnapshot).filter(
                PublicFundSnapshot.id.in_(stale_ids)
            ).delete(synchronize_session=False)
        session.commit()
