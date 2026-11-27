"""归档回收器：架位归档与带时区保留期限管理（清理流水线侧）。

核心行为：
- 旧保留期限迁移为带时区截止时间，同一份期限供读取依赖、清理流水线、恢复入口消费
- 旧编号仍可打开；无时区的旧记录标为待核，期限未生效前不得清理
- 截止前开始的在途读取允许读到完成；清理确认与在途读取冲突时清理失败，可再确认
- 原片实际释放前不得假报已清理；已清理的原片不能再领取
"""
from __future__ import annotations

from typing import Any, Callable
from datetime import datetime, timedelta

from app.pipeline.retention_schedule import (
    TZ_PENDING,
    RetentionSchedule,
    apply_verified_timezone,
    as_utc,
    migrate_legacy_retention,
    utcnow,
)


class ArchiveEntry:
    """归档条目：架位信息 + 单一来源的保留期限 + 在途读取台账。"""

    def __init__(
        self, archive_id: str, media_id: str, shelf_label: str,
        content_category: str, archive_bytes: int, retention_days: int = 90,
        *,
        source_local_time: str = "", source_timezone: str = "",
        legacy_archived_at: str = "", archived_at: datetime | None = None,
        operator: str = "迁移",
    ):
        self.archive_id = archive_id
        self.media_id = media_id
        self.shelf_label = shelf_label
        self.content_category = content_category
        self.archive_bytes = archive_bytes
        self.archived_at = as_utc(archived_at) if archived_at else utcnow()
        self.schedule: RetentionSchedule = migrate_legacy_retention(
            legacy_retention=str(retention_days),
            source_local_time=source_local_time,
            legacy_archived_at=legacy_archived_at,
            archived_at_utc=self.archived_at,
            source_timezone=source_timezone,
            operator=operator,
        )
        self.revocable = True
        self.cleaned = False
        self.cleaned_at: datetime | None = None
        self.files_released = False
        self._reads: dict[str, datetime] = {}
        self._read_seq = 0

    @property
    def retention_days(self) -> str:
        """旧保留期限原值（留档，便于回查迁移前登记）。"""
        return self.schedule.legacy_retention

    @property
    def expires_at(self) -> datetime | None:
        """带时区截止时间（UTC）。待核记录期限未生效，为 None。"""
        return self.schedule.deadline_utc

    @expires_at.setter
    def expires_at(self, moment: datetime) -> None:
        """人工核对直接设定 UTC 截止时间（旧记录补核路径），依据留档。"""
        self.schedule.set_deadline_utc(
            moment, basis=f"人工核对直接设定 UTC 截止 {as_utc(moment):%Y-%m-%d %H:%M}",
            operator="人工核对",
        )

    def can_restore(self, as_of: datetime | None = None) -> bool:
        """恢复入口：未清理且期限未过（待核记录期限未生效，仍可恢复）。"""
        return not self.cleaned and not self.schedule.is_expired(as_of)

    def days_until_expiry(self, as_of: datetime | None = None) -> int | None:
        """距离到期还有多少天；待核记录期限未生效，返回 None。"""
        if self.schedule.deadline_utc is None:
            return None
        check = as_utc(as_of) if as_of else utcnow()
        delta = (self.schedule.deadline_utc - check).days
        return max(0, delta)

    # ---- 在途读取（读取依赖） ----

    def begin_read(self, at: datetime | None = None) -> str:
        """登记一条读取。调用方需先经 ArchiveReclaimer.begin_read 做准入判断。"""
        self._read_seq += 1
        token = f"READ-{self.archive_id}-{self._read_seq:04d}"
        self._reads[token] = as_utc(at) if at else utcnow()
        return token

    def finish_read(self, token: str) -> bool:
        """在途读取完成。截止前开始的读取，截止后仍允许读到完成。"""
        return self._reads.pop(token, None) is not None

    def inflight_reads(self) -> dict[str, str]:
        return {token: started.isoformat() for token, started in self._reads.items()}

    def has_inflight_reads(self) -> bool:
        return bool(self._reads)

    def release_files(self) -> bool:
        """实际释放原片文件：仍有在途读取占用时释放失败，不得假报已清理。"""
        if self._reads:
            return False
        self.files_released = True
        return True

    def to_dict(self) -> dict[str, Any]:
        return {
            "archive_id": self.archive_id,
            "media_id": self.media_id,
            "shelf_label": self.shelf_label,
            "content_category": self.content_category,
            "archive_bytes": self.archive_bytes,
            "retention_days": self.retention_days,
            "archived_at": self.archived_at.isoformat(),
            "expires_at": self.expires_at.isoformat() if self.expires_at else "-",
            "revocable": self.revocable,
            "cleaned": self.cleaned,
            "cleaned_at": self.cleaned_at.isoformat() if self.cleaned_at else "-",
            "files_released": self.files_released,
            "inflight_reads": self.inflight_reads(),
            "retention": self.schedule.to_dict(),
        }


class ArchiveReclaimer:
    """归档回收器：恢复入口、读取依赖与清理流水线共用同一份期限。"""

    def __init__(self) -> None:
        self._archives: list[ArchiveEntry] = []

    def find(self, archive_id: str) -> ArchiveEntry | None:
        """旧编号仍可打开：按归档编号找到原架位登记。"""
        for entry in self._archives:
            if entry.archive_id == archive_id:
                return entry
        return None

    def register(self, entry: ArchiveEntry) -> ArchiveEntry:
        """登记归档条目（幂等）：同一归档编号只保留一份期限。"""
        existing = self.find(entry.archive_id)
        if existing is not None:
            return existing
        self._archives.append(entry)
        return entry

    def archive_media(
        self, archive_id: str, media_id: str, shelf_label: str,
        content_category: str, archive_bytes: int, retention_days: int = 90,
        *,
        source_local_time: str = "", source_timezone: str = "",
        legacy_archived_at: str = "", archived_at: datetime | None = None,
        operator: str = "迁移",
    ) -> ArchiveEntry:
        """归档一个媒体源的内容；旧保留期限同步迁移为带时区截止时间。"""
        entry = ArchiveEntry(
            archive_id=archive_id, media_id=media_id,
            shelf_label=shelf_label, content_category=content_category,
            archive_bytes=archive_bytes, retention_days=retention_days,
            source_local_time=source_local_time, source_timezone=source_timezone,
            legacy_archived_at=legacy_archived_at, archived_at=archived_at,
            operator=operator,
        )
        return self.register(entry)

    def verify_timezone(
        self, archive_id: str, source_timezone: str,
        *, operator: str = "值班员", at: datetime | None = None,
    ) -> tuple[bool, str]:
        """值班员补核来源时区：换算 UTC 截止时间，时区与换算依据留档。"""
        entry = self.find(archive_id)
        if entry is None:
            return False, f"归档 {archive_id} 不存在"
        try:
            apply_verified_timezone(
                entry.schedule, source_timezone, operator=operator, at=at,
            )
        except ValueError as exc:
            return False, f"归档 {archive_id} 时区补核失败：{exc}"
        deadline = entry.schedule.deadline_utc
        return True, (
            f"归档 {archive_id} 来源时区已补核为 {entry.schedule.source_timezone}，"
            f"UTC 截止 {as_utc(deadline):%Y-%m-%d %H:%M}（{entry.schedule.conversion_basis}）"
        )

    # ---- 读取依赖 ----

    def begin_read(self, archive_id: str, at: datetime | None = None) -> tuple[str | None, str]:
        """开始读取（领取原片）。已清理不能再领取；已到期不能开始新读取。"""
        entry = self.find(archive_id)
        if entry is None:
            return None, f"归档 {archive_id} 不存在"
        if entry.cleaned:
            return None, f"归档 {archive_id} 已清理，原片不能再领取"
        moment = as_utc(at) if at else utcnow()
        if entry.schedule.is_expired(moment):
            deadline = as_utc(entry.schedule.deadline_utc)
            return None, (
                f"归档 {archive_id} 保留期限已于 UTC {deadline:%Y-%m-%d %H:%M} 截止，"
                "不能开始新读取"
            )
        token = entry.begin_read(moment)
        return token, f"归档 {archive_id} 读取已开始（{token}）"

    def finish_read(self, token: str) -> tuple[bool, str]:
        """结束读取。截止前开始的在途读取，截止后仍可读到完成。"""
        for entry in self._archives:
            if token in entry._reads:
                entry.finish_read(token)
                return True, f"读取 {token} 已完成（归档 {entry.archive_id}）"
        return False, f"读取 {token} 不存在或已完成"

    def read_status(self, archive_id: str) -> tuple[dict[str, Any] | None, str]:
        """回到旧编号核对：在途读取是否还能完成、文件是否实际释放。"""
        entry = self.find(archive_id)
        if entry is None:
            return None, f"归档 {archive_id} 不存在"
        inflight = entry.inflight_reads()
        status = {
            "archive_id": archive_id,
            "inflight_reads": inflight,
            "inflight_count": len(inflight),
            "inflight_can_finish": True,
            "files_released": entry.files_released,
            "cleaned": entry.cleaned,
            "deadline_utc": entry.expires_at.isoformat() if entry.expires_at else "-",
            "tz_status": entry.schedule.tz_status,
        }
        if inflight:
            msg = f"归档 {archive_id} 有 {len(inflight)} 条在途读取，截止前开始，仍可读到完成"
        elif entry.files_released:
            msg = f"归档 {archive_id} 无在途读取，原片已实际释放"
        else:
            msg = f"归档 {archive_id} 无在途读取，原片尚未释放"
        return status, msg

    # ---- 恢复入口 ----

    def restore(self, archive_id: str, at: datetime | None = None) -> tuple[bool, str]:
        """尝试恢复归档内容（与读取、清理共用同一份期限）。"""
        entry = self.find(archive_id)
        if entry is None:
            return False, f"归档 {archive_id} 不存在"
        if entry.cleaned:
            return False, f"归档 {archive_id} 已清理，不可恢复"
        moment = as_utc(at) if at else utcnow()
        if entry.schedule.is_expired(moment):
            deadline = as_utc(entry.schedule.deadline_utc)
            return False, (
                f"归档 {archive_id} 保留期限已于 UTC {deadline:%Y-%m-%d %H:%M} 截止，不可恢复"
            )
        if entry.schedule.tz_status == TZ_PENDING:
            return True, f"归档 {archive_id} 来源时区待核，期限未生效，旧记录仍可恢复"
        remaining = entry.days_until_expiry(moment)
        return True, f"归档 {archive_id} 可恢复，剩余 {remaining} 天"

    # ---- 清理流水线 ----

    def confirm_cleanup(
        self, archive_id: str, at: datetime | None = None,
        release: Callable[[ArchiveEntry], bool] | bool | None = None,
    ) -> tuple[bool, str]:
        """清理确认：到期 + 无在途读取 + 原片实际释放，三者齐备才允许标记已清理。

        清理失败（在途冲突/释放失败）不落下已清理标记，可稍后再次确认。
        """
        entry = self.find(archive_id)
        if entry is None:
            return False, f"归档 {archive_id} 不存在"
        if entry.cleaned:
            return True, f"归档 {archive_id} 已清理，无需重复确认"
        if entry.schedule.tz_status == TZ_PENDING:
            return False, f"归档 {archive_id} 来源时区待核，期限未生效，不能清理"
        moment = as_utc(at) if at else utcnow()
        if not entry.schedule.is_expired(moment):
            deadline = as_utc(entry.schedule.deadline_utc)
            return False, (
                f"归档 {archive_id} 保留期限未到期（UTC 截止 {deadline:%Y-%m-%d %H:%M}），不能清理"
            )
        inflight = entry.inflight_reads()
        if inflight:
            return False, (
                f"归档 {archive_id} 有 {len(inflight)} 条在途读取（{', '.join(inflight)}），"
                "清理与在途读取冲突，本次清理失败，可稍后再确认"
            )
        if callable(release):
            released = bool(release(entry))
        elif release is None:
            released = entry.release_files()
        else:
            released = bool(release)
            if released:
                entry.files_released = True
        if not released:
            return False, (
                f"归档 {archive_id} 原片未实际释放，不能假报已清理，可释放后再确认"
            )
        entry.cleaned = True
        entry.revocable = False
        entry.cleaned_at = moment
        return True, f"归档 {archive_id} 原片已释放，确认清理完成"

    def clean_expired(self, at: datetime | None = None) -> list[str]:
        """清理已过期的归档条目：待核、未到期、有在途读取的一律跳过。"""
        moment = as_utc(at) if at else utcnow()
        cleaned = []
        for entry in self._archives:
            if entry.cleaned or entry.schedule.tz_status == TZ_PENDING:
                continue
            if not entry.schedule.is_expired(moment):
                continue
            ok, _ = self.confirm_cleanup(entry.archive_id, moment)
            if ok:
                cleaned.append(entry.archive_id)
        return cleaned

    def snapshot(self) -> dict[str, Any]:
        return {
            "archives": [a.to_dict() for a in self._archives],
            "total_archived": len(self._archives),
            "restorable": sum(1 for a in self._archives if a.can_restore()),
            "cleaned": sum(1 for a in self._archives if a.cleaned),
            "pending_tz": sum(
                1 for a in self._archives if a.schedule.tz_status == TZ_PENDING
            ),
            "inflight_reads": sum(len(a._reads) for a in self._archives),
        }
