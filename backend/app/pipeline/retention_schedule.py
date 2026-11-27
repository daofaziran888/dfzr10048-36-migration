"""保留期限迁移：把旧保留期限迁移为带时区截止时间，作为全链路单一期限来源。

迁移完成后，同一份 RetentionSchedule 同时供三处消费，部署切换时不得各算各的：
- 架位登记的读取依赖（在途读取能否开始、能否继续到完成）
- 清理流水线（到期判定与清理确认）
- 恢复入口（是否仍可恢复）

迁移规则：
- 旧记录已登记来源时区的：按换算依据折算成 UTC 截止时间，来源时区与换算依据留档。
- 旧记录未登记来源时区的：标为「待核」，期限不生效——清理流水线不得清理，
  但旧编号仍可打开、仍可恢复，待值班员补录可信时区后刷新生效。
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

TZ_VERIFIED = "已核实"
TZ_PENDING = "待核"

UTC = timezone.utc

_LOCAL_TIME_FORMATS = ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d")
_TZ_PATTERN = re.compile(r"^UTC(?:([+-])(\d{1,2})(?::?(\d{2}))?)?$", re.IGNORECASE)
_EMPTY_MARKS = {"", "-", "无", "null", "None"}


def as_utc(moment: datetime) -> datetime:
    """把任意 datetime 归一到带时区的 UTC；naive 一律按 UTC 解释。"""
    if moment.tzinfo is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def utcnow() -> datetime:
    return datetime.now(UTC)


def is_blank(text: Any) -> bool:
    return str(text or "").strip() in _EMPTY_MARKS


def parse_source_timezone(text: str) -> timezone:
    """解析来源时区写法：UTC、UTC+8、UTC+08:00、UTC-5。"""
    match = _TZ_PATTERN.match(str(text).strip())
    if not match:
        raise ValueError(f"无法识别的来源时区：{text!r}（应为 UTC±H 或 UTC±HH:MM）")
    sign, hours, minutes = match.groups()
    if sign is None:
        return UTC
    offset = timedelta(hours=int(hours), minutes=int(minutes or 0))
    if sign == "-":
        offset = -offset
    if abs(offset) > timedelta(hours=14):
        raise ValueError(f"来源时区偏移超界：{text!r}")
    return timezone(offset)


def parse_local_time(text: str) -> datetime:
    """解析旧登记里的当地时刻（naive），时区由来源时区另行提供。"""
    text = str(text).strip()
    for fmt in _LOCAL_TIME_FORMATS:
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    raise ValueError(f"无法解析的当地时刻：{text!r}")


def _fmt(moment: datetime) -> str:
    return as_utc(moment).strftime("%Y-%m-%d %H:%M")


@dataclass
class RetentionSchedule:
    """一条归档的保留期限：旧值原文、来源时区、换算依据与 UTC 截止时间。"""

    legacy_retention: str            # 旧保留期限原值（天数或“当地18:00”之类登记）
    source_local_time: str = ""      # 旧登记写下的当地截止时刻（可空）
    legacy_archived_at: str = ""     # 旧登记写下的归档时刻（naive 当地时间文本，可空）
    archived_at_utc: datetime | None = None  # 归档时刻的 UTC 瞬时值（若已知）
    source_timezone: str = ""        # 已核实的来源时区；空 = 待核
    tz_status: str = TZ_PENDING
    conversion_basis: str = ""       # 换算依据（留档备查）
    verified_by: str = ""
    verified_at: str = ""
    deadline_utc: datetime | None = None

    @property
    def verified(self) -> bool:
        return self.tz_status == TZ_VERIFIED and self.deadline_utc is not None

    def is_expired(self, at: datetime | None = None) -> bool:
        """期限是否已过。待核记录期限未生效，不算过期，但也不许清理。"""
        if self.deadline_utc is None:
            return False
        return as_utc(at or utcnow()) > self.deadline_utc

    def set_deadline_utc(self, moment: datetime, *, basis: str, operator: str = "") -> None:
        """直接设定 UTC 截止时间（人工核对/旧测试覆盖路径），同样留档。"""
        self.deadline_utc = as_utc(moment)
        self.source_timezone = self.source_timezone or "UTC"
        self.tz_status = TZ_VERIFIED
        self.conversion_basis = basis
        self.verified_by = operator or self.verified_by
        self.verified_at = utcnow().isoformat()

    def to_dict(self) -> dict[str, Any]:
        return {
            "legacy_retention": self.legacy_retention,
            "source_local_time": self.source_local_time or "-",
            "source_timezone": self.source_timezone or "-",
            "tz_status": self.tz_status,
            "deadline_utc": self.deadline_utc.isoformat() if self.deadline_utc else "-",
            "conversion_basis": self.conversion_basis or "-",
            "verified_by": self.verified_by or "-",
            "verified_at": self.verified_at or "-",
        }


def _resolve_deadline(schedule: RetentionSchedule, tz_text: str) -> tuple[datetime, str]:
    """按已核实时区换算 UTC 截止时间，并给出换算依据。"""
    tz = parse_source_timezone(tz_text)
    if not is_blank(schedule.source_local_time):
        local = parse_local_time(schedule.source_local_time)
        deadline = local.replace(tzinfo=tz).astimezone(UTC)
        basis = f"当地截止 {schedule.source_local_time}（{tz_text}）换算为 UTC {_fmt(deadline)}"
        return deadline, basis
    days_text = str(schedule.legacy_retention).strip()
    if not days_text.isdigit():
        raise ValueError(
            f"旧保留期限 {schedule.legacy_retention!r} 既不是天数也没有当地截止时刻，无法换算"
        )
    days = int(days_text)
    if not is_blank(schedule.legacy_archived_at):
        local = parse_local_time(schedule.legacy_archived_at)
        start = local.replace(tzinfo=tz).astimezone(UTC)
        deadline = start + timedelta(days=days)
        basis = (
            f"归档时刻 {schedule.legacy_archived_at}（{tz_text}）+ 保留窗口 {days} 天，"
            f"换算为 UTC 截止 {_fmt(deadline)}"
        )
        return deadline, basis
    if schedule.archived_at_utc is not None:
        deadline = as_utc(schedule.archived_at_utc) + timedelta(days=days)
        basis = (
            f"归档时刻 {_fmt(schedule.archived_at_utc)}（UTC 瞬时值）+ 保留窗口 {days} 天，"
            f"UTC 截止 {_fmt(deadline)}；来源时区 {tz_text} 已核实留档"
        )
        return deadline, basis
    raise ValueError("旧记录缺少归档时刻，无法换算截止时间，请先补录归档时刻")


def apply_verified_timezone(
    schedule: RetentionSchedule, tz_text: str, *, operator: str, at: datetime | None = None,
) -> None:
    """值班员补核来源时区：换算 UTC 截止时间并把时区与依据留档。"""
    deadline, basis = _resolve_deadline(schedule, tz_text.strip())
    schedule.source_timezone = tz_text.strip().upper()
    schedule.tz_status = TZ_VERIFIED
    schedule.deadline_utc = deadline
    schedule.conversion_basis = basis
    schedule.verified_by = operator
    schedule.verified_at = as_utc(at or utcnow()).isoformat()


def migrate_legacy_retention(
    *,
    legacy_retention: str,
    source_local_time: str = "",
    legacy_archived_at: str = "",
    archived_at_utc: datetime | None = None,
    source_timezone: str = "",
    operator: str = "迁移",
    at: datetime | None = None,
) -> RetentionSchedule:
    """把一条旧保留期限登记迁移为带时区截止时间。

    已登记来源时区的立即换算生效；未登记来源时区的标为「待核」，
    期限暂不生效，等值班员补录可信时区。
    """
    schedule = RetentionSchedule(
        legacy_retention=str(legacy_retention),
        source_local_time="" if is_blank(source_local_time) else str(source_local_time).strip(),
        legacy_archived_at="" if is_blank(legacy_archived_at) else str(legacy_archived_at).strip(),
        archived_at_utc=as_utc(archived_at_utc) if archived_at_utc else None,
    )
    if is_blank(source_timezone):
        schedule.tz_status = TZ_PENDING
        schedule.conversion_basis = "旧记录未登记来源时区，期限待值班员补核"
        return schedule
    apply_verified_timezone(schedule, str(source_timezone), operator=operator, at=at)
    return schedule
