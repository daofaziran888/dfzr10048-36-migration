"""归档架位归档领域服务：把完成交付的媒体分片与字幕包按架位归档，产出归档条目数据集。

保留期限已迁移为带时区截止时间：本服务持有的架位登记（读取依赖、恢复入口）
与清理流水线（app.pipeline.archive_reclaimer）共用同一份期限，部署切换时
三处不得各算各的。已核实的来源时区与换算依据留档在架位登记上；
无时区的旧记录标为待核；已清理的原片不能再领取。
"""
from __future__ import annotations

from typing import Any
from datetime import datetime

from app.pipeline.archive_reclaimer import ArchiveEntry, ArchiveReclaimer
from app.pipeline.retention_schedule import is_blank
from app.services.base import BaseModuleService
from app.store import store

# 清理流水线单例：架位登记、恢复入口、清理确认都落到这一份期限上。
SHARED_RECLAIMER = ArchiveReclaimer()

# 列表新增迁移留档字段：来源本地时间、来源时区、期限状态、截止时刻UTC、换算依据。
RETENTION_FIELDS = ["来源本地时间", "来源时区", "期限状态", "截止时刻UTC", "换算依据"]


class ArchiveShelfService(BaseModuleService):
    MODULE = "archive_shelf"
    ENTITY = "归档条目"
    OPERATION_TERM = "归档"
    LIST_FIELDS = [
        "归档编号", "关联媒体源", "架位标识", "归档内容类别", "归档字节",
        "保留窗口", *RETENTION_FIELDS, "可恢复标记", "归档时间",
    ]
    REQUIRED_FIELDS = ["归档编号", "关联媒体源", "架位标识"]
    STATUS_ORDER = ["待归档", "已归档", "可恢复", "已清理"]
    ACTION_RULES = {"执行归档": "已归档", "标记可恢复": "可恢复", "确认清理": "已清理"}
    NEGATIVE_ACTIONS = []

    def __init__(self, reclaimer: ArchiveReclaimer | None = None) -> None:
        self.reclaimer = reclaimer or SHARED_RECLAIMER
        self.migrate_legacy_rows()

    # ---- 旧保留期限迁移 ----

    def migrate_legacy_rows(self) -> None:
        """把架位登记里的旧保留期限迁移进共享期限表（幂等），并回写期限字段。"""
        for row in store.rows(self.MODULE):
            code = str(row.get("归档编号", "")).strip()
            if not code:
                continue
            if self.reclaimer.find(code) is None:
                self.reclaimer.register(self._migrate_row(row))
            self.refresh_retention_row(row)

    def _migrate_row(self, row: dict[str, Any]) -> ArchiveEntry:
        retention = str(row.get("保留窗口", "")).strip()
        days = int(retention) if retention.isdigit() else 0
        bytes_text = str(row.get("归档字节") or "0").strip()
        entry = ArchiveEntry(
            archive_id=str(row.get("归档编号", "")).strip(),
            media_id=str(row.get("关联媒体源") or ""),
            shelf_label=str(row.get("架位标识") or ""),
            content_category=str(row.get("归档内容类别") or ""),
            archive_bytes=int(bytes_text) if bytes_text.isdigit() else 0,
            retention_days=days,
            source_local_time=str(row.get("来源本地时间", "")),
            source_timezone=str(row.get("来源时区", "")),
            legacy_archived_at=str(row.get("归档时间", "")),
            operator="迁移",
        )
        # 旧保留期限原文留档：天数以外的登记（如“当地18:00”）保留原值。
        if retention and not retention.isdigit():
            entry.schedule.legacy_retention = retention
        if row.get("status") == "已清理":
            entry.cleaned = True
            entry.revocable = False
            entry.files_released = True
        return entry

    def refresh_retention_row(self, row: dict[str, Any]) -> dict[str, Any]:
        """刷新架位登记的期限字段，与清理流水线保持同一份期限（两处一致）。"""
        code = str(row.get("归档编号", "")).strip()
        entry = self.reclaimer.find(code)
        if entry is None:
            return row
        schedule = entry.schedule
        row["来源本地时间"] = schedule.source_local_time or row.get("来源本地时间") or "-"
        row["来源时区"] = schedule.source_timezone or "-"
        row["期限状态"] = schedule.tz_status
        row["截止时刻UTC"] = (
            schedule.deadline_utc.isoformat() if schedule.deadline_utc else "-"
        )
        row["换算依据"] = schedule.conversion_basis or "-"
        row["可恢复标记"] = "是" if entry.can_restore() else "否"
        return row

    def _row_by_code(self, archive_code: str) -> dict[str, Any] | None:
        for row in store.rows(self.MODULE):
            if str(row.get("归档编号", "")).strip() == archive_code:
                return row
        return None

    def create_entry(self, values: dict[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
        """登记新架位：同步迁移进共享期限表，未给来源时区的标为待核。"""
        entry, missing = super().create_entry(values)
        if entry is not None:
            self.migrate_legacy_rows()
        return entry, missing

    # ---- 旧编号打开与读取依赖 ----

    def open_by_code(self, archive_code: str) -> dict[str, Any] | None:
        """旧编号仍可打开：按归档编号取回原架位登记（期限字段已刷新）。"""
        row = self._row_by_code(archive_code)
        if row is None:
            return None
        return self.refresh_retention_row(row)

    def begin_read(self, archive_code: str, at: datetime | None = None) -> tuple[str | None, str]:
        return self.reclaimer.begin_read(archive_code, at)

    def finish_read(self, token: str) -> tuple[bool, str]:
        return self.reclaimer.finish_read(token)

    def read_status(self, archive_code: str) -> tuple[dict[str, Any] | None, str]:
        """回到旧编号核对在途读取能否完成、文件是否实际释放。"""
        status, msg = self.reclaimer.read_status(archive_code)
        row = self._row_by_code(archive_code)
        if status is not None and row is not None:
            status["架位状态"] = row.get("status", "")
        return status, msg

    # ---- 恢复入口 ----

    def restore(self, archive_code: str, at: datetime | None = None) -> tuple[bool, str]:
        ok, msg = self.reclaimer.restore(archive_code, at)
        row = self._row_by_code(archive_code)
        if row is not None:
            self.refresh_retention_row(row)
        return ok, msg

    # ---- 清理确认 ----

    def confirm_cleanup(
        self, archive_code: str, at: datetime | None = None, release: Any = None,
    ) -> tuple[bool, str]:
        """清理确认：只有清理流水线真实释放原片后，架位登记才落已清理。"""
        ok, msg = self.reclaimer.confirm_cleanup(archive_code, at, release)
        row = self._row_by_code(archive_code)
        if row is not None:
            if ok:
                entry = self.reclaimer.find(archive_code)
                if entry is not None and entry.cleaned:
                    row["status"] = "已清理"
                    row["pending"] = False
            self.refresh_retention_row(row)
        return ok, msg

    # ---- 值班员补核来源时区 ----

    def verify_timezone(
        self, archive_code: str, source_timezone: str,
        operator: str = "值班员", at: datetime | None = None,
    ) -> tuple[bool, str]:
        """补录可信来源时区：换算生效后刷新架位登记，两处期限一致。"""
        ok, msg = self.reclaimer.verify_timezone(
            archive_code, source_timezone, operator=operator, at=at,
        )
        row = self._row_by_code(archive_code)
        if row is not None:
            self.refresh_retention_row(row)
        return ok, msg

    # ---- 动作分派（状态流转只允许在服务层改） ----

    def run_action(
        self, entry_id: int, action: str, remark: str | None = None,
    ) -> tuple[dict[str, Any] | None, str]:
        row = store.find(self.MODULE, entry_id)
        if row is None:
            return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
        code = str(row.get("归档编号", "")).strip()
        if action == "确认清理":
            ok, msg = self.confirm_cleanup(code)
            return (row, msg) if ok else (None, msg)
        if action == "标记可恢复":
            ok, msg = self.reclaimer.restore(code)
            if not ok:
                return None, msg
            row["status"] = "可恢复"
            row["pending"] = False
            self.refresh_retention_row(row)
            return row, f"{self.ENTITY}已{action}"
        if action == "补录来源时区":
            tz_text = (remark or "").strip()
            if is_blank(tz_text):
                return None, "请在备注中填写可信来源时区（如 UTC+8、UTC+0）"
            ok, msg = self.verify_timezone(code, tz_text)
            return (row, msg) if ok else (None, msg)
        return super().run_action(entry_id, action)
