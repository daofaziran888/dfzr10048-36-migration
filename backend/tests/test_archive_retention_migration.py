"""归档架位保留期限迁移场景测试。

场景主线：
- 旧保留期限迁移为带时区截止时间，读取依赖、清理流水线、恢复入口共用同一份期限
- 甲乙都写当地 18:00，分别来自 UTC+8 和 UTC+0，12:00 UTC 时仅甲过期
- 甲的下载 09:59 UTC 开始，截止时还在读，与同时刻提交的清理确认冲突
- 回到旧编号核对在途读取能否完成、文件是否实际释放；清理失败可再确认
- 未释放前不能假报已清理；已清理的原片不能再领取
- 无时区的旧示例数据丙标为待核，补录可信时区后两处期限一致，乙仍可恢复
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from app.pipeline.archive_reclaimer import ArchiveReclaimer
from app.pipeline.retention_schedule import (
    TZ_PENDING,
    TZ_VERIFIED,
    migrate_legacy_retention,
    parse_source_timezone,
)
from app.services.archive_shelf import ArchiveShelfService

UTC = timezone.utc

# 场景时钟：甲乙都写当地 18:00；甲来自 UTC+8 → 10:00 UTC，乙来自 UTC+0 → 18:00 UTC。
JIA_DEADLINE = datetime(2026, 11, 27, 10, 0, tzinfo=UTC)
YI_DEADLINE = datetime(2026, 11, 27, 18, 0, tzinfo=UTC)
DOWNLOAD_START = datetime(2026, 11, 27, 9, 59, tzinfo=UTC)   # 甲的下载开始
NOON = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)              # 核对时刻
READ_DONE = datetime(2026, 11, 27, 12, 5, tzinfo=UTC)         # 在途读取完成
RECONFIRM = datetime(2026, 11, 27, 12, 6, tzinfo=UTC)         # 再次确认清理
# 丙：旧登记 2026-10-20 09:30（当地）+ 30 天，补录 UTC+8 后 → 2026-11-19 01:30 UTC。
BING_DEADLINE = datetime(2026, 11, 19, 1, 30, tzinfo=UTC)


def make_jia_yi() -> tuple[ArchiveReclaimer, object, object]:
    """甲乙两条归档：都写当地 18:00，来源时区分别 UTC+8 / UTC+0。"""
    reclaimer = ArchiveReclaimer()
    jia = reclaimer.archive_media(
        "ARCS-JIA", "MEDI-A", "SHELF-A01", "媒体分片", 1024, 0,
        source_local_time="2026-11-27 18:00", source_timezone="UTC+8",
    )
    yi = reclaimer.archive_media(
        "ARCS-YI", "MEDI-B", "SHELF-B01", "字幕包", 512, 0,
        source_local_time="2026-11-27 18:00", source_timezone="UTC+0",
    )
    return reclaimer, jia, yi


class TestTimezoneMigration:
    """旧保留期限 → 带时区截止时间的换算与留档。"""

    def test_local_1800_converted_by_source_timezone(self):
        _, jia, yi = make_jia_yi()
        assert jia.expires_at == JIA_DEADLINE   # 当地 18:00 @ UTC+8 → 10:00 UTC
        assert yi.expires_at == YI_DEADLINE     # 当地 18:00 @ UTC+0 → 18:00 UTC

    def test_verified_timezone_and_basis_kept(self):
        _, jia, yi = make_jia_yi()
        assert jia.schedule.tz_status == TZ_VERIFIED
        assert jia.schedule.source_timezone == "UTC+8"
        assert "UTC+8" in jia.schedule.conversion_basis
        assert "10:00" in jia.schedule.conversion_basis
        assert yi.schedule.source_timezone == "UTC+0"
        assert "18:00" in yi.schedule.conversion_basis

    def test_only_jia_expired_at_noon_utc(self):
        reclaimer, jia, yi = make_jia_yi()
        assert jia.schedule.is_expired(NOON)
        assert not yi.schedule.is_expired(NOON)
        # 同一时刻走恢复入口：甲不可恢复，乙仍可恢复
        ok_jia, _ = reclaimer.restore("ARCS-JIA", at=NOON)
        ok_yi, _ = reclaimer.restore("ARCS-YI", at=NOON)
        assert not ok_jia
        assert ok_yi

    def test_legacy_record_without_timezone_marked_pending(self):
        schedule = migrate_legacy_retention(
            legacy_retention="30", legacy_archived_at="2026-10-20 09:30",
        )
        assert schedule.tz_status == TZ_PENDING
        assert schedule.deadline_utc is None
        assert "待" in schedule.conversion_basis

    def test_parse_source_timezone_variants(self):
        assert parse_source_timezone("UTC").utcoffset(None) == timedelta(0)
        assert parse_source_timezone("UTC+8").utcoffset(None) == timedelta(hours=8)
        assert parse_source_timezone("UTC+08:00").utcoffset(None) == timedelta(hours=8)
        assert parse_source_timezone("UTC-5").utcoffset(None) == -timedelta(hours=5)
        with pytest.raises(ValueError):
            parse_source_timezone("GMT+8")


class TestInflightReadVsCleanup:
    """甲：截止时在途读取与清理确认冲突，旧编号可核对，失败可再确认。"""

    def test_download_started_before_deadline_allowed(self):
        reclaimer, _, _ = make_jia_yi()
        token, msg = reclaimer.begin_read("ARCS-JIA", at=DOWNLOAD_START)
        assert token is not None
        assert "已开始" in msg

    def test_new_read_rejected_after_deadline(self):
        reclaimer, _, _ = make_jia_yi()
        token, msg = reclaimer.begin_read("ARCS-JIA", at=NOON)
        assert token is None
        assert "截止" in msg

    def test_cleanup_conflicts_with_inflight_read(self):
        reclaimer, jia, _ = make_jia_yi()
        token, _ = reclaimer.begin_read("ARCS-JIA", at=DOWNLOAD_START)
        # 另一人在 12:00 UTC 提交清理确认：与在途读取冲突，清理失败
        ok, msg = reclaimer.confirm_cleanup("ARCS-JIA", at=NOON)
        assert not ok
        assert "在途读取" in msg
        # 未释放前不能假报已清理
        assert not jia.cleaned
        assert not jia.files_released

    def test_old_id_check_inflight_and_release(self):
        reclaimer, _, _ = make_jia_yi()
        token, _ = reclaimer.begin_read("ARCS-JIA", at=DOWNLOAD_START)
        reclaimer.confirm_cleanup("ARCS-JIA", at=NOON)
        # 回到旧编号核对：在途读取仍可完成，文件未实际释放
        status, msg = reclaimer.read_status("ARCS-JIA")
        assert status["inflight_count"] == 1
        assert status["inflight_can_finish"]
        assert not status["files_released"]
        assert not status["cleaned"]
        ok, _ = reclaimer.finish_read(token)
        assert ok

    def test_cleanup_reconfirm_after_read_finished(self):
        reclaimer, jia, _ = make_jia_yi()
        token, _ = reclaimer.begin_read("ARCS-JIA", at=DOWNLOAD_START)
        failed, _ = reclaimer.confirm_cleanup("ARCS-JIA", at=NOON)
        assert not failed
        reclaimer.finish_read(token)
        # 清理失败可再确认：读取完成后再次确认，原片释放，落已清理
        ok, msg = reclaimer.confirm_cleanup("ARCS-JIA", at=RECONFIRM)
        assert ok
        assert jia.cleaned
        assert jia.files_released
        # 已清理的原片不能再领取
        token2, msg2 = reclaimer.begin_read("ARCS-JIA", at=RECONFIRM)
        assert token2 is None
        assert "已清理" in msg2
        ok3, msg3 = reclaimer.restore("ARCS-JIA", at=RECONFIRM)
        assert not ok3
        assert "已清理" in msg3

    def test_no_false_clean_before_actual_release(self):
        reclaimer, jia, _ = make_jia_yi()
        # 存储侧释放失败：不得假报已清理
        ok, msg = reclaimer.confirm_cleanup("ARCS-JIA", at=NOON, release=False)
        assert not ok
        assert "未实际释放" in msg
        assert not jia.cleaned
        # 释放成功后再次确认才落已清理
        ok, _ = reclaimer.confirm_cleanup("ARCS-JIA", at=NOON, release=True)
        assert ok
        assert jia.cleaned

    def test_cleanup_before_deadline_rejected(self):
        reclaimer, _, _ = make_jia_yi()
        ok, msg = reclaimer.confirm_cleanup("ARCS-YI", at=NOON)
        assert not ok
        assert "未到期" in msg

    def test_clean_expired_sweep_respects_inflight(self):
        reclaimer, jia, yi = make_jia_yi()
        reclaimer.begin_read("ARCS-JIA", at=DOWNLOAD_START)
        cleaned = reclaimer.clean_expired(at=NOON)
        assert cleaned == []          # 甲有在途读取，乙未到期
        assert not jia.cleaned
        assert not yi.cleaned

    def test_yi_still_restorable_after_jia_cleaned(self):
        reclaimer, jia, yi = make_jia_yi()
        token, _ = reclaimer.begin_read("ARCS-JIA", at=DOWNLOAD_START)
        reclaimer.confirm_cleanup("ARCS-JIA", at=NOON)
        reclaimer.finish_read(token)
        reclaimer.confirm_cleanup("ARCS-JIA", at=RECONFIRM)
        assert jia.cleaned
        # 乙仍可恢复
        ok, msg = reclaimer.restore("ARCS-YI", at=RECONFIRM)
        assert ok
        assert not yi.cleaned


class TestPendingTimezoneRecord:
    """丙：无时区的旧记录标为待核，补录可信时区后期限生效。"""

    def make_bing(self) -> ArchiveReclaimer:
        reclaimer = ArchiveReclaimer()
        reclaimer.archive_media(
            "ARCS-BING", "MEDI-C", "SHELF-C01", "全部内容", 2048, 30,
            legacy_archived_at="2026-10-20 09:30",
        )
        return reclaimer

    def test_pending_record_not_cleanable(self):
        reclaimer = self.make_bing()
        ok, msg = reclaimer.confirm_cleanup("ARCS-BING", at=NOON)
        assert not ok
        assert "待核" in msg
        assert reclaimer.clean_expired(at=NOON) == []

    def test_pending_record_still_open_and_restorable(self):
        reclaimer = self.make_bing()
        ok, msg = reclaimer.restore("ARCS-BING", at=NOON)
        assert ok
        assert "待核" in msg
        token, _ = reclaimer.begin_read("ARCS-BING", at=NOON)
        assert token is not None

    def test_verify_timezone_activates_deadline(self):
        reclaimer = self.make_bing()
        ok, msg = reclaimer.verify_timezone(
            "ARCS-BING", "UTC+8", operator="值班员", at=NOON,
        )
        assert ok
        entry = reclaimer.find("ARCS-BING")
        assert entry.schedule.tz_status == TZ_VERIFIED
        assert entry.expires_at == BING_DEADLINE
        assert "UTC+8" in entry.schedule.conversion_basis
        assert entry.schedule.verified_by == "值班员"
        # 期限生效后三处一致：已过期 → 恢复拒绝、新读取拒绝、清理放行
        ok_restore, _ = reclaimer.restore("ARCS-BING", at=NOON)
        assert not ok_restore
        token, _ = reclaimer.begin_read("ARCS-BING", at=NOON)
        assert token is None
        ok_clean, _ = reclaimer.confirm_cleanup("ARCS-BING", at=NOON)
        assert ok_clean

    def test_verify_invalid_timezone_rejected(self):
        reclaimer = self.make_bing()
        ok, msg = reclaimer.verify_timezone("ARCS-BING", "北京时间")
        assert not ok
        assert reclaimer.find("ARCS-BING").schedule.tz_status == TZ_PENDING


class TestShelfServiceMigration:
    """架位登记侧：旧示例数据迁移、两处期限一致、动作流转。"""

    def test_seed_rows_migrated_on_service_init(self):
        svc = ArchiveShelfService(reclaimer=ArchiveReclaimer())
        jia = svc.open_by_code("ARCS-0004")
        yi = svc.open_by_code("ARCS-0005")
        bing = svc.open_by_code("ARCS-0006")
        # 甲乙已核实：当地 18:00 各按来源时区换算
        assert jia["期限状态"] == TZ_VERIFIED
        assert jia["截止时刻UTC"] == JIA_DEADLINE.isoformat()
        assert yi["截止时刻UTC"] == YI_DEADLINE.isoformat()
        # 丙无时区 → 待核
        assert bing["期限状态"] == TZ_PENDING
        assert bing["截止时刻UTC"] == "-"

    def test_bing_verify_then_two_sides_consistent(self):
        svc = ArchiveShelfService(reclaimer=ArchiveReclaimer())
        # 待核时清理被拒绝
        ok, msg = svc.confirm_cleanup("ARCS-0006", at=NOON)
        assert not ok and "待核" in msg
        # 值班员补录可信时区
        ok, msg = svc.verify_timezone("ARCS-0006", "UTC+8", operator="值班员小周", at=NOON)
        assert ok
        # 刷新后两处期限须一致：架位登记 == 清理流水线
        row = svc.open_by_code("ARCS-0006")
        entry = svc.reclaimer.find("ARCS-0006")
        assert row["期限状态"] == TZ_VERIFIED
        assert row["截止时刻UTC"] == entry.schedule.deadline_utc.isoformat()
        assert row["换算依据"] == entry.schedule.conversion_basis
        assert "UTC+8" in row["换算依据"]
        assert entry.schedule.deadline_utc == BING_DEADLINE
        assert entry.schedule.verified_by == "值班员小周"
        # 乙仍可恢复
        ok, _ = svc.restore("ARCS-0005", at=NOON)
        assert ok

    def test_jia_inflight_conflict_via_service(self):
        svc = ArchiveShelfService(reclaimer=ArchiveReclaimer())
        # 甲的下载 09:59 UTC 开始
        token, _ = svc.begin_read("ARCS-0004", at=DOWNLOAD_START)
        assert token is not None
        # 截止后另一人提交清理确认：冲突，架位登记不假报已清理
        ok, msg = svc.confirm_cleanup("ARCS-0004", at=NOON)
        assert not ok
        assert "在途读取" in msg
        row = svc.open_by_code("ARCS-0004")
        assert row["status"] != "已清理"
        # 回到旧编号核对：在途读取可完成，文件未释放
        status, _ = svc.read_status("ARCS-0004")
        assert status["inflight_count"] == 1
        assert status["inflight_can_finish"]
        assert not status["files_released"]
        ok, _ = svc.finish_read(token)
        assert ok
        # 再确认：原片释放，架位登记与流水线同落已清理
        ok, _ = svc.confirm_cleanup("ARCS-0004", at=RECONFIRM)
        assert ok
        row = svc.open_by_code("ARCS-0004")
        assert row["status"] == "已清理"
        assert row["可恢复标记"] == "否"
        # 已清理的原片不能再领取
        token2, msg2 = svc.begin_read("ARCS-0004", at=RECONFIRM)
        assert token2 is None
        assert "已清理" in msg2

    def test_run_action_timezone_requires_remark(self):
        svc = ArchiveShelfService(reclaimer=ArchiveReclaimer())
        row = svc.open_by_code("ARCS-0006")
        entry, msg = svc.run_action(int(row["id"]), "补录来源时区")
        assert entry is None
        assert "时区" in msg

    def test_run_action_cleanup_failure_keeps_status(self):
        svc = ArchiveShelfService(reclaimer=ArchiveReclaimer())
        svc.begin_read("ARCS-0004", at=DOWNLOAD_START)
        row = svc.open_by_code("ARCS-0004")
        entry, msg = svc.run_action(int(row["id"]), "确认清理")
        # 真实时钟下甲已过期（2026-11-27 10:00 UTC 之后），但有在途读取 → 冲突失败
        if svc.reclaimer.find("ARCS-0004").schedule.is_expired():
            assert entry is None
            assert svc.open_by_code("ARCS-0004")["status"] != "已清理"


class TestRetentionApi:
    """接口层：补录来源时区经 remark 透传，两处期限一致。"""

    def test_verify_timezone_via_api(self):
        from app.routers.resource import create_entry, run_action
        from app.schemas import ActionPayload, EntryPayload
        from app.services.archive_shelf import SHARED_RECLAIMER

        result = create_entry("archive_shelf", EntryPayload(values={
            "归档编号": "ARCS-9001", "关联媒体源": "MEDI-0001", "架位标识": "SHELF-API-01",
            "归档内容类别": "媒体分片", "归档字节": "1024", "保留窗口": "当地18:00",
            "来源本地时间": "2027-01-01 18:00", "来源时区": "-",
            "可恢复标记": "是", "归档时间": "2026-11-27 09:00",
        }))
        assert result.ok
        entry = result.entry
        assert entry["期限状态"] == TZ_PENDING

        # 不带时区 → 拒绝
        rejected = run_action("archive_shelf", int(entry["id"]),
                              ActionPayload(action="补录来源时区"))
        assert not rejected.ok

        # 值班员补录 UTC+0 → 生效，两处期限一致
        verified = run_action("archive_shelf", int(entry["id"]),
                              ActionPayload(action="补录来源时区", remark="UTC+0"))
        assert verified.ok
        assert verified.entry["期限状态"] == TZ_VERIFIED
        pipeline_entry = SHARED_RECLAIMER.find("ARCS-9001")
        assert verified.entry["截止时刻UTC"] == pipeline_entry.schedule.deadline_utc.isoformat()
        assert verified.entry["换算依据"] == pipeline_entry.schedule.conversion_basis

        # 未到期不能清理（2027-01-01 18:00 UTC 截止）
        cleaned = run_action("archive_shelf", int(entry["id"]),
                             ActionPayload(action="确认清理"))
        assert not cleaned.ok
        assert "未到期" in cleaned.message
