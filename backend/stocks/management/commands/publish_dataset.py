"""手工发布数据集 Manifest。

用法示例：

    python manage.py publish_dataset --dataset-id cn-stock-daily --version 2026-08-11

默认对日线三张表（none/qfq/hfq）做质量检查，并以 current_view 模式构建
Manifest 并发布：只记录表名、覆盖日期与 hash，不做版本冻结、不创建发布级视图。
质量检查未通过时默认拒绝发布；``--allow-failed`` 供人工强制发布，
此时应把原因记入审计。

发布后输出 Helix 登记所需的字段，便于管理员抄录或核对。
"""

from dataclasses import replace
from datetime import date

from django.core.management.base import BaseCommand, CommandError

from db.db_pool import get_conn, put_conn
from stocks.dataset_manifest import DatasetSpec, ManifestBuildError, build_manifest
from stocks.dataset_publish import PublishError, publish_manifest
from stocks.dataset_quality import (
    QualityCheckError,
    assert_publishable,
    check_dataset_quality,
    to_helix_quality_status,
)
from stocks.dataset_registration import (
    RegistrationExportError,
    build_registration_request,
)
from stocks.dataset_versioned_views import (
    base_adjustment_sources,
    base_execution_mappings,
    create_fixed_execution_views,
    execution_source_cutoffs,
    execution_view_mappings,
)
from stocks.ddl_introspection import DdlIntrospectionError
from stocks.trading_calendar import calendar_expiry_info, get_published_calendar

# 日线组件默认表映射。Helix 只认 default 库与这三个复权槽位。
DEFAULT_TABLES = {
    "none": "stock_daily_v",
    "qfq": "stock_daily_qfq_v",
    "hfq": "stock_daily_hfq_v",
}


class Command(BaseCommand):
    help = "构建并发布数据集 Manifest（版本发布后不可修改）。"

    def add_arguments(self, parser):
        parser.add_argument("--dataset-id", required=True,
                            help="数据集 ID，如 cn-stock-daily")
        parser.add_argument("--dataset-version", required=True, dest="dataset_version",
                            help="版本号，建议用最新完整数据日 YYYY-MM-DD")
        parser.add_argument("--coverage-start", required=True,
                            help="覆盖开始日期 YYYY-MM-DD")
        parser.add_argument("--coverage-end", required=True,
                            help="覆盖结束日期 YYYY-MM-DD")
        parser.add_argument("--none-table", default=DEFAULT_TABLES["none"],
                            help="不复权表名")
        parser.add_argument("--qfq-table", default=DEFAULT_TABLES["qfq"],
                            help="前复权表名")
        parser.add_argument("--hfq-table", default=DEFAULT_TABLES["hfq"],
                            help="后复权表名")
        parser.add_argument(
            "--storage-mode", default="current_view",
            choices=("current_view", "versioned_base", "versioned_view", "immutable_table"),
            help="存储模式；默认 current_view（只记表名/日期/hash，不做版本冻结）",
        )
        parser.add_argument("--allow-failed", action="store_true",
                            help="质量检查未通过时仍强制发布（需自行记录原因）")
        parser.add_argument("--dry-run", action="store_true",
                            help="只构建并展示 Manifest，不落盘、不登记")

    def handle(self, *args, **options):
        try:
            coverage_start = date.fromisoformat(options["coverage_start"])
            coverage_end = date.fromisoformat(options["coverage_end"])
        except ValueError as exc:
            raise CommandError("日期必须使用 YYYY-MM-DD 格式") from exc

        tables = {
            "none": options["none_table"],
            "qfq": options["qfq_table"],
            "hfq": options["hfq_table"],
        }
        spec = DatasetSpec(
            dataset_id=options["dataset_id"],
            release_version=options["dataset_version"],
            tables=tables,
            coverage_start=coverage_start,
            coverage_end=coverage_end,
            storage_mode=options["storage_mode"],
        )

        conn = get_conn()
        try:
            self._warn_on_calendar_gap(conn, coverage_end)

            # 质量检查只跑一次，结果同时供构建与发布闸门使用
            report = check_dataset_quality(
                conn, spec.tables, spec.coverage_start, spec.coverage_end,
                database=spec.database,
            )
            self.stdout.write(
                f"质量检查: {report.status} "
                f"(Helix 取值: {to_helix_quality_status(report.status)})"
            )
            for issue in report.issues:
                style = self.style.ERROR if issue.severity == "blocking" else self.style.WARNING
                self.stdout.write(style(
                    f"  [{issue.severity}] {issue.code}: {issue.message}"
                ))

            if spec.storage_mode == "versioned_view":
                if options["dry_run"]:
                    cutoffs = execution_source_cutoffs(
                        conn,
                        tables=tables,
                        component_tables=None,
                        backtest_daily_execution=True,
                    )
                    mappings = execution_view_mappings(
                        dataset_id=spec.dataset_id,
                        release_version=spec.release_version,
                        tables=tables,
                        component_tables=None,
                        backtest_daily_execution=True,
                        source_cutoffs=cutoffs,
                    )
                else:
                    fixed_views = create_fixed_execution_views(
                        conn,
                        dataset_id=spec.dataset_id,
                        release_version=spec.release_version,
                        tables=tables,
                        component_tables=None,
                        backtest_daily_execution=True,
                    )
                    cutoffs = fixed_views.source_cutoffs
                    mappings = fixed_views.execution_mappings
                spec = replace(
                    spec,
                    source_cutoffs=cutoffs,
                    execution_mappings=mappings,
                )
            elif spec.storage_mode == "current_view":
                # 不冻结版本：执行角色直接映射到物理基表，回测读当前滚动视图
                spec = replace(
                    spec,
                    execution_mappings=base_execution_mappings(
                        tables=tables,
                        component_tables=None,
                        backtest_daily_execution=True,
                    ),
                    adjustment_sources=base_adjustment_sources(tables),
                )

            manifest = build_manifest(conn, spec, quality_report=report)

            if options["dry_run"]:
                import json
                self.stdout.write(json.dumps(manifest, ensure_ascii=False, indent=2,
                                             sort_keys=True))
                self.stdout.write(self.style.WARNING("dry-run：未落盘、未登记"))
                return

            assert_publishable(report, allow_failed=options["allow_failed"])

            record = publish_manifest(conn, manifest)
        except (ManifestBuildError, QualityCheckError, DdlIntrospectionError,
                PublishError) as exc:
            raise CommandError(str(exc)) from exc
        finally:
            put_conn(conn)

        self.stdout.write(self.style.SUCCESS(
            f"已发布 {record.dataset_id}@{record.version} "
            f"hash={record.manifest_hash}"
        ))
        self.stdout.write(f"Manifest 路径: {record.manifest_path}")
        self._print_registration(manifest)

    def _warn_on_calendar_gap(self, conn, coverage_end):
        """覆盖结束日超出交易日历覆盖时提示，避免把未交易日当作完整数据日。"""
        try:
            calendar = get_published_calendar(force_refresh=True)
        except Exception as exc:
            self.stdout.write(self.style.WARNING(
                f"无法读取交易日历，跳过覆盖范围核对: {exc}"
            ))
            return
        if not calendar:
            self.stdout.write(self.style.WARNING("尚无已发布交易日历，无法核对覆盖范围"))
            return

        # get_published_calendar 返回 {date: is_open} 映射，覆盖上界需自行取最大日期
        last_covered = max(calendar)
        if coverage_end > last_covered:
            self.stdout.write(self.style.WARNING(
                f"coverage.end({coverage_end}) 晚于交易日历覆盖({last_covered})，"
                "请确认该日确为交易日且数据完整"
            ))

        expiry = calendar_expiry_info()
        if expiry["state"] != "ok":
            self.stdout.write(self.style.WARNING(expiry["message"]))

    def _print_registration(self, manifest):
        try:
            payload = build_registration_request(manifest)
        except RegistrationExportError as exc:
            self.stdout.write(self.style.WARNING(f"登记请求体生成失败: {exc}"))
            return
        self.stdout.write("")
        self.stdout.write("Helix 登记所需字段（POST /api/v1/admin/datasets）:")
        for key in ("id", "version", "manifestHash", "adjustmentMode",
                    "coverageStart", "coverageEnd", "qualityStatus"):
            self.stdout.write(f"  {key}: {payload.get(key)}")
        self.stdout.write(self.style.WARNING(
            "登记后仍需在 Helix 调用 publish 接口置为 ready 才能用于回测"
        ))
