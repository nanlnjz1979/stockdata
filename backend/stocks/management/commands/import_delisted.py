"""从交易所终止上市清单导入退市登记。

    python manage.py import_delisted              # 演练，只打印计划
    python manage.py import_delisted --apply --operator codex

导入只写 ``pending``（待核验）记录：交易所清单能证明「已终止上市」，但不能
证明退市原因和公告依据，这两项仍需人工核验补齐。确认动作留给管理界面的
核验流程或 ``manage.py delisted confirm``。
"""

from __future__ import annotations

import time
from typing import Dict

from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from stocks.delisted import DelistedConflict, create_pending
from stocks.delisted_sources import (
    DelistedCandidate,
    collect_delisted_candidates,
)
from stocks.models import DelistedStock

# 交易所不给退市原因分类，先统一记为「其他」，由人工核验时改写。
DEFAULT_REASON = DelistedStock.REASON_OTHER


class Command(BaseCommand):
    help = '从沪深交易所终止上市清单导入退市登记（待核验状态）'

    def add_arguments(self, parser):
        parser.add_argument(
            '--apply',
            action='store_true',
            help='真正写入数据库；缺省只做演练并打印计划',
        )
        parser.add_argument(
            '--operator',
            default='import_delisted',
            help='写入的记录操作者，写入审计事件',
        )
        parser.add_argument(
            '--skip-existing',
            action='store_true',
            help='跳过已存在的代码（默认行为即跳过）',
        )
        parser.add_argument(
            '--update-existing',
            action='store_true',
            help='对已存在且非 confirmed 的记录，用最新数据补齐字段',
        )
        parser.add_argument(
            '--no-last-trade-date',
            action='store_true',
            help='跳过新浪日线查询（最后交易日将留空，登记后仍需人工补）',
        )
        parser.add_argument(
            '--limit',
            type=int,
            default=0,
            help='只处理前 N 条，用于小批量试跑',
        )
        parser.add_argument(
            '--sleep',
            type=float,
            default=0.15,
            help='每次新浪请求之间的间隔秒数，避免被限流',
        )

    def handle(self, *args, **options):
        self.apply = options['apply']
        self.operator = options['operator']
        self.update_existing = options['update_existing']

        self.stdout.write('正在获取沪深交易所终止上市清单…')
        candidates = collect_delisted_candidates(
            with_last_trade_date=not options['no_last_trade_date']
        )
        if not candidates:
            raise CommandError('未取到任何退市记录，终止导入')

        limit = options['limit']
        if limit > 0:
            candidates = candidates[:limit]

        self.stdout.write(
            f'清单共 {len(candidates)} 条；'
            f'{"写入" if self.apply else "演练"}模式'
        )

        existing = {
            item.code: item
            for item in DelistedStock.objects.filter(
                code__in=[c.code for c in candidates]
            )
        }

        created = 0
        updated = 0
        skipped = 0
        missing_last_trade: list = []

        for candidate in candidates:
            current = existing.get(candidate.code)
            if current is not None and not self.update_existing:
                skipped += 1
                continue
            if current is not None and current.status == DelistedStock.STATUS_CONFIRMED:
                skipped += 1
                continue

            if not candidate.last_trade_date:
                missing_last_trade.append(candidate.code)

            payload = self._payload(candidate)
            if self.apply:
                try:
                    if current is None:
                        create_pending(payload)
                        created += 1
                    else:
                        self._update(current, payload)
                        updated += 1
                except DelistedConflict as exc:
                    self.stderr.write(f'跳过 {candidate.code}: {exc.message}')
                    skipped += 1
                    continue
            else:
                if current is None:
                    created += 1
                else:
                    updated += 1
                self.stdout.write(
                    f'[演练] {"新增" if current is None else "更新"} '
                    f'{candidate.code} {candidate.name} '
                    f'摘牌日={candidate.delist_date or "待补"} '
                    f'最后交易日={candidate.last_trade_date or "待补"}'
                )
            time.sleep(options['sleep'])

        self.stdout.write(
            f'完成：新增 {created}，更新 {updated}，跳过 {skipped}'
        )
        if missing_last_trade:
            self.stdout.write(
                f'警告：{len(missing_last_trade)} 条缺少最后交易日（新浪无数据），'
                f'需人工补齐：{", ".join(missing_last_trade[:20])}'
                + ('…' if len(missing_last_trade) > 20 else '')
            )
        if not self.apply:
            self.stdout.write('这是演练，未写库。加上 --apply 真正写入。')

    def _payload(self, candidate: DelistedCandidate) -> Dict:
        note = (
            f'交易所终止上市清单导入。摘牌日 {candidate.delist_date or "待补"}；'
            f'最后交易日 {candidate.last_trade_date or "待补"}（新浪日线最后一根）。'
            f'退市原因待人工核验。'
        )
        return {
            'code': candidate.code,
            'name': candidate.name or candidate.code,
            'market': candidate.market,
            'last_trade_date': candidate.last_trade_date,
            'delist_date': candidate.delist_date,
            'reason': DEFAULT_REASON,
            'note': note,
            'evidence_url': candidate.source_url,
            'operator': self.operator,
        }

    def _update(self, current, payload):
        """对已存在记录补齐字段，保留乐观锁与审计语义。"""
        from stocks.delisted import update_pending

        update_payload = dict(payload)
        update_payload['expected_updated_at'] = current.updated_at.isoformat()
        return update_pending(current.code, update_payload)
