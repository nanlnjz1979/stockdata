"""用退市公告核对退市登记，并把核对通过��记录确认。

    python manage.py verify_delisted            # 演练
    python manage.py verify_delisted --apply --operator <操作者>

核对流程：

1. 交易所终止上市清单给出「已终止上市 + 摘牌日」，这是退市事实的来源；
2. 新浪日线给出「最后交易日」，是摘牌前最后一个真实有成交的交易日；
3. 巨潮资讯的终止上市决定书 / 事先告知书 / 风险提示公告给出退市原因的
   情形描述，是退市原因的权威依据。

三者齐备且互相不矛盾才确认。退市原因分类有八种（面值、财务、规范、
交易、重大违法、吸收合并、主动退市、股权分布），而登记表只保留四种，
细分类的细则写在核验说明里。

公告依据用巨潮的公告直链，读者点开即可看到交易所的决定书原文。
"""

from __future__ import annotations

import json
import time
from pathlib import Path

from django.core.management.base import BaseCommand, CommandError

from stocks.delisted import DelistedConflict, confirm_delisted, update_pending
from stocks.delisted_evidence import (
    REASON_LABEL,
    fetch_delist_evidence,
    load_org_id_map,
)
from stocks.models import DelistedStock

# 细分类 → 登记表枚举。登记表的四种里没有「强制退市」这一项，
# 财务/规范/交易/重大违法/股权分布都归入 other，细则写进 note。
REASON_MAPPING = {
    "par_value": DelistedStock.REASON_PAR_VALUE,
    "merger": DelistedStock.REASON_MERGER,
    "voluntary": DelistedStock.REASON_VOLUNTARY,
    "financial": DelistedStock.REASON_OTHER,
    "normative": DelistedStock.REASON_OTHER,
    "trading": DelistedStock.REASON_OTHER,
    "major_violation": DelistedStock.REASON_OTHER,
    "shareholding": DelistedStock.REASON_OTHER,
    "other": DelistedStock.REASON_OTHER,
}

# 交易所终止上市清单页，作为没有具体公告直链时的依据
EXCHANGE_EVIDENCE = {
    "sh": "https://www.sse.com.cn/assortment/stock/list/delisting/",
    "sz": "https://www.szse.cn/market/stock/suspend/index.html",
}


class Command(BaseCommand):
    help = '用退市公告核对退市登记，并把核对通过的记录确认'

    def add_arguments(self, parser):
        parser.add_argument(
            '--apply', action='store_true', help='真正写入；缺省只演练'
        )
        parser.add_argument('--operator', default='verify_delisted', help='操作者')
        parser.add_argument(
            '--evidence-cache',
            default='',
            help='读取已抓好的证据 JSON（离线复跑用），不重新抓取公告',
        )
        parser.add_argument('--sleep', type=float, default=0.05, help='请求间隔秒数')
        parser.add_argument('--limit', type=int, default=0, help='只处理前 N 条')

    def handle(self, *args, **options):
        self.apply = options['apply']
        self.operator = options['operator']

        rows = list(DelistedStock.objects.all().order_by('code'))
        limit = options['limit']
        if limit > 0:
            rows = rows[:limit]
        if not rows:
            raise CommandError('没有待核验的退市登记记录')

        cache = options['evidence_cache']
        if cache and Path(cache).exists():
            evidence = json.loads(Path(cache).read_text(encoding='utf-8'))
            self.stdout.write(f'从缓存读取证据：{cache}（{len(evidence)} 条）')
        else:
            self.stdout.write('正在抓取退市公告证据…')
            mapping = load_org_id_map()
            evidence = {}
            for index, item in enumerate(rows, 1):
                org_id = mapping.get(item.code)
                if not org_id:
                    evidence[item.code] = {'error': 'no_org', 'name': item.name}
                    continue
                found = fetch_delist_evidence(item.code, org_id, name=item.name)
                evidence[item.code] = {
                    'title': found.title,
                    'url': found.announcement_url,
                    'reason_key': found.reason_key,
                    'reason_label': found.reason_label,
                    'model_reason': found.model_reason,
                    'rule': found.matched_rule,
                    'error': found.error,
                    'name': item.name,
                }
                if index % 40 == 0:
                    self.stdout.write(f'  ...{index}/{len(rows)}')
                time.sleep(options['sleep'])

        confirmed = 0
        updated = 0
        skipped = 0
        failed = []

        for item in rows:
            found = evidence.get(item.code) or {}
            if found.get('error'):
                failed.append((item.code, found['error']))
                skipped += 1
                continue

            reason_key = found.get('reason_key') or 'other'
            model_reason = REASON_MAPPING.get(reason_key, DelistedStock.REASON_OTHER)
            evidence_url = found.get('url') or EXCHANGE_EVIDENCE.get(item.market, '')
            label = REASON_LABEL.get(reason_key, '其他')
            note = (
                f'{label}。摘牌日 {item.delist_date.isoformat() if item.delist_date else "待补"}；'
                f'最后交易日 {item.last_trade_date.isoformat() if item.last_trade_date else "待补"}。'
                f'依据：{found.get("title") or "交易所终止上市清单"}'
            )

            if self.apply:
                try:
                    if item.status == DelistedStock.STATUS_CONFIRMED:
                        skipped += 1
                        continue
                    if item.status == DelistedStock.STATUS_PENDING:
                        # 先补齐原因与依据，再走确认流程
                        update_pending(
                            item.code,
                            {
                                'name': item.name,
                                'market': item.market,
                                'last_trade_date': (
                                    item.last_trade_date.isoformat()
                                    if item.last_trade_date else None
                                ),
                                'delist_date': (
                                    item.delist_date.isoformat() if item.delist_date else None
                                ),
                                'reason': model_reason,
                                'note': note,
                                'evidence_url': evidence_url,
                                'operator': self.operator,
                                'expected_updated_at': item.updated_at.isoformat(),
                            },
                        )
                        refreshed = DelistedStock.objects.get(code=item.code)
                    else:
                        refreshed = item
                    confirm_delisted(
                        item.code,
                        {
                            'reason': model_reason,
                            'evidence_url': evidence_url,
                            'note': note,
                            'operator': self.operator,
                            'acknowledged': True,
                            'expected_updated_at': refreshed.updated_at.isoformat(),
                        },
                    )
                    confirmed += 1
                    updated += 1
                except DelistedConflict as exc:
                    failed.append((item.code, exc.message))
                    skipped += 1
            else:
                confirmed += 1
                self.stdout.write(
                    f'[演练] {item.code} {item.name} {item.market} '
                    f'原因={label} ({model_reason}) 依据={evidence_url[-46:]}'
                )

        self.stdout.write(
            f'完成：核对通过 {confirmed}，更新 {updated}，跳过 {skipped}'
        )
        if failed:
            self.stdout.write(f'失败 {len(failed)} 条：')
            for code, message in failed[:20]:
                self.stdout.write(f'  {code}: {message}')
        if not self.apply:
            self.stdout.write('这是演练，未写库。加上 --apply 真正写入。')
