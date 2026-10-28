"""退市登记维护命令。"""

from django.core.management.base import BaseCommand, CommandError

from stocks.delisted import (
    DelistedConflict,
    confirm_delisted,
    create_pending,
    delete_delisted,
    list_events,
    revoke_delisted,
    update_pending,
)
from stocks.models import DelistedStock


class Command(BaseCommand):
    help = '维护退市股票登记、确认、撤销、审计与受控删除'

    def add_arguments(self, parser):
        sub = parser.add_subparsers(dest='action', required=True)

        add = sub.add_parser('add', help='新增或更新待核验记录')
        add.add_argument('code')
        add.add_argument('--name', required=True)
        add.add_argument('--market', required=True, choices=['sh', 'sz', 'bj'])
        add.add_argument('--last-trade-date', required=True)
        add.add_argument('--delist-date')
        add.add_argument('--reason', required=True, choices=['par_value', 'merger', 'voluntary', 'other'])
        add.add_argument('--evidence-url', required=True)
        add.add_argument('--note', required=True)
        add.add_argument('--by', dest='operator', required=True)

        confirm = sub.add_parser('confirm', help='确认退市')
        confirm.add_argument('code')
        confirm.add_argument('--delist-date')
        confirm.add_argument('--last-trade-date')
        confirm.add_argument('--reason', choices=['par_value', 'merger', 'voluntary', 'other'])
        confirm.add_argument('--evidence-url', required=True)
        confirm.add_argument('--note', required=True)
        confirm.add_argument('--by', dest='operator', required=True)
        confirm.add_argument('--acknowledged', action='store_true')

        revoke = sub.add_parser('revoke', help='撤销登记')
        revoke.add_argument('code')
        revoke.add_argument('--note', required=True)
        revoke.add_argument('--by', dest='operator', required=True)

        listing = sub.add_parser('list', help='列出登记簿')
        listing.add_argument('--status', choices=['pending', 'confirmed', 'revoked'])

        history = sub.add_parser('history', help='查看审计时间线')
        history.add_argument('code')

        remove = sub.add_parser('remove', help='受控硬删除')
        remove.add_argument('code')
        remove.add_argument('--dry-run', action='store_true')
        remove.add_argument('--confirm', action='store_true')
        remove.add_argument('--by', dest='operator', required=True)

    def handle(self, *args, **options):
        try:
            return self._handle(**options)
        except DelistedConflict as exc:
            raise CommandError(f'{exc.code}: {exc.message}')

    def _handle(self, action, **options):
        if action == 'add':
            return self._add(options)
        if action == 'confirm':
            return self._confirm(options)
        if action == 'revoke':
            return self._revoke(options)
        if action == 'list':
            return self._list(options)
        if action == 'history':
            return self._history(options)
        if action == 'remove':
            return self._remove(options)
        raise CommandError('未知操作')

    def _add(self, options):
        payload = {
            'code': options['code'],
            'name': options['name'],
            'market': options['market'],
            'last_trade_date': options['last_trade_date'],
            'delist_date': options.get('delist_date'),
            'reason': options['reason'],
            'evidence_url': options['evidence_url'],
            'note': options['note'],
            'operator': options['operator'],
        }
        existing = DelistedStock.objects.filter(code=options['code']).first()
        if existing:
            if existing.status == DelistedStock.STATUS_CONFIRMED:
                raise DelistedConflict(
                    'stale_record', '已确认记录不能通过 add 覆盖，请先撤销'
                )
            payload['expected_updated_at'] = existing.updated_at.isoformat()
            result = update_pending(options['code'], payload)
            verb = 'updated'
        else:
            result = create_pending(payload)
            verb = 'created'
        self.stdout.write(f"{verb} {result['code']} {result['name']} [{result['status']}]")

    def _confirm(self, options):
        item = DelistedStock.objects.filter(code=options['code']).first()
        if not item:
            raise DelistedConflict('not_found', '登记记录不存在')
        payload = {
            'evidence_url': options['evidence_url'],
            'note': options['note'],
            'operator': options['operator'],
            'acknowledged': options['acknowledged'],
            'expected_updated_at': item.updated_at.isoformat(),
        }
        for key in ('delist_date', 'last_trade_date', 'reason'):
            if options.get(key) is not None:
                payload[key] = options[key]
        result = confirm_delisted(options['code'], payload)
        self.stdout.write(f"confirmed {result['code']} [{result['status']}]")

    def _revoke(self, options):
        item = DelistedStock.objects.filter(code=options['code']).first()
        if not item:
            raise DelistedConflict('not_found', '登记记录不存在')
        result = revoke_delisted(
            options['code'],
            {
                'note': options['note'],
                'operator': options['operator'],
                'expected_updated_at': item.updated_at.isoformat(),
            },
        )
        self.stdout.write(f"revoked {result['code']} [{result['status']}]")

    def _list(self, options):
        queryset = DelistedStock.objects.all().order_by('-updated_at')
        if options.get('status'):
            queryset = queryset.filter(status=options['status'])
        rows = list(queryset)
        if not rows:
            self.stdout.write('no records')
            return
        for item in rows:
            self.stdout.write(
                f"{item.code}\t{item.name}\t{item.market}\t{item.status}\t"
                f"{item.last_trade_date or '-'}\t{item.updated_by or '-'}"
            )

    def _history(self, options):
        events = list_events(options['code'])
        if not events:
            self.stdout.write('no events')
            return
        for event in events:
            self.stdout.write(
                f"{event['created_at']}\t{event['action']}\t"
                f"{event['from_status'] or '-'}->{event['to_status'] or '-'}\t"
                f"{event['operator']}\t{event['note']}"
            )

    def _remove(self, options):
        if not options['dry_run'] and not options['confirm']:
            raise DelistedConflict(
                'confirmation_required', '删除必须使用 --dry-run 或 --confirm'
            )
        result = delete_delisted(
            options['code'],
            operator=options['operator'],
            confirm_code=options['code'] if options['confirm'] else None,
            dry_run=options['dry_run'],
        )
        if result['dry_run']:
            self.stdout.write(
                f"dry-run {result['item']['code']} {result['item']['name']} "
                f"[{result['item']['status']}]"
            )
        else:
            self.stdout.write(f"deleted {result['item']['code']}")
