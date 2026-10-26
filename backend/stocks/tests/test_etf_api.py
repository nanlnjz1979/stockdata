"""ETF 查询接口：列表、日线、参数校验。"""

from datetime import date, timedelta
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase
from rest_framework.test import APIClient


class EtfListTests(SimpleTestCase):
    def _get(self, rows):
        class Connection:
            def execute(self, sql, params=None):
                self.sql = sql
                return rows

        conn = Connection()
        with patch('db.db_pool.get_conn', return_value=conn), patch('db.db_pool.put_conn') as put_conn:
            response = APIClient().get('/api/stocks/etf/list')
        return response, conn, put_conn

    def test_returns_rows(self):
        response, conn, put_conn = self._get([
            ('510300', '沪深300ETF', 'SH', 4.0, 1000.0, 2000.0, 1500.0, date(2026, 10, 19),
             0.55, 4.0, date(2026, 10, 19)),
        ])

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data['count'], 1)
        self.assertEqual(response.data['with_history'], 1)
        self.assertEqual(response.data['amount_total'], 1000.0)
        item = response.data['etfs'][0]
        self.assertEqual(item['code'], '510300')
        self.assertEqual(item['market'], 'SH')
        self.assertEqual(item['date'], '2026-10-19')
        self.assertEqual(item['pct_change'], 0.55)
        self.assertEqual(item['last_close'], 4.0)
        self.assertEqual(item['last_date'], '2026-10-19')
        self.assertTrue(item['has_history'])
        # 涨跌幅来自日线的最新一行，必须真的左连
        self.assertIn('LEFT JOIN', conn.sql)
        self.assertIn('etf_daily_v', conn.sql)
        put_conn.assert_called_once_with(conn)

    def test_row_without_daily_history_is_marked(self):
        # LEFT JOIN 未命中时 Date 默认值是 1970-01-01，不能当成真实日期展示
        response, _, _ = self._get([
            ('159999', '无日线ETF', 'SZ', 1.0, 500.0, 0.0, 0.0, date(2026, 10, 19),
             0.0, 0.0, date(1970, 1, 1)),
        ])

        item = response.data['etfs'][0]
        self.assertFalse(item['has_history'])
        self.assertIsNone(item['pct_change'])
        self.assertIsNone(item['last_close'])
        self.assertIsNone(item['last_date'])
        self.assertEqual(response.data['with_history'], 0)


class EtfDailyTests(SimpleTestCase):
    def setUp(self):
        self.client = APIClient()

    def test_rejects_invalid_code(self):
        response = self.client.get('/api/stocks/etf/daily?code=ABC')
        self.assertEqual(response.status_code, 400)

    def test_rejects_inverted_range(self):
        response = self.client.get(
            '/api/stocks/etf/daily?code=510300&start_date=2026-10-19&end_date=2026-10-01')
        self.assertEqual(response.status_code, 400)

    def test_returns_rows_with_date_filters(self):
        class Connection:
            def execute(self, sql, params=None):
                self.sql = sql
                self.params = params
                return [('2026-10-19', 3.9, 4.1, 3.8, 4.0, 123400, 5000000.0, 0.5)]

        conn = Connection()
        with patch('db.db_pool.get_conn', return_value=conn), patch('db.db_pool.put_conn'):
            response = self.client.get(
                '/api/stocks/etf/daily?code=510300&start_date=2026-10-01&end_date=2026-10-19')

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data, [
            ['2026-10-19', 3.9, 4.1, 3.8, 4.0, 123400, 5000000.0, 0.5],
        ])
        self.assertIn('date >= %(start)s', conn.sql)
        self.assertIn('date <= %(end)s', conn.sql)
        self.assertEqual(conn.params['code'], '510300')
        self.assertEqual(conn.params['start'], date(2026, 10, 1))
        self.assertEqual(conn.params['end'], date(2026, 10, 19))

    def test_database_error_returns_500(self):
        class BrokenConnection:
            def execute(self, sql, params=None):
                raise RuntimeError('database unavailable')

        with patch('db.db_pool.get_conn', return_value=BrokenConnection()), \
             patch('db.db_pool.put_conn'):
            with self.assertLogs('views.etf_api', level='ERROR'):
                response = self.client.get('/api/stocks/etf/daily?code=510300')

        self.assertEqual(response.status_code, 500)


class EtfUpdateTaskTests(TestCase):
    """ETF 队列任务：生成阶段按区间入队，执行阶段抓单只写库。"""

    def _task(self):
        from stocks.tasks import QtasksOrm
        from stocks.tasks.etf_update import EtfUpdateTask
        return EtfUpdateTask(QtasksOrm.get_instance())

    def _generate(self, last_dates, params=None, dry_run=False):
        """列表接口一律失败，走 etf_info 兜底；区间与今天都用参数固定。"""
        task = self._task()
        with patch("stocks.tasks.etf_update.fetch_etf_list", side_effect=RuntimeError("list down")), \
                patch("stocks.tasks.etf_update._known_codes", return_value=list(last_dates)), \
                patch("stocks.tasks.etf_update.latest_dates", return_value=last_dates):
            return task.generate(
                "ETF_Update", "ETF 增量",
                params=params or {"end": "2026-10-20"},
                priority=1, conn=object(), dry_run=dry_run,
            )

    def _count(self):
        from stocks.tasks import QtasksOrm
        return QtasksOrm.get_instance().count_tasks(task_type="ETF_Update")

    def test_only_codes_with_gap_are_enqueued(self):
        result = self._generate({
            "510300": date(2026, 10, 16),   # 有区间：10-17 ~ 10-20
            "159915": date(2026, 10, 20),   # 已是最新：无区间
        })
        self.assertEqual(result["generated"], 1)
        self.assertEqual(result["skipped_no_range"], 1)
        self.assertEqual(self._count(), 1)

        from stocks.tasks import QtasksOrm
        item = QtasksOrm.get_instance().list_tasks(task_type="ETF_Update")[0]
        import json
        params = json.loads(item["task_params"])
        self.assertEqual(params["code"], "510300")
        self.assertEqual(params["start_date"], "2026-10-17")
        self.assertEqual(params["end_date"], "2026-10-20")

    def test_backfill_start_applies_to_codes_without_history(self):
        result = self._generate({"510300": None}, params={"start": "2015-01-01", "end": "2026-10-20"})
        self.assertEqual(result["generated"], 1)
        from stocks.tasks import QtasksOrm
        import json
        params = json.loads(QtasksOrm.get_instance().list_tasks(task_type="ETF_Update")[0]["task_params"])
        self.assertEqual(params["start_date"], "2015-01-01")

    def test_backfill_mode_ignores_latest_dates(self):
        # 真全量回填：已有最新数据的 ETF 也从起点全量拉——此前没有这个模式，
        # 页面回填按钮起点填 2015 也被增量截断，永远补不出历史
        result = self._generate(
            {"510300": date(2026, 10, 19)},
            params={"start": "2015-01-01", "end": "2026-10-20", "backfill": True},
        )
        self.assertEqual(result["generated"], 1)
        from stocks.tasks import QtasksOrm
        import json
        item = QtasksOrm.get_instance().list_tasks(task_type="ETF_Update")[0]
        params = json.loads(item["task_params"])
        self.assertEqual(params["start_date"], "2015-01-01")
        # 描述标明是回填任务
        self.assertIn("回填", item["task_desc"])

    def test_existing_tasks_are_not_duplicated(self):
        self._generate({"510300": date(2026, 10, 16)})
        result = self._generate({"510300": date(2026, 10, 16)})
        self.assertEqual(result["generated"], 0)
        self.assertEqual(result["skipped_duplicate"], 1)
        self.assertEqual(self._count(), 1)

    def test_dry_run_does_not_enqueue(self):
        result = self._generate({"510300": date(2026, 10, 16)}, dry_run=True)
        self.assertEqual(result["generated"], 1)
        self.assertTrue(result["dry_run"])
        self.assertEqual(self._count(), 0)

    def test_run_fetches_and_saves_one_code(self):
        task = self._task()
        rows = [("510300", date(2026, 10, 20), 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)]
        with patch("stocks.tasks.etf_update._fetch_with_retry", return_value=rows) as fetch, \
                patch("stocks.tasks.etf_update.write_etf_daily_csv", return_value=1) as save:
            ok = task.run(conn=object(), params_str=(
                '{"code":"510300","start_date":"2026-10-20","end_date":"2026-10-20"}'
            ))
        self.assertTrue(ok)
        fetch.assert_called_once()
        save.assert_called_once()

    def test_run_without_new_rows_is_success(self):
        task = self._task()
        with patch("stocks.tasks.etf_update._fetch_with_retry", return_value=[]), \
                patch("stocks.tasks.etf_update.write_etf_daily_csv") as save:
            ok = task.run(conn=object(), params_str=(
                '{"code":"510300","start_date":"2026-10-20","end_date":"2026-10-20"}'
            ))
        self.assertTrue(ok)
        save.assert_not_called()

    def test_run_with_bad_params_fails(self):
        self.assertFalse(self._task().run(conn=object(), params_str="{}"))


class EtfGenerateViewTests(TestCase):
    """生成接口：数量、dry_run、起点校验。"""

    def _post(self, query="", result=None):
        payload = result or {
            "generated": 2, "skipped_no_range": 1, "skipped_duplicate": 3,
            "total": 6, "dry_run": False,
        }
        with patch("db.db_pool.get_conn", return_value=object()), \
                patch("db.db_pool.put_conn"), \
                patch("stocks.tasks.EtfUpdateTask.generate", return_value=payload) as generate:
            response = APIClient().post(f"/api/stocks/etf/generate{query}")
        return response, generate

    def test_returns_counts_and_message(self):
        response, generate = self._post()
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data["success"])
        self.assertEqual(response.data["generated"], 2)
        self.assertIn("已生成 2 个", response.data["message"])
        self.assertIn("跳过重复 3 个", response.data["message"])
        _, kwargs = generate.call_args
        self.assertFalse(kwargs["dry_run"])

    def test_dry_run_is_forwarded(self):
        response, generate = self._post("?dry_run=1", result={
            "generated": 2, "skipped_no_range": 0, "skipped_duplicate": 0,
            "total": 2, "dry_run": True,
        })
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data["dry_run"])
        self.assertIn("将生成 2 个", response.data["message"])
        _, kwargs = generate.call_args
        self.assertTrue(kwargs["dry_run"])

    def test_start_is_passed_to_generate(self):
        response, generate = self._post("?start=2015-01-01")
        self.assertEqual(response.status_code, 200)
        _, kwargs = generate.call_args
        self.assertEqual(kwargs["params"], {"start": "2015-01-01"})

    def test_backfill_forces_start_and_flags_generate(self):
        # backfill=1 是真全量回填：强制起点（缺省 2015-01-01）并打 backfill 标记
        response, generate = self._post("?backfill=1")
        self.assertEqual(response.status_code, 200)
        _, kwargs = generate.call_args
        self.assertEqual(kwargs["params"], {"start": "2015-01-01", "backfill": True})
        self.assertIn("回填", response.data["message"])

    def test_backfill_with_explicit_start_uses_it(self):
        response, generate = self._post("?backfill=1&start=2020-06-01")
        self.assertEqual(response.status_code, 200)
        _, kwargs = generate.call_args
        self.assertEqual(kwargs["params"], {"start": "2020-06-01", "backfill": True})

    def test_incremental_does_not_set_backfill(self):
        response, generate = self._post("?start=2020-06-01")
        self.assertEqual(response.status_code, 200)
        _, kwargs = generate.call_args
        self.assertEqual(kwargs["params"], {"start": "2020-06-01"})

    def test_invalid_start_is_rejected(self):
        response, generate = self._post("?start=not-a-date")
        self.assertEqual(response.status_code, 400)
        generate.assert_not_called()

    def test_future_start_is_rejected(self):
        response, generate = self._post("?start=2999-01-01")
        self.assertEqual(response.status_code, 400)
        generate.assert_not_called()
