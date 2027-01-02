"""Real transactions on a disposable loopback server. No app DSN fallback."""
import io
import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import patch

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

from tests.support import WebCase, assign_next_task, database, submissions


class QueueTests(WebCase):
    def setUp(self):
        port = os.environ.get("STRATZ_TEST_PORT")
        if not port or not port.isdecimal() or not 1 <= int(port) <= 65535:
            self.fail("Set STRATZ_TEST_PORT to the test container's published port")
        # Several queries use explicit public.* names. A search_path alone would
        # not isolate them. Create a new database per test and share it across that test's connections.
        self.enterContext(patch.dict(os.environ, {}, clear=True))
        server = make_conninfo(host="127.0.0.1", port=int(port), user="stratz_test",
                               password="test-only", connect_timeout=5,
                               options="-c statement_timeout=5000")
        admin = self.enterContext(psycopg.connect(server, dbname="stratz_test", autocommit=True))
        name = "stratz_test_" + uuid.uuid4().hex
        identifier = sql.Identifier(name)
        admin.execute(sql.SQL("CREATE DATABASE {}").format(identifier))
        self.addCleanup(admin.execute, sql.SQL("DROP DATABASE {}").format(identifier))
        dsn = make_conninfo(server, dbname=name)
        self.enterContext(patch.object(database, "DATABASE_URL", dsn))
        self.enterContext(patch.object(database, "_SCHEMA_INITIALIZED", False))
        self.addCleanup(database.close_cached_connections)
        database.ensure_schema_exists()
        self.db = self.enterContext(psycopg.connect(dsn, autocommit=True))
        self.db.execute("DELETE FROM players WHERE steamAccountId = %s", (database.INITIAL_PLAYER_ID,))

    def players(self):
        return self.db.execute("""
            SELECT steamAccountId, depth, assigned_to, assigned_at IS NOT NULL,
                   scraped_at IS NOT NULL, latest_match_id
            FROM players ORDER BY steamAccountId
        """).fetchall()

    def test_frontier_order_then_least_recently_scraped(self):
        self.db.execute("""
            INSERT INTO players (steamAccountId, depth, scraped_at, latest_match_id) VALUES
                (30, 1, NULL, NULL), (10, 2, NULL, NULL), (20, 1, NULL, 55),
                (40, 0, '2025-01-02', NULL), (50, 0, '2025-01-01', 67)
        """)
        first = assign_next_task()
        self.assertEqual(first, {"type": "scrape_player", "steamAccountId": 20,
                                 "depth": 1, "latestMatchId": 55})
        self.assertEqual([assign_next_task()["steamAccountId"] for _ in range(4)], [30, 10, 50, 40])
        self.assertIsNone(assign_next_task())

    def test_concurrent_claims_skip_uncommitted_leases(self):
        self.db.execute("INSERT INTO players (steamAccountId, depth) VALUES (1,0), (2,0), (3,0)")
        barrier = threading.Barrier(2, timeout=10)

        def claim():
            with database.connect_pg(autocommit=False) as conn:
                barrier.wait()
                task = assign_next_task(connection=conn)
                # Both claims must complete before either worker can commit.
                barrier.wait()
                return task["steamAccountId"]

        with database.connect_pg(autocommit=False) as first:
            self.assertEqual(assign_next_task(connection=first)["steamAccountId"], 1)
            with ThreadPoolExecutor(max_workers=2) as pool:
                jobs = [pool.submit(claim) for _ in range(2)]
                self.assertCountEqual([job.result(timeout=15) for job in jobs], [2, 3])
            self.assertIsNone(assign_next_task())
            first.rollback()
        self.assertEqual(self.players(), [
            (1, 0, None, False, False, None),
            (2, 0, "scrape", True, False, None),
            (3, 0, "scrape", True, False, None),
        ])
        self.assertEqual(assign_next_task()["steamAccountId"], 1)

    def test_cleanup_releases_only_expired_or_undated_leases(self):
        self.db.execute("""
            INSERT INTO players (steamAccountId, depth, assigned_to, assigned_at) VALUES
                (1, 0, 'scrape', NOW() - INTERVAL '11 minutes'),
                (2, 0, 'scrape', NOW()), (3, 0, 'scrape', NULL)
        """)
        self.assertEqual(database.release_incomplete_assignments(), 2)
        self.assertEqual(database.release_incomplete_assignments(), 0)
        self.assertEqual(self.players(), [
            (1, 0, None, False, False, None),
            (2, 0, "scrape", True, False, None),
            (3, 0, None, False, False, None),
        ])

    def test_reset_requeues_without_losing_history(self):
        http = self.client()
        self.db.execute("""
            INSERT INTO players (steamAccountId, depth, scraped_at, latest_match_id)
            VALUES (7, 2, NOW(), 88)
        """)
        task = http.post("/task").get_json()["task"]
        self.assertEqual(self.players(), [(7, 2, "scrape", True, True, 88)])
        self.assertEqual(http.post("/task/reset", json=task).status_code, 200)
        self.assertEqual(self.players(), [(7, 2, None, False, True, 88)])
        self.assertEqual(http.post("/task").get_json()["task"], task)

    def submit(self, http, **fields):
        self.enqueue.reset_mock()
        payload = {"type": "scrape_player", "steamAccountId": 10, **fields}
        response = http.post("/submit", json=payload)
        self.assertEqual(response.status_code, 200)
        self.enqueue.assert_called_once()
        return self.enqueue.call_args.args[0]

    def test_replays_keep_minimum_depth_and_replace_hero_totals(self):
        http = self.client()
        self.db.execute("INSERT INTO players (steamAccountId, depth) VALUES (10, 2), (20, 5), (30, 1)")
        self.assertEqual(assign_next_task()["steamAccountId"], 30)
        self.assertEqual(assign_next_task()["steamAccountId"], 10)
        run = self.submit(http, discovered=[10, -1, "bad", 20, {"steamAccountId": "20"}, 30, 40],
                          latestMatchId="42", heroes=[{"heroId": 1, "games": 7, "wins": 3}])
        self.assertEqual(self.players()[0], (10, 2, None, False, True, 42))
        run()
        expected = [
            (10, 2, None, False, True, 42),
            (20, 3, None, False, False, None),
            (30, 1, "scrape", True, False, None),
            (40, 3, None, False, False, None),
        ]
        stats = "SELECT steamAccountId, heroId, matches, wins FROM hero_stats"
        self.assertEqual(self.players(), expected)
        self.assertEqual(self.db.execute(stats).fetchall(), [(10, 1, 7, 3)])
        replay = self.submit(http, depth=6, discovered=[20, 30, 40],
                             heroes=[{"heroId": 1, "matches": 8, "wins": 4}])
        replay()
        self.assertEqual(self.players(), expected)
        self.assertEqual(self.db.execute(stats).fetchall(), [(10, 1, 8, 4)])
        self.assertEqual(http.get("/progress").get_json(), {"players_total": 4, "scraped": 1})

    def test_discovery_deadlock_retries_the_whole_submission(self):
        self.db.execute("INSERT INTO players (steamAccountId, depth) VALUES (10, 0), (20, 9), (30, 9)")
        with ThreadPoolExecutor(max_workers=1) as pool:
            with database.connect_pg(autocommit=False) as rival:
                rival.execute("UPDATE players SET depth=depth WHERE steamAccountId=20")
                write = pool.submit(
                    submissions.process_scrape_submission,
                    10, [{"heroId": 1, "matches": 7, "wins": 3}], [30, 20], 42, 1,
                )
                # The writer locks 30 then waits for 20. Let its deadlock timer
                # start first so it detects the cycle and aborts before the rival.
                # The test connection's statement_timeout bounds this wait.
                rival.execute("""
                    DO $$
                    BEGIN
                        WHILE NOT EXISTS (
                            SELECT 1 FROM pg_locks
                            WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
                              AND clock_timestamp() - waitstart >= current_setting('deadlock_timeout')::interval / 4
                        ) LOOP
                            PERFORM pg_sleep(0.01);
                        END LOOP;
                        UPDATE players SET depth=depth WHERE steamAccountId=30;
                    END $$
                """)
            write.result(timeout=10)

        # The writer's backend can take a moment to publish its statistics.
        for _ in range(100):
            deadlocks = self.db.execute(
                "SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()"
            ).fetchone()[0]
            if deadlocks:
                break
            threading.Event().wait(0.02)
        self.assertEqual(deadlocks, 1)
        self.assertEqual(self.players(), [
            (10, 0, None, False, True, 42),
            (20, 1, None, False, False, None),
            (30, 1, None, False, False, None),
        ])
        stats = "SELECT steamAccountId, heroId, matches, wins FROM hero_stats"
        self.assertEqual(self.db.execute(stats).fetchall(), [(10, 1, 7, 3)])

    def test_persistent_discovery_conflicts_release_the_player(self):
        self.db.execute("INSERT INTO players (steamAccountId, depth, scraped_at) VALUES (10, 0, NOW())")
        # A finite side effect also stops a regressed retry loop.
        conflicts = [psycopg.errors.LockNotAvailable() for _ in range(3)]
        with (
            patch.object(submissions, "_copy_discovered_rows", side_effect=conflicts) as discover,
            patch.object(submissions.time, "sleep") as sleep,
            redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()) as errors,
        ):
            submissions.process_scrape_submission(10, [{"heroId": 1, "matches": 7}], [20], 42, 1)
        self.assertIn("LockNotAvailable", errors.getvalue())
        self.assertEqual(discover.call_count, 3)
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(self.db.execute("SELECT count(*) FROM hero_stats").fetchone(), (0,))
        self.assertEqual(self.players(), [(10, 0, None, False, False, None)])

    def test_failed_completion_rolls_back_heroes_and_discoveries(self):
        self.db.execute("INSERT INTO players (steamAccountId, depth, scraped_at) VALUES (10, 0, NOW())")
        self.db.execute("ALTER TABLE players ADD CONSTRAINT reject_completion CHECK (latest_match_id <> 42)")
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()) as errors:
            submissions.process_scrape_submission(10, [{"heroId": 1, "matches": 7}], [20], 42, 1)
        self.assertIn("reject_completion", errors.getvalue())
        self.assertEqual(self.players(), [(10, 0, None, False, False, None)])
        self.assertEqual(self.db.execute("SELECT count(*) FROM hero_stats").fetchone(), (0,))

    def test_failed_background_write_rolls_back_and_restores_retry_eligibility(self):
        http = self.client()
        self.db.execute("INSERT INTO players (steamAccountId, depth) VALUES (10, 1), (20, 2)")
        self.assertEqual(assign_next_task()["steamAccountId"], 10)
        # Force a real PostgreSQL error on the second hero after /submit commits.
        self.db.execute("ALTER TABLE hero_stats ADD CONSTRAINT reject_second CHECK (heroId <> 2)")
        run = self.submit(http, heroes=[{"heroId": 1, "games": 5}, {"heroId": 2, "games": 3}])
        self.assertEqual(self.players()[0], (10, 1, None, False, True, None))
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()) as errors:
            run()
        self.assertIn("reject_second", errors.getvalue())
        self.assertEqual(self.db.execute("SELECT count(*) FROM hero_stats").fetchone(), (0,))
        self.assertEqual(self.players()[0], (10, 1, None, False, False, None))
        self.assertEqual(assign_next_task()["steamAccountId"], 10)
        retry = self.submit(http, heroes=[{"heroId": 1, "games": 5}])
        retry()
        self.assertEqual(self.players()[0], (10, 1, None, False, True, None))
        self.assertEqual(self.db.execute("SELECT heroId, matches FROM hero_stats").fetchall(), [(1, 5)])
