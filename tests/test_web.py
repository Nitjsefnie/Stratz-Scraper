from unittest.mock import call, patch

from tests.support import WebCase, app, database, submissions


class RouteTests(WebCase):
    def setUp(self):
        self.enterContext(patch.object(database, "connect", side_effect=AssertionError("unexpected DB")))
        self.enterContext(patch.object(app, "release_incomplete_assignments"))
        self.http = self.client()

    def test_seed_requires_local_request_and_ordered_range(self):
        with patch.object(app, "seed_players") as seed:
            remote = {"REMOTE_ADDR": "192.0.2.5"}
            url = "/seed?start=4&end=7"
            self.assertEqual(self.http.get(url, environ_overrides=remote).status_code, 403)
            self.assertEqual(self.http.get("/seed?start=7&end=4").status_code, 400)
            self.assertEqual(self.http.get("/seed?start=bad").status_code, 400)
            seed.assert_not_called()
            self.assertEqual(self.http.get(url).get_json(), {"seeded": [4, 7]})
            seed.assert_called_once_with(4, 7)

    def test_reset_filters_bad_ids_and_reports_missing_players(self):
        with patch.object(app, "reset_player_task", side_effect=[True, False, False]) as reset:
            self.assertEqual(self.http.post("/task/reset", json={}).status_code, 400)
            data = {"type": "scrape_player", "steamAccountIds": ["4", None, -1, "bad", 5]}
            self.assertEqual(self.http.post("/task/reset", json=data).status_code, 200)
            self.assertEqual(self.http.post("/task/reset", json={"steamAccountId": 6}).status_code, 404)
            self.assertEqual(reset.call_args_list,
                             [call(4, "scrape_player"), call(5, "scrape_player"), call(6, None)])

    def test_invalid_submissions_never_reach_queue(self):
        for payload in ({"type": "other", "steamAccountId": 2}, {"type": "scrape_player"},
                        {"type": "scrape_player", "steamAccountId": 0}):
            with self.subTest(payload=payload):
                self.assertEqual(self.http.post("/submit", json=payload).status_code, 400)
        self.enqueue.assert_not_called()

    def test_hero_rows_keep_first_valid_entry_per_hero(self):
        heroes = [
            {"heroId": 1, "matches": "invalid"},
            {"heroId": "1", "games": "8", "wins": "3"},
            {"heroId": 1, "matches": 99},
            {"heroId": 2, "matches": 4},
            {"heroId": 3}, {},
        ]
        self.assertEqual(submissions._extract_hero_rows(10, heroes), [(10, 1, 8, 3), (10, 2, 4, 0)])
