import os
import unittest
from unittest.mock import patch

# The database module loads .env on import. Keep local settings out of both suites.
with patch("dotenv.load_dotenv"), patch.dict(os.environ, {"DATABASE_URL": "disabled"}):
    from stratz_scraper import database
    from stratz_scraper.web import app, submissions
    from stratz_scraper.web.assignment import assign_next_task

__all__ = ["WebCase", "app", "assign_next_task", "database", "submissions"]


class WebCase(unittest.TestCase):
    def client(self):
        # Never start background threads. Integration tests drive the submitted
        # callable explicitly, after observing the foreground transaction.
        for scheduler in ("ensure_assignment_cleanup_scheduler", "ensure_progress_snapshotter",
                          "ensure_leaderboard_refresher"):
            self.enterContext(patch.object(app, scheduler))
        self.enqueue = self.enterContext(patch.object(submissions.BACKGROUND_EXECUTOR, "submit"))
        server = app.create_app()
        server.testing = True
        return server.test_client()
