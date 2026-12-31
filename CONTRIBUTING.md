# Contributing to Stratz-Scraper

Issues and pull requests are welcome — especially if the crawl misbehaved
against real data. This is a distributed BFS with leases and retries, so
"the queue stalled", "a player got scraped twice", and "depth came out
wrong" are the most valuable reports you can send. Include what the
database looked like when it happened.

## LLM and agent contributions are welcome

You may use an LLM or a coding agent to write your contribution. There is
no penalty, no separate review queue, and no expectation that you rewrite
its output by hand. Much of this repo was built that way.

Two conditions, and they are about honesty rather than provenance:

1. **Disclose the model** with a trailer on each commit it authored:

   ```
   Co-Authored-By: <Model Name> <noreply@example.com>
   ```

   e.g. `Co-Authored-By: Claude Opus 4.8 <noreply@anthropic.com>`. One
   primary-author trailer per commit.

2. **Do not submit claims you have not verified.** Concurrency bugs are
   easy to reason about incorrectly and hard to spot in review. If you say
   a change fixes a race or speeds up the crawl, paste the run — the row
   counts, the timings, the actual output. An argument that it should work
   is not evidence.

If a maintainer's reply reads like it was drafted by an agent, it probably
was. That is fine in both directions.

## The invariants that reject the most patches

| Invariant | What it forbids |
|---|---|
| Tokens stay in the browser | Workers hold their own Stratz token and talk to Stratz directly. The backend must never receive, store, or proxy a token. |
| `/seed` is localhost-only | The seeding form and route are gated by `is_local_request`. Behind a proxy that means forwarding `X-Forwarded-For`, not removing the check. |
| Re-scrapes are idempotent | `hero_stats` UPSERT is trust-newer; `discovered_id` INSERT-ON-CONFLICT preserves the *minimum* depth. A patch that lets a later discovery raise an account's depth is a bug. |
| Failures release the lease | If background processing fails after the foreground commit, `_unmark_scrape_task` nulls `scraped_at` so the player is re-eligible. Do not swallow the error and leave the row marked done. |
| Backoff is honoured | Exponential backoff in the worker, `Retry-After` respected on 429. Do not tighten the loop to go faster; the API is not yours. |

## Getting it running

Requires **Python 3** and a **PostgreSQL** database.

```bash
createdb stratz_scraper            # default name; override with DATABASE_URL
pip install -r requirements.txt
python app.py                      # listens on 0.0.0.0:80
```

Then open the dashboard from localhost and seed a starting account. You
need a Stratz API token in the browser to run a worker; the backend does
not need one.

## Tests

Use Python 3.11+ and install `requirements.txt` in a virtual environment.
Run the portable Flask tests and browser worker tests from the repository
root. The worker tests use Node.js 24's built-in test runner with a fake
`fetch`. Neither suite needs a PostgreSQL server or a Stratz token.

```bash
python -m unittest -v tests.test_web
node --test tests/worker.test.cjs
```

Run the queue tests against a **disposable** local PostgreSQL server.
For example, with Docker in a POSIX shell:

```bash
docker run --rm -d --name stratz-test -p 127.0.0.1:55432:5432 \
  -e POSTGRES_USER=stratz_test -e POSTGRES_PASSWORD=test-only \
  -e POSTGRES_DB=stratz_test postgres:17-bookworm
# Wait for the server to accept connections.
docker exec stratz-test pg_isready -h 127.0.0.1 -U stratz_test -d stratz_test
STRATZ_TEST_PORT=55432 python -m unittest -v tests.test_postgres
docker stop stratz-test
```

The integration suite requires an explicit port and uses only the loopback
test service above. It ignores the application DSN and creates and drops a
unique database per test, so the test role needs `CREATEDB`. A missing port
or unavailable service fails the run.

On pushes and pull requests, CI runs the portable Python suite on Linux,
macOS and Windows, plus separate Linux jobs for the worker and PostgreSQL.
CodeQL covers Python, JavaScript and GitHub Actions. The weekly dependency
audit runs pip-audit on `requirements.txt` and zizmor on the workflow actions.
It can also be dispatched manually.

## House style

- **Python** — Flask for the API, raw psycopg3 against Postgres, no ORM.
- **SQL** — parameterised always. Never interpolate a value into a query
  string.
- **Frontend** — the worker page under `stratz_scraper/web/` is plain JS,
  no build step. Keep it that way.
- There is no linter or formatter config. Match the surrounding file.

## Pull requests

Small and single-purpose beats large and comprehensive. Include what
changed and why, and for anything touching the queue, leases, or depth,
the actual before/after state of the affected rows.

If you are unsure whether something is a bug or intended, open an issue and
ask — a wrong premise caught early is cheaper than a correct fix to the
wrong problem.
