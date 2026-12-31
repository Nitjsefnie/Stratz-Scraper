// Exercise the unbundled browser script without a browser, token or network.
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { join } = require("node:path");
const { test } = require("node:test");
const vm = require("node:vm");

function loadWorker(fetch) {
  const script = join(__dirname, "../stratz_scraper/web/static/js/app.js");
  const worker = {
    document: {
      cookie: "",
      getElementById(id) {
        if (id === "tokenList" || id === "bestTable") return null;
        return { addEventListener() {} };
      },
    },
    localStorage: { getItem: () => null },
    async fetch(url, options) {
      if (url === "/progress") return Response.json({ players_total: 0, scraped: 0 });
      if (url === "/best") return Response.json([]);
      return fetch(url, options);
    },
  };
  vm.runInNewContext(readFileSync(script, "utf8"), worker);
  return worker;
}

test("full peer page triggers a follow-up and only scrape data reaches /submit", async () => {
  const requests = [];
  const worker = loadWorker((url, options) => {
    requests.push({ url, ...options });
    if (url === "/submit") return Response.json({ task: { steamAccountId: 12 } });
    const player = requests.length === 1
      ? { teammates: Array(2000).fill({ steamAccountId: 11 }),
          opponents: [{ steamAccountId: 10 }, { steamAccountId: 11 }] }
      : { peers: [{ steamAccountId: "12" }] };
    return Response.json({ data: {
      player: { matches: [{ id: "33" }], heroesPerformance: [{ heroId: 1, matchCount: 8, winCount: 5 }] },
      stratz: { page: { player } },
    } });
  });
  const result = await worker.scrapePlayer(10, "fake-token");
  const next = await worker.submitScrape(result, 2);
  assert.equal(next.steamAccountId, 12);
  assert.equal(requests.length, 3);
  for (const request of requests.slice(0, 2)) {
    assert.equal(request.url, "https://api.stratz.com/graphql");
    assert.equal(request.headers.Authorization, "Bearer fake-token");
  }
  assert.match(JSON.parse(requests[1].body).query, /skip:\s*2000/);
  assert.equal(requests[2].url, "/submit");
  assert.doesNotMatch(JSON.stringify(requests[2]), /fake-token/);
  assert.deepEqual(JSON.parse(requests[2].body), {
    type: "scrape_player", steamAccountId: 10, depth: 2, task: true,
    heroes: [{ heroId: 1, games: 8, wins: 5 }], discovered: [11, 12], latestMatchId: 33,
  });
});

test("HTTP 429 carries the server retry delay in milliseconds", async () => {
  const worker = loadWorker(() => new Response(null, {
    status: 429, headers: { "Retry-After": "15" },
  }));
  await assert.rejects(worker.scrapePlayer(10, "fake-token"), { status: 429, retryAfterMs: 15000 });
});
