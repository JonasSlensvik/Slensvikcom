# slensvikcom — static frontend for the ENEXT market platform

Owner: Jonas Slensvik (GitHub: JonasSlensvik). Plain HTML + Chart.js, IBM Plex Mono.
Served by GitHub Pages; data comes from PostgREST at **https://api.slensvik.com** (anon,
SELECT-only), which the iMac publishes through a Cloudflare tunnel.

**The full project brief lives in the ENEXT repo: `../ENEXT/CLAUDE.md`** — read it for the
backend architecture, scheduled jobs, DB access, and working agreements.

## Pages

- `index.html` + `assets/home-sky.js` + `assets/home.js` — **the front page, rebuilt 2026-12-27** around the market itself (Jonas: "I
  really like fancy UIs"; it gets 43 % of the views). Order: the headline and a search button (⌘K) → **the sky** (`HomeSky`: every
  listed company a lit body sized by market value on a plain 2D canvas, rearranged by question: last session, this year, sector, next
  report, what prices assume = `DossierAssume.growthIn`; an exact beeswarm, largest first; one sentence computed from the same rows;
  `HomeSky.wait` draws the dust and takes clicks before the table lands; the report window is the radar's, 35 days from the last
  session) → the market strip (`api.world_board`) → **What changed** (the newest `api.market_brief`, folded to headlines) beside **What
  comes next** (reports, ex-dates, rate decisions and statistics for 52 days) → the instruments, each card drawing its own live
  reading (`put(id, sentence, svg)` in home.js; the banks card counts only banks three analysts or more follow; Galton beside the
  index) → data health. Every feed goes through `INTEL.once`, so a dead one leaves only its own box quiet.
- **The navigation** (2026-12-27, `assets/intel.js` `PAGES` = the one list behind the nav, the **All pages** panel and ⌘K): `top: true`
  pages are links, the page you are on always is, the rest sit in the panel (it hangs on `<body>`, because a topbar's
  backdrop-filter would trap a fixed child). A new page = one line in `PAGES`. ⌘K opens on the companies looked at last
  (`INTEL.recent`). `intel.css` carries a `?v=` like the scripts: bump both together on every page.
- **Shared helpers in intel.js:** `INTEL.once(path)` (one request per path and page load; use it in every section), `INTEL.overview()`
  (every stock, from ENEXT's ready-made `api.stock_overview_now`, kept 15 min for the session), `INTEL.driverEps(model, driver, year,
  shift)` (what a price does to a model's EPS: radar and portfolio share it; `levelIn` in dossier-model.js is the same rule), `INTEL.niceName(name, ticker)` (the
  exchange shouts names and cuts them at 18 characters; `NAMES` has the cut ones in full). Anything live must use `safeGet`. **Numbers are written 1,234.5 on every English page** since 2026-12-27 (`en-GB`; fastrente.html is in Norwegian and keeps its own).
- `404.html` — GitHub Pages serves it for any missing address (`<base href="/">` keeps its links right at any depth).
- **One reading per company** (`assets/reading.js`, 2026-12-28; ENEXT docs/reading.md; Jonas: "a little bit confusing that the different sections have different
  conclusions"). `api.company_reading` holds the words and the sentence; the pages only draw them. Three questions: **the next report** (chance of beating the
  analysts: green, grey, red; an ordinary report day; three warning signs on trial), **a normal year** (what the share pays a buyer a year against the ordinary, always
  blue, never "cheap" or "buy"), **around it** (facts, no verdict). `Reading.strip / tone / mini / season`. **Any page that says something about a company takes it from
  here; a new measurement becomes part of an answer or a fact, never another verdict.** "This season" = `Reading.season` everywhere. Off every page since then: the long
  and short calls (conviction v4), v1 positioning, dark "accumulation / distribution", "worth" and "our value" (now *price tags to compare with*).
- **Offers and mergers** (2026-12-28; ENEXT docs/reading.md → Deals): a share under an agreed deal follows the deal, so the reading says that first on every page, with a line from what the terms are worth to what the share
  costs (`band` in `assets/reading.js`), and its next report has no colour (`report.code === 'deal'`). The radar lists every open deal (`#deals`, `Reading.deals`). The gap is "the wait, and the risk that it falls through", never an opportunity.
- **Forward prices** (`assets/price-path.js`, 2026-12-28; ENEXT docs/nowcast.md → Forward prices): the past year in blue, what the futures market pays for each month ahead in amber, a month ago dashed.
  The oil, gas and fertiliser models stand on the amber line (drivers with `curve: true`), so the dossier shows it (`#mdPaths`), says "at what the futures market pays", and has "today's prices, held flat" as a
  scenario; a scenario then states each quarter's own price instead of scaling the path. World → Commodities shows the curves and Norges Bank's prices by year (`PricePath.years`). Never write "at today's prices" about these seven.
- **Line by line** (`assets/report-lines.js`, `window.ReportLines`, 2026-12-28; ENEXT docs/lines.md; Jonas: "to the highest level of granularity as possible"), for the companies whose own PDF tables ENEXT reads (nine so far:
  Kongsberg Gruppen and Maritime, AF Gruppen, Europris, Storebrand, Höegh Autoliners, Wallenius Wilhelmsen, Telenor, Nordic Semiconductor). In *What We Expect*: a row per division (nine quarters as bars, expected, a year ago, a staircase from last
  year's result to the expected one), tabs *Next* / *Last* (expected → came). `api.report_lines_latest`, `api.report_lines_grade`; the last tab is open for twelve days after a report. **The lines always add up to the one forecast; they never make a total of
  their own** (tested: worse than the analysts'). Each company in its own currency (`ccy`). In *The Long Game*: **What it has won** (`facts.awards`, contracts announced in twelve months) and, for Kongsberg, **When the order book is due** (`ReportLines.book`). Facts, not steps.
- **The sky on the globe** (`assets/sky.js`, 2026-12-28; Jonas: "can I see the weather, satellite heat, etc on the globe?"): clouds, rain and heat on the graphics card (WebGL, one picture kept
  until the view changes), the wind as moving streaks (a second WebGL canvas; ribbons that remember where on earth they have been), drawn in world.js `draw()` after the night side and before the lanes, so names and ships stay on top. Pictures come straight from
  Live Cloud Maps (CC0; **"Contains modified EUMETSAT data" must stay on the page**) and NASA GIBS; wind and heat from `api.globe_layers`. The globe itself draws the week's earthquakes
  and the wells. Buttons keep what a reader turned off (`localStorage['world.off']`); country colouring starts at *Nothing*, because it fought with the weather. No WebGL: the strongest
  hot spots by hand, no clouds or rain. **Headless checks need `GL=1`** with ENEXT `page_shots.py --keep` (plain headless Chrome has no WebGL). Hooks: `window.__sky`, `__globe`.
  **Nothing on the globe may move by the picture, only by the clock, and what lies on the ground keeps its place on earth** (Jonas, 28 Dec: "every time I zoom in or move it the graphics accelerates":
  the wind took a fixed step for every picture of a moving globe, and the lanes' dashes were counted from the edge of the visible line). Dragging follows the hand 1:1 at every zoom.
- **Out in the world** (`assets/watch.js`, 2026-12-28; ENEXT docs/watch.md; Jonas: "less of an input required from me"). `api.world_cases` holds the engine's sentences (seen, means,
  worth, record); the pages only draw them. `Watch.tour` = the World page's first screen (cards beside the globe, which flies to each case until someone takes the wheel;
  `GLOBE.point` ties the line to the place; `SPOT` gives prices a place; `?static=1` stands still), `Watch.board` = company by company, `Watch.company` = the dossier's *Out in the
  World* (`#secPhys`, first in *Around it*; the sites are a folded list there, the map is at the top), `Watch.month` = what the past month's prices did to a set of profits. **Sliders come second everywhere**: the
  dossier's model and the portfolio open with the past month, "Try your own" is folded. Companies hit by the same thing share a card. Facts, never a verdict.
- **A company at work** (`assets/operations.js`, `window.Operations`, 2026-12-29; ENEXT docs/operations.md; Jonas: "the price of salmon or aluminium hovering beautifully over a map of all the plants, ships are approaching … and of course
  crucially: how all of this could eventually impact the share price"): the map at the top of the dossier, for every company `api.company_ops` has a document for (25: Hydro, the salmon farmers, the oil companies, Yara, Norske Skog, the rig companies,
  Norwegian, nine shipping fleets). `#ops` sits between the header and `<main>`; the script moves the page's `.hero` into it. Without a document nothing changes. **Every word and number comes from the document; this file only draws.**
  - **The sky is the price** (`aurora`, WebGL): the bright lower edge is the past year's price, green where it was rising over a month, red where it was falling; the buttons switch price. **The pillars** are what a site makes in a day at today's price. **The rings**
    are honest: beating = we see it working, still = its own report says so, broken = it runs at a part. Never draw something as live that is only reported.
  - **One camera** (`camera`, `fit`): the same sums place the land, the pillars and the wind (checked against `map.project`: 0.000 px). A scene names the sites it must show, and `fit` finds the view for any screen, clear of the panels. No cameras by hand. Sea level is
    the ground (`setCenterClampedToGround(false)`), and `scenes[].world` puts it on MapLibre's globe, which turns two degrees a second until somebody takes it.
  - **Only the clock moves things** (as on the World page): wind, ships, planes and pulses follow time, not frames. Dragging **the week** (`S.T`) moves the wind, the stops and the ships to that moment.
  - The land: MapLibre GL 6.23.1 **from our own `assets/lib/`** (a module that loads its worker from the same site; BSD-3) over OpenFreeMap, Mapterhorn's terrain and NASA's night lights: free, no key, credited in `.ops-src`. A slow graphics card loses the mountains
    by itself (`S.lite`, judged in the opening move). 404s from tiles.mapterhorn.com over open sea are normal. "Powered by Global Fishing Watch" stays under every fleet.
  - QA: `?ops=lite` (no mountains, quick), `?ops=full` (never judged), `?static=1`; hooks in `window.__ops` (`go(scene)`, `visit({site})`, `S.T`). Headless needs `GL=1`.
- **A bank as the town it has lent to** (`assets/bank-town.js`, `window.BankTown`, over `assets/town-gl.js`, `window.TownGL`, 2026-12-30; ENEXT docs/bank-town.md; Jonas: "do the same for them … arriving at a useful conclusion about each bank"): the top of the
  dossier for the thirty listed Norwegian banks (`api.bank_town`, one document each; `dossier.html` asks BankTown first, then Operations). **Every word and number comes from the document; this file only draws.**
  - **A window is a fixed number of kroner lent, a red one a loan in trouble.** `TownGL.plan(doc)` places houses, blocks, farms, quays and hulls (seeded by the ticker, so a town never moves) until each industry has exactly the windows the document says. Never add a lit window for looks.
  - **The wall** = its own money: amber line what it must have, blue what stands above what the authorities expect (`U` = metres of wall per point). **The sky** = `Operations.aurora`, the same northern lights as the company maps; weeks without data are a hole (`gaps`).
  - Five scenes (town, money, trouble, wall, storm), the tour with captions, then under the picture: the path of a rate move (`drawPath`), the case for and against with dots for every listed bank (`#bankCase`, `drawCase`), its home ground (`#bankHome`, `drawHome`, a map in SVG). No verdict of its own: the
    reading keeps that. Never "cheap", "buy" or "sell".
  - Two drawings of one plan: `TownGL.stage` (WebGL 2, no library) and `TownGL.flat` (a plain canvas, no graphics card needed: about 60 ms for the largest town). The graphics card is timed directly at the start (`took`); over 110 ms a picture, or no WebGL 2, gives the flat one. Never judge
    by a single slow picture: a page that is loading isn't a slow card. Only the clock moves things. A change to one drawing is looked at in both.
  - QA: `?ops=full` = the 3D one whatever the card (headless Chrome needs it, and `GL=1`, and one tab at a time: a tab in the background draws nothing), `?ops=lite` = the flat one, `?static=1` stands still; hooks in `window.__town` (`go(scene)`, `visit('fish')`, `tour()`, `S`).
- **An order book as a lake** (`assets/order-lake.js`, `window.OrderLake`, over `assets/lake-gl.js`, `window.LakeGL`, 2026-12-30; ENEXT docs/order-lake.md): the 21 companies in `api.order_lake` get a cut through a mountain instead of a map: depth = years of work (24 m a year), layers = when it falls due, waterfalls = the past year's large contracts, height of the fall = margin (4.2 m a point), 100 windows = the profit the price asks for. Every one of those is counted or measured from the document; the rest is scenery. Six scenes (`lake rain fall town dry years`), the history chart top right moves the lake, `?ops=full|lite`, `?static=1`, hook `window.__lake`. Below: the case, and strips against the others (the strip *Lit windows* has no names on purpose). `assets/order-lakes.js` = `playbooks.html#lakes`, all of them on one scale; never add a question about what a buyer earns. `assets/hero-kit.js` holds the look the towns and the lakes share, and the gallery cards: bump its `?v=` on dossier, banks and playbooks together.
- **A company as what it owns** (`assets/holding-sun.js`, `window.HoldingSun`, over `assets/sun-gl.js`, `window.SunGL`, 2027-01-01; ENEXT docs/holdings.md): the nine companies in `api.holding_sun` (Aker, Wilh. Wilhelmsen, Austevoll, Bonheur, Arendals Fossekompani, Solstad
  Offshore, Akastor, Otello, Saga Pure) get a planet system at the top of the dossier. Sun = the company at today's share price, planets = what it owns at the last price somebody put on each, red star = what it owes, gold ring = what is left for the owners: **one scale, area is kroner.
  The lit part is exact** (lit area = sun + red star), and the distance is the age of the price tag (dashed orbit: nobody has put one on it, and the size is ours). Surfaces, places on the orbits and stars are scenery. **Every word and number comes from the document; this file only draws.**
  - Scenes `whole light age pull years next`; the chart top right takes the whole system, and the list beside it, back in time. Below: `drawPath`, the case, four strips against the others.
  - **No camera or place by hand:** `SunGL.system(document, geometry)` finds size, distance and places for any screen clear of the panels, `SunGL.years` the same for the past. They are pure functions: try them on all nine at several sizes at once before looking at single pages.
  - Two drawings of one state: `SunGL.stage` (WebGL 2) and `SunGL.flat` (a plain canvas; the gallery uses it). A slow graphics card gets a coarser picture, then the flat one. Only the clock moves things. QA: `?ops=full|lite`, `?static=1`, hook `window.__sun`.
  - `assets/holding-suns.js` = `playbooks.html#suns`, all of them side by side; never a question about what a buyer earns. It says at once that a large dark part hasn't made for a better share, because that is what the tests showed.
  - **In the reading what a share owns stands in place of a normal year** (`normal.code === 'owns'`: the card, `mini`, the band under the name, the portfolio card). `worthOwned()` in dossier.html hides *The long game* and *What the price assumes* for them and turns the chapter into *Beside its peers*. Never bring back a second answer.
- **An insurer as a lighthouse** (`assets/insurer-light.js`, `window.InsurerLight`, over `assets/light-gl.js`, `window.LightGL`, 2027-01-01; ENEXT docs/insurers.md): Gjensidige, Protector and Storebrand (`api.insurer_light`). **One scale, a unit = a krone of every hundred customers pay:** rock = 100 (y = 0 is its top), sea = what went out again
  (over the rock when more went out than came in: Protector 2018-19), dark band = where the sea usually stood, tower = 1.5 units a year of profit in the share price, white and lit as far as today's profit pays by itself, a boat = a round sum, waves = as high as at a real lighthouse now. The rest is scenery, seeded by the ticker.
  **Every word and number comes from the document; this file only draws.**
  - Scenes `rock sea tower land storm fleet years`; `sea` and `tower` cut the water open (`under`). The marks are lines on an overlay canvas that follow the rock's own surface (`near(level)`), the words by them DOM labels (`rows[scene]`) that try the other side when a panel is in the way.
  - **No camera by hand:** a scene names the levels it must show, `LightGL.view` finds the camera clear of the panels, `LightGL.aim` makes it for a sea that moves. Verticals stay vertical and a level is a straight line, so heights can be measured on the screen.
  - Below: what it kept against what the price counts on (bars), a dot a year for price rises against next year's claims, the case, three strips beside Tryg and If.
  - Two drawings of one state: `LightGL.stage` (WebGL 2: waves, a mirror of the rock, beams, bloom) and `LightGL.flat` (a plain canvas; the gallery uses it). A slow graphics card gets a coarser picture, then the flat one. QA: `?ops=full|lite`, `?static=1`, hook `window.__light` (`go`, `at(i)`, `S`).
  - `assets/insurer-lights.js` = `playbooks.html#lights`: all three in one sea, and the question moves the sea. Never a question about what a buyer earns.
  - Syne's own digits are old-style ("1oo"): headings with numbers need `font-variant-numeric: lining-nums`.
- **A company as a tree at night** (`assets/company-tree.js`, `window.CompanyTree`, over `assets/tree-gl.js`, `window.TreeGL`, 2027-01-01; ENEXT docs/company-tree.md): the companies that live off customers (`api.company_tree`: Telenor, Orkla, Nordic Semiconductor, Tomra, and since 2 Jan 2027 Atea, Vend, Europris and Borregaard; more to come). **Everything counted or measured is exact:** cross-sections of trunk, branches and roots =
  sales (they add up), lit leaves = the last four quarters' profit, dark buds = what the price counts on beyond that (the same sum as the reading's normal year, so the two never disagree), leaves on the ground = paid to the owners, rings = years of growth, rings of light = the growth the price asks for, a sawn-off limb = what has been sold, as thick as its sales were, red berries (`fruit`) = a part of another company whose profit isn't in the accounts. Where things stand is scenery, seeded by the ticker.
  **Every word and number comes from the document; this file only draws.**
  - Scenes `whole roots branches price rings ahead ground years`. A row in the price card lights the tree to that number (`S.want`), a row in the branches card singles one out (`S.hi`), the chart top right takes the tree back in time (`at(i)` goes to the years by itself).
  - **No camera or place by hand:** `TreeGL.shot` fits what a scene must show into the room the panels leave, and `layout()` finds room for the words: labels push each other and the panels aside, keep their distance to their place in the tree while it moves, and the least important is left out.
  - **Eight kinds of tree** (`FORM` in tree-gl.js: the leaf's shape, how flat the clouds of leaves are, where the lowest begins). The spruce has its own way of growing (`fir()`: boughs in tiers, a stretch of the trunk for each business); its words stand beside the tree (`P.limb[i].tag`). A change for one kind must leave the others as they were: compare the plans before and after in jsc.
  - Below: one chart of its own each (`CHART`: `cash range stairs deposits trade till wood ads`, always from zero; a chart without a column to light up gives `mark` instead of `span`), **Has it kept its word?** (a goal without a count of others says so in `goal.none`), the case, five strips.
  - Two drawings of one plan: `TreeGL.stage` (WebGL 2) and `TreeGL.flat` (a plain canvas; the gallery uses it with several trees at once, `list`). A slow graphics card gets a coarser picture, then the flat one. QA: `?ops=full|lite`, `?static=1`, hook `window.__tree`.
  - `assets/company-trees.js` = `playbooks.html#wood`: all of them on one scale (a leaf is NOK 10 m for all, `girth` and `k` make the trunk and the crown fit). It paints only while something moves. Two rows on a wide screen, each as high as its tallest tree, two and two on a phone. Never a question about what a buyer earns.
  - **What a price holds beside the profit** (`api.price_beside`, 2 Jan 2027): kroner a share for a part of another company that isn't in the earnings; Vend's of Adevinta so far. `INTEL.overview()` puts it on the row, and `INTEL.peFwd(row)` takes it off the price: use that, never `pe_fwd` alone, before saying what growth a price asks for (the tree, *What the price assumes*, the front page, the portfolio).
- `radar.html (formerly markedsradar.html)` — what the next reports are likely to bring, rebuilt around the reading 2026-12-28. Order: **Horizon** (orbital hero:
  ring = days to the report, size = an ordinary report day, colour = our forecast, small red dots = warning signs) → **The season** (`assets/radar-season.js`: every filed date to
  the season's end as a skyline, same colours; a row a day on phones; the five-week board folded under it) → **Five weeks ahead** (`api.report_radar` rows on a shared
  calendar: the reading on the left, the facts on the line) → **Our models** (`assets/radar-models.js`: our profit next year against the analysts' × a normal year's pay; the pay
  column is not sortable, because a list ranked by return would be a public recommendation) → **Who is trading** (`assets/radar-reading.js`, `facts` in the reading) → **The last
  session** → **Every company** → **Are we right?** (`radar-reading.js` + the warning signs' ladder: what each part has shown, and what was taken off with its record).
  Any report opens the **drawer** (deep link `#report=<ISIN>`): the reading, the three signs, then the dots on TradingView **Lightweight Charts v5.2** (Apache-2.0, keep the
  attribution logo; candles on dividend-adjusted tape prices, volume and short interest in panes; `drLwc`, with the SVG `drDots` as fallback), since the last report, what the
  price assumes, the nowcast (`drNowcast`; `ncUnit` for cards without EPS), the model, short sellers, insiders, analysts, past reports. Days are counted from today
  (`daysTo`), the feed's `days_to_report` from the last session. The radar's frozen tests (v2 judged on Q4 2026, `RS_COLS`, `V2_BASIS`) are untouched by the rebuild.
  portfolio.html still uses Lightweight Charts **4.2.3** (dossier.html moved to v5.2.1 on 2026-10-19). v5 changed the
  API (`addSeries(X, …)`, `createSeriesMarkers`), so migrate it deliberately.
  The event-radar axis is sticky inside `.er-board`, which must stay `overflow: clip` — `hidden` makes the board a
  scroll container and shoves the axis over the first row. Backend runbook: `../ENEXT/docs/event-radar.md`.
  Do **not** edit this file with `sed` — it wiped the file once; use the Edit tool (or a script that asserts every match).
- `dark.html` — dark-pool explorer (2026-10-10), in the nav as "Dark pool". It loads every mid-point (mechanism 3) and
  off-book (mechanism 4) print of the last 90 days (~25k rows) from `api.trades_raw` (`is_dark`, partial index) into
  **DuckDB-WASM** in the tab. **Mosaic vgplot** cross-filters four views (notional per session, names, Oslo time of
  day, print size) and a table, with a mechanism menu. Every brush is a local SQL query and never touches the
  iMac. Pins: `@uwdata/vgplot@0.32.1` and `@duckdb/duckdb-wasm@1.33.1-dev57.0`, the build mosaic-core 0.32.1
  depends on. Keep them in step: the page creates the DuckDB instance and hands it to `vg.wasmConnector`.
  `trades_raw.trading_time` holds UTC wall-clock labelled +02, so the page converts it (`osloClock`). Avoid
  DuckDB reserved words as aliases (`names` broke the KPI query). The prints come in ONE request ordered by
  `trade_date`, which reads a covering partial index (ENEXT `sql/dark_prints_index.sql`, 0.8 s). The filter must be
  **`is_dark=eq.true`**: `is.true` becomes `is_dark IS TRUE`, which PostgreSQL 16 can't match to an index `WHERE is_dark`, so it scanned
  the whole tape and the page never loaded (found 2026-12-27). `order=id` walked every trade, and an exact count cost ~5 s.
  This relies on PostgREST having no `db-max-rows`. First load is ~5 s, mostly the WASM download.
  Headless screenshots need real time (DuckDB runs in a Worker), not `--virtual-time-budget`.
- `portfolio.html` + `assets/portfolio-ledger.js` + `assets/portfolio-book.js` — personal portfolio tracker, reworked 2026-12-27 (ENEXT
  T-105). World-style shell (sticky scrollspy rail, holdings strip, deck HUD); 5D merges `api.intraday_live` for the live session.
  - **`?sample=1` = a sample portfolio** (the door's first button): a rule's ten largest companies, held in memory. While it is open
    every `portfolio_*` request is answered from `sample`, and nothing is sent or saved. **Use it for all QA; never type a real
    portfolio name into a script.** To test the logged-in path, stub `window.fetch` for `/portfolio_/` in the page.
  - **Every result comes from the ledger** (`PL.build` in portfolio-ledger.js, no DOM, tested: `jsc assets/portfolio-ledger.js
    test/portfolio-ledger-test.js`): shares held at each close with positions sold since, purchases, sales and dividends on the
    ex-date. The return is time-weighted (yesterday's shares first, the day's purchases after), so a deposit is never a gain and a sale
    never a fall. `record()` feeds the hero, the KPI strip and "Your record"; the tape's "%", drawdown and OSEBX line, the contribution
    chart and the months read the same ledger. Before this the curve left out everything sold, and "%" counted deposits. Trades older
    than our closes (15 May 2026): kroner count from the purchase, the percentage from the first close (`opening`).
  - **OSEBX** = World's `eq.osebx`, dividends in it. In "%" its own return; in NOK the same money in it on the same days (`PL.against`).
  - **What the site knows about the holdings** (portfolio-book.js, deferred; reads the page's globals): **The Reports Ahead** (the
    radar's expected move for every company, `stock_overview_now.next_move`, × the holding; the last twelve report days as dots),
    **What Your Profits Ride On** (shares × the analysts' EPS; sliders through our models with `INTEL.driverEps`), **Since They Last
    Reported** (`api.report_evidence`, no total until it is graded in March 2027), **The Long Game** (what the shares earn a year at today's
    prices in a normal year, `api.long_view_latest`), our forecast on each card (`Outlook.line`), the facts on each card, "What stands out"
    (`Book.notes`) and the treemap's sectors. The card's "Price assumes" is the dossier's arithmetic.
  - Gone with it: the attention score, the signal chips ("LARGE NOTIONAL" on every card), Market Intelligence, the sector ring, drift
    against equal weights, and six requests.
  - **Income** reads `api.dividends` for every ISIN ever transacted + `api.dividend_calendar`: income = NOK/share × shares held
    before the ex-date over the whole history (sold positions keep what they paid); paid / pending / announced / projected; cash
    calendar, runway, profile, ledger, market ex-dates. Ex-date events elsewhere on the page (tape ribbons, deck moons) are
    synthesized from the same rows (`syncDividendEvents`). Backend runbook: `../ENEXT/docs/dividends.md`.
  - **The Model** (`#modelSection`, `assets/model-book.js` + `assets/optimiser.js`, 2026-12-27; ENEXT docs/portfolio-model.md): the private portfolio model
    behind a key. `api.model_book(key)` returns one document (what we expect of ~270 shares, how they move together, the test, the paper portfolio);
    the mix is worked out in the browser, so holdings never leave the page. **If this comes true** (`doc.futures`): six lasting futures shift what we expect of each
    share, the mix prepares for them, and a panel says what being ready is worth, what it costs and how likely it must be to pay. **Both files are public: no data, no company names, and never the key**
    (kept in `localStorage['slv.model.key']` once typed). `optimiser.js` is ENEXT's `optimise.py` line for line: change both, then run
    `research/portfolio/same_answer.py`. QA with `?sample=1`; test hook `window.ModelBook`.
  - No login by design; Jonas confirmed on 27 Dec 2026 that portfolios stay open for now. The door says a portfolio is public.
  - **Trades go in as today's shares** (2026-12-28): the page doesn't follow splits by itself. A trade from before a split is entered at today's price per share: 10 bought at
    500, then split into five = 10 at 100 on the day of the trade and 40 at 100 on the ex-date, so dividends before it still count 10. A spin-off is a purchase of the new share
    at its part of the cost (the old share's price is lowered by the same), a buy-out a sale at the price paid. The row's note says what really happened. Brokerage isn't counted.
    A company that has left the exchange gets a line in `ISIN_MAP` with `gone:1`: a name, and no link to an empty dossier (`tkName`).
- **The dossier in four chapters** (2026-12-28): the reading under the name (`#reading`; a bank has `#bankHead` before it and `#bankCase`, `#bankHome` after it), then *The next report*, *A normal year*, *Around it* and *The accounts*. The inline `CHAPTERS`
  after `</main>` puts the sections in order, writes the headings (class `chap`: `.ch` belongs to since-report.js) and keeps the link bar in step with the sections that
  show; modules no longer add links themselves. The section notes below are still right about what each one holds, not about the order; the Radar Book figure, v1's evidence, the
  value band on the price tape and the dark-pool side are gone.
- `dossier.html` + `assets/dossier-report.js` — one company, rebuilt around its next report on 2026-10-19 (a superset of
  the radar's report drawer). Order: hero + KPIs → **The Report Ahead** (countdown ring, the earnings-risk box (radar v2,
  replaced the positioning dial on 2026-11-19), tiles, "Why ▼n?", the nowcast with daily record / "priced in?" / segments
  for card companies, v1's positioning evidence labelled retired, consensus and its
  90-day drift, target range, rating mix, broker actions) → **The Model** (`assets/dossier-model.js`, 2026-12-21, T-85; hidden
  without one, Hydro first: ENEXT `worldintel/models`, `api.model_latest` / `model_daily` / `model_grade` / `nowcast_grade`,
  runbook `../ENEXT/docs/nowcast.md` → Models. KPI strip (the years, next 12 months, value on the own P/E band, net debt),
  EPS by quarter (reported · nowcast · model, ranges, consensus, the nowcast's pre-report call), the years and the value as
  strips, **scenarios** (T-98, 2026-12-27, `buildScenarios`: named moves defined by data, with next year's EPS and value for each, a
  click applies one; priced goods, tankers and banks have their own sets), what-if sliders on the three drivers with the biggest
  1σ EBITDA swing (recomputed in the page: Δ × the level that quarter carries (`levelIn`: today's, or the model's own path for
  tankers and salmon) × (1 − known share) × sens × `below.eps_per_mnok`; `INTEL.driverEps` is the same rule, keep them in step; `paint()` once per variant, `update()` on every move so the slider keeps
  the drag), segments by quarter with each quarter's bridge (top 8, the rest folded), every driver's path, below EBITDA and
  net debt, the model's record and the nowcast's live one; variant switch from `meta.variants`) → the **price tape** →
  **Against its Peers** (`assets/dossier-peers.js`, 2026-12-22, T-83; every stock with a Yahoo profile: `api.stock_overview`,
  all rows in one fetch; peers = same Yahoo industry, worth ≥ 1 bn NOK (or a third of a small company) and trading ≥ 0.2 MNOK a
  day, under five → `RELATED` industries (midstream + marine shipping, integrated + E&P), then the sector; each line the
  company, the peer median, the gap and a strip of every peer, a line needs four peers; banks skip the industrial lines; then
  the peer table linking to their dossiers) (Lightweight Charts v5.2.1: candles on
  adjusted tape prices, Yahoo `price_history` back to 2010 as the pre-tape area, volume and short-interest panes, report
  bands from a series primitive — every report since 2024 with its reaction, the coming report, run-up, closed period —
  the radar's dark-pool days, signals, insiders, event ribbons, target rail; ranges TO REPORT / 3M … ALL) → **Road to the
  Report** (SVG swimlanes from the last report to the next: share vs market, daily frozen earnings-risk points and v1
  positioning, news, side-free dark-pool days, short interest, insiders, brokers, nowcast + consensus EPS) → **Into Every
  Report** (event study −20…+5 sessions, this
  quarter's run-up drawn live; then the report table, a click opens the release text from `api.report_texts`) → intraday,
  dark flow, insiders, shorts, events → **In the News** (`api.company_news`, `api.broker_actions`; deduplicated on display —
  the wires repeat one action in two languages) → signals → analysts + financials (quarterly by default) → health →
  return distribution. `DossierReport.render(isin)` fetches and renders the report sections and resolves to the data the
  tape takes its bands from. **Since 2026-12-27, Stereo's parts for every company:** the band under the name
  (`assets/dossier-meet.js`: drivers, peers and the market on one side, analysts, our model and value on the other, the price and what
  it assumes in the middle) · **What the Price Assumes** (`assets/dossier-assume.js`: a financial's return on equity for ever,
  g + P/B × (CoE − g); for the rest ten years of growth solved from next year's consensus EPS, new investment earning 25 %; rows
  against what is happening, the landscape of value ÷ price by growth or ROE × cost of equity, a slider) · **Since the last report** above the Road
  (`assets/since-report.js`; our nowcast counts only from its current card, share programmes are left out as in the radar) · **Seen
  from Outside** (`PLAYBOOKS.panel`: the industry's observables with this company's readings). The name and price show after three
  requests.
- **Looking ahead** (`assets/dossier-outlook.js`, 2026-12-27; ENEXT docs/forecast.md, docs/long-game.md), two dossier panels for every company:
  - **What We Expect** (`#secExpect`, top of the page; `api.report_forecast_latest`, `api.eps_history`): the chance that the next report beats the
    analysts, EPS with its 80 % range beside the company's own beats and misses, why, revenue and margin. A forecast of the report, never of the
    share: say so wherever it is shown. Companies without analysts get their own record carried forward.
  - **The Long Game** (`#secLong`, `api.long_view_latest`): from today's earning power to a normal year's, a step per question, against the price. Oil companies
    also get **What is left in the ground** (`facts.oil`, from `api.oil_reserves`: Sodir's reserves per field at today's licence shares).
  - `Outlook.line(f)` and `Outlook.why(f)` are the shared wording (portfolio cards); radar-season.js colours the season by `p_beat`.
- `galton.html` + `assets/galton3d.js` — Galton weekly-strategy page; live tracker mirrors the portfolio's
  minute-level resolution (cold-start seeds `prev_close` at week-open, then merges
  `api.intraday_live`; refreshes every 3 min, paused during what-if slider previews).
  Since 2026-10-30 it opens with **Lifetime** and **Which one is riskier?** (galton3d.js).
  - **Daily path:** rebuilt from every book in `api.galton_weights`. Each book is held from the Friday close before its
    Monday to the next Friday close and marked on `daily_close_adj`, against World's `eq.osebx` (OSEBX, total return).
    It compounds to the weekly record within a few bp.
  - **Risk comparison:** daily and weekly measures side by side, plus a verdict, ridges of daily returns, the VaR95
    backtest and weekly bars.
  - **Pairing rule:** `realized_return` on metrics row *d* is the PREVIOUS book's week. The old chart compared it with
    row *d*'s forecast, one week off; galton3d.js pairs each book with its own forecast.
  - **Later sections:** "This week", the book as a draggable 3D skyline, and ρ̂ / ρ_G / Σ_G as linked 3D landscapes
    with a Flat toggle. `window.galtonMats` and the `galton:mats` event hand the matrices over.
  - **Style hooks:** the Chart.js `glow` plugin (in `<head>`; `dataset.glow` = blur px) and a depth-layer stylesheet
    (glass panels, tilt cards, `minmax(0, …)` grids so wide tables can't push the page sideways).
- `fastrente.html` — Lånekassen fixed-rate decision page (rebuilt 2026-10-05): should you lock in the
  coming 10.–17. window? The offer is the average of the *previous* month's Wednesday Finansportalen
  top-5 readings, so when yields have moved since, you lock off-market and can break in the next window
  for a credited gain. Leads with a decision panel (verdict, per-tenor forecast with 80 % band, P(gain),
  net NOK after two months of fixed-vs-floating carry, dated plan, "already locked?" advice), then
  lockable-vs-market chart, calibration on every official cycle since 2021, live Norges Bank, **NOK-swapkurven ·
  SEB**, the observation tracker.
  - **Before Lånekassen publishes, the window's rate is the average of the Wednesdays observed so far** — no
    projection (Jonas, 2026-11-05: "only the facts we have observed"; `windowRates`). Before the source month's first
    Wednesday it is the latest reading before it (kind `prior`). Yield projections stay only where the page
    forecasts the *next* window (the observation tracker's model line, the market chart's dashed model).
  - **The SEB card (back 2026-10-30)** has six tabs: today's curve against −7/−30/−90 days, 3/5/10-year history
    beside the NGB yield, forward rates (1-year forwards bootstrapped from the par curve, plus the 3-year rate one
    year ahead), and an animated curve.
  - **SEB data:** `rpc/world_history` `sw.nok.{1..10,12,15}y`. Since 2026-11-02 ENEXT `seb_swap_mail.py` writes SEB's
    quotes at 10:00 each weekday; World Intel's `seb` source is retired. The weeks 2026-08-20 → 2026-10-29 are missing,
    and the history tabs show that as a band, never a bridging line.
  - **Other data:** `api.lanekassen_rates` (official), `rpc/world_history` (NGB 3/5/10Y + `pol.no`), and the Wednesday
    readings from `api.fastrente_readings` (`fetchReadings`; ENEXT World source `fpreadings` copies the Google Sheet hourly, because
    Google takes ~10 s to answer after a quiet spell; the sheet is the fallback). Don't read the sheet's swap tab (dead since 2026-08-19; its history now
    lives in `sw.nok.*`) or its `rate_variabel` (dead since June 2026). Gain = Lånekassen's described
  method (same remaining term, fixed repayment plan); `?today=YYYY-MM-DD` replays another date's logic.
  - **The Wednesday readings come from github JonasSlensvik/lanekaseen-monitor** (clone in `../lanekaseen-monitor`): a GitHub
    Action scrapes Finansportalen's top-5 into the raw "Finansportalen" tab, and the `renter` tab looks each Wednesday up by
    date. Since 2026-11-12 Wednesdays get four attempts, a run skips a day already recorded, rows are written only when
    complete, and a failure pings healthchecks (`gha-lanekassen-monitor`). A missed day can be filled with `--fill-*` (copies
    another day's row, the reason in column X, Note), but only with evidence that the market did not move: Finansportalen shows
    each offer's "sist endret" date. 2026-11-11 is the one filled day (the run died on a DNS failure; no offer changed on the
    11th). The page reads the Note column (`fetchNotes`, a gviz query) and tags such a day "rekonstruert", with the note under
    the table; a past Wednesday without a reading shows "mangler", and the counts say so ("(én rekonstruert, 18. nov mangler)").
  Rule that shapes it: after a break you must float ≥ 2 months — no break-and-relock in one window.
- `world.html` + `assets/world.js` — World Intel: canvas globe (d3-geo + topojson, layers: tension,
  policy/real rates, inflation, growth, FX, equities, sanctions; chokepoints, disasters, market beacons,
  day/night), ranked intel brief, risk regime, cross-asset matrix, curves, central-bank map, FX,
  commodities/vol, the war and the ships (below), sanctions, Norway lens, live data-health table. Reads the
  ENEXT `api.world_*` tables (see `../ENEXT/docs/world-intel.md`); `?static=1` freezes animation for
  screenshots. Folded at the end of the war section (`#warTankers`; `#warStraits` holds every strait; a link to either opens it): **Tanker earnings, booked so far** (`renderTankers`:
  `api.shipping_guidance`, each release's booked share and rate for the next quarter against what the quarter achieved, plus
  the frozen Q4 2026 nowcast in `data/shipping/q4-2026-nowcast.json`, a copy of ENEXT `research/shipping/frozen/`; ENEXT T-40),
  and the Norway lens's salmon panel carries SalMar's EBIT/kg nowcast (`renderSalmonCard`, `api.nowcast_latest`, ENEXT T-54). The
  Norway lens ends with **Gas to Europe** (2026-12-27, T-91, `renderGas` / `drawGasMap`: the pipelines at the last gas day's flow on a
  North Sea map, the daily total with drops over 15 %, the landing points; `gas.no.*`, `api.world_gas_no_month`, `world_gas_flow_drops`).
  **What the company board builds on** (folded in `#companies` under `#under`, `renderCompanies`, 2026-12-16; loads when opened): the asset register
  (`api.company_assets`, grouped by company, Norwegian sites first; a click focuses the globe) with disasters in reach
  (`api.asset_hazards`), Hydro's alumina into Norway (World series `tr.*`), and airlines today from Avinor (`api.airline_day`;
  the Norwegian group = DY + D8 + WF, Norse = N0). The globe's **Companies** layer draws the same assets as small squares in the
  company's colour (NHY `--s2`, EQNR `--s1`, YAR `--s3`), a red ring when a disaster is near, labels from zoom 1.9 with
  overlapping ones skipped (zoomed out: the ticker). Since the same evening the globe also draws **Ships** (cargo ships and tankers
  in Norwegian waters from the last 90 min of AIS samples, `api.ships_now`; ice = cargo, amber = tanker) and **Aircraft** (the
  Norwegian group white, Norse green, arrows along the track, `api.fleet_status?state=eq.flying`), each with its own toggle, and a
  **◎ Norway** button that flies the globe to Norway (`GLOBE.focus([14, 65], 6)`). **Ships at the sites** (`api.asset_ship_calls`: identified cargo ships and tankers only, the rest
  counted as identifying; ⚓ n in the asset list) and **the fleets right now** under the airline table (`api.fleet_status`: flying /
  ground / silent per operator, aircraft silent ≥ 2 days with where they were last seen). Backend: ENEXT
  `worldintel/sources/company.py`, `sql/company_watch.sql`.
  **Deep zoom** (2026-12-20):
  - Range ×1–80. Wheel zoom after a click on the globe; ⌘/Ctrl + wheel and a trackpad pinch work any time. Also a
    two-finger pinch, double-click, the `#zoombox` buttons (+ / − / ⌂, with a scale bar) and the +, −, 0 keys.
  - Zooming goes toward the pointer, and the place under it stays put. Zoomed in, a drag carries the grabbed place.
  - Land is world-atlas 110m / 50m / 10m, picked by km per pixel and fetched on first need. Big polygons are tiled,
    and land on the near side goes through a 3 × 3-matrix fast path.
  - Place names: `data/world/places.json`, from ENEXT `research/world/places.py`.
  - Labels go by km per pixel and stay off the page's buttons (`globeUiBoxes`). `.hero.zoomed` hides the lede
    (phones: the copy and the legend).
  - Test hooks: `window.__globe` (`pick`, `detail`, `state`). Real-input test: ENEXT `research/world/globe_test.py`.
  - Runbook: ENEXT `docs/world-intel.md` → Frontend.
  **The war and the ships** (`#war`, `assets/war.js`, `window.War`, 2027-01-02; ENEXT docs/war.md; Jonas: "a military section in the world page would be useful to keep track of all the war going on"): the first section under the globe, in place of Geopolitics and Chokepoints (their
  anchors still land here; the disaster alerts moved into `#under`). `api.world_war` holds every word and number; the script only draws.
  - Three fronts on a night chart of two canvases (own Mercator; coastline `data/world/war-land.json`, **no borders on purpose**). **Every light is a ship that passed the strait that day**, a second is an hour; a dot is one of our companies' ships in the four weeks up to the line, a ring one that has gone silent. Lanes and pipelines are drawn by eye: the page says so.
  - The line under the map drags (a press on a flag jumps, and can be dragged on), the sentence and the list follow it, and "Play the war" stops at the turning points. Only the clock moves things. Names stay clear of the straits' labels (`fits`). Under 1030 px the panels move out of the map (`thin`), and the caption sits under the timeline so nothing jumps while it is dragged.
  - What is war, and how much, is said in one way: "War news, 0 to 100" on the globe, in the drawer and in the table. QA: `?static=1`, hook `window.__war` (`choose(i)`, `move(week)`, `start()`, `S`).
- `playbooks.html` opens with **What we know, and what we don't** (`assets/coverage.js`, 2026-12-27): the inventory, industries × kinds of information,
  from `api.company_coverage` (daily). A new kind of per-company data = a line in ENEXT `worldintel/longview/coverage.py` and a label here.
- `playbooks.html` + `assets/playbooks.js` — **Industry playbooks** (2026-12-19, ENEXT T-60; shared with the dossier since 2026-12-27,
  T-100): one list per industry (banks, shipping, seafood, energy, defence and contractors, aluminium, airlines, insurers), one line per observable: source,
  latest reading and date, the lead it should give, its test status with the task behind it, where it is drawn. A line's
  `read(ctx)` gets `{ ticker, isin }` on a dossier and answers for that company (null = left out); `only` limits it to tickers,
  `page: true` keeps it off the dossiers; `match` says which companies an industry covers. **Every new intel task adds its line to
  `BOOKS`, and a task that tests or retires one updates its status** (untested → in sample → live): several lines had gone stale
  within a week. The research notes are in the private ENEXT repo, so a line names its task id instead of linking the note.
- `banks.html` — Nordic banks, rebuilt 2026-12-02 into one story with a **country switch** (Jonas: the Nordic-for-some,
  Norway-for-others split was "not very intuitive"; "include all IRB entities under the capital and models sections"). World
  shell; the sticky rail holds the switch (Nordics · NO · SE · DK · FI · IS) and the chapter links. Four scripts:
  - `assets/banks-core.js` (loaded first, sync): `window.BK` — the scope (`BK.scope`, `setScope`, `onScope`, `inScope`; `?c=SE` in
    the URL, remembered in localStorage, `html[data-scope]` for CSS), the **bank drawer** (`BK.openBank(id)`; any element with
    `data-bank="<id>"` opens it; ids are a LEI, `key:<report key>` for a bank outside the EBA hub, `T:<ticker>` for Santander
    Consumer; `#bank=<id>` deep-links, Esc closes), one tooltip (`BK.tip`, `.bk-tt`, `bindTips`), a request cache (`BK.get`: the
    scripts share their tables) and the formats.
  - `assets/banks-nordic.js`: **01 Overview** (the SVG map: NO, SE, DK, FI, Iceland in an inset, groups at their head office sized
    by Nordic credit exposure (CCyB1), cross-border arcs, countries shaded by size / concentration / foreign lenders / IRB mortgage
    RW; a country click sets the scope, the sea resets it; market shares of the scope beside it), **02 Markets** (home markets from
    the national statistics, `api.nordic_shares` / `nordic_share_dates`, ENEXT `national.py`; its own country tabs only under
    Nordics; Iceland not covered), **03 Results** (every Nordic bank's quarterly report, `api.nordic_report_feed` / `nordic_quarters`
    / `nordic_report_upcoming`), **04 League** (every bank: the hub's filers and the report-only banks — Norway's 22 listed banks
    outside the hub, Nasdaq issuers — in four column views (overview, capital and liquidity, credit quality, latest quarter);
    under Norway the latest-quarter view adds Finanstilsynet's reports and our next-quarter EPS vs consensus; report-only banks more
    than two quarters behind the season drop out) and the **profile** in the drawer (KM1 history, quarterly results, OV1, CCyB1,
    CR1 stages, CR6 with PD grades, IRRBB1, CC1, "What we fixed", plus the slots `#nbModels` (banks-models.js) and `#nbNorway`
    (banks-norway.js)). Data: ENEXT `api.nordic_*` / `api.p3dh_*`, runbook `../ENEXT/docs/banks-nordic.md`.
  - `assets/banks-models.js` (replaced `banks-capital.js` and `banks-nordic-capital.js` on 2026-12-02): **05 Capital** — CET1
    against the requirement stack and the OV1 mix for every bank in the scope (sortable, 24 rows until "show all"), and **who models
    what** for every IRB entity (A-IRB / F-IRB / SA per portfolio); **06 Models** — a data-driven verdict and KPIs, the scorecard
    (IRB since, on IRB, A-IRB share, mortgage RW, floors & add-ons, model vs SA, defaults/PD, output floor, models moved, pending
    applications, findings, fixes), risk weights as a beeswarm per portfolio against the standardised approach and Norway's floors,
    one portfolio on the capital curve / EL against UL / the CR9 back-test, the output floor, CMS2, EL against provisions, CR8, and
    Finanstilsynet's model findings and the IRB timeline (hand-read registry banks). One "groups and subsidiaries / groups only"
    toggle drives both chapters. 36 IRB entities (2026-12-02): 26 CR6 filers, 7 mortgage subsidiaries from CR7-A
    (`api.nordic_irb_cr7a`), Skandia, DNB Boligkreditt (OV1) and Santander Consumer (`api.bank_pillar3`). Everything in EUR. The
    hand-read layer (`api.bank_irb_status`, matched by `lei`) covers Norway's seven listed IRB banks, Nordea, Nordea Eiendomskreditt
    and Santander Consumer; the others show "not read". `api.bank_pillar3` only fills in where the hub has nothing. `VIA` marks
    a bank whose CR6 is its share of a part-owned IRB mortgage company (SpareBank 1 Sogn og Fjordane); `SUSPECT` marks a back-test
    block the bank's own table gets wrong; flagged CR6 classes (Jyske's mid-2026 mortgages) are drawn dashed and kept out of ranges.
    `window.BankModels.profile(id)` fills the drawer's models panel. Runbooks: `../ENEXT/docs/banks-nordic.md` → "One page, every
    IRB entity", `docs/banks.md` → Capital.
  - `assets/bank-towns.js` (2026-12-30): **07 Thirty towns** (`#towns`, Norway only; ENEXT docs/bank-town.md): every listed bank as the town it has lent to, small still pictures from `TownGL.flat` (one at a time, about 45 ms each; never thirty WebGL contexts), read when the chapter comes near. Eight questions
    (`Q`): only the windows that answer stay lit (window state 4 = faint), and the towns line up by the answer. The middle bank leaves out Kraft Bank and Instabank, as on the dossiers. Never a question that ranks what a buyer earns. Hook: `BankTowns.ask('fish')`.
  - `assets/banks-long.js` (2026-12-27): **08 The long game** (`#long`, Norway only): four sliders (policy rate, fewer employees through AI, loan
    losses, losses on construction and property) and five ready-made futures move every listed bank's return on equity in the page, from
    `api.long_view_latest`'s `normal` and `slopes`; the map's fan is what a buyer earns a year at that price to book; the seven questions as a rank
    table. **The list ranks who a future suits (points of ROE), never the buyer's return:** a numbered list of that would be a public buy list. A
    bank whose loans by industry aren't read is left out of a property bust (`unknown`), not shown as the winner.
  - `assets/banks-norway.js` (the former inline script): **09 Norway in depth**, folded away under SE/DK/FI/IS ("Show it anyway"
    → `#norway.force`): **Ladder** (policy rate → unsecured debt → liens → car loans (SSB stopped the series in 2022, drawn dashed)
    → mortgages, business bankruptcies as the parallel rung, then **Inside the banks** (T-33: savings banks' stage 3 / stage 2
    allowances over their loans, bp, 3-month average, `cr.no.ecl_savings_s3`/`_s2` ÷ `cr.no.loans_savings`, coloured by its y/y
    change; the lending survey's loss factors `cr.no.nbls_{corp,hh}_f_losses[_next]` under it, sign only); each rung = y/y change of its 12-month total, stress hot ≥ +15 / warm
    ≥ +5 / cool ≤ −10, prices inverted) → **History** (rungs since 1995 with episode bands, static lead-lag table from ENEXT
    `research/banks/ladder.py`) → **Sectors** (bankruptcies by industry, salmon / Brent / NO2 power / dry-bulk freight / house
    prices) → **Exposure** (banks × sectors heatmap: share of loans, colour = stage-3 allowance bp; DNB's provision shift) →
    **What they charge** (`api.bank_pricing` latest day: savings ↔ mortgage dumbbell against the policy rate and the median lender,
    other brands hollow; repricing feed from `api.bank_pricing_events`. `NOT_HEAD` mirrors ENEXT `research/banks/pricing.py`'s
    `NOT_HEADLINE` — keep them in step) → **What Finanstilsynet found** (`api.bank_supervision`) → **Households**. Width-sized charts
    are drawn when the chapter shows (`drawSized`). `window.BankNorway` gives the league its FSA / EPS cells and the drawer its
    Norwegian panels (reader markers on stage 3, the loss allowance and the published margins; posted products; the next quarter;
    Finanstilsynet's reports; **Staff**; since 2026-12-16 **Rate changes it announced** = `api.bank_rate_notices`, the bank's own
    NewsWeb notices with the median days to the existing loans' repricing, ENEXT T-35, and **Bad-loan sales** = `api.bank_npl_sale`, stage 3
    falling > 10 % with the allowance down, consumer lenders only, ENEXT T-51). Staff (T-33) = `api.bank_fte`: FTEs with y/y, cost and income per FTE in the league's
    "Latest quarter" view under Norway and a drawer table. `fteBuild` hides implausible counts (< 5, a lone ±25 % spike) and
    misread costs (cost/FTE outside NOK 0.5–6 m); `FTE_JUMPS` names the mergers and sales (‡), an unexplained ≥ 15 % y/y gets *. Data: `rpc/world_history` (`cr.no.*` = World Intel source `credit`), `api.world_board`,
    `api.bank_metrics`, `api.bank_sector_loans`, `api.nowcast_latest`. The sector list mirrors ENEXT `research/banks/sectors.py` —
    keep the two in step. Tanker freight (`sh.bwet`) is left out until its ~80× rise in 2025–26 is verified. Runbook:
    `../ENEXT/docs/banks.md`.
  Old anchors still land (`#nordic`, `#nordic-home`, `#nordic-results`, `#nordic-league`, `#nordic-capital`, `#banks`, `#irb` are
  aliases); `#nordic-bank` is gone (the drawer replaced it). Headless shots: wait for `table.score`; to shoot the drawer, load
  `banks.html#bank=<LEI>` and scroll `.bk-drawer` itself.

- `learn.html` + `learn-ml.html` — **Learn** (2026-11-23), in the nav as "Learn" (active on every `learn-*.html`). Jonas teaches
  modelling courses at work; this is where they go public. The hub's catalog is the `COURSES` array in `learn.html`: a new course
  = a new `learn-*.html` page + one entry there. Shared layer: `assets/learn.css` (World shell, chapter openers, steps, controls,
  KPI tiles, tooltip) and `assets/learn-kit.js` (`LK`: normCdf / normInv (West 2005 / Acklam + a Halley step, unit-tested in
  JavaScriptCore against SciPy), mulberry32, `percentile` = Excel PERCENTILE, `ols`, `schedule` for frame-rate-independent
  animations; DOM helpers, `onVisible` lazy init, the rail scrollspy, `LK.sky` = the starfield with a neural-network
  constellation). First course **Modelling III · Machine learning** (`learn-ml.html`): three chapters computed in the browser —
  Monte Carlo credit losses on 16 IRB banks' CR6 PD buckets (`assets/learn-ml-mc.js`; Vasicek, two factors, frozen draws = the
  workbook's seed 2022), the Galton / Fama-MacBeth method of Jonas's MSc thesis on 30 Oslo bank stocks (`learn-ml-ols.js`), a
  2-H-1 sigmoid network that learns CR6 corporate risk weights (`learn-ml-nn.js`; a whole run is trained at once and every epoch
  kept for play / step / scrub). Data `data/learn/ml-{mc,ols,nn}.json` from ENEXT `research/learn/ml_cases.py` (CR6 31 Dec 2025,
  prices pinned to 20 Nov 2026 so the page equals the course's Excel workbook). The workbook download
  `files/learn/ml-case-studies-nordic-banks.xlsx` is a public build (`PUBLIC=1`, no references to the unpublished course deck)
  from `~/Documents/Modelling III/_build`. Test hooks `window.LearnMC` / `LearnOLS` / `LearnNN`: with default settings they
  reproduce the workbook to the last digit (checked 2026-11-23 with `cdp_shot.py --eval`). Headless gotcha: the page's smooth
  scrolling never finishes in headless Chrome, so chapters further down don't initialise — set
  `document.documentElement.style.scrollBehavior = 'auto'` and `scrollIntoView({behavior: 'instant'})` first.

- `stereo.html` — **removed 2026-12-27** (Jonas). The last version is archived in ENEXT `research/stereo/`; its useful parts live
  on as dossier and radar features (ENEXT backlog T-95 to T-100). Its old views stay out of the traffic page.
- `stocks.html`, `marketmaker.html`, `marketmaker-sim.html` — **removed 2026-12-27** (Jonas): exact copies in ENEXT
  `research/retired_pages/`. `api.stock_overview` stays (the front page, the dossier and the radar read it), and so do the market
  maker's `api.mm_*` tables. The traffic page keeps their old views under "(removed)".
- `money.html` — **Money** (2026-12-20), Jonas's own finances. **Unlisted and passcode-gated**: nothing links to it, `noindex,
  nofollow`, no `intel.css` / `intel.js` (no traffic beacon), and **the file holds no data — never put a personal number or
  name in it** (labels like the flat, family and company come from the data's `labels`). Everything comes from
  `api.slensvik.com/fin/*` (session cookie, `credentials: 'include'`) served by the iMac from `~/finance` (outside every repo;
  runbook `~/finance/README.md`). Chart.js 4.4.1; palette = the dataviz reference, validated per chart order in both themes
  (debts in the order student loan, mortgage, family loan — magenta beside red failed). QA: serve this folder on
  127.0.0.1:8000 (the page then talks to 127.0.0.1:8791).
- `traffic.html` — **Traffic** (2026-12-16), in the nav and ⌘K: who reads the site. Counted first-party by the beacon at the end of
  `assets/intel.js` (and `strikk/assets/tella.js`): a text/plain POST to `api.slensvik.com/rpc/hit` on load, and the visible
  seconds on hide. No cookie; `?notrack=1` opts a browser out (`localStorage['slensvik.notrack']`), `?notrack=0` undoes it. The
  beacon is silent off slensvik.com, so localhost QA never counts. The page reads `api.traffic_live` / `traffic_daily` /
  `traffic_pages` / `traffic_sources` / `traffic_hours`, refreshes every minute, and shows: the live ring, tiles, views and visits a
  day (30 D / 90 D / All, a table view), pages with 30-day sparklines and time on screen, a weekday × hour heatmap, devices,
  browsers, referrers, countries, and how it's counted. A visit is one reader on one day (the salt rotates daily). Unlisted pages
  (Tella) stay out of every public view. Backend: ENEXT `sql/traffic.sql`, runbook `docs/traffic.md`.
- `wedding/` — **Jonas & Yifan's wedding** (2026-12-16; Tue 18 April 2028, Yishui Grand Hotel, Luoyang). **Unlisted on purpose**
  like Tella: nothing links to it, `noindex, nofollow`, no `intel.css` / `intel.js` (and so no traffic beacon: the
  page has its own guest log). Its own design language: the gate is red lacquer and gold; the garden behind it is rice paper
  ("day") or lantern-lit ink ("night", system default unless the guest flips 日/月). Cormorant Garamond, Jost, Ma Shan Zheng and
  Noto Serif SC, **all self-hosted** (`assets/fonts/`, built by ENEXT `research/wedding/fonts.py`, which cuts the Chinese faces to
  the characters the page uses: rerun it after changing Chinese text) because Google's servers and jsDelivr are blocked or
  unreliable in China. No CDN anywhere on the page.
  - `index.html` + `assets/wedding.css`, `wedding.js` (app: language, theme, the gate flow, countdown to 10:00 Luoyang time on
    18 Apr 2028, RSVP, wishes, taxi card, .ics, "Forget me"), `i18n.js` (English lives in the HTML; `WED_ZH` = Chinese for every
    `[data-t]` / `[data-ta]` key, `WED_DYN` = script strings `[en, zh]`; Yifan proofreads), `dragons.js` (the gate: two canvas
    brushstroke dragons, black ink and gold ink, after the feel of Yifan's brushstroke-dragon tattoo (never named on the page):
    dry-brush bristles, wisps, spatter, hairline tails, fine-line heads, painted head to tail on load, meeting at the pearl;
    a body inside the ring opening is on the back canvas (under the ring, faded by CSS), the rest on the front canvas; the S
    paths are `PATHS` in ring radii, pulled in on phones; `burst()` sends them up as the gate opens), `ornaments.js` (`Orn`: peonies, the ink-wash
    hero, the ring, the venue drawing, a banquet table; seeded so a reload draws the same), `journey.js` + `journey-data.js`
    (origins × three maps with a red thread and a plane / bullet train / taxi; data generated by ENEXT
    `research/wedding/journey_map.py`: Natural Earth land and rivers, OSM for Longmen; don't edit the data file by hand),
    `tree.js` (the wishing tree: every public message a red tag; sealed ones as envelopes), `host.js` for `host.html`.
  - **Backend:** ENEXT `sql/wedding.sql`, private schema `wedding`, only through `api.wedding_hello` / `_rsvp` / `_wish` / `_forget`
    (text/plain POSTs), `api.wedding_wall` (GET) and the key-gated `api.wedding_host`. Origins: slensvik.com counts; localhost is
    QA (`qa = true`, off the wall and the pushes); others are refused. The browser keeps `localStorage['wedding.guest']`
    (`{t, n, rsvp}`), `wedding.lang`, `wedding.theme`, `wedding.origin`; the host page `wedding.hostkey`.
  - **Save the date** (2026-12-17): after the name, `#std` (in index.html after the gate): a red envelope (红包) with a seal →
    the card (`.std-card`: Dear …, an April 2028 calendar built by `buildCal`, the 18th circled) → "Enter the wedding page"
    opens the gate. `showStd('envelope' | 'card')`; `[data-std-open]` reopens the card (hero, phone menu);
    `localStorage['wedding.std']` = seen. `?to=Name` personal links fill in the name. `og.html` is the 1200 × 630 link-preview
    picture (shot to `assets/og.jpg`; how in ENEXT docs/wedding.md → Link preview). Phones (≤ 900 px): one-row header with
    `#menuBtn` and the `#menu` overlay instead of the nav row; `.gate.typing` while the name field has focus.
  - **`host.html`** (the guest book): tiles, guests with RSVPs, every message (hide / delete), visits, CSV. Key from the login
    box or `#k=` once (`~/.config/slensvik/wedding_host_key`). Pushes: ENEXT alerts rule `wedding`.
  - **Photos:** `assets/img/` are Commons photos with credits in `credits.json` (footer). The hotel's own photos are copyrighted,
    so the venue is drawn. Couple photos go in `wedding/photos/` + the `PHOTOS` list in `wedding.js`, EXIF stripped first.
  - **QA:** serve locally (rows become `qa`), `cdp_shot.py` with `--eval` to hide the gate (`#gate.hidden = true`, remove
    `html.gate-up`, add `.in` to `.reveal`). **Never submit a name on the live page from a script**: it is a real guest and
    pushes to Jonas's phone. Runbook: `../ENEXT/docs/wedding.md`.
- `strikk/` — **Tella** (2026-12-03), a Norwegian knitting workshop: AI-designed patterns that are checked stitch by stitch,
  calculators, a project log, and later yarn. **Semi-hidden on purpose**: nothing on the market site links to it (not the nav,
  not the ⌘K palette in `intel.js`, not the landing page) and every page carries `noindex, nofollow`. Keep it that way until
  Jonas says launch. URL `slensvik.com/strikk/`. Bokmål throughout. It has its own design language and shares nothing with the
  market pages (no `intel.css` / `intel.js`), so it can move to its own domain as a folder.
  - `assets/tella.css` — tokens named after wool and kofte colours (`--ull`, `--torv`, `--kofte`, `--fjord`, `--lyng`, `--mose`,
    `--ringblom`), Fraunces / Figtree / Caveat, light "Dag" and dark "Kveld". Each page's head script always sets
    `html[data-theme]` (localStorage `tella.theme`, else the system), so dark overrides key on `[data-theme="dark"]`.
  - `assets/tella.js` (`window.Tella`) — `Tella.face({ mood })` is the mascot, Tella the villsau (moods glad / teller / oi /
    fornoyd / sover; don't redraw her elsewhere). `Tella.knitSVG(chart, palette, w)` draws every ornament as real stitches from a
    chart; `[data-band="name palette w"]` paints knitted borders. Header and footer are injected into `[data-t-header]` /
    `[data-t-footer]`. `assets/favicon.svg` is generated from `face({ mini: true })`.
  - `assets/motor.js` (`window.TellaMotor`, no DOM) — size / fit / yarn tables (Craft Yarn Council), the top-down raglan
    generator, and the **Maskekontroll**: a simulator that knits a pattern's ops and checks 14 things against the order
    (counts per step, raglan fit, widths, symmetry, sleeve decreases, rib multiples, neck, short rows, lengths, bind-off).
    A pattern is steps of `{ text, ops, claim }`: the contract a language model will later write into, checked by the same
    simulator. `aiDraft` plants four typical AI mistakes for the demo; `readOrder` is a keyword reader standing in for the LLM.
  - Pages: `index.html` (story, four rooms, strikkevettreglene, roadmap), `design.html` (Mønsterverkstedet; `#utkast` opens the
    AI-draft demo; `?ai=<config>/<run>` opens a design from the model trial with its colourwork; "Legg i strikkeloggen" hands
    the pattern to the log). Since 2026-12-03 its order box («Spør Tella») is live AI: it POSTs to `api.slensvik.com/tella/design`
    (ENEXT `tella/server.py`: Claude Opus 5.5 + the Maskekontroll on the iMac, runbook ENEXT `docs/tella.md`), polls the job,
    applies the spec (`applyAI`) and keeps it in localStorage `tella.design.ai`. When the endpoint is down or over its cap it
    falls back to the old keyword reader (`readOrder`). `?api=http://127.0.0.1:8790/tella` points it at a local service for QA,
    and `TellaDesign.apply(a)` puts a saved design on the page without spending a request; at the bottom, «Har du strikket
    fra denne oppskriften?» (`#tilbakemelding`, T-13) POSTs a test knitter's answer to `/tella/feedback` (ENEXT, schema
    `tella`, no contact field; `?tester=Navn` prefills the name and opens it), `regn.html` (Regnestua), `logg.html` (Strikkeloggen: localStorage `tella.logg.v1`, wake lock,
    space / arrows / foot pedal, JSON backup, synced to the account when logged in), `profil.html` (Min side, below), `designsprak.html` (the brand book), `modellprove.html` (the model trial:
    scoreboard, price vs time, every model's band knitted out; reads `data/modellprove.json`, written by ENEXT
    `research/strikk/bakeoff.py --publish`; chart colours validated with the dataviz palette check, all pairs, both themes).
  - **Colourwork** (2026-12-03): a spec (`fromSpec`, the format the AI writes) can carry one band below the underarms, the same
    band on both sleeves, and a name at centre front in the 7-row knitting alphabet (`FONT`, with Æ Ø Å). `composeBand` centres
    the border on front, back and sleeve tops, with one seam stitch in each side and under each arm in the round's pattern
    colour (it hides the jog and keeps floats short). The name panel covers only the letter rows, framed by one stitch of the name
    colour. Rounds run in knitting order, so display columns run backwards (each new stitch sits to the left of the previous
    one as seen from outside); `frontPreview` turns them back. Four more checks bring the total to 18: the chart fits the
    stitch count, two colours a round, floats ≤ 7, and the name fits. Yarn is estimated per colour, floats included.
  - **From pattern to knitting** (2026-12-03): `roundPlan(pattern)` unrolls a pattern into every task in knitting order: each
    round (its own instruction, the stitch count after it, cm since the division), each short row, and the one-off actions
    (cast on, divide, pick up, bind off, measure, finishing). Band rounds carry the round's colours in knitting order, cut at the
    markers (back, side seam stitch, front, name panel …) as runs. The workshop's «Begynn å strikke» saves the project with
    `design: { engine: ENGINE, input, title, tasks }` and `pos`, then opens `logg.html#<id>`. The log rebuilds the plan from
    `input` (`planOf`) and walks it: a guide card with the current task, «Ferdig med omgangen» (sticky at the bottom on phones;
    space / arrows / foot pedal), the band round as coloured squares plus runs like «(5 marineblå, 1 hvit) × 10», both charts
    with the current row marked (`chartSVG(…, { highlight })`), and the steps with «hopp hit». Bump `ENGINE` in motor.js
    whenever an existing design's plan could change: the log then warns knitters who are mid-project. Projects saved before
    this have only step texts and keep the old checklist with counters. `TellaLogg.example()` makes a JONAS colourwork project
    that starts in the band.
  - **The hat, «lue»** (2026-12-04, the second garment): `M.build(input)` picks the generator (`input.garment === 'lue'` →
    `lue()`, else `raglan()`), and every page goes through it. `M.engineOf(input)` gives the plan version the log checks
    (`ENGINE` for sweaters, `LUE_ENGINE` for hats). The hat is knitted in the round from the brim up: a rib brim
    (`brim: 'enkel' | 'brett'`, the folded one knitted twice as deep), stockinette, an optional band with the name
    centred on the front, and a crown in S = 8 sections (6 when the hat has fewer than 64 stitches). The crown has a
    decrease round every other round for the first half, then every round, down to 2S stitches, gathered (`op: 'gather'`).
    It can have a pompom (`pompom`, yarn added to the main colour). Sizes `HAT_SIZES` baby…XL (head, height, brim; Craft
    Yarn Council), fits `HAT_FITS` as a share of the head (−12 / −8 / −2 %, +4 cm on the slouchy one), and 4 % more with
    a band, since stranded knitting stretches less. N is a multiple of lcm(S, rib, 4), so the band's front/back centring
    and side seams from `composeBand` work unchanged; `order.circTol` allows for that step. The band chart is knitted
    reversed (bottom round first): the plan gives each band round its drawn row `cw.d`, and `mRow` / `nRow` follow it,
    so the log's charts mark the right row. A crown decrease round reads in numbers («*Strikk 11 m, strikk 2 m rett
    sammen*, gjenta 8 ganger = 96 m»). `maskekontroll` dispatches on `pattern.kind`: the hat has its own 12 checks
    (`HAT_CHECKS`: count, valid, width, rib, band ×4, crown sections, crown depth between 0.55 and 1.25 × the radius,
    height, a top of at most 3S stitches). The shared parts are `knitSteps`, `ribChecks`, `colourChecks` and `verdict`.
    `aiDraft` → `hatDraft` plants +2 cast-on, a crown that decreases every round from the start, and too few
    decreases. `fromSpec` takes `garment`, `head_adj_cm`, `height_adj_cm`, `brim`, `pompom` (and refuses a sweater size
    on a hat). `readOrder` knows lue/hue/topplue, dusk, brett, ages and head circumference. In the workshop the «Lue»
    chip swaps the controls (`.for-genser` / `.for-lue` under `#controls[data-garment]`) and the sheet (`hatSchematic`).
    An AI design's band carries over between garments (the same design as a sweater or a hat). On the board
    (`genser.js` `hatModel`) the hat grows upwards, and the pompom (`circle` row) is drawn when «Dusken» is done. The
    hat has its own merker (brim, band, name, half, first decrease, gathered, pompom). Tests: `test/hat-test.js` (720
    variants pass all 12 checks, the draft fails, plan = simulator, orders and specs read right).
  - **Mittens, «votter»** (2026-12-04, the third garment, `votter()`, `VOTT_ENGINE`): a pair, each knitted in the round
    from the cuff up, the round starting at a side, back of the hand first (`half = n/2`), then the palm.
    - Opening and thumb: the thumb opening is knitted with waste yarn on the palm side: `op: 'waste'` at
      `half + 1` on the right mitten and `n − 1 − T` on the left, mirrored, and it holds the thumb's piece. The top is
      decreased at both sides (`sides`: 4 a round, a third of them every other round) to 8 stitches and gathered. The
      thumb comes last: `op: 'thumb'` + `pickUp` 2T + 2, so there is a corner stitch each side. It is halved once or twice
      (`halve`) and gathered.
    - Engine changes for it: pieces have names (`castOn` takes `piece`: vottH, tommelH, vottV, tommelV), so the
      simulator and the round plan knit two mittens. Parts read «Høyre vott, handen». `n` is a multiple of 4,
      T ≈ 40 % of the hand.
    - Band: the band (above the opening, on both mittens) is composeBand's round turned a quarter, so it is centred on
      the back of the hand and on the palm. `frontPreview` (unturned) is the back of the hand. The name sits mid back;
      initials only.
    - Sizes, checks and draft: sizes `MITT_SIZES` barn2…XL (hand, hand length, thumb, cuff); fits `MITT_FITS` add
      0.5 / 1.5 / 3 cm, and 1 cm more with a band. `cuff: 'kort' | 'lang'` (+3 cm). 13 checks (`MITT_CHECKS`): width,
      rib, band ×4, the thumb in the palm at about 40 %, hand and thumb lengths, the top neither flat nor pointed, `par`
      (equal mittens, thumbs mirrored), gathers. `mittenDraft` plants two right mittens, a thumb without corner
      stitches, and hands 3 cm short. Spec fields: `garment: 'votter'`, `hand_adj_cm`, `length_adj_cm` (hand length),
      `cuff`.
    - Board: the pair is shown as hands held up with their backs to you: the right mitten on the left with its thumb out
      to the left (`mittenModel`, frames H/V/TH/TV, drawn thumbs first). Tests: `test/mitten-test.js` (360 variants, 8
      colourwork pairs).
  - **Socks, «sokker»** (2026-12-26, T-12, the fourth garment, `sokker()`, `SOKK_ENGINE`): a pair, each knitted in the round
    from the cuff down, the round starting at the side, front of the leg (and later the instep) first (`half = n/2`).
    - Heel: a slip-stitch flap over the back half, as many rows as stitches (`op: 'heelFlap'`, the instep waits), turned
      2 stitches past the middle (`op: 'heelTurn'`, simulated stitch by stitch: each short row closes a gap and knits 1
      more, left out when no stitch is left), then `op: 'gusset'` picks up one stitch per two flap rows each side and
      brings the instep back; the round now starts at the instep. Gusset decreases (`dec` with `gusset: true`) every other
      round back to n. Toe like the mitten top (4 a round at the sides, a third every other round) to 8, gathered.
    - Band on the leg below the cuff, composeBand turned a quarter (like mittens), knitted top-down (not reversed);
      `bandSegments` 'sock'. Name mid front of the leg, initials only.
    - Sizes `SOCK_SIZES` barn2…XL (foot, foot length, leg, cuff, shoe sizes); fits `SOCK_FITS` −12 / −8 / −3 % of the
      foot, +5 % with a band; foot knitted 1 cm shorter than the foot. `SOCK_YARNS`: no chunky (fromSpec refuses tykt).
      n ≥ 24, a multiple of 4. 14 checks (`SOCK_CHECKS`): width, rib, band ×4, `hael` (flap ≈ half the round, rows ≈
      stitches, even, turn keeps ⅓–¾), `kile` (pick-up = flap rows / 2, back to the leg's count), leg and foot lengths
      (foot = turn rows + foot + toe from the heel's back), toe depth 0.15–0.3 × width, `par`, gathers. `sockDraft`
      plants a pick-up 3 short, a toe decreasing every round, feet 3 cm short. Spec fields `garment: 'sokker'`,
      `foot_adj_cm`, `length_adj_cm` (foot), `leg_adj_cm`.
    - Workshop: «Sokker» chip, `.for-sokker` controls, `sockSchematic` (side view); board `sockModel` (legs down, feet
      out to the right, flap and turn rows in the leg frame) and `sockMilestones`. Tests: `test/sock-test.js` (432
      variants, 18 colourwork pairs, the draft, specs and orders).
  - **«Fra bilde»** (2026-12-11): a design from a photo of a garment. In `design.html` the «Fra bilde» button (`#photoFile`),
    drag and drop on the order box, or paste attaches a photo; the text becomes optional. `readPhoto` shrinks it in a canvas to
    ≤ 2576 px / 3.7 MP and re-encodes it as JPEG (no EXIF), plus a 560 px copy for this browser only; `askTella` sends
    `{order, photo}` to the same endpoint (status `looking` first). The answer carries `job.seen` (`found`, `garment`, `details`,
    `chart` talt | tolket | nytt | ingen, `same`, `differences`), kept as `ai.seen` with `ai.photo` (the small copy) in
    `tella.design.ai` (`keepAI` drops the copy if storage is full). `drawFromPhoto` shows section `#fraBilde`: the photo as a
    snapshot, «Tellas versjon» drawn by `TellaGenser.still` (the finished garment, so genser.js loads on this page; plain
    designs in the palette's main colour, `mainColor`), and three columns: Tella så, Likt som på bildet, Annerledes. A saved
    design opened on another device has no photo and shows an empty frame. «Begynn å strikke» gives a plain AI design its
    `yarnColor`. On Min side a photo design is marked «fra bilde». The service never stores the photo (ENEXT `tella/photo.py`,
    runbook `docs/tella.md` → «Fra bilde»). A photo order that fails keeps the photo attached and doesn't fall back to
    `readOrder`.
  - **Accounts and Min side** (2026-12-03): e-mail + password accounts on the Tella service (ENEXT `tella/accounts.py`, Postgres
    schema `tella`, runbook ENEXT `docs/tella.md` → Accounts). The session is an HttpOnly cookie (`tella_session`, `Path=/tella`)
    on api.slensvik.com, which is same-site with slensvik.com, so every call to the service goes with `credentials: 'include'`.
    In `tella.js`: `Tella.API` (the service base; `?api=` overrides it only on a page served from 127.0.0.1/localhost and only
    with a localhost service, kept in sessionStorage `tella.api`: a crafted link must never send a password elsewhere),
    `Tella.account` (`user`, `api(path, {method, body})`, `check()`, `open(mode, note)` = the login dialog, `form(el, mode)` =
    the same form inline, `rename`, `logout`, `remove`; localStorage `tella.konto` caches name and initials for the header;
    every page's header checks the session and shows initials linking to Min side, or «Logg inn»; events `tella:account`
    with `reason` check / login / register / logout / deleted / expired / offline / rename) and `Tella.sync` (`start(onMerge)`,
    `touch()`, `removed(id)`, `flush()`, `state`, event `tella:sync`). The sync keeps localStorage `tella.logg.v1` as the working
    copy and mirrors each project to the account: a project is dirty when its key-sorted JSON differs from what the service last
    confirmed (`tella.sync.v1`: uid, revs, seen, gone); pushes are debounced 1.5 s, a closing page flushes by keepalive POST
    (text/plain, no preflight), load / login / return to the tab pull. The service refuses a save against an old revision
    (409) and the device settles it by the projects' own `updated` (last write wins); deletions are tombstones (410 on a stale
    save). The first login on a device uploads its local projects; logging out keeps only what never reached the account; a
    different account's synced projects are dropped from the device. `logg.html` calls `Tella.sync.touch()` from `save()` and
    shows the state under the title. The workshop sends the session with each order, so a logged-in knitter's design is saved
    as it is drawn (`job.saved`); «Lagre i Mine design» keeps one drawn before logging in (the service re-validates and
    re-counts it); `design.html?design=<id>` opens a saved one; a project started from it carries `design.saved`.
    `profil.html` (Min side): greeting, stats (på pinnene, ferdige, design, masker strikket = sum of the stitch counts of every
    round and row behind the knitter, from `roundPlan`), «Fortsett der du slapp», project cards, design cards with the front
    knitted around the name (`frontPreview` with `crop`), «Snart» cards (strikkevenner, ønskeliste, handlekurv) and the account
    (rename, export JSON, log out, delete with password). Logged out it shows the pitch and the sign-up form.
    QA: sign up and sync need the local service (`?api=http://127.0.0.1:8790/tella` on a page served from :8765); a
    multi-page, two-device check needs one Chrome profile per device and a clean `Browser.close` (Chrome writes cookies to
    disk late, so a killed browser can come back logged out). Delete QA accounts afterwards (`delete from tella.users where
    email like 'qa+%@example.com'`).
  - **The board, «Genseren din»** (2026-12-03, `assets/genser.js`, `window.TellaGenser`): the sweater on the needles,
    drawn from the round plan with one drawn stitch per real stitch, in the design's colours with the band and name. Knitted
    rounds are in full colour, the rest is a faint ghost of the finished sweater, and the current task is marked by an
    overlay (a round, an edge for cast-on / division / pick-up / bind-off, the back neck for short rows). «Ferdig» fills the
    round in right to left. Front view of a top-down raglan laid flat: a yoke round shows the front and half of each sleeve
    (width `sts/2`), the body hangs from the division (`B/2`), and each sleeve hangs from the yoke's outer corner, turned 10°
    out. The wearer's left sleeve (ermeV) is on the viewer's right. Rounds are `st/rd` of a stitch tall, so proportions follow
    the gauge. The full-colour picture and its silhouette are painted once per size and theme (sprites, or flat runs below
    ~2.6 device px a stitch), and each state is composed by clipping. `G.model` builds the geometry, `G.view` is the live
    canvas (tap a round → popover with «Hopp hit»; confetti), `G.still` draws a thumbnail (Min side's project cards).
    `G.milestones` gives the merker (laid on, neck band, first increase, half the yoke, division, band, the name, band done,
    half the body, body, each sleeve, done); each is celebrated once, then kept in `p.badges`. `G.track` keeps
    `p.track.d['YYYY-MM-DD'] = [rounds, stitches, timed s, timed stitches]`. A step counts toward the pace when it comes
    15 s – 25 min after the last. `G.stats` gives stitch-weighted %, today, days in a row, stitches a minute, time left
    (25 m/min until the knitter's own pace is known) and yarn used. Both travel with the project, so they sync. Plain
    designs get a yarn-colour picker (`p.yarnColor`). In the log the board is a sticky right column on desktop (the
    project list is a strip on top) and sits between the project's name and the guide on phones, with «Skjul»
    (`tella.board.min`). The board element survives `render()` (moved in and out of `#boardSlot`), so a step only
    recomposes. Tests: `test/genser-test.js`.
  - Tests: `cd strikk && /System/Library/Frameworks/JavaScriptCore.framework/Versions/Current/Helpers/jsc -e "load('assets/motor.js')"
    test/motor-test.js`, `… test/colorwork-test.js`, `… test/plan-test.js`, `… test/hat-test.js` and `… test/mitten-test.js`; the board's sums: `$JSC -e "var window = this;
    this.Tella = {}; load('assets/motor.js'); window.TellaMotor = this.TellaMotor" assets/genser.js test/genser-test.js`. The plan test runs every variant and checks that
    each part's rounds match the simulator, each step ends on its promised count, and band segments cover each round exactly. Every size × fit × yarn × rib × short rows must pass every check, every AI
    draft must fail, the even-spread instructions are re-counted by a small reader of the Norwegian text (~20k assertions), and
    the colourwork suite plants three-colour rounds, long floats and a name colour carried round the body.

**Fleets on the globe (2026-12-29).** `api.fleet_last` (a view on `api.company_ops`): every ship of nine shipping companies at its last port, loaded 1.5 s after the rest. Ships in the same port bunch round it like seeds (`f.n`), filled when they lie there, a ring
when they have left. The route is drawn only for the ship under the pointer (`GLOBE.showWay`). The words "Powered by Global Fishing Watch" with the link must stay under the globe and in the switch's title.

**The private model's orders (2026-12-29).** `Optimiser.orders` turns the mix into whole shares with the broker's own fee, and must be given the same prices as the weights were made with (`price(isin)` in `model-book.js`), or shares nobody trades look traded.
The kind of account, the broker and how much to sell are remembered in the browser (`slv.model.account`). Any change to `optimiser.js` goes into ENEXT's `worldintel/portfolio/optimise.py` too: `research/portfolio/same_answer.py` must say SAME.

## Useful API views

- World Intel: `api.world_board` (every series + snapshot metrics), `api.world_brief`, `api.world_regime`,
  `api.world_country_snapshot`, `api.world_hotspots`, `api.world_chokepoint_snapshot`,
  `api.world_source_health`, `rpc/world_history?ids={a,b}&since=YYYY-MM-DD` (compact arrays).
- `api.latest_price` — per-ISIN best price (live tick > EOD), `fidelity` = 'live'|'eod'.
- `api.lanekassen_rates` — official Lånekassen rates per period (`valid_from` = 1st of an odd month):
  `flytende` + `fast_3/5/10` (fixed offers null until published on the 10th of the window month).
  ENEXT World Intel source `lanekassen`, 6-hourly.
- Dividends: `api.dividends` (one row per isin × ex_date: amount + currency, `amount_nok` + `amount_nok_basis`,
  record/pay dates, `pay_date_est`, `status`, `sources`, `confirmed`), `api.dividend_calendar` (−14…+120 days,
  ticker, price, event yield), `api.dividend_profile` (TTM, frequency, growth, next), `api.dividend_announcements`.
- `api.intraday_live` — 15-min delayed live ticks (`isin, ts, price`), today's session.
- `api.insider_trades_clean` — insider trades, each once (many are filed in Norwegian and English), `programme` = a staff programme;
  read this, not `insider_trades` (ENEXT `sql/insider_trades_clean.sql`, 2026-12-27).
- `api.company_reading` — one reading per company (above). `api.conviction` (the retired long/short calls) is still computed and graded, and shown nowhere.
- Grading: `api.fwd_returns` (next-close entry, vs same-size peers, `pe1…pe120`); the radar's track records read the
  `pe*` columns (`api.conviction_forward` holds the retired calls' record)
  (the live snapshots). Never grade from the signal day's close or against the cap-weighted index.
- `api.galton_weights` / `api.galton_metrics` / `api.galton_matrices`.
- Event radar: `api.report_radar` (live, ~0.7 s — the point-in-time function runs per request; v2 `risk_points`,
  `risk_flags`, `risk_band`, `exp_move`, `mom60`, `prior_x1d`, `peers_*`, `cboe_*`; v1 `positioning`, `direction`, `dark_days` / `ins_trades` jsonb series, `closed_from`, `runup_from`, `date_source` calendar|estimated),
  `api.report_radar_graded` (every report since 2026-06-15: the radar two sessions before + `reaction` = pe1,
  `reaction_5d` = pe5, and v2's `x_1d` / `x_5d`), `api.report_radar_forward` (the frozen snapshots graded — the honest record),
  `api.report_calendar` / `api.report_events` / `api.report_event_sessions`. Landing card reads `api.report_radar`.
- `api.catalyst_radar` — dropped 2026-12-10 (off the page since 2026-09-29; ENEXT `sql/cleanup_2026-12.sql`).

## Working agreements

- **Commit and push when the work is done and verified — don't ask.** Standing agreement with
  Jonas since 2026-09-30 (replaces the old ask-first rule). A push to `main` deploys the live site
  through GitHub Pages, so check the page first (headless screenshot) and bump the `?v=`
  cache-buster on any changed asset. Never commit secrets; confirm first before a force-push.
  Don't fetch a new `?v=` URL until the Pages deploy has finished (~1–2 min after the push): Cloudflare would cache the
  old file under the new key for 4 h (`max-age=14400`). GitHub's own CDN can still serve the old file for a minute or two
  after the HTML already shows the new `?v=`, so check with a throwaway query (`?probe=<random>`), never the real key, and
  fetch the real one only once the probe returns the new code. It happened twice on 2026-12-16; the fix is the next `?v=`.
- **Reap headless Chrome / Playwright screenshot processes** after any browser check.
- Keep the iMac lean — avoid global installs. (See `../ENEXT/CLAUDE.md` for the rest.)
