# slensvikcom — static frontend for the ENEXT market platform

Owner: Jonas Slensvik (GitHub: JonasSlensvik). Plain HTML + Chart.js, IBM Plex Mono.
Served by GitHub Pages; data comes from PostgREST at **https://api.slensvik.com** (anon,
SELECT-only), which the iMac publishes through a Cloudflare tunnel.

**The full project brief lives in the ENEXT repo: `../ENEXT/CLAUDE.md`** — read it for the
backend architecture, scheduled jobs, DB access, and working agreements.

## Pages

- `index.html` — landing: live pulse strip (World regime + OSEBX/USDNOK/Brent/VIX/S&P), rotating brief line,
  bento gateway grid (World feature card with sparklines, Radar earnings risk, Portfolio ex-dates, Galton,
  Dossier, Market Maker, Fastrente with live Norges Bank/NGB rates), data-health footer. Counts use
  `HEAD` + `Prefer: count=exact` — never download a table just to count it (the old Galton KPI pulled all
  ~20k `daily_close` rows on every load).
- `radar.html (formerly markedsradar.html)` — the radar's purpose is informed positioning ahead of company reports
  (Jonas, 2026-09-29); since 2026-11-19 (v2) its score is **earnings risk**: `risk_points` 0–3 (weak momentum, a bad last
  report, peers that rallied first; `risk_flags`, `risk_band`) and `exp_move`, short side only, judged live from Q4 2026 —
  v1's `positioning` / `direction` are still served and graded but only shown as "v1 · retired". Dark-pool days are
  side-free (purple): the tape has no side. World-style shell since 2026-09-29 (header LED pills, sticky scrollspy rail, report ticker tape,
  glass panels, drawer). Order: **Horizon** (orbital hero — ring = days to report, size = expected move, red = risk points; the sky sits
  right of the copy while `.hero-sky` is absolutely positioned, centred when stacked) → **Season calendar** (weeks ×
  weekdays board of every results date, tinted by risk points) → **Event radar** (`api.report_radar` rows on a shared
  calendar axis with a faint price line from `api.daily_close_adj`; solid chips scored, dashed context) →
  **Report reactions** (season scoreboard, `api.report_radar_graded` / `api.report_radar_forward`; v2 first — a ladder by
  points on `x_1d` (report day vs the median stock), flagged vs not with the exact test, moves beyond `exp_move` — then v1
  graded by confidence band, strong 60+ / firm 33–59 / faint < 33 (`RS_SURE` / `RS_STRONG`). The cuts were fixed
  2026-10-06 before any Q3 reaction: don't move them after seeing a season, see ENEXT `docs/event-radar.md`) → the
  event-agnostic **book** (`api.conviction`, top 6 a side until expanded) → **Track record** (tabs: forward / entries /
  backtest) → **The tape** (market intelligence) → **Watchtower**. Any report (calendar chip, tape item, row, orbital
  body) opens the **report drawer**. Its chart is TradingView **Lightweight Charts v5.2** (jsDelivr; Apache-2.0, keep
  the attribution logo). It has three panes on one time axis: candles on dividend-adjusted tape prices
  (`price_ohlcv` × `daily_close_adj` adj/close), volume, and short interest as a step line. Background bands mark
  the run-up, closed period, previous report, last session and report day. Dark-pool days sit on the candles and
  insider trades point down from above. `drLwc`; the SVG `drDots` is the fallback when the CDN script is missing.
  Then, for companies with a nowcast card, "What the prices say" (`drNowcast`: EPS ranges against consensus per quarter,
  the daily record, "Priced in?" attribution, segments and bridge; ENEXT `api.nowcast_latest` / `nowcast_daily` /
  `nowcast_attribution`, runbook `../ENEXT/docs/nowcast.md`), "why N", insider filings, analyst mix / targets /
  actions, past graded reactions.
  Deep link `radar.html#report=<ISIN>` opens it on load (handy for headless screenshots, with `?static=1`).
  portfolio.html still uses Lightweight Charts **4.2.3** (dossier.html moved to v5.2.1 on 2026-10-19). v5 changed the
  API (`addSeries(X, …)`, `createSeriesMarkers`), so migrate it deliberately.
  The event-radar axis is sticky inside `.er-board`, which must stay `overflow: clip` — `hidden` makes the board a
  scroll container and shoves the axis over the first row. Backend runbook: `../ENEXT/docs/event-radar.md`.
  Do **not** edit this file with `sed` — it wiped the file once; use the Edit tool.
- `dark.html` — dark-pool explorer (2026-10-10), in the nav as "Dark pool". It loads every mid-point (mechanism 3) and
  off-book (mechanism 4) print of the last 90 days (~25k rows) from `api.trades_raw` (`is_dark`, partial index) into
  **DuckDB-WASM** in the tab. **Mosaic vgplot** cross-filters four views (notional per session, names, Oslo time of
  day, print size) and a table, with a mechanism menu. Every brush is a local SQL query and never touches the
  iMac. Pins: `@uwdata/vgplot@0.32.1` and `@duckdb/duckdb-wasm@1.33.1-dev57.0`, the build mosaic-core 0.32.1
  depends on. Keep them in step: the page creates the DuckDB instance and hands it to `vg.wasmConnector`.
  `trades_raw.trading_time` holds UTC wall-clock labelled +02, so the page converts it (`osloClock`). Avoid
  DuckDB reserved words as aliases (`names` broke the KPI query). The prints come in ONE request ordered by
  `trade_date`, which reads the partial index. `order=id` walked all 11.8 M trades, and an exact count cost ~5 s.
  This relies on PostgREST having no `db-max-rows`. First load is ~5 s, mostly the WASM download.
  Headless screenshots need real time (DuckDB runs in a Worker), not `--virtual-time-budget`.
- `portfolio.html` — personal portfolio tracker; 5D chart merges `api.intraday_live` for
  minute-level live resolution during Oslo market hours. World-style shell (sticky scrollspy rail,
  holdings ticker strip, header pills, deck HUD). **Income** section reads `api.dividends` for every ISIN
  ever transacted + `api.dividend_calendar`: income = NOK/share × shares held before the ex-date over the
  whole history (sold positions keep what they paid); paid / pending / announced / projected; cash
  calendar, runway, profile, ledger, market ex-dates. Ex-date events elsewhere on the page (desk chips,
  tape ribbons, deck moons) are synthesized from the same rows (`syncDividendEvents`). Backend runbook:
  `../ENEXT/docs/dividends.md`.
- `dossier.html` + `assets/dossier-report.js` — one company, rebuilt around its next report on 2026-10-19 (a superset of
  the radar's report drawer). Order: hero + KPIs → **The Report Ahead** (countdown ring, the earnings-risk box (radar v2,
  replaced the positioning dial on 2026-11-19), tiles, "Why ▼n?", the nowcast with daily record / "priced in?" / segments
  for card companies, v1's positioning evidence labelled retired, consensus and its
  90-day drift, target range, rating mix, broker actions) → the **price tape** (Lightweight Charts v5.2.1: candles on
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
  tape takes its bands from. The "Radar Book" KPI is `api.conviction` (select `model` + `ev_*`, or
  `INTEL.convictionBreakdown` falls back to v3's NULL `pts_*`).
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
  - **Other data:** `api.lanekassen_rates` (official), `rpc/world_history` (NGB 3/5/10Y + `pol.no`), and the Google
    Sheet's `fp_obs_*` Wednesday readings. Don't read the sheet's swap tab (dead since 2026-08-19; its history now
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
  commodities/vol, geopolitics, chokepoints, sanctions, Norway lens, live data-health table. Reads the
  ENEXT `api.world_*` tables (see `../ENEXT/docs/world-intel.md`); `?static=1` freezes animation for
  screenshots.
- `banks.html` — Nordic banks (2026-11-11) above the Norwegian deep dive (2026-10-28), World shell. **Nordics** hero
  (`assets/banks-nordic.js`, self-starting; d3 v7 + topojson-client + world-atlas 50m from jsDelivr): an SVG map of NO, SE, DK, FI
  with Iceland in an inset (the copy sits over the Norwegian Sea; on phones it stacks above a tighter frame); banking groups at
  their head office sized by Nordic credit exposure (CCyB1), collisions resolved with d3-force around the city; arcs = lending
  into another Nordic country (amber) and from other EEA banks (magenta, from a node in Schleswig-Holstein); countries shaded by
  market size / concentration / foreign lenders / IRB mortgage risk weight; latest-per-bank or a reference date. Market-share
  panel per country and for the Nordics (bars coloured by home / other Nordic / other EEA); **Home markets** (`#nordic-home`,
  2026-11-11): each bank's share of lending and deposits in NO/SE/DK/FI from the national statistics (`api.nordic_shares`,
  `api.nordic_share_dates`, ENEXT `research/banks/national.py`) — country, measure and (Norway) banks/alliances tabs, bars with
  the residual hatched, a d3 share-history chart (top six groups + residual, one colour per group from a fixed slot map, click
  or slider to move the date); clicking a country on the map switches it. **The reporting season** (`#nordic-results`,
  2026-11-11): every Nordic bank's quarterly report newest first (`api.nordic_report_feed` + `api.nordic_quarters`: net profit and
  NII y/y, credit losses in annualised bp, ROE, C/I, CET1, link to the announcement), the season's medians and "who reports next"
  (`api.nordic_report_upcoming`); the bank profile opens with **Quarterly results** (d3 stacked income, costs, losses, profit +
  an eight-quarter table). **Capital and models across the Nordics** (`#nordic-capital`, 2026-11-12, `assets/banks-nordic-capital.js`,
  self-starting after `BankNordic.ready`; it reads the registry, `open(lei)` and the tooltip from `window.BankNordic`): per bank CET1
  against the requirement stack (P1 4.5 % + P2R CET1 + CBR, headroom shaded) and the OV1 composition, sortable, 24 rows until "show
  all"; mortgage and corporate risk weights (CR6 performing vs CR4 SA, banks without a model pooled), the capital curve, the output floor
  (`api.nordic_floor.floor_ratio`, IRB banks only), the CR9 back-test and CR8 model moves (`api.nordic_irb_classes`, `nordic_sa`,
  `nordic_irb_scope`, `nordic_backtest`, `nordic_rwa_flow`). Norway's Capital section keeps its anchor `#capital` but its rail
  label is "IRB". The **Nordic league** (sortable:
  exposure + footprint, TREA, CET1, distance to the MDA trigger, leverage, LCR, NSFR, stage 2/3, S3 cover, CR6 mortgage RW) and
  the **bank profile** (`#bank=<LEI>`: KM1 history, OV1 split incl. credit RWA on top of the models, CCyB1 by country, CR1 by
  stage with cover, CR6 per class with the PD-grade distribution, IRRBB1, CC1, and "What we fixed" from `api.nordic_fixes`).
  Map focus (`ST.focus`) is the last thing clicked, nothing on load. Data: ENEXT `api.nordic_*` / `api.p3dh_*`; runbook
  `../ENEXT/docs/banks-nordic.md`. Then **Norway** → **Ladder** (policy rate → unsecured debt → liens →
  car loans (SSB stopped the series in 2022, drawn dashed) → mortgages, business bankruptcies as the parallel rung;
  each rung = y/y change of its 12-month total, stress hot ≥ +15 / warm ≥ +5 / cool ≤ −10, prices inverted) →
  **History** (rungs since 1995 with episode bands, static lead-lag table from ENEXT `research/banks/ladder.py`) →
  **Sectors** (bankruptcies by industry, salmon / Brent / NO2 power / dry-bulk freight / house prices) →
  **Exposure** (banks × sectors heatmap: share of loans, colour = stage-3 allowance bp; DNB's provision shift) →
  **Capital** and **Models** (2026-11-03, `assets/banks-capital.js`, `BankCapital.render` called from init with the names,
  `bank_metrics` and `bank_supervision` the page already holds): who models what (banks × portfolios, A-IRB / F-IRB / SA
  by exposure share from CR6 + CR4), the standardised banks as chips, a modelling scorecard, risk weights against
  Norway's floors, then one portfolio selector scoping the capital curve (performing PD × LGD against CRR3 iso-RW lines,
  `rwOf`), EL vs UL per NOK 100 and the CR9 back-test; the output floor (TREA at the CMS1 date ÷ CMS1's floor base),
  Finanstilsynet's model findings by theme since 2025 and the IRB timeline. Data: `api.bank_pillar3` (long format),
  `api.bank_irb_status`, `api.bank_pillar3_docs`; runbook `../ENEXT/docs/banks.md` → Capital. `SUSPECT` marks back-test
  blocks the bank's own table gets wrong. Labels are placed by `placeLabels` (first free spot, leader line when pushed).
  Nordea (NDA, NDAEK) and Santander Consumer (SCB) are passed in on top of `BANKS` as unlisted comparators
  (`listed()` from `bank_irb_status.listed`): out of the hero counts, under a divider in the tables and timeline, muted
  labels in the charts (`LAB`); `GROUP_BOOK` marks Nordea's Nordic mortgage book, which Norway's floor only partly covers →
  **Banks** (universe table: every listed bank's latest quarter from `api.bank_metrics`, sortable, click a row for its
  quarters, margins, posted products and Finanstilsynet reports; markers from the reader's `status` / `flags`: `?`
  disputed, `!` a check failed, faint `·` one reading so far; FSA column; "Next Q EPS vs cons." from `api.nowcast_latest`)
  → **What they charge** (`api.bank_pricing` latest day: savings ↔ mortgage dumbbell per bank against the policy rate
  and the median lender, other brands hollow; repricing feed from `api.bank_pricing_events`. `NOT_HEAD` mirrors
  ENEXT `research/banks/pricing.py`'s `NOT_HEADLINE` — keep them in step) → **What Finanstilsynet found**
  (`api.bank_supervision`) → **Households**. Data: `rpc/world_history` (`cr.no.*` = World Intel
  source `credit`), `api.world_board`, `api.bank_metrics`, `api.bank_sector_loans` (ENEXT `sql/banks_schema.sql`,
  loaded by `research/banks/load_db.py`; the report reader will write them). The sector list mirrors ENEXT
  `research/banks/sectors.py` — keep the two in step. Tanker freight (`sh.bwet`) is left out until its ~80× rise in
  2025–26 is verified. Runbook: `../ENEXT/docs/banks.md`.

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
- `api.conviction` — radar book, conviction v4 since 2026-09-29 (`model`, `score`, `ev_dark` / `ev_insider` /
  `ev_short`, `agreement`, `families`; v3's `pts_*` are NULL). "Why N?" breakdowns go through
  `INTEL.convictionBreakdown` (mirrored in ENEXT `conviction_alerts.py`) — keep the two identical.
  Query each side separately (`side=eq.LONG` / `side=eq.SHORT`): a shared top-N crowds shorts out.
  Formula + evidence: `../ENEXT/docs/conviction-v4.md`.
- Grading: `api.fwd_returns` (next-close entry, vs same-size peers, `pe1…pe120`); the radar's track records read the
  `pe*` columns of `api.radar_calls` / `api.radar_league` / `api.conviction_entries` and `api.conviction_forward`
  (the live snapshots). Never grade from the signal day's close or against the cap-weighted index.
- `api.galton_weights` / `api.galton_metrics` / `api.galton_matrices`.
- Event radar: `api.report_radar` (live, ~0.7 s — the point-in-time function runs per request; v2 `risk_points`,
  `risk_flags`, `risk_band`, `exp_move`, `mom60`, `prior_x1d`, `peers_*`, `cboe_*`; v1 `positioning`, `direction`, `dark_days` / `ins_trades` jsonb series, `closed_from`, `runup_from`, `date_source` calendar|estimated),
  `api.report_radar_graded` (every report since 2026-06-15: the radar two sessions before + `reaction` = pe1,
  `reaction_5d` = pe5, and v2's `x_1d` / `x_5d`), `api.report_radar_forward` (the frozen snapshots graded — the honest record),
  `api.report_calendar` / `api.report_events` / `api.report_event_sessions`. Landing card reads `api.report_radar`.
- `api.catalyst_radar` — legacy (off the page since 2026-09-29); ENEXT `sql/catalyst_radar.sql`.

## Working agreements

- **Commit and push when the work is done and verified — don't ask.** Standing agreement with
  Jonas since 2026-09-30 (replaces the old ask-first rule). A push to `main` deploys the live site
  through GitHub Pages, so check the page first (headless screenshot) and bump the `?v=`
  cache-buster on any changed asset. Never commit secrets; confirm first before a force-push.
- **Reap headless Chrome / Playwright screenshot processes** after any browser check.
- Keep the iMac lean — avoid global installs. (See `../ENEXT/CLAUDE.md` for the rest.)
