/* Banks · capital and models (2026-12-02): one section for every Nordic bank and every IRB entity. It replaces Norway's
   "what the models say" (banks-capital.js, 2026-11-03) and "capital and models across the Nordics"
   (banks-nordic-capital.js, 2026-11-12) — Jonas, 2026-12-02: "include all IRB entities under the capital and models
   sections".
   Capital: CET1 against the requirement and what the risk exposure is made of, for every bank in the scope; who models
   what (A-IRB, F-IRB or the standardised approach per portfolio) for every IRB entity — the banking groups' CR6, the
   mortgage subsidiaries' CR7-A, OV1 where a filer gives nothing finer.
   Models: a scorecard of every IRB entity; risk weights against the standardised approach and Norway's floors; one
   portfolio on the capital curve, expected against unexpected loss and the CR9 back-test; the output floor; what the
   models charge against the standardised approach (CMS2); expected loss against provisions; what the models moved
   (CR8); and the hand-read layer — approach tables, approvals, applications, conditions, Finanstilsynet's model
   findings — where it exists (Norway's seven listed IRB banks, Nordea, Nordea Eiendomskreditt, Santander Consumer).
   Data: the EBA Pillar 3 hub as cleaned by ENEXT research/banks/nordic_clean.py (api.nordic_metrics, nordic_irb,
   nordic_irb_classes, nordic_irb_cr7a, nordic_sa, nordic_irb_scope, nordic_floor, nordic_cms2, nordic_backtest,
   nordic_rwa_flow, nordic_fixes, p3dh_scale); the banks' own Pillar 3 reports where the hub has nothing
   (api.bank_pillar3: Norway's listed banks that do not file to the hub, Santander Consumer, Sparebanken Norge's CR9,
   Sparebanken Møre's expected-loss deduction); api.bank_irb_status (read by hand, matched by LEI); api.bank_supervision.
   Amounts in EUR at the ECB rate of each filing's date. Runbooks: ../ENEXT/docs/banks-nordic.md, docs/banks.md → Capital. */
(() => {
  if (!window.BK) return;
  const { $, esc, ok, nb, pct, pp, sp, eur, sum, median, dl, dlong, CNAME, tip } = BK;
  const get = BK.get;

  const RANGES = ['0.00-0.15', '0.15-0.25', '0.25-0.50', '0.50-0.75', '0.75-2.50', '2.50-10.00', '10.00-100.00'];
  // the PD scale without overlaps: a coarse range, or the finer ranges it splits into when only those are filed
  const PARTS = { '0.00-0.15': ['0.00-0.10', '0.10-0.15'], '0.75-2.50': ['0.75-1.75', '1.75-2.5'], '2.50-10.00': ['2.5-5', '5-10'],
    '10.00-100.00': ['10-20', '20-30', '30-100'] };
  const MORT = 'Retail exposures - Secured by residential real estate';
  // portfolios: the IRB classes (CR6 / CR7-A labels) and the standardised classes (CR4) that hold the same kind of loan
  const SEG = [
    { id: 'gov', name: 'Governments & public', irb: ['Central governments and central banks', 'Regional governments or local authorities', 'Public sector entities'], sa: ['cgcb', 'rgla', 'pse', 'mdb', 'io'] },
    { id: 'inst', name: 'Institutions & covered bonds', irb: ['Institutions'], sa: ['inst', 'cb', 'short_term'] },
    { id: 'corp', name: 'Corporates', irb: ['Corporates - Other', 'Corporates - Purchased receivables', 'Corporates (not split)'], sa: ['corp'], kind: 'corp' },
    { id: 'sl', name: 'Specialised lending & property', irb: ['Corporates - Specialised Lending'], sa: ['corp_sl', 're_com', 're_com_ipre', 'adc'], kind: 'corp' },
    { id: 'mort', name: 'Mortgages', irb: [MORT], sa: ['re_res', 're_res_ipre'], kind: 'mort' },
    { id: 'cons', name: 'Consumer & other retail', irb: ['Retail exposures - Other', 'Retail - Qualifying revolving', 'Retail exposures - Purchased receivables', 'Retail (not split)'], sa: ['retail'], kind: 'cons' },
    { id: 'oth', name: 'Equity, funds & other', irb: [], sa: ['equity', 'sub', 'ciu', 'other'] },
  ];
  const SEG_BY = Object.fromEntries(SEG.map((s) => [s.id, s]));
  const segOf = (cls) => (SEG.find((s) => s.irb.includes(cls)) || {}).id || null;
  // the banks' own Pillar 3 (api.bank_pillar3) uses its own class codes
  const P3SEG = { ret_re: 'mort', ret_re_sme: 'mort', corp_sl: 'sl', corp_other: 'corp', corp_sme: 'corp', corp_pr: 'corp', ret_other: 'cons',
    ret_other_sme: 'cons', ret_qrre: 'cons', ret_pr: 'cons', inst: 'inst', cgcb: 'gov', rgla: 'gov', pse: 'gov' };
  const FOCUS = ['mort', 'corp', 'sl', 'cons'];
  const C = { A: 'var(--s1)', F: 'var(--s2)', SA: '#5a6377', R: 'var(--s3)', EL: 'var(--s2)', UL: 'var(--s1)' };
  // what the risk exposure is made of (OV1), in stacking order
  const MIX = [['sa', 'Credit · standardised', '#5a6377'], ['irb', 'Credit · internal models', '#3987e5'],
    ['ccr', 'Counterparty and CVA', '#d95926'], ['mkt', 'Market', '#199e70'], ['op', 'Operational', '#c98500'],
    ['oth', 'Other (securitisation, settlement, floor …)', '#3a4252']];
  const CORDER = { NO: 0, SE: 1, DK: 2, FI: 3, IS: 4 };
  const NO_FLOOR = { mort: 0.25, sl: 0.35 };                     // Norway's risk-weight floors on the portfolio average
  // CR6 rows that are a share of a part-owned IRB mortgage company, not the bank's own models
  const VIA = { '5967007LIEEXZX8UHK11': 'SpareBank 1 Boligkreditt' };
  // back-test blocks the bank's own table gets wrong (keyed by LEI and portfolio)
  const SUSPECT = { '549300Q3OIWRHQUQM052|cons': 'The defaults in this block are a copy of the corporate block’s in the bank’s own CR9' };
  const P3NAME = { SCB: 'Santander Consumer Bank' };
  const SORTS = [['head', 'tightest first'], ['size', 'largest first'], ['cet1', 'highest CET1'], ['irb', 'most on models']];
  const SHOW = 24;
  const MIN_EAD = 5e7;                                            // model classes under EUR 50 m are left off the charts

  const ST = { subs: true, sort: 'head', all: false, focus: 'mort', scoreAll: false };
  try {
    const f = localStorage.getItem('bk.focus'); if (FOCUS.includes(f)) ST.focus = f;
    if (localStorage.getItem('bk.subs') === '0') ST.subs = false;
  } catch (_) {}

  // ── the IRB formula (CRR3: no 1.06 scaling factor) ─────────────────────────────────────────────────────────────
  function ncdf(x) {
    const t = 1 / (1 + 0.2316419 * Math.abs(x)), d = 0.3989422804014327 * Math.exp(-x * x / 2);
    const p = d * t * (0.31938153 + t * (-0.356563782 + t * (1.781477937 + t * (-1.821255978 + t * 1.330274429))));
    return x >= 0 ? 1 - p : p;
  }
  function ninv(p) {
    const a = [-39.69683028665376, 220.9460984245205, -275.9285104469687, 138.357751867269, -30.66479806614716, 2.506628277459239];
    const b = [-54.47609879822406, 161.5858368580409, -155.6989798598866, 66.80131188771972, -13.28068155288572];
    const c = [-0.007784894002430293, -0.3223964580411365, -2.400758277161838, -2.549732539343734, 4.374664141464968, 2.938163982698783];
    const d = [0.007784695709041462, 0.3224671290700398, 2.445134137142996, 3.754408661907416];
    const lo = 0.02425;
    if (p < lo) { const q = Math.sqrt(-2 * Math.log(p)); return (((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5]) / ((((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1); }
    if (p <= 1 - lo) { const q = p - 0.5, r = q * q; return (((((a[0] * r + a[1]) * r + a[2]) * r + a[3]) * r + a[4]) * r + a[5]) * q / (((((b[0] * r + b[1]) * r + b[2]) * r + b[3]) * r + b[4]) * r + 1); }
    const q = Math.sqrt(-2 * Math.log(1 - p)); return -(((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5]) / ((((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1);
  }
  const G999 = ninv(0.999);
  function corr(kind, pd) {
    if (kind === 'mort') return 0.15;
    if (kind === 'cons') { const w = (1 - Math.exp(-35 * pd)) / (1 - Math.exp(-35)); return 0.03 * w + 0.16 * (1 - w); }
    const w = (1 - Math.exp(-50 * pd)) / (1 - Math.exp(-50)); return 0.12 * w + 0.24 * (1 - w);
  }
  function rwOf(kind, pd, lgd, M = 2.5) {                         // risk weight (fraction) for a PD and LGD as fractions
    pd = Math.min(0.999, Math.max(pd, 0.0005));
    const R = corr(kind, pd);
    let K = lgd * (ncdf((ninv(pd) + Math.sqrt(R) * G999) / Math.sqrt(1 - R)) - pd);
    if (kind === 'corp') { const b = Math.pow(0.11852 - 0.05478 * Math.log(pd), 2); K *= (1 + (M - 2.5) * b) / (1 - 1.5 * b); }
    return 12.5 * K;
  }

  // ── data ───────────────────────────────────────────────────────────────────────────────────────────────────────
  let E = {}, LIST = [], FSA = [], NOKR = [];
  let resolveReady;
  const ready = new Promise((res) => { resolveReady = res; });
  function nokRate(d) {                                           // EUR per NOK, the hub's own rate nearest the date
    if (!NOKR.length || !d) return null;
    const t = Date.parse(d);
    let best = NOKR[0];
    for (const x of NOKR) if (Math.abs(Date.parse(x[0]) - t) < Math.abs(Date.parse(best[0]) - t)) best = x;
    return best[1];
  }
  const qEnd = (p) => { const m = /^(\d{4})Q([1-4])$/.exec(p || ''); return m ? `${m[1]}-${['03-31', '06-30', '09-30', '12-31'][m[2] - 1]}` : p; };
  const latestOf = (rows) => { const o = {}; for (const r of rows || []) if (!o[r.lei] || r.ref_date > o[r.lei].ref_date) o[r.lei] = r; return o; };
  const ent = (o) => Object.assign({ irb: [], irbSrc: null, sa: {}, bt: [], fixes: 0, reg: null, key: null, km: null, ov: null, lei: null, ticker: null }, o);

  async function load() {
    const since = new Date(Date.now() - 560 * 864e5).toISOString().slice(0, 10);
    const KM = ['cet1_ratio', 'p2r_cet1', 'cbr', 'trea', 'rwea_credit', 'rwea_credit_sa', 'rwea_credit_firb', 'rwea_credit_airb', 'rwea_slotting',
      'rwea_equity_irb', 'rwea_ccr', 'rwea_cva', 'rwea_market', 'rwea_op', 'rwea_total', 'el_shortfall_ded', 'cet1_cc1', 'cet1_deductions'];
    const [banks, rbanks, met, cls, cr6t, cr7, sa, scope, floor, cms2, bt, flow, reg, p3, p3cr6, bm, fixes, scale, fsa] = await Promise.all([
      get('nordic_banks?select=*'),
      get('nordic_report_banks?select=key,short,country,lei,source,ticker'),
      get(`nordic_metrics?metric=in.(${KM.join(',')})&ref_date=gte.${since}&select=lei,ref_date,metric,value,value_eur,currency,quality,note`),
      get('nordic_irb_classes?exposure_class=neq.All%20exposure%20classes&select=lei,ref_date,exposure_class,approach,eur_rate,ead_perf,pd_perf,lgd_perf,density_perf,ead_default,ead,rwea,density,el,provisions,maturity,suspect'),
      get('nordic_irb?bucket=eq.total&exposure_class=neq.All%20exposure%20classes&select=lei,ref_date,exposure_class,approach,ead,rwea,el,eur_rate'),
      get('nordic_irb_cr7a?select=lei,ref_date,exposure_class,approach,exposure,rwea,density,eur_rate,quality'),
      get(`nordic_sa?ref_date=gte.${since}&select=lei,ref_date,exposure_class,exposure_post,rwea,density,eur_rate,quality`),
      get('nordic_irb_scope?exposure_class=eq.total&select=lei,ref_date,irb_value,total_value,pct_irb,pct_ppu,pct_rollout'),
      get('nordic_floor?risk=eq.total&floor_ratio=not.is.null&select=lei,ref_date,floor_ratio,floor_base,quality,eur_rate'),
      get('nordic_cms2?asset_class=eq.total&modelled=gt.0&select=lei,ref_date,modelled,modelled_sa,actual,full_sa,eur_rate,quality'),
      get('nordic_backtest?bucket=not.in.(default,total)&select=lei,ref_date,exposure_class,approach,bucket,obligors,defaulted,odr,pd_avg,pd_ew,hist_dr'),
      get('nordic_rwa_flow?item=in.(start,end,model_updates,methodology)&select=lei,ref_date,item,value'),
      get('bank_irb_status?select=*'),
      get('bank_pillar3?template=in.(KM1,OV1,CC1,CR9)&select=ticker,ref_date,template,approach,exposure_class,bucket,metric,value'),
      get('bank_pillar3?template=eq.CR6&bucket=eq.&metric=in.(ead,el,rwa)&select=ticker,ref_date,approach,exposure_class,metric,value'),
      get('bank_metrics?metric=in.(risk_exposure_amount,cet1_ratio_pct)&select=ticker,period,metric,value'),
      get('nordic_fixes?select=lei,template'),
      get('p3dh_scale?factor=neq.1&select=lei'),
      get('bank_supervision?select=ticker,report_date,report_type,conclusion,severity,credit,topics,summary,findings,source_url,source&order=report_date.desc'),
    ]);
    if (!banks || !met) return false;
    FSA = fsa || [];
    // NOK → EUR from the hub's Norwegian filings
    const fx = {};
    for (const r of met) if (r.currency === 'NOK' && ok(r.value) && ok(r.value_eur) && Math.abs(r.value) > 1e6) (fx[r.ref_date] ||= []).push(r.value_eur / r.value);
    NOKR = Object.entries(fx).map(([d, a]) => [d, median(a)]).sort((a, b) => a[0] < b[0] ? -1 : 1);

    // the entities: every Nordic filer in the hub, the registry's banks outside it, Norway's listed banks outside it
    E = {};
    for (const b of banks) if (b.nordic) E[b.lei] = ent({ id: b.lei, lei: b.lei, ticker: b.ticker, name: b.short, full: b.name, country: b.country,
      kind: b.kind, group: b.highest_eea !== false && b.shares !== false, parent: b.parent_lei, src: 'hub', ecb: b.ecb, city: b.city });
    for (const r of rbanks || []) {
      const e = r.lei && E[r.lei];
      if (e) { e.key = e.key || r.key; if (r.ticker && !e.ticker) e.ticker = r.ticker.toUpperCase(); continue; }
      if (r.source !== 'newsweb' || !r.ticker) continue;
      const t = r.ticker.toUpperCase();
      E['T:' + t] = ent({ id: 'T:' + t, ticker: t, key: r.key, name: r.short, country: 'NO', group: true, src: 'p3' });
    }
    for (const r of reg || []) {
      const e = r.lei && E[r.lei] ? E[r.lei] : E['T:' + r.ticker] || (E['T:' + r.ticker] = ent({ id: 'T:' + r.ticker, ticker: r.ticker,
        name: P3NAME[r.ticker] || r.ticker, country: 'NO', group: true, src: 'p3' }));
      e.reg = r;
    }
    // hub metrics by lei and date
    const M = {};
    for (const r of met) ((M[r.lei] ||= {})[r.ref_date] ||= {})[r.metric] = r;
    // the banks' own Pillar 3 by ticker, template, date
    const P3 = {};
    for (const r of p3 || []) {
      const t = (P3[r.ticker] ||= {});
      if (!r.exposure_class && !r.bucket) ((t[r.template] ||= {})[r.ref_date] ||= {})[r.metric] = +r.value;
      else (t.rows ||= []).push(r);
    }
    const P3CR6 = {};
    for (const r of p3cr6 || []) { const o = ((P3CR6[r.ticker] ||= {})[r.ref_date] ||= { ead: 0, el: 0, rwa: 0 }); if (ok(r.value)) o[r.metric] += +r.value; }
    const BM = {};
    for (const r of bm || []) { const o = ((BM[r.ticker] ||= {})[r.period] ||= {}); o[r.metric] = +r.value; }

    // CR6 (latest), CR6 class totals at every date (to pair EL with the deduction), CR7-A (latest)
    const IRB = {};
    for (const r of cls || []) {
      const k = r.eur_rate || 1, m = (v) => ok(v) ? +v * k : null;
      (IRB[r.lei] ||= []).push({ cls: r.exposure_class, appr: r.approach, seg: segOf(r.exposure_class), d: r.ref_date, ead: m(r.ead), rwea: m(r.rwea),
        density: ok(r.density) ? +r.density : null, el: m(r.el), prov: ok(r.provisions) ? Math.abs(r.provisions) * k : null, eadPerf: m(r.ead_perf),
        pd: ok(r.pd_perf) ? +r.pd_perf : null, lgd: ok(r.lgd_perf) ? +r.lgd_perf : null, rwPerf: ok(r.density_perf) ? +r.density_perf : null,
        eadDef: m(r.ead_default), mat: ok(r.maturity) ? +r.maturity : null, suspect: !!r.suspect, src: 'CR6' });
    }
    const ELD = {};
    for (const r of cr6t || []) {
      const k = r.eur_rate || 1, o = ((ELD[r.lei] ||= {})[r.ref_date] ||= { el: 0, ead: 0, rwea: 0 });
      if (ok(r.el)) o.el += r.el * k; if (ok(r.ead)) o.ead += r.ead * k; if (ok(r.rwea)) o.rwea += r.rwea * k;
    }
    const cr7d = {};
    for (const r of cr7 || []) if (!cr7d[r.lei] || r.ref_date > cr7d[r.lei]) cr7d[r.lei] = r.ref_date;
    const CR7 = {};
    for (const r of cr7 || []) {
      if (r.ref_date !== cr7d[r.lei]) continue;
      const k = r.eur_rate || 1;
      (CR7[r.lei] ||= []).push({ cls: r.exposure_class, appr: r.approach, seg: segOf(r.exposure_class), d: r.ref_date, ead: ok(r.exposure) ? r.exposure * k : null,
        rwea: ok(r.rwea) ? r.rwea * k : null, density: ok(r.density) ? +r.density : null, rwPerf: ok(r.density) ? +r.density : null, suspect: r.quality === 'suspect', src: 'CR7-A' });
    }
    // CR4, the latest date per bank
    const sad = {};
    for (const r of sa || []) if (!sad[r.lei] || r.ref_date > sad[r.lei]) sad[r.lei] = r.ref_date;
    const SA = {};
    for (const r of sa || []) {
      if (r.ref_date !== sad[r.lei]) continue;
      const k = r.eur_rate || 1;
      (SA[r.lei] ||= {})[r.exposure_class] = { exp: ok(r.exposure_post) ? r.exposure_post * k : null, rwea: ok(r.rwea) ? r.rwea * k : null,
        density: ok(r.density) && r.quality !== 'suspect' ? +r.density : null, d: r.ref_date };
    }
    for (const o of Object.values(SA)) if (o.re && !o.re_res && !o.re_com) o.re_res = { ...o.re, unsplit: true };
    const SCOPE = latestOf(scope), FLOOR = latestOf(floor), CMS2 = latestOf((cms2 || []).filter((r) => ok(r.modelled_sa) && r.modelled_sa > 0));
    // CR9 at each bank's latest date, pooled per portfolio and approach over the PD scale, the grades kept for the tooltip
    const btd = {};
    for (const r of bt || []) if (!btd[r.lei] || r.ref_date > btd[r.lei]) btd[r.lei] = r.ref_date;
    const cell = {};
    for (const r of bt || []) if (r.ref_date === btd[r.lei] && !/^Total/.test(r.exposure_class)) cell[`${r.lei}|${r.exposure_class}|${r.approach}|${r.bucket}`] = r;
    const BT = {};
    const blocks = new Set(Object.keys(cell).map((k) => k.split('|').slice(0, 3).join('|')));
    for (const blk of blocks) {
      const [lei, cls, appr] = blk.split('|'), seg = segOf(cls);
      if (!seg) continue;
      const got = (b) => { const r = cell[`${blk}|${b}`]; return r && ok(r.obligors) && r.obligors > 0 ? r : null; };
      const rows = RANGES.flatMap((rg) => got(rg) ? [got(rg)] : (PARTS[rg] || []).map(got).filter(Boolean));
      for (const r of rows) {
        const p = ok(r.pd_avg) && r.pd_avg > 0 ? +r.pd_avg : ok(r.pd_ew) ? +r.pd_ew : null;
        if (!ok(p)) continue;
        const k = ok(r.defaulted) ? +r.defaulted : ok(r.odr) ? r.odr * r.obligors : 0;
        const o = ((BT[lei] ||= {})[`${seg}|${appr}`] ||= { seg, appr, d: r.ref_date, n: 0, k: 0, pdn: 0, hn: 0, hs: 0, grades: [], cls: new Set() });
        o.n += +r.obligors; o.k += k; o.pdn += p * r.obligors; o.cls.add(cls);
        if (ok(r.hist_dr)) { o.hn += +r.obligors; o.hs += r.hist_dr * r.obligors; }
        o.grades.push({ rg: r.bucket, n: +r.obligors, k, pd: p, dr: k / r.obligors, cls });
      }
    }
    // CR8: model updates and methodology over the filings of the last year, as a share of the IRB risk exposure at their start
    const FL = {};
    for (const r of flow || []) ((FL[r.lei] ||= {})[r.ref_date] ||= {})[r.item] = r.value;
    const FIX = {};
    for (const r of [...(fixes || []), ...(scale || [])]) FIX[r.lei] = (FIX[r.lei] || 0) + 1;

    for (const e of Object.values(E)) {
      if (e.src === 'hub') {
        e.km = hubKm(M[e.lei] || {});
        e.ov = hubOv(M[e.lei] || {});
        e.irb = IRB[e.lei] || CR7[e.lei] || [];
        e.irbSrc = IRB[e.lei] ? 'CR6' : CR7[e.lei] ? 'CR7-A' : null;
        e.sa = SA[e.lei] || {};
        e.scope = SCOPE[e.lei] || null;
        e.floor = FLOOR[e.lei] || null;
        e.cms2 = CMS2[e.lei] || null;
        e.bt = Object.values(BT[e.lei] || {});
        e.flow = flowOf(FL[e.lei]);
        e.fixes = FIX[e.lei] || 0;
        e.cover = coverHub(e, ELD[e.lei], M[e.lei] || {});
      } else {
        e.km = p3Km(P3[e.ticker] || {}, BM[e.ticker]);
        e.ov = p3Ov(P3[e.ticker] || {});
      }
      if (e.reg && e.ticker) {                                     // where the hub has nothing, the bank's own Pillar 3
        if (!e.bt.length) e.bt = p3Bt(e, P3[e.ticker] || {});
        if (!e.cover || e.cover.only) e.cover = coverP3(e, P3[e.ticker] || {}, P3CR6[e.ticker] || {}) || e.cover;
      }
      e.cet1 = e.km ? e.km.cet1 : null;
      e.req = e.km && ok(e.km.p2) && ok(e.km.cb) ? 0.045 + e.km.p2 + e.km.cb : null;
      e.head = ok(e.cet1) && ok(e.req) ? e.cet1 - e.req : null;
      e.trea = e.km && ok(e.km.trea) ? e.km.trea : e.ov ? e.ov.tot : null;
      const irbRows = e.ov ? e.ov.irbRows : 0, credit = e.ov ? e.ov.parts.sa + e.ov.parts.irb : 0;
      e.irbEnt = !VIA[e.lei] && ((e.reg && e.reg.regime === 'IRB') || (e.src === 'hub' && (e.irb.some((c) => c.rwea > 0) || (credit > 0 && irbRows / credit >= 0.05))));
      e.via = !e.irbEnt && irbRows > 0 ? (VIA[e.lei] || 'part-owned mortgage companies it consolidates') : null;
      e.irbShare = credit > 0 ? e.ov.parts.irb / credit : null;
      e.segs = segsOf(e);
      e.irbEad = sum(e.irb.map((c) => c.ead));
    }
    LIST = Object.values(E).filter((e) => ok(e.cet1) || e.irbEnt);
    return true;
  }
  function hubKm(by) {
    const ds = Object.keys(by).filter((d) => by[d].cet1_ratio && ok(by[d].cet1_ratio.value)).sort();
    const d = ds[ds.length - 1]; if (!d) return null;
    const at = (m) => {                                           // the value at d, else the latest before it
      for (let i = ds.length - 1; i >= 0; i--) { const r = by[ds[i]][m]; if (ds[i] <= d && r && ok(r.value)) return r; }
      return null;
    };
    const r = { c: by[d].cet1_ratio, p: at('p2r_cet1'), b: at('cbr'), t: at('trea') };
    return { d, cet1: +r.c.value, p2: r.p ? +r.p.value : null, cb: r.b ? +r.b.value : null, trea: r.t && ok(r.t.value_eur) ? +r.t.value_eur : null,
      derived: [r.c, r.p, r.b].filter((x) => x && x.quality === 'derived' && x.note).map((x) => x.note), src: 'KM1, EBA hub' };
  }
  function hubOv(by) {                                            // OV1 from one date: the latest OV1 (semi-annual filers' quarters carry KM1 alone)
    const od = Object.keys(by).filter((d) => by[d].rwea_total).sort().pop() || Object.keys(by).filter((d) => by[d].trea).sort().pop();
    if (!od) return null;
    const g = (m) => by[od][m] && ok(by[od][m].value_eur) ? +by[od][m].value_eur : 0;
    const tot = g('rwea_total') || g('trea');
    const irbRows = g('rwea_credit_firb') + g('rwea_credit_airb') + g('rwea_slotting');
    const parts = { sa: g('rwea_credit_sa'), irb: Math.max(irbRows + g('rwea_equity_irb'), g('rwea_credit') - g('rwea_credit_sa')),
      ccr: g('rwea_ccr') + g('rwea_cva'), mkt: g('rwea_market'), op: g('rwea_op') };
    const named = sum(Object.values(parts));
    parts.oth = tot > named * 1.001 ? tot - named : 0;
    return { d: od, tot, parts, irbRows, airb: g('rwea_credit_airb'), firb: g('rwea_credit_firb') + g('rwea_slotting'), credit: g('rwea_credit') };
  }
  function p3Km(t, bm) {
    const by = t.KM1 || {};
    const ds = Object.keys(by).filter((d) => ok(by[d].cet1_ratio)).sort(), d = ds[ds.length - 1];
    if (d) {
      const g = (m) => ok(by[d][m]) ? by[d][m] : null, r = nokRate(d);
      return { d, cet1: g('cet1_ratio') / 100, p2: ok(g('p2r')) ? 0.5625 * g('p2r') / 100 : null, cb: ok(g('cbr')) ? g('cbr') / 100 : null,
        trea: ok(g('trea')) && r ? g('trea') * 1e6 * r : null,
        derived: ok(g('p2r')) ? ['the CET1 part of Pillar 2 taken as 56.25 % of it, the share Norwegian banks file'] : [], src: 'the bank’s own Pillar 3 report' };
    }
    // Pillar 3 documents that print their tables as images: the quarterly report's figures
    const ps = Object.keys(bm || {}).filter((p) => ok(bm[p].cet1_ratio_pct)).sort(), p = ps[ps.length - 1];
    if (!p) return null;
    const r = nokRate(qEnd(p));
    return { d: qEnd(p), cet1: bm[p].cet1_ratio_pct / 100, p2: null, cb: null, trea: ok(bm[p].risk_exposure_amount) && r ? bm[p].risk_exposure_amount * 1e6 * r : null,
      derived: [], src: `its quarterly report, ${p}` };
  }
  function p3Ov(t) {
    const by = t.OV1 || {};
    const d = Object.keys(by).filter((x) => ok(by[x].total) || ok(by[x].credit)).sort().pop();
    if (!d) return null;
    const r = nokRate(d) || 0, g = (m) => ok(by[d][m]) ? by[d][m] * 1e6 * r : 0;
    const irbRows = g('credit_airb') + g('credit_firb') + g('credit_slotting');
    const parts = { sa: g('credit_sa'), irb: irbRows, ccr: g('ccr') + g('cva'), mkt: g('market'), op: g('op') };
    const tot = g('total') || sum(Object.values(parts));
    parts.oth = tot > sum(Object.values(parts)) * 1.001 ? tot - sum(Object.values(parts)) : 0;
    return { d, tot, parts, irbRows, airb: g('credit_airb'), firb: g('credit_firb') + g('credit_slotting'), credit: g('credit') };
  }
  function p3Bt(e, t) {                                           // CR9 from the bank's own report (Sparebanken Norge: September 2025)
    const rows = (t.rows || []).filter((r) => r.template === 'CR9');
    if (!rows.length) return [];
    const d = rows.map((r) => r.ref_date).sort().pop();
    const cell = {};
    for (const r of rows) if (r.ref_date === d && RANGES.includes(r.bucket)) ((cell[`${r.exposure_class}|${r.approach}|${r.bucket}`] ||= {})[r.metric] = +r.value);
    const out = {};
    for (const [k, v] of Object.entries(cell)) {
      const [c, a, rg] = k.split('|'), seg = P3SEG[c];
      const p = ok(v.pd_avg) && v.pd_avg > 0 ? v.pd_avg / 100 : ok(v.pd_ew) ? v.pd_ew / 100 : null;
      if (!seg || !ok(v.obligors) || v.obligors <= 0 || !ok(p)) continue;
      const appr = a === 'FIRB' ? 'FIRB' : 'AIRB', key = `${seg}|${appr}`, kd = v.defaulted || 0;
      const o = (out[key] ||= { seg, appr, d, n: 0, k: 0, pdn: 0, hn: 0, hs: 0, grades: [], cls: new Set(), src: 'p3' });
      o.n += v.obligors; o.k += kd; o.pdn += p * v.obligors; o.cls.add(c);
      if (ok(v.dr_hist)) { o.hn += v.obligors; o.hs += v.dr_hist / 100 * v.obligors; }
      o.grades.push({ rg, n: v.obligors, k: kd, pd: p, dr: kd / v.obligors, cls: c });
    }
    return Object.values(out);
  }
  function flowOf(byDate) {
    if (!byDate) return null;
    const all = Object.keys(byDate).sort(), last = all[all.length - 1];
    const cut = new Date(Date.parse(last + 'T00:00:00Z') - 360 * 864e5).toISOString().slice(0, 10);
    const ds = all.filter((d) => d > cut), base = (byDate[ds[0]] || {}).start;
    if (!(base > 0)) return null;
    const s = (k) => ds.reduce((a, d) => a + (ok(byDate[d][k]) ? +byDate[d][k] : 0), 0);
    const end = byDate[last].end;
    return { mu: s('model_updates') / base, me: s('methodology') / base, n: ds.length, from: ds[0], to: last, chg: ok(end) ? end / base - 1 : null };
  }
  // expected loss against provisions: CR6's EL (every class) and the CC1 row-12 deduction at the same date
  function coverHub(e, eld, by) {
    const sfAt = (d) => { const r = (by[d] || {}).el_shortfall_ded; return r && ok(r.value_eur) ? Math.abs(+r.value_eur) : null; };
    const cc1At = (d) => !!(by[d] && (by[d].cet1_cc1 || by[d].cet1_deductions));
    const trAt = (d) => (by[d] && by[d].trea && ok(by[d].trea.value_eur)) ? +by[d].trea.value_eur : null;
    const ds = Object.keys(eld || {}).filter((d) => eld[d].el > 0).sort().reverse();
    for (const d of ds) {
      const sf = sfAt(d);
      if (ok(sf)) return { d, el: eld[d].el, ead: eld[d].ead, sf: Math.min(sf, eld[d].el), trea: trAt(d), src: 'hub' };
    }
    for (const d of ds) if (cc1At(d)) return { d, el: eld[d].el, ead: eld[d].ead, sf: 0, blank: true, trea: trAt(d), src: 'hub' };
    const sd = Object.keys(by).filter((d) => ok(sfAt(d))).sort().pop();
    return sd ? { d: sd, sf: sfAt(sd), only: true, trea: trAt(sd), src: 'hub' } : null;
  }
  function coverP3(e, t, cr6) {
    const cc = t.CC1 || {}, km = t.KM1 || {};
    const ds = Object.keys(cc).filter((d) => ok(cc[d].el_shortfall)).sort().reverse();
    for (const d of ds) {
      const r = nokRate(d); if (!r) continue;
      const tr = km[d] && ok(km[d].trea) ? km[d].trea * 1e6 * r : null;
      if (cr6[d] && cr6[d].el > 0) return { d, el: cr6[d].el * 1e6 * r, ead: cr6[d].ead * 1e6 * r, sf: Math.min(cc[d].el_shortfall, cr6[d].el) * 1e6 * r, trea: tr, src: 'p3' };
    }
    const d = ds[0]; if (!d) return null;
    const r = nokRate(d);
    return r ? { d, sf: cc[d].el_shortfall * 1e6 * r, only: true, trea: km[d] && ok(km[d].trea) ? km[d].trea * 1e6 * r : null, src: 'p3' } : null;
  }
  function segsOf(e) {                                            // per portfolio: exposure and RWEA on A-IRB, F-IRB and SA
    const out = {};
    for (const s of SEG) {
      const parts = e.irb.filter((c) => s.irb.includes(c.cls));
      const A = parts.filter((c) => c.appr !== 'FIRB'), F = parts.filter((c) => c.appr === 'FIRB');
      const S = s.sa.map((c) => e.sa[c]).filter(Boolean);
      out[s.id] = { A: { ead: sum(A.map((c) => c.ead)), rwa: sum(A.map((c) => c.rwea)) }, F: { ead: sum(F.map((c) => c.ead)), rwa: sum(F.map((c) => c.rwea)) },
        SA: { ead: sum(S.map((x) => x.exp)), rwa: sum(S.map((x) => x.rwea)), unsplit: S.some((x) => x.unsplit) }, parts };
    }
    return out;
  }

  // ── which entities ─────────────────────────────────────────────────────────────────────────────────────────────
  const drawerId = (e) => e.lei || (e.key ? 'key:' + e.key : 'T:' + e.ticker);
  const inView = (e) => BK.inScope(e.country) && (ST.subs || e.group);
  const ABBR = [[/^SpareBank 1 /, 'SB1 '], [/^Länsförsäkringar /, 'LF '], [/ Eiendomskreditt$/, ' Eiendomskr.'],
    [/ Mortgage Bank$/, ' Mortg. Bank'], [/^Santander Consumer Bank$/, 'Santander Cons.'], [/ og Fjordane$/, ' Sogn Fj.']];
  const lab = (e) => { let s = e.name; for (const [re, r] of ABBR) s = s.replace(re, r); return s.length > 20 ? s.slice(0, 19) + '…' : s; };
  const subTag = (e) => e.group ? '' : e.parent && E[e.parent] ? `sub. of ${E[e.parent].name}` : 'part-owned';
  // IRB entities in the view: by country, the largest first, a subsidiary right after its parent when both are shown
  function irbList() {
    const xs = LIST.filter((e) => e.irbEnt && inView(e));
    const tr = (e) => e.trea || e.irbEad || 0;
    const fam = (e) => { const p = e.parent && E[e.parent]; return p && xs.includes(p) && p.country === e.country ? tr(p) : tr(e); };
    return xs.sort((a, b) => (CORDER[a.country] ?? 9) - (CORDER[b.country] ?? 9) || fam(b) - fam(a) || (a.group ? 0 : 1) - (b.group ? 0 : 1) || tr(b) - tr(a));
  }
  const divider = (e, prev, cols, cls = 'am-div') => BK.scope === 'ALL' && (!prev || prev.country !== e.country)
    ? `<tr class="${cls}"><td colspan="${cols}">${esc(CNAME[e.country] || e.country)}</td></tr>` : '';

  // ── labels that do not collide: the first free spot around each point, a leader line when pushed out ─────────
  function placeLabels(items, { cw = 5.6, fh = 11, bounds = null, avoid = [] } = {}) {
    const boxes = [];
    const clash = (b, self) => boxes.some((o) => b[0] < o[2] && b[2] > o[0] && b[1] < o[3] && b[3] > o[1]) ||
      avoid.some((c) => c !== self && b[0] < c.x + c.r && b[2] > c.x - c.r && b[1] < c.y + c.r && b[3] > c.y - c.r);
    for (const it of [...items].sort((a, b) => (b.prio || 0) - (a.prio || 0) || a.x - b.x)) {
      const w = it.text.length * cw + 2, r = it.r || 5, bd = it.bounds || bounds;
      const cand = [];
      for (const d of [0, 12, 24, 38]) cand.push(
        [it.x, it.y - r - 4 - d, 'middle'], [it.x, it.y + r + fh - 1 + d, 'middle'],
        [it.x + r + 3 + d, it.y + 3.5, 'start'], [it.x - r - 3 - d, it.y + 3.5, 'end'],
        [it.x + r + 2 + d * 0.7, it.y - r - 3 - d * 0.7, 'start'], [it.x - r - 2 - d * 0.7, it.y - r - 3 - d * 0.7, 'end'],
        [it.x + r + 2 + d * 0.7, it.y + r + fh - 2 + d * 0.7, 'start'], [it.x - r - 2 - d * 0.7, it.y + r + fh - 2 + d * 0.7, 'end']);
      let pick = null;
      for (const [lx, ly, anchor] of cand) {
        const x0 = anchor === 'start' ? lx : anchor === 'end' ? lx - w : lx - w / 2, b = [x0, ly - fh + 2, x0 + w, ly + 2];
        if (bd && (b[0] < bd[0] || b[2] > bd[2] || b[1] < bd[1] || b[3] > bd[3])) continue;
        if (!clash(b, it.circle)) { pick = { lx, ly, anchor, b }; break; }
      }
      if (!pick) { it.skip = true; continue; }
      boxes.push(pick.b);
      Object.assign(it, pick, { far: Math.hypot(pick.lx - it.x, pick.ly - 4 - it.y) > r + 15 });
    }
    return items.filter((it) => !it.skip);
  }
  const labelSvg = (it, color = 'var(--text2)') => (it.far ? `<line x1="${it.x.toFixed(1)}" y1="${it.y.toFixed(1)}" x2="${it.lx.toFixed(1)}" y2="${(it.ly - 4).toFixed(1)}" stroke="rgba(255,255,255,.2)"/>` : '') +
    `<text x="${it.lx.toFixed(1)}" y="${it.ly.toFixed(1)}" text-anchor="${it.anchor}" fill="${it.col || color}" font-size="9.5" paint-order="stroke" stroke="rgba(5,8,16,.85)" stroke-width="3">${esc(it.text)}</text>`;
  const LOG_TICKS = [0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10, 20, 50];
  const logTicks = (lo, hi) => { const t = LOG_TICKS.filter((v) => v >= lo * 0.999 && v <= hi * 1.001); return t.length > 7 ? t.filter((_, i) => i % 2 === 0) : t; };
  const tickTxt = (v) => (v < 0.1 ? v.toFixed(2) : v < 1 ? String(+v.toFixed(2)) : String(v)) + ' %';
  const tline = (color, label, value) => `<div class="tl"><i style="background:${color}"></i><b>${value}</b> <span>${esc(label)}</span></div>`;
  // the nearest point under the pointer of an SVG chart, in the chart's own coordinates
  function nearest(svg, W, H, pts, e, maxD, fx = (p) => [p.cx, p.cy], rr = (p) => 0) {
    const rc = svg.getBoundingClientRect(), px = (e.clientX - rc.left) * (W / rc.width), py = (e.clientY - rc.top) * (H / rc.height);
    let best = null, bd = 1e9;
    for (const p of pts) { const [x, y] = fx(p); const d = Math.hypot(x - px, y - py) - rr(p); if (d < bd) { bd = d; best = p; } }
    return best && bd <= maxD ? best : null;
  }
  function svgEvents(host, svg, W, H, pts, maxD, tipFn, opts = {}) {
    svg.onpointermove = (e) => { const p = nearest(svg, W, H, pts, e, maxD, opts.fx, opts.rr); svg.style.cursor = p ? 'pointer' : ''; tip(p ? tipFn(p) : null, e); };
    svg.onpointerleave = () => tip(null);
    svg.onclick = (e) => { const p = nearest(svg, W, H, pts, e, maxD, opts.fx, opts.rr); if (p && p.e) BK.openBank(drawerId(p.e)); };
  }

  // ═══ CAPITAL ═════════════════════════════════════════════════════════════════════════════════════════════════════
  function renderCapital() {
    const box = $('#mdCapital'); if (!box) return;
    const all = LIST.filter((e) => ok(e.cet1) && inView(e));
    const groups = all.filter((e) => e.group);
    const rows = [...all].sort(SORTF[ST.sort]);
    const shown = ST.all ? rows : rows.slice(0, SHOW);
    const irbG = groups.filter((e) => e.irbEnt), irbAll = irbList();
    const tightest = groups.filter((e) => ok(e.head)).sort((a, b) => a.head - b.head)[0];
    const within = groups.filter((e) => ok(e.head) && e.head < 0.02);
    const treaAll = sum(groups.map((e) => e.trea)), treaIrb = sum(irbG.map((e) => e.trea));
    const kp = (l, v, s) => `<div class="kpi"><div class="kl">${l}</div><div class="kv">${v}</div><div class="ks">${s}</div></div>`;
    box.innerHTML = `${controls()}
      <div class="kpis md-kpis">
        ${kp('Banks with a capital disclosure', `${groups.length}${all.length > groups.length ? ` <small>+${all.length - groups.length}</small>` : ''}`,
          `banking groups${all.length > groups.length ? `, plus ${all.length - groups.length} mortgage banks and part-owned companies` : ''} in ${esc(BK.scopeName())}`)}
        ${kp('Median CET1 ratio', pct(median(groups.map((e) => e.cet1))), `a median ${pp(median(groups.map((e) => e.head)))} above the requirement`)}
        ${kp('Closest to its requirement', tightest ? `${pp(tightest.head)}` : '—', tightest ? `${esc(tightest.name)} · ${within.length} group${within.length === 1 ? '' : 's'} within 2 pp` : '')}
        ${kp('On internal models', `${irbAll.length}`, `IRB entities, ${irbG.length} of them groups carrying ${treaAll ? pct(treaIrb / treaAll, 0) : '—'} of the groups' risk exposure`)}
        ${kp('Credit risk on models', pct(median(irbG.map((e) => e.irbShare)), 0), 'median IRB group: IRB share of its credit risk (OV1)')}
      </div>
      <div class="panel md-head">
        <h3><span><span class="g">◧</span>CET1 against what each bank must hold</span><small>KM1 · OV1 · each bank's latest disclosure</small></h3>
        <div class="nc-sort"><span class="lt">Sort</span><div class="seg-tabs md-sort">${SORTS.map(([k, t]) => `<button type="button" data-s="${k}" class="${ST.sort === k ? 'on' : ''}" aria-pressed="${ST.sort === k}">${t}</button>`).join('')}</div></div>
        <div class="nc-head" aria-hidden="true"><span></span><span>CET1 ratio against the requirement</span><span></span><span>What the risk exposure is made of</span><span></span></div>
        <div class="nc-rows">${shown.map(capRow).join('') || '<div class="empty">No bank in this selection discloses its capital</div>'}</div>
        ${rows.length > SHOW ? `<button type="button" class="rs-more md-more">${ST.all ? 'Show the first ' + SHOW : `Show all ${rows.length} banks`}</button>` : ''}
        <div class="legend-row nc-leg"><span><i class="sq nc-p1"></i>Pillar 1, 4.5 %</span><span><i class="sq nc-p2"></i>Pillar 2, CET1 part</span>
          <span><i class="sq nc-cb"></i>Combined buffer</span><span><i class="sq nc-hdl"></i>Above the requirement</span><span><i class="nc-tick"></i>CET1 ratio</span>
          <span class="nc-legsep"></span>${MIX.map(([, n, c]) => `<span><i class="sq" style="background:${c}"></i>${esc(n)}</span>`).join('')}</div>
        <p class="note">The requirement is the CET1 a bank must hold before the restrictions on distributions bite: 4.5 % plus the CET1 part of its Pillar 2
          requirement plus the combined buffer (KM1 rows EU 7b and 11); Pillar 2 guidance is not disclosed. The bar on the right splits the total risk
          exposure (OV1); "IRB" is the share of credit risk on internal models, "floor" the risk exposure over the output floor's standardised base (CMS1).
          Norway's listed banks that do not file to the EBA hub come from their own Pillar 3 reports (marked P3), a few from their quarterly report where
          the Pillar 3 prints its tables as images. Filings that break the template's own arithmetic are repaired, and the tooltip says how.</p>
      </div>
      <div class="panel md-matrix">
        <h3><span><span class="g">▦</span>Who models what</span><small>${irbAll.length} IRB entities · exposure after CCF and credit-risk mitigation</small></h3>
        <div class="am-wrap">${matrixHtml(irbAll)}</div>
        <div class="cap-legend"><span><i style="background:var(--s1)"></i>A-IRB (incl. retail IRB)</span><span><i style="background:var(--s2)"></i>F-IRB</span>
          <span><i style="background:#5a6377"></i>Standardised approach</span>
          <span>Bar: each approach's share of the portfolio's exposure · below it, the exposure (EUR bn) and the average risk weight</span></div>
        <p class="note">CR6 for the IRB classes — CR7-A for the mortgage subsidiaries that file no CR6 (Nordea's, Handelsbanken's, Swedbank's and
          Länsförsäkringar's), OV1's risk exposure by approach where a filer gives nothing finer — and CR4 for the standardised ones, mapped to one list
          of portfolios. Retail IRB always uses the bank's own LGD, so it counts as A-IRB. Under CRR3, large corporates (turnover above EUR 500 m) are on
          F-IRB. Hover a cell for each class's PD and LGD and, where we read it, the bank's own approach table.</p>
      </div>`;
    bindControls(box);
    box.querySelector('.md-sort').onclick = (ev) => { const b = ev.target.closest('button'); if (b) { ST.sort = b.dataset.s; renderCapital(); } };
    const more = box.querySelector('.md-more'); if (more) more.onclick = () => { ST.all = !ST.all; renderCapital(); };
    BK.bindTips(box.querySelector('.nc-rows'), (id) => capTip(E[id]));
    BK.bindTips(box.querySelector('.am-wrap'), matrixTip);
    setCover('#covCapital', `${groups.length} banks · ${irbAll.length} on models`);
  }
  const SORTF = {
    head: (a, b) => (ok(a.head) ? 0 : 1) - (ok(b.head) ? 0 : 1) || (a.head ?? 0) - (b.head ?? 0),
    size: (a, b) => (b.trea || 0) - (a.trea || 0),
    cet1: (a, b) => (b.cet1 || 0) - (a.cet1 || 0),
    irb: (a, b) => (b.irbShare || 0) - (a.irbShare || 0) || (b.trea || 0) - (a.trea || 0),
  };
  function controls() {
    return `<div class="md-bar"><div class="seg-tabs md-subs" role="group" aria-label="Which entities">
        <button type="button" data-g="1" class="${ST.subs ? 'on' : ''}" aria-pressed="${ST.subs}">Groups and subsidiaries</button>
        <button type="button" data-g="0" class="${!ST.subs ? 'on' : ''}" aria-pressed="${!ST.subs}">Groups only</button></div>
      <span class="md-scope">${esc(BK.scope === 'ALL' ? 'All five Nordic countries' : CNAME[BK.scope])} · EUR at each filing's date</span></div>`;
  }
  function bindControls(box) {
    box.querySelector('.md-subs').onclick = (ev) => {
      const b = ev.target.closest('button'); if (!b) return;
      ST.subs = b.dataset.g === '1';
      try { localStorage.setItem('bk.subs', ST.subs ? '1' : '0'); } catch (_) {}
      renderAll();
    };
  }
  function setCover(sel, text) {                                  // the chapter head's coverage chip
    const el = $(sel); if (!el) return;
    const b = el.querySelector('b'); if (b) b.textContent = text; else el.textContent = text;
  }
  function capRow(e) {
    const X = 0.32, x = (v) => Math.max(0, Math.min(1, v / X)) * 100;
    const p1 = 0.045, p2 = e.km.p2 || 0, cb = e.km.cb || 0, req = p1 + p2 + cb, hasReq = ok(e.req);
    const parts = e.ov ? e.ov.parts : null, tot = parts ? sum(Object.values(parts)) : 0;
    const hd = hasReq ? `<i class="nc-hd${e.head < 0 ? ' neg' : ''}" style="left:${x(Math.min(req, e.cet1))}%;width:${Math.abs(x(e.cet1) - x(req))}%"></i>` : '';
    return `<div class="nc-row" data-bank="${esc(drawerId(e))}" data-tip="${esc(e.id)}" tabindex="0" role="button" aria-label="${esc(e.name)}: CET1 ${pct(e.cet1)}${hasReq ? ', ' + pp(e.head) + ' above its requirement' : ''}">
      <span class="n">${esc(e.name)}<small>${esc(e.country)}${e.group ? '' : ' · sub.'}${e.src === 'p3' ? ' · P3' : ''}</small></span>
      <span class="cap">${hasReq ? `<i class="nc-p1" style="left:0;width:${x(p1)}%"></i><i class="nc-p2" style="left:${x(p1)}%;width:${x(p1 + p2) - x(p1)}%"></i><i class="nc-cb" style="left:${x(p1 + p2)}%;width:${x(req) - x(p1 + p2)}%"></i>` : ''}${hd}<b style="left:${x(e.cet1)}%"></b>${e.cet1 > X ? '<em>›</em>' : ''}</span>
      <span class="v">${pct(e.cet1)} <small class="${ok(e.head) && e.head < 0.02 ? 'warm' : ''}">${ok(e.head) ? pp(e.head) : ''}</small></span>
      <span class="mix">${tot > 0 ? MIX.map(([k, , c]) => parts[k] > 0 ? `<i style="flex:${parts[k]};background:${c}"></i>` : '').join('') : ''}</span>
      <span class="v2">${e.irbEnt ? `IRB ${nb((e.irbShare || 0) * 100, 0)} %` : e.via ? 'SA · IRB via JV' : 'SA'}${e.floor && e.irbEnt ? ` · floor ${nb(e.floor.floor_ratio * 100, 0)} %` : ''}</span></div>`;
  }
  function capTip(e) {
    if (!e) return null;
    const parts = e.ov ? e.ov.parts : {}, tot = sum(Object.values(parts)) || 1;
    return `<b>${esc(e.name)}</b> <span class="faint">· ${esc(CNAME[e.country] || e.country)} · ${esc(e.km.src)} ${dl(e.km.d)}</span>
      <table class="tg"><tr><td>CET1 ratio</td><td>${pct(e.cet1, 2)}</td></tr>
      ${ok(e.req) ? `<tr><td><i class="nc-p1"></i>Pillar 1</td><td>4,50 %</td></tr><tr><td><i class="nc-p2"></i>Pillar 2, CET1 part</td><td>${pct(e.km.p2, 2)}</td></tr>
        <tr><td><i class="nc-cb"></i>Combined buffer</td><td>${pct(e.km.cb, 2)}</td></tr><tr><td>Requirement</td><td>${pct(e.req, 2)}</td></tr>
        <tr><td><b>Above it</b></td><td><b>${pp(e.head, 2)}</b></td></tr>` : '<tr><td colspan="2">Pillar 2 or the buffers not disclosed</td></tr>'}
      <tr><td>Total risk exposure</td><td>${eur(e.trea)}</td></tr>
      ${MIX.map(([k, n, c]) => parts[k] > 0 ? `<tr><td><i style="background:${c}"></i>${esc(n)}</td><td>${nb(parts[k] / tot * 100, 0)} %</td></tr>` : '').join('')}
      ${e.scope && ok(e.scope.pct_irb) ? `<tr><td>Exposure on IRB (CR6-A)</td><td>${pct(e.scope.pct_irb, 0)}</td></tr>` : ''}
      ${e.floor ? `<tr><td>Floor ratio (CMS1 ${dl(e.floor.ref_date)})</td><td>${nb(e.floor.floor_ratio * 100, 0)} %</td></tr>` : ''}</table>
      ${e.via ? `<div class="tm">On the standardised approach itself; its IRB risk exposure comes from ${esc(e.via)}${VIA[e.lei] ? ', consolidated proportionally' : ''}.</div>` : ''}
      ${e.km.derived.length ? `<div class="tm">Repaired: ${e.km.derived.map(esc).join('; ')}</div>` : ''}
      <div class="tm">Click for the bank's profile</div>`;
  }
  // who models what: IRB entities × portfolios
  function matrixHtml(list) {
    if (!list.length) return `<div class="empty">No bank in ${esc(BK.scopeName())} sets its own risk weights: every one is on the standardised approach.</div>`;
    const cols = SEG;
    let h = `<table class="am"><thead><tr><th class="l">Bank</th>${cols.map((s) => `<th>${esc(s.name)}</th>`).join('')}<th>Credit exposure on IRB</th></tr></thead><tbody>`;
    let prev = null;
    for (const e of list) {
      h += divider(e, prev, cols.length + 2); prev = e;
      const st = e.reg || {};
      const since = [st.irb_since ? `IRB ${st.irb_since}` : null, st.airb_corp_since ? `A-IRB corp. ${st.airb_corp_since}` : null].filter(Boolean).join(' · ');
      const d = e.irb.length ? e.irb[0].d : e.ov && e.ov.d;
      h += `<tr><td class="l"><span class="blink" data-bank="${esc(drawerId(e))}" role="button" tabindex="0"><b>${esc(e.name)}</b></span>` +
        `<small>${esc([subTag(e), since, e.irbSrc === 'CR7-A' ? 'CR7-A' : !e.irb.length ? 'OV1 only' : null, dl(d)].filter(Boolean).join(' · '))}</small></td>`;
      const anyEad = cols.some((s) => e.segs[s.id].A.ead + e.segs[s.id].F.ead + e.segs[s.id].SA.ead > 0);
      if (!e.irb.length && e.ov) {                               // OV1 only: risk exposure by approach (DNB Boligkreditt, Santander Consumer)
        const a = e.ov.airb, f = e.ov.firb, s = e.ov.parts.sa, t = a + f + s || 1;
        h += `<td class="c" colspan="${cols.length}" tabindex="0" data-tip="${esc(e.id)}|rwa"><span class="am-bar">` +
          `${a ? `<i style="flex:${a};background:${C.A}"></i>` : ''}${f ? `<i style="flex:${f};background:${C.F}"></i>` : ''}${s ? `<i style="flex:${s};background:${C.SA}"></i>` : ''}</span>` +
          `<span class="am-lab">${esc(st.summary ? st.summary.split('. ')[0] : 'Risk exposure by approach, no exposures by class published')}</span>` +
          `<span class="am-sub num">credit RWA ${eur(a + f)} on models (${pct((a + f) / t, 0)}) · ${eur(s)} SA${anyEad ? '' : ' · no IRB classes published'}</span></td>` +
          `<td class="c"><span class="am-meter"><i style="width:${(100 * (a + f) / t).toFixed(1)}%"></i></span><span class="am-sub num">${pct((a + f) / t, 0)} of RWA</span></td></tr>`;
        continue;
      }
      for (const s of cols) {
        const g = e.segs[s.id], tot = g.A.ead + g.F.ead + g.SA.ead;
        if (!tot) { h += '<td class="c na">·</td>'; continue; }
        const parts = [['A', g.A], ['F', g.F], ['SA', g.SA]].filter(([, x]) => x.ead > 0).sort((a, b) => b[1].ead - a[1].ead);
        const lead = parts[0][0], second = parts[1] && parts[1][1].ead / tot >= 0.15 ? parts[1][0] : null;
        const L = { A: 'A-IRB', F: 'F-IRB', SA: 'SA' };
        const rwa = g.A.rwa + g.F.rwa + g.SA.rwa;
        h += `<td class="c" tabindex="0" data-tip="${esc(e.id)}|${s.id}"><span class="am-bar">${parts.map(([k, x]) => `<i style="flex:${x.ead};background:${C[k]}"></i>`).join('')}</span>` +
          `<span class="am-lab"><b>${L[lead]}</b>${second ? ` + ${L[second]}` : ''}</span><span class="am-sub num">${nb(tot / 1e9, tot < 1e10 ? 1 : 0)} bn · RW ${nb(100 * rwa / tot, 0)} %</span></td>`;
      }
      const share = e.scope && ok(e.scope.pct_irb) && e.scope.pct_irb > 0 ? e.scope.pct_irb
        : e.scope && e.scope.total_value > 0 && ok(e.scope.irb_value) ? e.scope.irb_value / e.scope.total_value : e.irbShare;
      h += `<td class="c" tabindex="0" data-tip="${esc(e.id)}|share"><span class="am-meter"><i style="width:${((share || 0) * 100).toFixed(1)}%"></i></span><span class="am-sub num">${pct(share, 0)}` +
        `${e.scope && ok(e.scope.pct_ppu) && e.scope.pct_ppu > 0.005 ? ` · PPU ${pct(e.scope.pct_ppu, 0)}` : ''}</span></td></tr>`;
    }
    return h + '</tbody></table>';
  }
  function matrixTip(id) {
    const [eid, sid] = id.split('|'), e = E[eid]; if (!e) return null;
    const st = e.reg || {};
    const methods = st.methods && st.methods.length ? '<div class="tm">' + st.methods.map((x) => `${esc(x.portfolio)}: <b>${esc(x.method)}</b>`).join('<br>') + '</div>' : '';
    if (sid === 'rwa') return `<b>${esc(e.name)}</b> · OV1 ${dl(e.ov.d)}<br>${esc(st.summary || 'Risk exposure by approach; the filing has no exposure by class.')}${methods}`;
    if (sid === 'share') return `<b>${esc(e.name)}</b>` + (e.scope ? `<br>The bank's own CR6-A: IRB ${pct(e.scope.pct_irb, 1)}, permanent partial use ${pct(e.scope.pct_ppu, 1)}${ok(e.scope.pct_rollout) ? `, roll-out ${pct(e.scope.pct_rollout, 1)}` : ''} · ${dl(e.scope.ref_date)}` : '') +
      `<br>Credit risk exposure on models (OV1): <b>${pct(e.irbShare, 1)}</b>${methods}`;
    const g = e.segs[sid], s = SEG_BY[sid], tot = g.A.ead + g.F.ead + g.SA.ead;
    const row = (k, l, x) => x.ead > 0 ? tline(C[k], `${l}: ${eur(x.ead)} exposure, RW ${nb(100 * x.rwa / x.ead, 1)} %`, pct(x.ead / tot, 0)) : '';
    const cls = g.parts.map((c) => `${esc(c.cls)} (${c.appr === 'FIRB' ? 'F-IRB' : 'A-IRB'})` + (c.src === 'CR6' ? `: PD ${pct(c.pd, 2)}, LGD ${pct(c.lgd, 1)}, RW ${pct(c.rwPerf, 1)}` : `: RW ${pct(c.density, 1)}`)).join('<br>');
    return `<b>${esc(e.name)} · ${esc(s.name)}</b>${row('A', 'A-IRB', g.A)}${row('F', 'F-IRB', g.F)}${row('SA', 'Standardised', g.SA)}` +
      (cls ? `<div class="tm">${cls}<br><span class="faint">${e.irbSrc === 'CR6' ? 'PD, LGD and RW: performing exposure, exposure-weighted (CR6)' : 'CR7-A: exposure and RWEA only, no PD or LGD'}</span></div>` : '') +
      (g.SA.unsplit ? '<div class="tm faint">The bank prints its property loans as one class: shown under mortgages.</div>' : '');
  }

  // ═══ MODELS ══════════════════════════════════════════════════════════════════════════════════════════════════════
  function calib(e, sid, approach) {                              // CR9 pooled over one portfolio
    const rows = e.bt.filter((o) => o.seg === sid && (!approach || (o.appr === 'FIRB') === (approach === 'FIRB')));
    const n = sum(rows.map((o) => o.n)); if (!n) return null;
    const k = sum(rows.map((o) => o.k)), pdn = sum(rows.map((o) => o.pdn)), pd = pdn / n;
    const z = (k - pdn) / Math.sqrt(Math.max(pdn * (1 - pd), 1e-9));
    const zz = 1.96, ph = k / n, den = 1 + zz * zz / n, ctr = (ph + zz * zz / (2 * n)) / den, half = zz * Math.sqrt(ph * (1 - ph) / n + zz * zz / (4 * n * n)) / den;
    const hn = sum(rows.map((o) => o.hn)), hs = sum(rows.map((o) => o.hs));
    return { e, n, k, pd, z, lo: Math.max(0, ctr - half), hi: ctr + half, hist: hn ? hs / hn : null, d: rows[0].d, src: rows[0].src,
      grades: rows.flatMap((o) => o.grades).sort((a, b) => a.pd - b.pd), suspect: SUSPECT[`${e.lei}|${sid}`] };
  }
  function modelStats(e) {
    const mortAll = e.irb.filter((c) => c.seg === 'mort' && ok(c.rwPerf ?? c.density) && c.ead > 0), mort = mortAll.filter((c) => !c.suspect);
    const mortRW = mort.length ? sum(mort.map((c) => (c.rwPerf ?? c.density) * (c.eadPerf || c.ead))) / sum(mort.map((c) => c.eadPerf || c.ead)) : null;
    const mortSus = !mort.length && mortAll.length ? mortAll[0].rwPerf ?? mortAll[0].density : null;
    const irbEad = sum(Object.values(e.segs).map((g) => g.A.ead + g.F.ead)), airb = sum(Object.values(e.segs).map((g) => g.A.ead));
    // RWEA the IRB book carries beyond the models' own numbers (floors, add-ons): OV1 at the CR6 date
    let addon = null;
    if (e.irb.length && e.ov && e.ov.d === e.irb[0].d) {
      const model = sum(e.irb.map((c) => c.rwea)), gap = e.ov.parts.irb - model;
      addon = gap < -0.02 * model ? null : gap > 0.005 * model ? gap / model : 0;
      if (addon != null) addon = { pct: addon, eur: Math.max(0, gap) };
    }
    const cm = calib(e, 'mort'), cc = calib(e, 'corp', 'AIRB') || calib(e, 'corp');
    const st = e.reg || {};
    const now = new Date(), nowYM = now.getUTCFullYear() * 12 + now.getUTCMonth();
    const ms = (d) => { if (!d) return null; const [y, m] = String(d).split('-').map(Number); return nowYM - (y * 12 + (m || 6) - 1); };
    const pend = (st.pending || []).map((p) => ms(p.since)).filter(ok);
    const ins = inspections(e), recent = ins.filter((r) => r.report_date >= RECENT && r.irbF.length);
    return { mortRW, mortSus, airbShare: irbEad ? airb / irbEad : null, addon,
      vsSA: e.cms2 && e.cms2.quality !== 'suspect' ? e.cms2.modelled / e.cms2.modelled_sa : null,
      calM: cm && !cm.suspect && cm.n >= 50 ? (cm.k / cm.n) / cm.pd : null, calC: cc && !cc.suspect && cc.n >= 50 ? (cc.k / cc.n) / cc.pd : null,
      floor: e.floor ? e.floor.floor_ratio : null, moves: e.flow ? e.flow.mu + e.flow.me : null,
      pending: (st.pending || []).length, oldest: pend.length ? Math.max(...pend) : null,
      rej: (st.events || []).filter((x) => x.kind === 'rejection').map((x) => x.date).pop(),
      findings: e.reg ? (recent.length ? sum(recent.map((r) => r.irbF.length)) : 0) : null, insDate: recent.map((r) => r.report_date.slice(0, 7)).join(', '),
      errs: (st.disclosure || []).length };
  }
  function renderModels() {
    const box = $('#mdModels'); if (!box) return;
    const list = irbList();
    if (!list.length) {                                            // Iceland: every bank on the standardised approach
      const n = LIST.filter((e) => ok(e.cet1) && inView(e)).length;
      box.innerHTML = `${controls()}<div class="panel"><div class="empty">No bank in ${esc(BK.scopeName())} sets its own risk weights: ${n ? `all ${n} that disclose
        their capital are` : 'every bank is'} on the standardised approach, so there are no models to compare. Their capital is in the chapter above.</div></div>`;
      bindControls(box);
      setCover('#covModels', '0 IRB entities');
      return;
    }
    const S = new Map(list.map((e) => [e, modelStats(e)]));
    const mortPts = list.map((e) => [e, S.get(e).mortRW]).filter(([, v]) => ok(v)).sort((a, b) => a[1] - b[1]);
    const vs = list.map((e) => [e, S.get(e).vsSA]).filter(([, v]) => ok(v));
    const fl = list.map((e) => [e, S.get(e).floor]).filter(([, v]) => ok(v));
    const bound = fl.filter(([, v]) => v < 0.725).sort((a, b) => a[1] - b[1]);
    const bts = list.flatMap((e) => FOCUS.map((s) => calib(e, s))).filter((c) => c && c.n >= 50 && !c.suspect);
    const above = bts.filter((c) => c.k / c.n > c.pd);
    const adds = list.map((e) => [e, S.get(e).addon]).filter(([, a]) => a && a.pct > 0), addSum = sum(adds.map(([, a]) => a.eur));
    const kp = (l, v, s) => `<div class="kpi"><div class="kl">${l}</div><div class="kv">${v}</div><div class="ks">${s}</div></div>`;
    const lo = mortPts[0], hi = mortPts[mortPts.length - 1];
    const verdict = list.length ? `${list.length} entit${list.length === 1 ? 'y sets' : 'ies set'} risk weights with internal models in ${esc(BK.scopeName())}.` +
      (lo ? ` Their mortgage models run from ${pct(lo[1], 0)} (${esc(lo[0].name)}) to ${pct(hi[1], 0)} (${esc(hi[0].name)}).` : '') +
      (vs.length ? ` The models charge a median ${pct(median(vs.map((x) => x[1])), 0)} of what the standardised approach would on the same loans.` : '') +
      (fl.length ? ` ${bound.length ? `${bound.length} would be bound by the 72.5 % output floor in 2030 at today's balance sheet${bound.length <= 4 ? ': ' + bound.map(([e]) => esc(e.name)).join(', ') : ''}` : 'None would be bound by the 72.5 % output floor in 2030 at today’s balance sheet'}.` : '') : 'No entity in this selection uses internal models.';
    box.innerHTML = `${controls()}
      <div class="md-verdict">
        <div class="panel hero-copy"><div class="hero-kicker">◉ What the models say · ${esc(BK.scope === 'ALL' ? 'the Nordics' : CNAME[BK.scope])}</div>
          <div class="verdict"><div class="lab">In one paragraph</div><div class="why md-why">${verdict}</div></div>
          <p class="note">A-IRB estimates PD, LGD and conversion factors itself; F-IRB estimates PD and takes the supervisory LGD. Unexpected loss is the
            capital the formula sets for a one-in-a-thousand-year loss year (8 % of the risk-weighted assets as the Pillar 1 minimum); expected loss is
            what the models expect in an average year, covered by provisions and pricing.</p></div>
        <div class="kpis md-kpis2">
          ${kp('Entities on their own models', `${list.length}`, `${list.filter((e) => e.group).length} groups${list.some((e) => !e.group) ? `, ${list.filter((e) => !e.group).length} mortgage banks and part-owned companies` : ''}`)}
          ${kp('Mortgage risk weight, models', mortPts.length ? `${nb(lo[1] * 100, 0)}–${nb(hi[1] * 100, 0)} <small>%</small>` : '—', mortPts.length ? `median ${pct(median(mortPts.map((x) => x[1])), 1)} on performing loans, before national floors` : 'no mortgage model in this selection')}
          ${kp('Model RWA vs the standard', vs.length ? `${nb(median(vs.map((x) => x[1])) * 100, 0)} <small>%</small>` : '—', vs.length ? `median of ${vs.length} (CMS2): ${nb(Math.min(...vs.map((x) => x[1])) * 100, 0)}–${nb(Math.max(...vs.map((x) => x[1])) * 100, 0)} %` : 'no CMS2 in this selection')}
          ${kp('Bound by the output floor in 2030', `${bound.length} <small>of ${fl.length}</small>`, bound.length ? `lowest ${esc(bound[0][0].name)} at ${pct(bound[0][1], 1)} of the standardised base` : 'every IRB entity above 72.5 % of its base')}
          ${kp('Lifted by floors and add-ons', addSum ? eur(addSum) : '—', adds.length ? `on top of ${adds.length} entit${adds.length === 1 ? 'y’s' : 'ies’'} model numbers (OV1's IRB rows less CR6 or CR7-A, same date)` : 'no risk exposure on top of the model numbers')}
          ${kp('Defaulted above their PDs', `${above.length} <small>of ${bts.length}</small>`, 'portfolios in the latest CR9 (at least 50 obligors): the rest defaulted less than their PDs said')}
        </div>
      </div>
      <div class="panel">
        <h3><span><span class="g">◈</span>Modelling scorecard</span><small>every IRB entity · hover a row for its approvals, conditions and the errors found · click for the profile</small></h3>
        <div class="score-wrap">${scoreHtml(list, S)}</div>
        <p class="note">On IRB: share of credit exposure on IRB (CR6-A; OV1's share of credit risk where there is no CR6-A). Mortgage RW: the models' average
          risk weight on performing mortgages, before national floors. Floors &amp; add-ons: risk exposure the bank reports on top of its CR6 model numbers
          (OV1's IRB rows less CR6), as a share of the model numbers. Model vs SA: the models' RWEA as a share of the standardised approach on the same
          loans (CMS2, floors included where the bank puts them there). Defaults / PD: a year's defaults over the PD-implied number (CR9; below 1 is
          conservative). Output floor: total risk exposure over the floor's standardised base (CMS1); below 72.5 % the floor binds in 2030. Models moved:
          CR8's model updates and methodology changes over the last year, as a share of the IRB risk exposure. Applications, findings and approvals are
          read by hand from the banks' reports and Finanstilsynet's — for Norway's seven listed IRB banks, Nordea, Nordea Eiendomskreditt and Santander
          Consumer so far. Fixes: corrections we made to the bank's EBA filings (each listed in its profile).</p>
      </div>
      <div class="panel md-tracks-p">
        <h3><span><span class="g">┃</span>Risk weights: model, floor and standard</span><small>average risk weight per portfolio · hover a dot</small></h3>
        <div class="chart" id="mdTracks"></div>
        <div class="cap-legend"><span><i class="dot" style="background:var(--s1)"></i>A-IRB model</span><span><i class="dot" style="background:var(--s2)"></i>F-IRB model</span>
          <span><i class="ring"></i>Standardised approach, any bank</span>${BK.inScope('NO') ? '<span><i class="rule" style="background:var(--amber)"></i>Norway\'s floors</span>' : ''}</div>
        <p class="note">Model dots: performing loans (CR6; CR7-A for the mortgage subsidiaries), books of at least EUR 100 m. Hollow: the standardised
          approach for the same kind of loan (CR4), at the IRB banks for the part outside their models and at every bank without one. Norway's floors
          (25 % on mortgages since 1 July 2025, 35 % on commercial property) apply to the portfolio average of Norwegian IRB loans; Sweden's mortgage
          floor and other national measures sit outside these numbers, as Pillar 2 or Article 458 add-ons.</p>
      </div>
      <div class="cap-focus-row"><span class="lab">Portfolio</span><div class="seg-tabs" id="mdFocus">${FOCUS.map((id) => `<button type="button" data-s="${id}" class="${id === ST.focus ? 'on' : ''}" aria-pressed="${id === ST.focus}">${esc(SEG_BY[id].name)}</button>`).join('')}</div>
        <span class="faint" style="font-size:10px">scopes the three views below</span></div>
      <div class="grid g12">
        <div class="panel span6"><h3><span><span class="g">◍</span>On the capital curve · <span class="md-seg"></span></span><small>PD × LGD · bubble = exposure</small></h3>
          <div class="chart" id="mdCurve"></div><p class="note" id="mdCurveNote"></p>
          <p class="note">Each entity's average PD and LGD on its performing exposure, against the IRB formula's lines of equal risk weight: the same
            risk weight can come from a low LGD with a higher PD, or the reverse. Model books of at least EUR 50 m.</p></div>
        <div class="panel span6"><h3><span><span class="g">▤</span>Expected and unexpected loss · <span class="md-seg"></span></span><small>per EUR 100 of exposure</small></h3>
          <div class="chart" id="mdLoss"></div>
          <div class="cap-legend"><span><i style="background:var(--s2)"></i>Expected loss, IRB</span><span><i style="background:var(--s1)"></i>Unexpected loss: 8 % of RWA</span>
            <span><span style="color:var(--text3)">▲</span> CET1 at the bank's ratio</span></div>
          <p class="note">From CR6, before floors. The IRB expected loss uses the models' long-run PD and downturn LGD, twelve months ahead for every
            performing loan — not the IFRS 9 allowance the provisions hold — so in a calm year it runs well above them.</p></div>
        <div class="panel span6"><h3><span><span class="g">⊿</span>Do the PDs hold? · <span class="md-seg"></span></span><small>a year's defaults against the PDs assigned</small></h3>
          <div class="chart" id="mdCalib"></div>
          <p class="note">CR9 at each entity's latest date: obligors at the start of the year, how many defaulted, and their average PD; the default grade
            left out, at least 50 obligors. Whiskers: 95 % interval of the observed rate. PDs are set for the long run with a margin of conservatism, so a
            calm year should land below the line. A hollow dot (!) means the bank's own table is wrong.</p></div>
        <div class="panel span6"><h3><span><span class="g">⫠</span>The output floor</span><small>total risk exposure as % of the standardised base</small></h3>
          <div class="chart" id="mdFloor"></div>
          <p class="note">CRR3 caps the IRB benefit: from 2025 the risk-weighted assets cannot fall below 50 % of the standardised approach, rising to
            72.5 % in 2030 (amber steps). KM1's pre-floor TREA over CMS1's floor base at the bank's latest disclosure, CMS1's own total where it agrees.
            Norway's mortgage floor already lifts its IRB banks, so the output floor is far from binding for most of them.</p></div>
        <div class="panel span12"><h3><span><span class="g">◧</span>Expected loss against provisions · the whole IRB book</span><small>CR6's expected loss and the bank's own deduction (CC1 row 12)</small></h3>
          <div class="chart" id="mdCover"></div>
          <div class="cap-legend"><span><i style="background:#c9d3e2"></i>Covered by provisions</span><span><i style="background:var(--hot)"></i>Shortfall, deducted from CET1</span></div>
          <p class="note">CRR art. 159 sets every provision on the IRB book (stages 1–3) against the IRB expected loss; what the provisions do not cover
            is deducted from CET1 (art. 36(1)(d)), an excess counts as Tier 2 up to 0.6 % of IRB RWA. Bar: expected loss per EUR 100 of IRB exposure,
            at the latest date where CR6 and CC1 meet. The deduction is the bank's own figure, so the comparison is like for like; CR6's provisions
            column often is not.</p></div>
        <div class="panel span6"><h3><span><span class="g">⚖</span>What the models charge</span><small>model RWEA over the standardised approach on the same loans · CMS2</small></h3>
          <div class="chart" id="mdCms2"></div>
          <p class="note">CMS2's total row: the RWEA on the approaches the bank has approval for (a) over the same portfolios re-computed on the
            standardised approach (b). Below 100 % the models save capital; banks that book national floors inside their model numbers sit higher.</p></div>
        <div class="panel span6"><h3><span><span class="g">⟳</span>What the models moved</span><small>CR8, the last year</small></h3>
          <div id="mdMoves"></div></div>
      </div>
      <div class="panel md-sup" style="margin-top:14px">
        <h3><span><span class="g">⚖</span>What the supervisors found in the models</span><small>model inspections since 2025 · findings per theme · click for the report</small></h3>
        <div class="fd-wrap" id="mdFindings"></div>
        <p class="note">Findings from Finanstilsynet's IRB inspections and the credit inspections that cover the models (Tilsynsportalen and the archive),
          sorted into themes by their wording; one finding can touch several themes. The "use test" is the CRR's requirement that the IRB estimates are
          actually used in granting and pricing credit. The ECB's and the Swedish, Danish and Finnish supervisors' reports are not read yet.</p>
      </div>
      <div class="panel md-sup" style="margin-top:14px">
        <h3><span><span class="g">⟿</span>Two decades of IRB</span><small>approvals, applications, rejections, inspections</small></h3>
        <div class="chart" id="mdTimeline"></div>
        <div class="cap-legend"><span><i class="dot" style="background:var(--s1)"></i>Approval</span><span><i class="ring" style="border-color:var(--s3)"></i>Application</span>
          <span><i style="background:var(--s3);opacity:.6"></i>Still pending</span><span><span style="color:var(--hot)">✕</span> Rejection</span>
          <span><span style="color:var(--text3)">◆</span> Merger</span><span><span style="color:var(--hot)">▲</span> Inspection with model findings</span></div>
        <p class="note">From each bank's Pillar 3 report (approval dates where the report states them) and Finanstilsynet's inspection reports — the
          banks read by hand so far.</p>
      </div>`;
    bindControls(box);
    BK.bindTips(box.querySelector('.score-wrap'), (id) => scoreTip(E[id], S.get(E[id])));
    box.querySelector('#mdFocus').onclick = (ev) => {
      const b = ev.target.closest('button[data-s]'); if (!b) return;
      ST.focus = b.dataset.s;
      try { localStorage.setItem('bk.focus', ST.focus); } catch (_) {}
      box.querySelectorAll('#mdFocus button').forEach((x) => { x.classList.toggle('on', x.dataset.s === ST.focus); x.setAttribute('aria-pressed', x.dataset.s === ST.focus); });
      drawFocus(list);
    };
    for (const f of [() => renderTracks(list), () => drawFocus(list), () => renderFloor(list), () => renderCover(list), () => renderCms2(list), () => renderMoves(list),
      () => renderFindings(list), () => renderTimeline(list)]) { try { f(); } catch (e) { console.error(e); } }
    setCover('#covModels', `${list.length} IRB entities`);
  }

  // ── the scorecard ──────────────────────────────────────────────────────────────────────────────────────────────
  function scoreHtml(list, S) {
    if (!list.length) return `<div class="empty">No bank in ${esc(BK.scopeName())} uses internal models.</div>`;
    const H = ['Bank', 'IRB since', 'On IRB', 'A-IRB share of IRB', 'Mortgage RW (model)', 'Floors & add-ons', 'Model vs SA', 'Defaults / PD, mortgages',
      'Defaults / PD, corporates', 'Output floor 2030', 'Models moved, 1 yr', 'Applications pending', 'Model findings since 2025', 'Fixes to its filings'];
    let h = `<table class="score"><thead><tr>${H.map((x, i) => `<th${i ? '' : ' class="l"'}>${esc(x)}</th>`).join('')}</tr></thead><tbody>`;
    let prev = null;
    const f = (v, dp = 0) => ok(v) ? nb(v * 100, dp) + ' %' : '—';
    for (const e of list) {
      const r = S.get(e), st = e.reg || {};
      h += divider(e, prev, H.length, 'sc-div'); prev = e;
      const floorBinds = e.country === 'NO' && ok(r.mortRW) && r.mortRW < NO_FLOOR.mort;
      const on = e.scope && ok(e.scope.pct_irb) && e.scope.pct_irb > 0 ? [e.scope.pct_irb, '']
        : e.scope && e.scope.total_value > 0 && ok(e.scope.irb_value) ? [e.scope.irb_value / e.scope.total_value, ''] : [e.irbShare, '<small>of credit RWA</small>'];
      h += `<tr tabindex="0" data-tip="${esc(e.id)}" data-bank="${esc(drawerId(e))}"><td class="l"><b>${esc(e.name)}</b><small>${esc([e.country, subTag(e)].filter(Boolean).join(' · '))}</small></td>` +
        `<td>${esc(st.irb_since || '—')}${st.airb_corp_since ? `<small>A-IRB corp. ${esc(st.airb_corp_since)}</small>` : ''}</td>` +
        `<td class="num">${f(on[0])}${on[1]}</td><td class="num">${f(r.airbShare)}</td>` +
        `<td class="num ${floorBinds ? 'warm' : ''}">${ok(r.mortRW) ? f(r.mortRW, 1) : ok(r.mortSus) ? `<span class="faint">${f(r.mortSus, 1)}</span><small class="hot">flagged</small>` : '—'}${floorBinds ? '<small>Norway\'s floor binds</small>' : ''}</td>` +
        `<td class="num">${r.addon && r.addon.pct > 0 ? `+${nb(r.addon.pct * 100, 0)} %<small>${eur(r.addon.eur)}</small>` : r.addon && r.addon.pct === 0 ? '—<small>inside the model numbers</small>' : '—'}</td>` +
        `<td class="num">${f(r.vsSA)}</td>` +
        `<td class="num ${ok(r.calM) && r.calM > 1 ? 'hot' : ''}">${ok(r.calM) ? nb(r.calM, 2) + '×' : '—'}</td>` +
        `<td class="num ${ok(r.calC) && r.calC > 1 ? 'hot' : ''}">${ok(r.calC) ? nb(r.calC, 2) + '×' : '—'}</td>` +
        `<td class="num ${ok(r.floor) && r.floor < 0.725 ? 'hot' : ''}">${f(r.floor, 1)}</td>` +
        `<td class="num">${ok(r.moves) && Math.abs(r.moves) > 0.0005 ? sp(r.moves) : ok(r.moves) ? '0' : '—'}</td>` +
        `<td class="num">${e.reg ? `${r.pending}${ok(r.oldest) && r.pending ? `<small>oldest ${Math.round(r.oldest)} months</small>` : ''}${r.rej ? `<small class="hot">rejected ${esc(r.rej)}</small>` : ''}` : '<span class="faint">not read</span>'}</td>` +
        `<td class="num">${e.reg ? (r.findings ? `${r.findings}<small>${esc(r.insDate)}</small>` : '0') : '<span class="faint">not read</span>'}</td>` +
        `<td class="num ${e.fixes + r.errs >= 4 ? 'warm' : ''}">${e.fixes + r.errs}</td></tr>`;
    }
    return h + '</tbody></table>';
  }
  function scoreTip(e, r) {
    if (!e || !r) return null;
    const st = e.reg || {};
    return `<b>${esc(e.name)}</b> <span class="faint">· ${esc(CNAME[e.country] || e.country)}${e.irbSrc ? ` · ${e.irbSrc} ${dl(e.irb[0].d)}` : ''}</span>` +
      (st.summary ? `<div class="tm">${esc(st.summary)}</div>` : '<div class="tm faint">Approach table, approvals and applications not read by hand yet: the figures are the EBA filings’.</div>') +
      ((st.overlays || []).length ? `<div class="tm"><b>Conditions on the models</b><br>${st.overlays.map(esc).join('<br>')}</div>` : '') +
      ((st.pending || []).length ? `<div class="tm"><b>Pending</b><br>${st.pending.map((p) => `${esc(p.text)}${p.since ? ` · since ${esc(p.since)}` : ''}`).join('<br>')}</div>` : '') +
      ((st.disclosure || []).length ? `<div class="tm"><b>What we found wrong in its own Pillar 3 tables</b><ul class="tf">${st.disclosure.map((x) => `<li>${esc(x)}</li>`).join('')}</ul></div>` : '') +
      (e.fixes ? `<div class="tm">${e.fixes} correction${e.fixes === 1 ? '' : 's'} to its EBA filings (scale, blank rows, rebuilt subtotals): the profile lists them.</div>` : '') +
      (st.source_title ? `<div class="tm faint">${esc(st.source_title)}${st.source_pages ? `, pp. ${esc(st.source_pages)}` : ''}</div>` : '');
  }

  // ── risk weights per portfolio: a beeswarm per row, models solid, the standardised approach hollow ────────────
  function renderTracks(list) {
    const el = $('#mdTracks'); if (!el) return;
    const W = Math.max(320, el.clientWidth || 900), narrow = W < 640;
    const rows = ['mort', 'corp', 'sl', 'cons'];
    const L = narrow ? 86 : 178, R = 18, T = 26, X1 = 1.2;
    const x = (v) => L + Math.min(v, X1) / X1 * (W - L - R);
    const pts = [];
    for (const sid of rows) {
      for (const e of LIST.filter((q) => inView(q))) {              // the standardised approach, any bank
        const g = e.segs[sid]; if (!g || g.SA.ead < 2e8 || (sid === 'mort' && g.SA.unsplit) || !(g.SA.rwa > 0)) continue;
        pts.push({ kind: 'SA', e, sid, v: g.SA.rwa / g.SA.ead, ead: g.SA.ead, r: 3.2 });
      }
      for (const e of list) {
        const g = e.segs[sid]; if (!g) continue;
        for (const k of ['A', 'F']) {
          const parts = g.parts.filter((c) => (c.appr === 'FIRB') === (k === 'F') && c.ead > 0);
          const ead = sum(parts.map((c) => c.eadPerf || c.ead)); if (ead < 1e8) continue;
          const v = sum(parts.map((c) => (c.rwPerf ?? c.density ?? 0) * (c.eadPerf || c.ead))) / ead;
          pts.push({ kind: k, e, sid, v, ead, r: 5.5, suspect: parts.some((c) => c.suspect) });
        }
      }
    }
    // beeswarm: each dot at the first free height around its row's line
    const rowH = {}, Y = {};
    let y0 = T;
    for (const sid of rows) {
      const rp = pts.filter((p) => p.sid === sid).sort((a, b) => (a.kind === 'SA') - (b.kind === 'SA') || b.ead - a.ead);
      const placed = [];
      for (const p of rp) {
        p.cx = x(p.v);
        let off = 0;
        for (let i = 0; i < 40; i++) {
          off = i === 0 ? 0 : (i % 2 ? 1 : -1) * Math.ceil(i / 2) * (p.kind === 'SA' ? 3.6 : 5.4);
          if (!placed.some((q) => Math.hypot(q.cx - p.cx, q.off - off) < q.r + p.r + 0.8)) break;
        }
        p.off = off; placed.push(p);
      }
      const span = placed.length ? Math.max(...placed.map((p) => Math.abs(p.off) + p.r)) : 6;
      rowH[sid] = Math.max(narrow ? 64 : 58, 2 * span + 26);
      Y[sid] = y0 + rowH[sid] / 2; y0 += rowH[sid];
    }
    const H = y0 + 12;
    let s = `<svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" role="img" aria-label="Risk weights by portfolio: models against the standardised approach">`;
    for (let v = 0; v <= X1 + 1e-9; v += 0.2) s += `<line x1="${x(v)}" x2="${x(v)}" y1="${T - 6}" y2="${H - 10}" stroke="var(--grid)"/><text x="${x(v)}" y="${T - 10}" text-anchor="middle" fill="var(--text4)" font-size="9">${nb(v * 100)} %</text>`;
    for (const sid of rows) {
      const y = Y[sid];
      s += `<text x="${L - 12}" y="${y + 3}" text-anchor="end" fill="var(--text2)" font-size="10.5">${esc(narrow ? SEG_BY[sid].name.split(' ')[0] : SEG_BY[sid].name)}</text>` +
        `<line x1="${L}" x2="${W - R}" y1="${y}" y2="${y}" stroke="rgba(255,255,255,.07)"/>`;
      if (BK.inScope('NO') && NO_FLOOR[sid]) s += `<line x1="${x(NO_FLOOR[sid])}" x2="${x(NO_FLOOR[sid])}" y1="${y - rowH[sid] / 2 + 4}" y2="${y + rowH[sid] / 2 - 4}" stroke="var(--amber)" stroke-width="1.4" opacity=".8"/>` +
        `<text x="${x(NO_FLOOR[sid]) + 4}" y="${y + rowH[sid] / 2 - 6}" fill="var(--amber)" font-size="9">${sid === 'mort' ? 'NO floor 25 %' : 'NO CRE floor 35 %'}</text>`;
      const sa = pts.filter((p) => p.sid === sid && p.kind === 'SA').map((p) => p.v), m = median(sa);
      if (ok(m)) s += `<line x1="${x(m)}" x2="${x(m)}" y1="${y - 9}" y2="${y + 9}" stroke="var(--text3)" stroke-width="2"/>`;
    }
    for (const p of pts) { p.cy = Y[p.sid] + p.off; p.circle = { x: p.cx, y: p.cy, r: p.r }; }
    for (const p of pts.filter((q) => q.kind === 'SA')) s += `<circle cx="${p.cx.toFixed(1)}" cy="${p.cy.toFixed(1)}" r="${p.r}" fill="none" stroke="var(--text3)" stroke-width="1.1" opacity=".75"/>`;
    const irb = pts.filter((q) => q.kind !== 'SA');
    for (const p of irb) s += `<circle cx="${p.cx.toFixed(1)}" cy="${p.cy.toFixed(1)}" r="${p.r}" fill="${p.suspect ? 'none' : C[p.kind]}" stroke="${p.suspect ? C[p.kind] : 'var(--bg1)'}" stroke-width="${p.suspect ? 1.5 : 1.6}"/>`;
    // names: each row's extremes and its largest books
    const named = [];
    for (const sid of rows) {
      const rp = irb.filter((p) => p.sid === sid).sort((a, b) => b.ead - a.ead);
      if (!rp.length) continue;
      const ext = [rp.reduce((a, b) => a.v < b.v ? a : b), rp.reduce((a, b) => a.v > b.v ? a : b)];
      for (const p of [...ext, ...rp.slice(0, narrow ? 2 : 6)]) if (!named.includes(p)) named.push(p);
    }
    const labs = placeLabels(named.map((p) => ({ x: p.cx, y: p.cy, r: p.r, text: lab(p.e) + (p.kind === 'F' ? ' ·F' : ''), circle: p.circle, prio: p.ead,
      col: 'var(--text3)', bounds: [L, Y[p.sid] - rowH[p.sid] / 2 + 1, W - R, Y[p.sid] + rowH[p.sid] / 2 - 1] })), { avoid: pts.map((p) => p.circle) });
    for (const it of labs) s += labelSvg(it, 'var(--text3)');
    el.style.height = H + 'px'; el.innerHTML = s + '</svg>';
    const svg = el.querySelector('svg');
    svgEvents(el, svg, W, H, pts, 12, (p) => {
      const L2 = { A: 'A-IRB model', F: 'F-IRB model', SA: 'standardised approach' }[p.kind];
      const fl = NO_FLOOR[p.sid];
      return `<b>${esc(p.e.name)} · ${esc(SEG_BY[p.sid].name)}</b> <span class="faint">· ${esc(CNAME[p.e.country] || p.e.country)}</span><br>${esc(L2)}: risk weight <b>${pct(p.v, 1)}</b> on ${eur(p.ead)}` +
        (p.kind !== 'SA' && p.e.country === 'NO' && fl && p.v < fl ? `<div class="tm">Below Norway's ${nb(fl * 100)} % floor: the floor lifts this book by about ${eur(p.ead * (fl - p.v))} of RWA.</div>` : '') +
        (p.suspect ? '<div class="tm">Flagged: a parameter moved more than ×2 since the bank\'s previous filing</div>' : '') +
        (p.kind !== 'SA' && p.e.irbSrc === 'CR7-A' ? '<div class="tm faint">CR7-A: exposure and RWEA as filed, defaults included</div>' : '') + '<div class="tm faint">Click for the profile</div>';
    });
  }

  // ── one portfolio: the capital curve, EL against UL, the back-test ─────────────────────────────────────────────
  function segPoints(list, sid) {
    const out = [];
    for (const e of list) {
      const parts = (e.segs[sid] || {}).parts || [];
      for (const appr of ['AIRB', 'FIRB']) {
        const ps = parts.filter((c) => c.src === 'CR6' && (c.appr === 'FIRB') === (appr === 'FIRB') && c.ead > 0);
        if (!ps.length) continue;
        const w = (f) => { let a = 0, b = 0; for (const c of ps) { const v = f(c), x = c.eadPerf || 0; if (ok(v) && x > 0) { a += x; b += x * v; } } return a ? b / a : null; };
        const ead = sum(ps.map((c) => c.ead)), pead = sum(ps.map((c) => c.eadPerf));
        if (Math.max(ead, pead) < MIN_EAD) continue;
        out.push({ e, appr, ead, pead, pd: w((c) => c.pd), lgd: w((c) => c.lgd), rwa: sum(ps.map((c) => c.rwea)), density: sum(ps.map((c) => c.rwea)) / ead,
          pdens: w((c) => c.rwPerf), el: sum(ps.map((c) => c.el)), prov: sum(ps.map((c) => c.prov)), def: sum(ps.map((c) => c.eadDef)),
          mat: w((c) => c.mat), cet1: e.cet1, d: ps[0].d, suspect: ps.some((c) => c.suspect) });
      }
    }
    return out;
  }
  function drawFocus(list) {
    for (const f of [renderCurve, renderLoss, renderCalib]) { try { f(list); } catch (e) { console.error(e); } }
    document.querySelectorAll('.md-seg').forEach((x) => { x.textContent = SEG_BY[ST.focus].name.toLowerCase(); });
  }
  function renderCurve(list) {
    const el = $('#mdCurve'); if (!el) return;
    const sid = ST.focus, kind = SEG_BY[sid].kind;
    const pts = segPoints(list, sid).filter((p) => ok(p.pd) && ok(p.lgd) && p.pd > 0);
    $('#mdCurveNote').textContent = kind === 'corp' ? 'Lines: the CRR3 corporate formula at 2.5 years maturity, no SME adjustment. F-IRB banks use the supervisory LGD (40 % senior unsecured), lowered for eligible collateral.'
      : kind === 'mort' ? 'Lines: the retail mortgage formula (correlation 15 %), before floors.' + (BK.inScope('NO') ? ' Below the amber line a Norwegian portfolio sits under the 25 % floor, which Norway sets on the portfolio average.' : '')
      : 'Lines: the other-retail formula (correlation 3–16 %, falling with PD).';
    if (!pts.length) { el.innerHTML = '<div class="empty">No IRB entity in this selection models this portfolio</div>'; el.style.height = ''; return; }
    const W = Math.max(300, el.clientWidth || 640), H = W < 480 ? 280 : 340, L = 44, R = 70, T = 16, B = 34;
    const pmin = Math.min(...pts.map((p) => p.pd)), pmax = Math.max(...pts.map((p) => p.pd));
    const xlo = Math.max(0.0002, pmin / 2.4), xhi = Math.min(0.4, pmax * 2.4);
    const yMax = Math.min(0.8, Math.max(0.3, Math.ceil(Math.max(...pts.map((p) => p.lgd)) * 1.3 * 10) / 10));
    const x0 = Math.log10(xlo), x1 = Math.log10(xhi);
    const x = (pd) => L + (Math.log10(Math.min(Math.max(pd, xlo), xhi)) - x0) / (x1 - x0) * (W - L - R), y = (lgd) => T + (1 - lgd / yMax) * (H - T - B);
    let s = `<svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" role="img" aria-label="PD and LGD per entity with the IRB risk-weight lines">`;
    for (const t of logTicks(xlo * 100, xhi * 100)) s += `<line x1="${x(t / 100)}" x2="${x(t / 100)}" y1="${T}" y2="${H - B}" stroke="var(--grid)"/><text x="${x(t / 100)}" y="${H - B + 13}" text-anchor="middle" fill="var(--text4)" font-size="9">${tickTxt(t)}</text>`;
    for (let l = 0; l <= yMax + 1e-9; l += 0.1) s += `<line x1="${L}" x2="${W - R}" y1="${y(l)}" y2="${y(l)}" stroke="var(--grid)"/><text x="${L - 6}" y="${y(l) + 3}" text-anchor="end" fill="var(--text4)" font-size="9">${nb(l * 100)} %</text>`;
    s += `<text x="${(L + W - R) / 2}" y="${H - 6}" text-anchor="middle" fill="var(--text3)" font-size="9.5">PD, performing exposure (log scale)</text>` +
      `<text x="11" y="${(T + H - B) / 2}" transform="rotate(-90 11 ${(T + H - B) / 2})" text-anchor="middle" fill="var(--text3)" font-size="9.5">LGD</text>`;
    const levels = sid === 'mort' ? [0.05, 0.1, 0.15, 0.25, 0.35] : sid === 'cons' ? [0.15, 0.25, 0.35, 0.5, 0.75] : [0.25, 0.4, 0.6, 0.8, 1];
    const used = [];
    for (const lv of levels) {
      let d = '', exit = null, on = false;
      for (let i = 0; i <= 160; i++) {
        const pd = Math.pow(10, x0 + (x1 - x0) * i / 160), lgd = lv / rwOf(kind, pd, 1);
        if (lgd > yMax) { if (on) break; continue; }
        d += `${on ? 'L' : 'M'}${x(pd).toFixed(1)},${y(lgd).toFixed(1)}`; on = true; exit = [x(pd), y(lgd)];
      }
      if (!d) continue;
      const hot = sid === 'mort' && lv === 0.25 && BK.inScope('NO');
      s += `<path d="${d}" fill="none" stroke="${hot ? 'var(--amber)' : 'rgba(255,255,255,.2)'}" stroke-width="${hot ? 1.6 : 1}"/>`;
      let ly = Math.max(T + 8, exit[1] + 3);
      while (used.some((u) => Math.abs(u - ly) < 10)) ly += 10;
      used.push(ly);
      s += `<text x="${W - R + 4}" y="${ly}" fill="${hot ? 'var(--amber)' : 'var(--text3)'}" font-size="9">RW ${nb(lv * 100)} %${hot ? ' floor' : ''}</text>`;
    }
    const mx = Math.max(...pts.map((p) => p.pead || p.ead), 1);
    for (const p of pts) { p.cx = x(p.pd); p.cy = y(p.lgd); p.r = 3.5 + (W < 480 ? 7 : 10) * Math.sqrt((p.pead || p.ead) / mx); p.circle = { x: p.cx, y: p.cy, r: p.r }; }
    for (const p of [...pts].sort((a, b) => b.ead - a.ead)) {
      const c = p.appr === 'FIRB' ? C.F : C.A;
      s += `<circle cx="${p.cx.toFixed(1)}" cy="${p.cy.toFixed(1)}" r="${p.r.toFixed(1)}" fill="${c}" fill-opacity="${p.suspect ? 0 : 0.2}" stroke="${c}" stroke-width="1.5"${p.suspect ? ' stroke-dasharray="3 2"' : ''}/>`;
    }
    const labs = placeLabels([...pts].sort((a, b) => b.ead - a.ead).slice(0, W < 480 ? 7 : 14).map((p) => ({ x: p.cx, y: p.cy, r: p.r, text: lab(p.e) + (p.appr === 'FIRB' ? ' ·F' : ''), circle: p.circle, prio: p.ead })),
      { bounds: [L + 2, T, W - R, H - B], avoid: pts.map((p) => p.circle) });
    for (const it of labs) s += labelSvg(it);
    el.style.height = H + 'px'; el.innerHTML = s + '</svg>';
    svgEvents(el, el.querySelector('svg'), W, H, pts, 10, (p) => {
      const f = rwOf(kind, p.pd, p.lgd, ok(p.mat) && p.mat > 1 ? p.mat : 2.5);
      return `<b>${esc(p.e.name)} · ${esc(SEG_BY[sid].name)} · ${p.appr === 'FIRB' ? 'F-IRB' : 'A-IRB'}</b><br>PD <b>${pct(p.pd, 2)}</b> · LGD <b>${pct(p.lgd, 1)}</b> (performing, exposure-weighted)<br>` +
        `The formula at these averages: RW ${pct(f, 1)} · reported ${pct(p.pdens, 1)} on performing loans, ${pct(p.density, 1)} with defaults<br>Exposure ${eur(p.ead)}${p.def ? `, of which in default ${eur(p.def)}` : ''} · ${dl(p.d)}` +
        (p.suspect ? '<div class="tm" style="color:var(--hot)">Flagged by the cleaning: its risk weight or LGD more than doubled or halved since the previous filing (dashed)</div>' : '') +
        '<div class="tm">The formula is curved, so a book spread over many grades does not land exactly where its averages do. Click for the profile.</div>';
    }, { rr: (p) => p.r });
  }
  function renderLoss(list) {
    const el = $('#mdLoss'); if (!el) return;
    const sid = ST.focus, W = Math.max(300, el.clientWidth || 640), narrow = W < 520;
    const all = segPoints(list, sid), flagged = all.filter((p) => p.suspect).map((p) => p.e.name);
    const pts = all.filter((p) => !p.suspect && p.ead > 0 && ok(p.rwa) && p.el > 0).map((p) => ({ ...p, elp: 100 * p.el / p.ead, ulp: 8 * p.density,
      cetp: ok(p.cet1) ? 100 * p.cet1 * p.density : null })).sort((a, b) => (b.elp + b.ulp) - (a.elp + a.ulp));
    if (!pts.length) { el.innerHTML = '<div class="empty">No IRB entity in this selection models this portfolio</div>'; el.style.height = ''; return; }
    const L = narrow ? 92 : 126, R = 58, T = 24, rowH = 24, H = T + pts.length * rowH + 26;
    const mx = Math.max(...pts.map((p) => Math.max(p.elp + p.ulp, p.cetp || 0)), sid === 'mort' ? 2.2 : 1) * 1.06;
    const x = (v) => L + v / mx * (W - L - R);
    let s = `<svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" role="img" aria-label="Expected and unexpected loss per EUR 100 of exposure">`;
    const step = mx > 8 ? 2 : mx > 4 ? 1 : 0.5;
    for (let v = 0; v <= mx; v += step) s += `<line x1="${x(v)}" x2="${x(v)}" y1="${T - 4}" y2="${H - 22}" stroke="var(--grid)"/><text x="${x(v)}" y="${H - 8}" text-anchor="middle" fill="var(--text4)" font-size="9">${v} %</text>`;
    if (sid === 'mort' && BK.inScope('NO')) s += `<line x1="${x(2)}" x2="${x(2)}" y1="${T - 8}" y2="${H - 22}" stroke="var(--amber)" stroke-width="1.4"/><text x="${x(2) + 4}" y="${T - 11}" fill="var(--amber)" font-size="9">UL at Norway's 25 % floor: 2 %</text>`;
    pts.forEach((p, i) => {
      const y = T + i * rowH, bh = 11, x0 = x(0), xe = x(p.elp), xu = x(p.elp + p.ulp);
      s += `<text x="${L - 8}" y="${y + 10}" text-anchor="end" fill="var(--text2)" font-size="10">${esc(lab(p.e))}${p.appr === 'FIRB' ? ' ·F' : ''}</text>`;
      if (ok(p.cetp) && x(p.cetp) > xu) s += `<line x1="${xu + 2}" x2="${x(p.cetp)}" y1="${y + bh / 2 + 1}" y2="${y + bh / 2 + 1}" stroke="var(--text4)"/><line x1="${x(p.cetp)}" x2="${x(p.cetp)}" y1="${y + 2}" y2="${y + bh}" stroke="var(--text3)" stroke-width="2"/>`;
      s += `<rect x="${x0}" y="${y + 1}" width="${Math.max(0.5, xe - x0 - 1)}" height="${bh}" rx="2" fill="${C.EL}"/><rect x="${xe + 1}" y="${y + 1}" width="${Math.max(0.5, xu - xe - 1)}" height="${bh}" rx="2" fill="${C.UL}"/>`;
      s += `<text x="${(ok(p.cetp) && x(p.cetp) > xu ? x(p.cetp) : xu) + 6}" y="${y + 10}" fill="var(--text2)" font-size="10">${nb(p.elp + p.ulp, 2)} %</text>`;
      p.cy = y + 6;
    });
    el.style.height = 'auto'; el.innerHTML = s + '</svg>' + (flagged.length ? `<p class="note">Left out, flagged by the cleaning (a parameter doubled or halved since the previous filing): ${esc(flagged.join(', '))}.</p>` : '');
    const svg = el.querySelector('svg');                           // rows: the whole width answers
    svg.onpointermove = (e) => {
      const rc = svg.getBoundingClientRect(), py = (e.clientY - rc.top) * (H / rc.height), i = Math.floor((py - T + 4) / rowH), p = pts[i];
      svg.style.cursor = p ? 'pointer' : '';
      tip(p ? `<b>${esc(p.e.name)} · ${esc(SEG_BY[sid].name)}${p.appr === 'FIRB' ? ' · F-IRB' : ''}</b>` +
        tline(C.EL, `expected loss (IRB), ${eur(p.el)}`, nb(p.elp, 2) + ' %') + tline(C.UL, `unexpected loss, 8 % of ${eur(p.rwa)} RWA`, nb(p.ulp, 2) + ' %') +
        (ok(p.cetp) ? tline('var(--text3)', `CET1 behind it at the bank's ${pct(p.cet1, 1)} ratio`, nb(p.cetp, 2) + ' %') : '') +
        `<div class="tm">Per EUR 100 of exposure (${eur(p.ead)}), from the models' own numbers before any floor · CR6 ${dl(p.d)}. Click for the profile.</div>` : null, e);
    };
    svg.onpointerleave = () => tip(null);
    svg.onclick = (e) => { const rc = svg.getBoundingClientRect(), i = Math.floor(((e.clientY - rc.top) * (H / rc.height) - T + 4) / rowH); if (pts[i]) BK.openBank(drawerId(pts[i].e)); };
  }
  function renderCalib(list) {
    const el = $('#mdCalib'); if (!el) return;
    const sid = ST.focus, W = Math.max(300, el.clientWidth || 640), H = W < 480 ? 280 : 340, L = 50, R = 16, T = 16, B = 36;
    const pts = [];
    for (const e of list) for (const appr of ['AIRB', 'FIRB']) { const c = calib(e, sid, appr); if (c && c.n >= 50) pts.push({ ...c, appr }); }
    if (!pts.length) { el.innerHTML = '<div class="empty">No back-test for this portfolio in this selection</div>'; el.style.height = ''; return; }
    const FLOOR = 2e-4;
    const vals = pts.flatMap((p) => [p.pd, Math.max(p.k / p.n, p.lo, FLOOR), p.hi]).filter((v) => v > 0);
    const lo = Math.max(5e-5, Math.min(...vals) / 2), hi = Math.min(0.6, Math.max(...vals) * 2);
    const lg = (p) => Math.log10(Math.min(Math.max(p, lo), hi));
    const sx = (p) => L + (lg(p) - Math.log10(lo)) / (Math.log10(hi) - Math.log10(lo)) * (W - L - R);
    const sy = (p) => T + (1 - (lg(p) - Math.log10(lo)) / (Math.log10(hi) - Math.log10(lo))) * (H - T - B);
    let s = `<svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" role="img" aria-label="Observed default rate against the PD assigned">`;
    for (const v of logTicks(lo * 100, hi * 100)) s += `<line x1="${sx(v / 100)}" x2="${sx(v / 100)}" y1="${T}" y2="${H - B}" stroke="var(--grid)"/><text x="${sx(v / 100)}" y="${H - B + 13}" text-anchor="middle" fill="var(--text4)" font-size="9">${tickTxt(v)}</text>` +
      `<line x1="${L}" x2="${W - R}" y1="${sy(v / 100)}" y2="${sy(v / 100)}" stroke="var(--grid)"/><text x="${L - 6}" y="${sy(v / 100) + 3}" text-anchor="end" fill="var(--text4)" font-size="9">${tickTxt(v)}</text>`;
    s += `<line x1="${sx(lo)}" y1="${sy(lo)}" x2="${sx(hi)}" y2="${sy(hi)}" stroke="var(--amber)" stroke-dasharray="4 3" stroke-width="1.2"/>` +
      `<text x="${W - R - 4}" y="${H - B - 8}" text-anchor="end" fill="var(--cool)" font-size="9">▼ fewer defaults than the PD: conservative</text>` +
      `<text x="${L + 6}" y="${T + 10}" fill="var(--hot)" font-size="9">▲ more defaults than the PD</text>` +
      `<text x="${(L + W - R) / 2}" y="${H - 6}" text-anchor="middle" fill="var(--text3)" font-size="9.5">average PD at the start of the year (log)</text>` +
      `<text x="12" y="${(T + H - B) / 2}" transform="rotate(-90 12 ${(T + H - B) / 2})" text-anchor="middle" fill="var(--text3)" font-size="9.5">observed default rate (log)</text>`;
    for (const p of pts) {
      p.cx = sx(p.pd); p.cy = sy(Math.max(p.k / p.n, FLOOR)); p.circle = { x: p.cx, y: p.cy, r: 5 };
      const col = p.appr === 'FIRB' ? C.F : C.A;
      s += `<line x1="${p.cx}" x2="${p.cx}" y1="${sy(p.hi)}" y2="${sy(Math.max(p.lo, FLOOR))}" stroke="${col}" stroke-width="1.4" opacity=".45"/>` +
        `<circle cx="${p.cx}" cy="${p.cy}" r="5" fill="${p.suspect ? 'none' : col}" fill-opacity="${p.k / p.n > p.pd ? 1 : 0.55}" stroke="${p.suspect ? col : 'var(--bg1)'}" stroke-width="${p.suspect ? 1.5 : 1.6}"/>`;
    }
    const labs = placeLabels(pts.map((p) => ({ x: p.cx, y: p.cy, r: 5, text: lab(p.e) + (p.appr === 'FIRB' ? ' ·F' : '') + (p.suspect ? ' !' : ''), circle: p.circle, prio: p.n })),
      { bounds: [L + 2, T + 12, W - R, H - B - 12], avoid: pts.map((p) => p.circle) });
    for (const it of labs.slice(0, W < 480 ? 8 : 18)) s += labelSvg(it);
    el.style.height = H + 'px'; el.innerHTML = s + '</svg>';
    svgEvents(el, el.querySelector('svg'), W, H, pts, 12, (p) => {
      const g = p.grades.map((x) => `<tr><td>${esc(x.rg)}</td><td>${nb(x.n)}</td><td>${nb(x.k)}</td><td>${nb(x.pd * 100, 2)}</td><td>${nb(x.dr * 100, 2)}</td></tr>`).join('');
      return `<b>${esc(p.e.name)} · ${esc(SEG_BY[sid].name)} · ${p.appr === 'FIRB' ? 'F-IRB' : 'A-IRB'}</b> · CR9 ${dl(p.d)}${p.src === 'p3' ? ' (its own report)' : ''}<br>` +
        `${nb(p.n)} obligors, <b>${nb(p.k)}</b> defaulted: <b>${pct(p.k / p.n, 2)}</b> against a PD of <b>${pct(p.pd, 2)}</b> · ${nb((p.k / p.n) / p.pd, 2)} × the PD` +
        `<br>95 % interval ${pct(p.lo, 2)}–${pct(p.hi, 2)} · z ${nb(p.z, 1)}${ok(p.hist) ? ` · long-run default rate ${pct(p.hist, 2)}` : ''}` +
        (p.suspect ? `<div class="tm" style="color:var(--hot)">! ${esc(p.suspect)}</div>` : '') +
        `<table class="tg"><tr><th>PD range</th><th>obligors</th><th>defaults</th><th>PD %</th><th>DR %</th></tr>${g}</table>`;
    });
  }

  // ── the output floor ───────────────────────────────────────────────────────────────────────────────────────────
  function barRows(el, rows, { X0, X1, fmt, steps = [], label, right, aria }) {
    const W = Math.max(300, el.clientWidth || 640), narrow = W < 520;
    const L = narrow ? 100 : 150, R = narrow ? 86 : 132, T = 28, rowH = 22, H = T + rows.length * rowH + 22;
    const x = (v) => L + (Math.min(Math.max(v, X0), X1) - X0) / (X1 - X0) * (W - L - R);
    let s = `<svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" role="img" aria-label="${esc(aria)}">`;
    const tickStep = (X1 - X0) > 0.8 ? 0.2 : 0.1;
    for (let v = Math.ceil(X0 / tickStep) * tickStep; v <= X1 + 1e-9; v += tickStep) s += `<line x1="${x(v)}" x2="${x(v)}" y1="${T - 4}" y2="${H - 18}" stroke="var(--grid)"/><text x="${x(v)}" y="${H - 6}" text-anchor="middle" fill="var(--text4)" font-size="9">${nb(v * 100)} %</text>`;
    steps.forEach(([lb, v, strong], i) => {
      s += `<line x1="${x(v)}" x2="${x(v)}" y1="${T - 8}" y2="${H - 18}" stroke="var(--amber)" stroke-width="${strong ? 1.6 : 1}" opacity="${0.35 + i * 0.12}"/>` +
        (narrow && !strong && i ? '' : `<text x="${x(v)}" y="${T - 12}" text-anchor="middle" fill="var(--amber)" font-size="8.5" opacity="${0.5 + i * 0.1}">${lb}</text>`);
    });
    rows.forEach((r, i) => {
      const y = T + i * rowH + rowH / 2;
      s += `<text x="${L - 8}" y="${y + 3.5}" text-anchor="end" fill="var(--text2)" font-size="10">${esc(narrow ? lab(r.e) : r.e.name.length > 24 ? lab(r.e) : r.e.name)}</text>` +
        `<line x1="${x(X0)}" x2="${x(r.v)}" y1="${y}" y2="${y}" stroke="${r.col || C.A}" stroke-width="2" opacity=".5"/>` +
        `<circle cx="${x(r.v)}" cy="${y}" r="5" fill="${r.col || C.A}" stroke="var(--bg1)" stroke-width="2"/>` +
        `<text x="${W - R + 8}" y="${y + 3.5}" fill="${r.hot ? 'var(--hot)' : 'var(--text3)'}" font-size="9.5">${esc(fmt(r, narrow))}</text>`;
      r.cy = y;
    });
    el.style.height = H + 'px'; el.innerHTML = s + '</svg>';
    const svg = el.querySelector('svg');
    svg.onpointermove = (e) => {
      const rc = svg.getBoundingClientRect(), py = (e.clientY - rc.top) * (H / rc.height), r = rows[Math.floor((py - T) / rowH)];
      svg.style.cursor = r ? 'pointer' : ''; tip(r ? label(r) : null, e);
    };
    svg.onpointerleave = () => tip(null);
    svg.onclick = (e) => { const rc = svg.getBoundingClientRect(), r = rows[Math.floor(((e.clientY - rc.top) * (H / rc.height) - T) / rowH)]; if (r) BK.openBank(drawerId(r.e)); };
  }
  function renderFloor(list) {
    const el = $('#mdFloor'); if (!el) return;
    const rows = list.filter((e) => e.floor).map((e) => ({ e, v: e.floor.floor_ratio })).sort((a, b) => a.v - b.v);
    if (!rows.length) { el.innerHTML = '<div class="empty">No IRB entity in this selection files CMS1</div>'; el.style.height = ''; return; }
    const STEPS = [['2025', 0.5, true], ['26', 0.55], ['27', 0.6], ['28', 0.65], ['29', 0.7], ['2030', 0.725, true]];
    for (const r of rows) r.hot = r.v < 0.725;
    barRows(el, rows, { X0: 0.4, X1: Math.max(1.05, Math.min(1.4, Math.max(...rows.map((r) => r.v)) + 0.05)), steps: STEPS, aria: 'Risk exposure as a share of the output floor base',
      fmt: (r, narrow) => { const yr = (STEPS.find(([, v]) => v > r.v) || ['2030'])[0].replace(/^(\d\d)$/, '20$1');
        return `${nb(r.v * 100, 1)} %${r.v < 0.725 ? (narrow ? ` · ${yr}` : ` · binds in ${yr}`) : narrow ? '' : ` · +${nb((r.v - 0.725) * 100, 1)} pp`}`; },
      label: (r) => `<b>${esc(r.e.name)}</b> · CMS1 ${dl(r.e.floor.ref_date)}<br>Total risk exposure <b>${pct(r.v, 1)}</b> of the output floor's standardised base` +
        `${r.e.floor.floor_base ? ` (${eur(r.e.floor.floor_base * (r.e.floor.eur_rate || 1))})` : ''}<br>` +
        (r.v < 0.725 ? `Below the 72.5 % of 2030: at today's balance sheet the floor would lift its risk exposure by ${nb((0.725 / r.v - 1) * 100, 0)} %.` : 'Above 72.5 %: the floor would not bind at today\'s balance sheet.') +
        (r.e.floor.quality === 'derived' ? '<div class="tm faint">CMS1\'s own total disagrees with KM1: KM1\'s pre-floor risk exposure over CMS1\'s base</div>' : '') + '<div class="tm faint">Click for the profile</div>' });
  }
  function renderCms2(list) {
    const el = $('#mdCms2'); if (!el) return;
    const rows = list.filter((e) => e.cms2 && e.cms2.quality !== 'suspect').map((e) => ({ e, v: e.cms2.modelled / e.cms2.modelled_sa })).sort((a, b) => a.v - b.v);
    if (!rows.length) { el.innerHTML = '<div class="empty">No IRB entity in this selection files CMS2</div>'; el.style.height = ''; return; }
    barRows(el, rows, { X0: 0, X1: Math.max(1, Math.min(1.4, Math.max(...rows.map((r) => r.v)) + 0.05)), aria: 'Model RWEA as a share of the standardised approach',
      fmt: (r) => `${nb(r.v * 100, 0)} %`,
      label: (r) => { const k = r.e.cms2.eur_rate || 1;
        return `<b>${esc(r.e.name)}</b> · CMS2 ${dl(r.e.cms2.ref_date)}<br>RWEA on its models <b>${eur(r.e.cms2.modelled * k)}</b>; the same loans on the standardised approach <b>${eur(r.e.cms2.modelled_sa * k)}</b>` +
          `<br>The models charge <b>${pct(r.v, 1)}</b> of the standardised approach${r.v < 1 ? `, saving ${eur((r.e.cms2.modelled_sa - r.e.cms2.modelled) * k)} of RWEA` : ''}.` +
          (ok(r.e.cms2.full_sa) ? `<div class="tm faint">The whole book on the standardised approaches: ${eur(r.e.cms2.full_sa * k)}</div>` : '') + '<div class="tm faint">Click for the profile</div>'; } });
  }

  // ── the whole IRB book: expected loss against provisions ───────────────────────────────────────────────────────
  function renderCover(list) {
    const el = $('#mdCover'); if (!el) return;
    const W = Math.max(300, el.clientWidth || 900), narrow = W < 640;
    const rows = list.filter((e) => e.cover && !e.cover.only && e.cover.el > 0 && e.cover.ead > 0).map((e) => ({ e, ...e.cover, cov: Math.max(0, e.cover.el - e.cover.sf) }))
      .sort((a, b) => a.cov / a.el - b.cov / b.el);
    const only = list.filter((e) => e.cover && e.cover.only).map((e) => ({ e, ...e.cover }));
    if (!rows.length && !only.length) { el.innerHTML = '<div class="empty">No expected-loss figures in this selection</div>'; el.style.height = ''; return; }
    const L = narrow ? 92 : 190, R = narrow ? 92 : 300, T = 24, rowH = 24, H = T + rows.length * rowH + only.length * 20 + 26;
    const mx = Math.max(0.2, ...rows.map((r) => 100 * r.el / r.ead)) * 1.08, x = (v) => L + v / mx * (W - L - R);
    const step = mx > 1.6 ? 0.4 : mx > 0.8 ? 0.2 : 0.1;
    let s = `<svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" role="img" aria-label="IRB expected loss against provisions per entity">`;
    for (let v = 0; v <= mx + 1e-9; v += step) s += `<line x1="${x(v)}" x2="${x(v)}" y1="${T - 6}" y2="${T + rows.length * rowH}" stroke="var(--grid)"/><text x="${x(v)}" y="${T - 10}" text-anchor="middle" fill="var(--text4)" font-size="9">${nb(v, 1)} %</text>`;
    let y = T;
    const hits = [];
    for (const r of rows) {
      const x0 = x(0), xc = x(100 * r.cov / r.ead), xe = x(100 * r.el / r.ead), cy = y + rowH / 2;
      s += `<text x="${L - 10}" y="${cy + 4}" text-anchor="end" fill="var(--text2)" font-size="10">${esc(narrow ? lab(r.e) : r.e.name)}</text>` +
        `<rect x="${x0}" y="${cy - 6}" width="${Math.max(0.5, xc - x0 - 1)}" height="12" rx="2" fill="#c9d3e2" opacity=".85"/>` +
        `<rect x="${xc + 1}" y="${cy - 6}" width="${Math.max(0.5, xe - xc - 1)}" height="12" rx="2" fill="var(--hot)"/>` +
        `<text x="${xe + 8}" y="${cy + 4}" fill="var(--text2)" font-size="10">${nb(100 * r.cov / r.el, 0)} % covered` +
        (narrow ? '' : r.sf > 0 ? ` · <tspan fill="var(--hot)">${eur(r.sf)}</tspan> deducted${ok(r.trea) ? `, ${nb(1e4 * r.sf / r.trea, 0)} bp of CET1` : ''}` : ' · no deduction') + '</text>';
      hits.push({ ...r, y0: y, y1: y + rowH }); y += rowH;
    }
    for (const r of only) {
      s += `<text x="${L - 10}" y="${y + 14}" text-anchor="end" fill="var(--text3)" font-size="10">${esc(narrow ? lab(r.e) : r.e.name)}</text>` +
        `<text x="${L}" y="${y + 14}" fill="var(--text3)" font-size="10"><tspan fill="var(--hot)">${eur(r.sf)}</tspan> deducted${ok(r.trea) ? `, ${nb(1e4 * r.sf / r.trea, 0)} bp` : ''}` +
        (narrow ? '' : ` · ${dl(r.d)} · ${r.e.irbSrc === 'CR7-A' ? 'CR7-A carries no expected loss' : 'no CR6 to set it against'}`) + '</text>';
      hits.push({ ...r, y0: y, y1: y + 20 }); y += 20;
    }
    el.style.height = H + 'px'; el.innerHTML = s + '</svg>';
    const svg = el.querySelector('svg');
    const CR6P = { all: 'every grade, as the EBA template asks', default: 'all or nearly all of it on the default grade, stage 1–2 left off the performing grades', other: 'in its own table layout' };
    svg.onpointermove = (e) => {
      const rc = svg.getBoundingClientRect(), py = (e.clientY - rc.top) * (H / rc.height), r = hits.find((h) => py >= h.y0 && py < h.y1);
      svg.style.cursor = r ? 'pointer' : '';
      if (!r) { tip(null); return; }
      const c = r.e.reg && r.e.reg.cr6_provisions;
      tip(`<b>${esc(r.e.name)}</b> · ${dlong(r.d)}${r.src === 'p3' ? ' · the bank\'s own Pillar 3' : ''}` +
        (r.only ? `<br>Shortfall deducted from CET1 (CC1 row 12): <b>${eur(r.sf)}</b>` :
          `<br>IRB expected loss <b>${eur(r.el)}</b> on ${eur(r.ead)} of IRB exposure (${nb(100 * r.el / r.ead, 2)} %)` +
          tline('#c9d3e2', `covered by provisions, ${eur(r.cov)}`, nb(100 * r.cov / r.el, 0) + ' %') +
          tline('var(--hot)', `shortfall deducted from CET1 (CC1 row 12)${ok(r.trea) ? `, ${nb(1e4 * r.sf / r.trea, 0)} bp of the CET1 ratio` : ''}`, eur(r.sf))) +
        (r.blank ? '<div class="tm">CC1 is filed with row 12 blank: no deduction.</div>' : '') +
        (c && CR6P[c] ? `<div class="tm">CR6's provisions column at this bank: ${esc(CR6P[c])}.</div>` : '') +
        '<div class="tm faint">Provisions are IFRS 9 allowances (point-in-time PD, best-estimate LGD); the IRB EL uses long-run PDs and downturn LGDs, so in a calm year the provisions cover only part of it. Click for the profile.</div>', e);
    };
    svg.onpointerleave = () => tip(null);
    svg.onclick = (e) => { const rc = svg.getBoundingClientRect(), py = (e.clientY - rc.top) * (H / rc.height), r = hits.find((h) => py >= h.y0 && py < h.y1); if (r) BK.openBank(drawerId(r.e)); };
  }

  // ── CR8: what the models moved ─────────────────────────────────────────────────────────────────────────────────
  function renderMoves(list) {
    const host = $('#mdMoves'); if (!host) return;
    const out = list.filter((e) => e.flow).map((e) => ({ e, ...e.flow }));
    const vis = out.filter((o) => Math.abs(o.mu) + Math.abs(o.me) > 0).sort((a, b) => (a.mu + a.me) - (b.mu + b.me));
    const none = out.length - vis.length;
    if (!vis.length) { host.innerHTML = `<div class="empty">${out.length ? `${out.length} entit${out.length === 1 ? 'y' : 'ies'} filed CR8; no model changed the risk exposure` : 'No IRB entity in this selection files CR8'}</div>`; return; }
    const m = Math.max(0.02, ...vis.map((o) => Math.max(Math.abs(o.mu) + Math.abs(o.me), Math.abs(o.mu + o.me))));
    const x = (v) => 50 + v / m * 48;
    host.innerHTML = `<div class="nc-moves">${vis.map((o) => {
      const t = `${o.e.id}`;
      const seg = (from, v, cls) => v ? `<i class="${cls}" style="left:${Math.min(x(from), x(from + v))}%;width:${Math.max(0.6, Math.abs(x(from + v) - x(from)))}%"></i>` : '';
      return `<div class="nc-mrow" data-bank="${esc(drawerId(o.e))}" role="button" tabindex="0" data-tip="${esc(t)}"><span class="n">${esc(o.e.name)}<small>${esc(o.e.country)}</small></span>
        <span class="trk"><u style="left:50%"></u>${seg(0, o.mu, 'mu')}${seg(o.mu, o.me, 'me')}</span><span class="v">${sp(o.mu + o.me)}</span></div>`;
    }).join('')}</div>
      <div class="legend-row"><span><i class="sq" style="background:var(--s1)"></i>Model updates</span><span><i class="sq" style="background:var(--s2)"></i>Methodology and policy</span></div>
      <p class="note">CR8's two lines about models rather than the book — new or recalibrated models, and changes in method or regulation (a supervisor's
        add-on, a new floor) — summed over the filings of the last year, as a share of the IRB risk exposure at their start. Left of the line, the
        change lowered it.${none ? ` ${none} more entit${none === 1 ? 'y' : 'ies'} filed no model change.` : ''}</p>`;
    BK.bindTips(host, (id) => { const e = E[id]; if (!e || !e.flow) return null; const o = e.flow;
      return `<b>${esc(e.name)}</b> · CR8, ${o.n} filing${o.n === 1 ? '' : 's'} to ${dl(o.to)}<br>model updates <b>${sp(o.mu)}</b> of the IRB risk exposure<br>methodology and policy <b>${sp(o.me)}</b>` +
        `${ok(o.chg) ? `<br>IRB risk exposure over the period, all causes: ${sp(o.chg)}` : ''}<div class="tm">Click for the profile</div>`; });
  }

  // ── what the supervisors found (Finanstilsynet, the hand-read banks) ───────────────────────────────────────────
  const THEMES = [
    ['use', 'IRB not used in credit decisions or pricing', /anvendelse|innvilgelse|beslutningsnotat|prising|prisfastsett|sekundær rolle/i],
    ['lgd', 'LGD, collateral, cure rates', /LGD|sikkerhet|kausjon|tilfrisk|gjenvinning/i],
    ['pd', 'PD level and calibration', /\bPD\b|PD-|kalibrer|misligholdsrate|misligholdssannsynlighet/i],
    ['mat', 'Maturity and refinancing', /løpetid|refinansier/i],
    ['size', 'SME factor, size S, correlation', /SMB-støttefaktor|størrelsesparameter|korrelasjon|IRB-kategoriser|massemarked/i],
    ['val', 'Validation', /validering|akseptansekriteri/i],
    ['under', 'Capital requirement understated', /undervurder|underrapport|for lave kapitalkrav|for lavt kapitalkrav|feilen gjelder bankens beregning av kapitalkrav/i],
  ];
  const IRB_REPORT = /IRB|internmodell|interne modeller for (beregning|kapitalkrav)|intern modell for beregning av kapitalkrav for kredittrisiko/i;
  const MODEL_FINDING = /IRB|\bPD\b|PD-|LGD|risikoparamet|kalibr|tilfrisk|løpetidsparameter|løpetid|refinansieringsrisiko|SMB-støttefaktor|størrelsesparameter|korrelasjonsparameter|validering/i;
  const RECENT = '2025-01-01';
  function inspections(e) {
    if (!e.reg) return [];
    return FSA.filter((r) => r.ticker === e.reg.ticker)
      .map((r) => ({ ...r, irbF: (r.findings || []).filter((f) => MODEL_FINDING.test(f.finding || '')) }))
      .filter((r) => IRB_REPORT.test(r.summary || '') || (r.findings || []).some((f) => /IRB/i.test(f.finding || '')))
      .sort((a, b) => a.report_date < b.report_date ? 1 : -1);
  }
  function renderFindings(list) {
    const el = $('#mdFindings'); if (!el) return;
    const banks = list.filter((e) => e.reg);
    const sec = el.closest('.panel');
    if (!banks.length) { el.innerHTML = `<div class="empty">The supervisors' model findings are read for Norway's IRB banks, Nordea and Santander Consumer so far — none in ${esc(BK.scopeName())}.</div>`; return; }
    const cnt = (n) => n ? `rgba(240,96,96,${Math.min(0.62, 0.12 + n * 0.1).toFixed(2)})` : 'rgba(255,255,255,0.02)';
    let h = `<table class="fd"><thead><tr><th class="l">Bank</th><th>Model inspections since 2025</th>${THEMES.map(([, nm]) => `<th>${esc(nm)}</th>`).join('')}</tr></thead><tbody>`;
    const detail = {};
    let prev = null;
    for (const e of banks) {
      h += divider(e, prev, THEMES.length + 2); prev = e;
      const ins = inspections(e), recent = ins.filter((r) => r.report_date >= RECENT && r.irbF.length), last = recent[0] || ins[0];
      detail[e.id] = last && { ...last, irbF: recent.length ? recent.flatMap((r) => r.irbF.map((f) => ({ ...f, at: r.report_date }))) : last.irbF, reports: recent };
      if (!last) {
        const why = e.ecb || /^Nordea/.test(e.name) ? 'No model report from Finanstilsynet: Nordea’s models are approved and inspected by the ECB' : 'No report in Tilsynsportalen or the archive';
        h += `<tr><td class="l">${esc(e.name)}</td><td colspan="${THEMES.length + 1}" class="faint">${why}</td></tr>`; continue;
      }
      const itemised = recent.length || (last.findings || []).length;
      const D = detail[e.id], by = Object.fromEntries(THEMES.map(([id, , re]) => [id, D.irbF.filter((f) => re.test(f.finding || ''))]));
      h += `<tr><td class="l"><b>${esc(e.name)}</b><small>${ins.length} model report${ins.length === 1 ? '' : 's'} since ${esc((ins[ins.length - 1] || {}).report_date || '')}</small></td>` +
        `<td class="c" tabindex="0" data-tip="${esc(e.id)}|all"><b class="num">${esc(recent.map((r) => r.report_date).join(' · ') || last.report_date)}</b><span class="am-sub">${itemised ? `${D.irbF.length} model finding${D.irbF.length === 1 ? '' : 's'}` : 'archive report, findings not itemised'}${recent.some((r) => r.severity === 'breach') ? ' · breach' : ''}</span></td>` +
        THEMES.map(([id]) => `<td class="c" tabindex="0" data-tip="${esc(e.id)}|${id}" style="background:${cnt(by[id].length)}">${by[id].length ? `<b class="num">${by[id].length}</b>` : '<span class="faint">·</span>'}</td>`).join('') + '</tr>';
    }
    el.innerHTML = h + '</tbody></table>';
    BK.bindTips(el, (id) => {
      const [eid, th] = id.split('|'), r = detail[eid]; if (!r) return null;
      const re = (THEMES.find(([x]) => x === th) || [])[2];
      const fs = th === 'all' ? r.irbF : r.irbF.filter((f) => re.test(f.finding || ''));
      const heads = (r.reports && r.reports.length ? r.reports : [r]).map((x) => `${esc(x.report_type || 'Tilsynsrapport')} ${esc(x.report_date)}: <span class="faint">${esc((x.summary || '').slice(0, 170))}${(x.summary || '').length > 170 ? '…' : ''}</span>`).join('<br>');
      return `<b>${esc(E[eid].name)}</b><br>${heads}<ul class="tf">${fs.slice(0, 6).map((f) => `<li>${f.at ? `<span class="faint">${esc(f.at)}</span> ` : ''}${esc(f.finding)}</li>`).join('')}</ul>${fs.length > 6 ? `<span class="faint">+${fs.length - 6} more</span>` : ''}`;
    });
    el.onclick = (ev) => { const c = ev.target.closest('[data-tip]'); if (!c) return; const r = detail[c.dataset.tip.split('|')[0]]; if (r && r.source_url) window.open(r.source_url, '_blank', 'noopener'); };
    if (sec) sec.hidden = false;
  }
  function renderTimeline(list) {
    const el = $('#mdTimeline'); if (!el) return;
    const banks = list.filter((e) => e.reg);
    if (!banks.length) { el.innerHTML = `<div class="empty">Approvals and applications are read by hand for Norway's IRB banks, Nordea and Santander Consumer so far — none in ${esc(BK.scopeName())}.</div>`; el.style.height = ''; return; }
    const W = Math.max(300, el.clientWidth || 900), narrow = W < 640;
    const y0 = 2006, y1 = new Date().getUTCFullYear() + 1, L = narrow ? 92 : 170, R = 16, T = 34, rowH = 32, H = T + banks.length * rowH + 26;
    const tOf = (d) => { if (!d) return null; const [y, m] = String(d).split('-').map(Number); return y + ((m || 6) - 0.5) / 12; };
    const x = (yr) => L + (yr - y0) / (y1 - y0) * (W - L - R);
    const now = new Date(), nowT = now.getUTCFullYear() + (now.getUTCMonth() + 0.5) / 12;
    let s = `<svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" role="img" aria-label="IRB approvals, applications and rejections per bank">`;
    for (let yr = y0; yr <= y1; yr++) if (yr % (narrow ? 4 : 2) === 0) s += `<line x1="${x(yr)}" x2="${x(yr)}" y1="${T - 8}" y2="${H - 20}" stroke="var(--grid)"/><text x="${x(yr)}" y="${H - 6}" text-anchor="middle" fill="var(--text4)" font-size="9">${yr}</text>`;
    [['2007-01', 'Basel II'], ['2025-04', 'CRR3'], ['2025-07', 'NO 25 % floor']].forEach(([d, nm], i) => s += `<line x1="${x(tOf(d))}" x2="${x(tOf(d))}" y1="${T - 14}" y2="${H - 20}" stroke="var(--amber)" opacity=".5"/>` +
      (narrow && i === 2 ? '' : `<text x="${x(tOf(d)) + (i === 2 ? 3 : -3)}" y="${T - 18 + (i === 2 ? 9 : 0)}" text-anchor="${i === 2 ? 'start' : 'end'}" fill="var(--amber)" font-size="8.5" opacity=".85">${nm}</text>`));
    s += `<line x1="${x(nowT)}" x2="${x(nowT)}" y1="${T - 8}" y2="${H - 20}" stroke="rgba(255,255,255,.3)"/><text x="${x(nowT) + 3}" y="${H - 22}" fill="var(--text3)" font-size="8.5">today</text>`;
    const marks = [];
    banks.forEach((e, i) => {
      const y = T + i * rowH + rowH / 2, st = e.reg;
      s += `<text x="${L - 10}" y="${y + 3}" text-anchor="end" fill="var(--text2)" font-size="10">${esc(narrow ? lab(e) : e.name)}</text><line x1="${x(y0)}" x2="${x(y1)}" y1="${y}" y2="${y}" stroke="rgba(255,255,255,.07)"/>`;
      for (const p of st.pending || []) { const a = tOf(p.since); if (a) s += `<line x1="${x(a)}" x2="${x(nowT)}" y1="${y}" y2="${y}" stroke="${C.R}" stroke-width="3" opacity=".55" stroke-linecap="round"/>`; }
      for (const ev of st.events || []) {
        const a = tOf(ev.date); if (!a || ev.kind === 'rule') continue;
        const cx = x(Math.max(a, y0 + 0.1));
        if (ev.kind === 'approval') s += `<circle cx="${cx}" cy="${y}" r="5" fill="${C.A}" stroke="var(--bg1)" stroke-width="2"/>`;
        else if (ev.kind === 'application') s += `<circle cx="${cx}" cy="${y}" r="4.5" fill="var(--bg1)" stroke="${C.R}" stroke-width="1.8"/>`;
        else if (ev.kind === 'rejection') s += `<path d="M${cx - 5},${y - 5} L${cx + 5},${y + 5} M${cx + 5},${y - 5} L${cx - 5},${y + 5}" stroke="var(--hot)" stroke-width="2.2"/>`;
        else if (ev.kind === 'merger') s += `<rect x="${cx - 4}" y="${y - 4}" width="8" height="8" transform="rotate(45 ${cx} ${y})" fill="var(--text3)"/>`;
        else s += `<circle cx="${cx}" cy="${y}" r="3" fill="var(--text3)"/>`;
        marks.push({ e, ev, cx, cy: y });
      }
      for (const r of inspections(e)) {
        const a = tOf(r.report_date); if (!a) continue;
        s += `<path d="M${x(a)},${y + 8} l-3.5,6 h7 z" fill="${r.irbF && r.irbF.length ? 'var(--hot)' : 'var(--text4)'}"/>`;
        marks.push({ e, ins: r, cx: x(a), cy: y + 11 });
      }
    });
    el.style.height = H + 'px'; el.innerHTML = s + '</svg>';
    const svg = el.querySelector('svg');
    svg.onpointermove = (ev) => {
      const m = nearest(svg, W, H, marks, ev, 14);
      if (!m) { tip(null); return; }
      if (m.ins) tip(`<b>${esc(m.e.name)}</b> · Finanstilsynet ${esc(m.ins.report_date)}<br>${m.ins.irbF.length} model finding${m.ins.irbF.length === 1 ? '' : 's'}<br><span class="faint">${esc((m.ins.summary || '').slice(0, 240))}</span>`, ev);
      else tip(`<b>${esc(m.e.name)}</b> · ${esc(m.ev.date)}<br>${esc({ approval: 'Approval', application: 'Application', rejection: 'Rejection', merger: 'Merger', change: 'Change' }[m.ev.kind] || m.ev.kind)}: ${esc(m.ev.text)}` +
        ((m.e.reg.pending || []).length ? `<div class="tm">Still pending: ${(m.e.reg.pending || []).map((p) => `${esc(p.text)}${p.since ? ` (since ${esc(p.since)})` : ''}`).join('; ')}</div>` : ''), ev);
    };
    svg.onpointerleave = () => tip(null);
  }

  // ── the drawer: one entity's capital and models ────────────────────────────────────────────────────────────────
  function entityOf(id) {
    if (!id) return null;
    if (E[id]) return E[id];
    if (/^key:/.test(id)) { const k = id.slice(4); return Object.values(E).find((e) => e.key === k) || null; }
    if (/^T:/.test(id)) return E[id] || null;
    return null;
  }
  function profile(id) {
    const e = entityOf(id); if (!e) return '';
    const out = [];
    // a bank outside the EBA hub: its capital from its own report
    if (e.src === 'p3' && (e.km || e.ov)) {
      const parts = e.ov ? e.ov.parts : null, tot = parts ? sum(Object.values(parts)) : 0;
      out.push(`<div class="panel span12"><h3><span><span class="g">◧</span>Capital</span><small>${esc(e.km ? e.km.src : 'its own Pillar 3 report')} · ${dl(e.km ? e.km.d : e.ov.d)}</small></h3>
        <div class="nc-rows">${e.km ? capRow(e) : ''}</div>
        ${tot ? `<div class="nb-stack">${MIX.map(([k, n, c]) => parts[k] > 0 ? `<i style="flex:${parts[k]};background:${c}" title="${esc(n)}: ${eur(parts[k])}"></i>` : '').join('')}</div>
          ${MIX.map(([k, n, c]) => parts[k] > 0 ? `<div class="nb-row"><span><i style="background:${c}"></i>${esc(n)}</span><b>${eur(parts[k])}</b><span class="faint">${pct(parts[k] / tot, 0)}</span></div>` : '').join('')}` : ''}
        ${e.via ? `<p class="note">On the standardised approach itself; the IRB risk exposure comes from ${esc(e.via)}.</p>` : ''}
        <p class="note">Not in the EBA's Pillar 3 data hub (a small and non-complex institution, or no filing there): read from ${esc(e.km ? e.km.src : 'its own Pillar 3 report')}, NOK at the ECB rate of the date.</p></div>`);
    }
    if (e.irbEnt) {
      const r = modelStats(e), st = e.reg || {};
      const cell = (l, v, s) => `<div class="kpi"><div class="kl">${l}</div><div class="kv">${v}</div><div class="ks">${s}</div></div>`;
      out.push(`<div class="panel span12"><h3><span><span class="g">⚙</span>The models</span><small>${esc(e.irbSrc ? `${e.irbSrc} ${dl(e.irb[0].d)}` : 'OV1')}${e.reg ? ' · approvals read by hand' : ''}</small></h3>
        <div class="kpis md-pk">
          ${cell('Mortgage RW, model', ok(r.mortRW) ? pct(r.mortRW, 1) : '—', e.country === 'NO' && ok(r.mortRW) && r.mortRW < NO_FLOOR.mort ? 'below Norway’s 25 % floor' : 'performing loans, before floors')}
          ${cell('Model vs SA', ok(r.vsSA) ? pct(r.vsSA, 0) : '—', 'its models’ RWEA over the standardised approach (CMS2)')}
          ${cell('Output floor', ok(r.floor) ? pct(r.floor, 1) : '—', ok(r.floor) ? (r.floor < 0.725 ? 'binds before 2030 at today’s book' : 'of the standardised base: not binding') : 'no CMS1')}
          ${cell('Defaults / PD', ok(r.calM) ? nb(r.calM, 2) + '×' : ok(r.calC) ? nb(r.calC, 2) + '×' : '—', ok(r.calM) ? 'mortgages, last CR9' : ok(r.calC) ? 'corporates, last CR9' : 'no CR9')}
        </div>
        ${st.summary ? `<p class="nb-sum">${esc(st.summary)}</p>` : ''}
        ${(st.methods || []).length ? `<table class="hist md-meth">${st.methods.map((x) => `<tr><td class="l">${esc(x.portfolio)}</td><td><b>${esc(x.method)}</b></td></tr>`).join('')}</table>` : ''}
        ${(st.pending || []).length ? `<p class="note"><b>Pending applications:</b> ${st.pending.map((p) => `${esc(p.text)}${p.since ? ` (since ${esc(p.since)})` : ''}`).join('; ')}</p>` : ''}
        ${(st.overlays || []).length ? `<p class="note"><b>Conditions on the models:</b> ${st.overlays.map(esc).join('; ')}</p>` : ''}
        ${(st.disclosure || []).length ? `<p class="note"><b>Errors in its own Pillar 3 tables:</b> ${st.disclosure.map(esc).join('; ')}</p>` : ''}
        ${e.irbSrc === 'CR7-A' ? `<div class="ut-wrap"><table class="ut nb-irb-t"><thead><tr><th class="l">Portfolio</th><th>Exposure</th><th class="l">Risk weight</th></tr></thead><tbody>${e.irb.filter((c) => c.ead > 0).sort((a, b) => b.ead - a.ead).map((c) =>
          `<tr><td class="l">${esc(c.cls)}<small>${c.appr === 'FIRB' ? 'F-IRB' : 'A-IRB'}</small></td><td>${eur(c.ead)}</td><td class="l">${pct(c.density, 1)}</td></tr>`).join('')}</tbody></table></div>
          <p class="note">CR7-A ${dlong(e.irb[0].d)}: this entity files no CR6, so there are no PDs or LGDs by class — exposure and risk-weighted exposure only.</p>` : ''}
        ${st.source_url ? `<p class="note"><a class="dlink" style="margin-left:0" href="${esc(st.source_url)}" target="_blank" rel="noopener">${esc(st.source_title || 'Its Pillar 3 report')} →</a></p>` : ''}
        ${e.reg ? '' : '<p class="note">The approach table, approvals and pending applications of this entity are not read by hand yet: the figures are its EBA filings.</p>'}</div>`);
    }
    return out.join('');
  }

  // ── start ──────────────────────────────────────────────────────────────────────────────────────────────────────
  function renderAll() {
    if (!LIST.length) return;
    for (const f of [renderCapital, renderModels]) { try { f(); } catch (e) { console.error(e); } }
  }
  async function init() {
    if (!$('#mdCapital') && !$('#mdModels')) return;
    const okLoad = await load().catch((e) => { console.error(e); return false; });
    if (!okLoad) {
      for (const s of ['#mdCapital', '#mdModels']) { const el = $(s); if (el) el.innerHTML = '<div class="panel"><div class="empty">The capital data did not load</div></div>'; }
      resolveReady(); return;
    }
    renderAll();
    const pill = $('#pillBanks'); if (pill) pill.innerHTML = `<b>${LIST.filter((e) => e.irbEnt).length}</b>&nbsp;IRB entities`;
    resolveReady();
    document.dispatchEvent(new CustomEvent('bk:models'));
    BK.onScope(() => { ST.all = false; renderAll(); });
    let rt, rw = window.innerWidth;
    window.addEventListener('resize', () => { clearTimeout(rt); rt = setTimeout(() => { if (window.innerWidth !== rw) { rw = window.innerWidth; renderAll(); } }, 250); });
  }
  window.BankModels = { ready, profile, entity: entityOf, drawerId: (id) => { const e = entityOf(id); return e ? drawerId(e) : id; } };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init); else init();
})();
