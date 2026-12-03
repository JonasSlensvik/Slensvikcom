/* Tella · the engine (motor.js)
 *
 * Everything that is arithmetic, with no DOM: size and yarn tables, the needle chart, the top-down raglan
 * generator, the Norwegian pattern text, the Maskekontroll (pattern checker) and the calculators' maths.
 * Pages read it as window.TellaMotor; strikk/test/motor-test.js runs it in JavaScriptCore.
 *
 * The data model is the one a language model will later write into. A pattern is a list of steps; each
 * step has the text the knitter reads, the operations that text asks for (ops), and the stitch count the
 * text promises afterwards (claim). The Maskekontroll does not trust the claims: it knits the ops stitch
 * by stitch in a simulator, compares, and then checks the finished garment against the order
 * (bestillingen). The generator below is deterministic, but the checker treats its output exactly as it
 * would treat an AI draft.
 */
(function (root) {
'use strict';

// ─── tables ─────────────────────────────────────────────────────────────────────────────────────────────

// Body measurements in cm for unisex adult sizes, blended from the Craft Yarn Council's women's and men's
// charts and rounded. `neck` is the finished neck opening (garment), `armhole` the body's armhole depth,
// `length` the finished length from the neck edge to the hem, `sleeve` underarm to cuff edge.
const SIZES = {
  XS:    { chest: 80,  arm: 26,   wrist: 14.5, neck: 40, armhole: 17, length: 56, sleeve: 44 },
  S:     { chest: 88,  arm: 28,   wrist: 15,   neck: 42, armhole: 18, length: 58, sleeve: 45 },
  M:     { chest: 96,  arm: 30.5, wrist: 15.5, neck: 44, armhole: 19, length: 61, sleeve: 46 },
  L:     { chest: 104, arm: 33,   wrist: 16,   neck: 46, armhole: 20, length: 64, sleeve: 47 },
  XL:    { chest: 112, arm: 35.5, wrist: 16.5, neck: 48, armhole: 21, length: 66, sleeve: 48 },
  XXL:   { chest: 120, arm: 38,   wrist: 17,   neck: 50, armhole: 22, length: 68, sleeve: 48 },
  '3XL': { chest: 128, arm: 40.5, wrist: 17.5, neck: 52, armhole: 23, length: 70, sleeve: 49 },
};
const SIZE_ORDER = ['XS', 'S', 'M', 'L', 'XL', 'XXL', '3XL'];

// Ease in cm (finished minus body). A deeper yoke and a shorter sleeve go with the looser fits, because
// the underarm sits lower and further out.
const FITS = {
  tett:      { label: 'Tettsittende', chest: 4,  arm: 3,  cuff: 4, yoke: 0 },
  normal:    { label: 'Normal',       chest: 10, arm: 6,  cuff: 5, yoke: 1 },
  romslig:   { label: 'Romslig',      chest: 18, arm: 9,  cuff: 6, yoke: 2 },
  oversized: { label: 'Oversized',    chest: 28, arm: 12, cuff: 7, yoke: 3 },
};
const FIT_ORDER = ['tett', 'normal', 'romslig', 'oversized'];

// Yarn weights after the Craft Yarn Council categories; gauge is stockinette per 10 cm, m50 typical
// metres per 50 g.
const YARNS = {
  tynt:    { label: 'Tynt garn',    alias: 'fingering, sokkegarn', cyc: 1, st: 28, rd: 38, needle: 3,   rib: 2.5, m50: 200 },
  sport:   { label: 'Sportsgarn',   alias: 'sport, babygarn',      cyc: 2, st: 25, rd: 34, needle: 3.5, rib: 3,   m50: 150 },
  dk:      { label: 'Lett garn',    alias: 'DK',                   cyc: 3, st: 22, rd: 30, needle: 4,   rib: 3.5, m50: 115 },
  middels: { label: 'Middels tykt', alias: 'worsted, aran',        cyc: 4, st: 18, rd: 24, needle: 5,   rib: 4,   m50: 85 },
  tykt:    { label: 'Tykt garn',    alias: 'chunky',               cyc: 5, st: 14, rd: 19, needle: 6.5, rib: 5.5, m50: 60 },
};
const YARN_ORDER = ['tynt', 'sport', 'dk', 'middels', 'tykt'];

// The Craft Yarn Council's standard yarn weight system: stockinette stitches per 10 cm and needle range.
const CYC = [
  { cyc: 0, en: 'Lace',       no: 'Lace',                        st: [33, 40], needle: [1.5, 2.25],  m50: '300+' },
  { cyc: 1, en: 'Super fine', no: 'Tynt (fingering, sokkegarn)', st: [27, 32], needle: [2.25, 3.25], m50: '175–230' },
  { cyc: 2, en: 'Fine',       no: 'Sportsgarn, babygarn',        st: [23, 26], needle: [3.25, 3.75], m50: '130–175' },
  { cyc: 3, en: 'Light',      no: 'Lett (DK)',                   st: [21, 24], needle: [3.75, 4.5],  m50: '105–130' },
  { cyc: 4, en: 'Medium',     no: 'Middels (worsted, aran)',     st: [16, 20], needle: [4.5, 5.5],   m50: '75–105' },
  { cyc: 5, en: 'Bulky',      no: 'Tykt (chunky)',               st: [12, 15], needle: [5.5, 8],     m50: '45–75' },
  { cyc: 6, en: 'Super bulky', no: 'Ekstra tykt',                st: [7, 11],  needle: [8, 12.75],   m50: '20–45' },
  { cyc: 7, en: 'Jumbo',      no: 'Gigagarn',                    st: [0, 6],   needle: [12.75, 25],  m50: '<20' },
];

// Needle sizes: mm, US, old UK/Canadian. '' = no size in that system.
const NEEDLES = [
  [2, '0', '14'], [2.25, '1', '13'], [2.5, '1½', ''], [2.75, '2', '12'], [3, '2½', '11'], [3.25, '3', '10'],
  [3.5, '4', ''], [3.75, '5', '9'], [4, '6', '8'], [4.5, '7', '7'], [5, '8', '6'], [5.5, '9', '5'],
  [6, '10', '4'], [6.5, '10½', '3'], [7, '', '2'], [7.5, '', '1'], [8, '11', '0'], [9, '13', '00'],
  [10, '15', '000'], [12.75, '17', ''], [15, '19', ''], [19, '35', ''], [25, '50', ''],
];

// ─── small helpers ──────────────────────────────────────────────────────────────────────────────────────

const clamp = (x, lo, hi) => Math.min(hi, Math.max(lo, x));
const roundTo = (x, m) => Math.round(x / m) * m;
const floorTo = (x, m) => Math.floor(x / m) * m;
const gcd = (a, b) => (b ? gcd(b, a % b) : Math.abs(a));

// Norwegian number formatting: decimal comma, thin no-break space between thousands.
function num(x, dec) {
  if (x == null || !isFinite(x)) return '–';
  const d = dec == null ? (Math.abs(x - Math.round(x)) < 1e-9 ? 0 : 1) : dec;
  const s = Math.abs(x).toFixed(d).split('.');
  const int = s[0].replace(/\B(?=(\d{3})+(?!\d))/g, ' ');
  return (x < 0 ? '−' : '') + int + (s[1] ? ',' + s[1] : '');
}
const mm = x => num(x, Math.abs(x * 10 - Math.round(x * 10)) > 1e-9 ? 2 : (Number.isInteger(x) ? 0 : 1));

// Approximate yarn per stitch in cm, from the gauge: loop length after Munden's constants, loosened for
// hand knitting (checked against typical sweater yardage for fingering, DK, aran and chunky).
const loopCm = (st, rd) => 0.5 * (45 / st + 60 / rd);

// ─── the simulator ─────────────────────────────────────────────────────────────────────────────────────

const PART_NAMES = { bak: 'bakstykket', venstre: 'venstre erme', for: 'forstykket', hoyre: 'høyre erme', alle: 'alle' };

// Knits a list of ops. Pieces: 'kropp' (neck, yoke, body), 'ermeV' and 'ermeH' (sleeves). Each piece holds
// ordered segments with stitch counts, its state, and rows per phase. Errors are things a knitter cannot do.
function Machine() {
  this.pieces = {};
  this.active = null;
  this.knitted = 0;          // stitches worked, for the yarn estimate
  this.errors = [];          // {step, msg}
  this.ribChecks = [];       // {step, total, repeat}
  this.overflow = [];        // {step, phase, have, want}
  this.events = [];          // {step, kind, ...} for the global checks
  this.step = null;
}
Machine.prototype = {
  piece(name) { return this.pieces[name || this.active]; },
  total(name) {
    const p = this.piece(name);
    if (!p) return 0;
    let t = 0;
    for (const k in p.segs) t += p.segs[k];
    return t;
  },
  parts(name) {
    const p = this.piece(name);
    if (!p) return {};
    const g = p.segs, out = {};
    if ('bakA' in g) out.bak = g.bakA + g.bakB;
    for (const k in g) if (k !== 'bakA' && k !== 'bakB' && !k.startsWith('under')) out[k] = g[k];
    if ('underV' in g) { out.for = g.for + 0; out.under = g.underV + g.underH; }
    return out;
  },
  err(msg) { this.errors.push({ step: this.step, msg }); },
  rows(n, phase) {
    const p = this.piece();
    p.rows[phase] = (p.rows[phase] || 0) + n;
    this.knitted += this.total() * n;
  },
  run(op, phase) {
    const p = this.piece();
    switch (op.op) {
      case 'castOn': {
        this.pieces.kropp = { segs: { alle: op.n }, state: 'live', rows: {} };
        this.active = 'kropp';
        this.knitted += op.n;
        this.events.push({ step: this.step, kind: 'castOn', n: op.n });
        return;
      }
      case 'knit': {
        if (!p || p.state !== 'live') return this.err('Det er ingen masker på pinnen å strikke.');
        if (op.rib) this.ribChecks.push({ step: this.step, total: this.total(), repeat: op.rib });
        return this.rows(op.rounds, phase);
      }
      case 'knitTo': {
        if (!p || p.state !== 'live') return this.err('Det er ingen masker på pinnen å strikke.');
        const have = p.rows[phase] || 0;
        if (have > op.rows) this.overflow.push({ step: this.step, phase, have, want: op.rows });
        if (op.rows > have) this.rows(op.rows - have, phase);
        return;
      }
      case 'mark': {
        let sum = 0;
        for (const k in op.segs) sum += op.segs[k];
        if (sum !== this.total()) this.err(`Merkene deler ${sum} m, men det er ${this.total()} m på pinnen.`);
        p.segs = Object.assign({}, op.segs);
        this.rows(1, phase);
        return;
      }
      case 'shortRows': {
        const g = p.segs;
        const maxLeft = g.venstre + Math.floor(g.for / 2) - 1, maxRight = g.hoyre + Math.floor(g.for / 2) - 1;
        op.turns.forEach((o, i) => {
          if (o < 1 || o > maxLeft || o > maxRight) this.err(`Vendepinne ${i + 1} snur ${o} m forbi merket, men det er bare plass til ${Math.min(maxLeft, maxRight)}.`);
          if (i && o <= op.turns[i - 1]) this.err(`Vendepinne ${i + 1} snur ikke lenger ut enn den forrige.`);
        });
        p.backRows = (p.backRows || 0) + 2 * op.turns.length;
        // Each short row runs from turn to turn across the back.
        op.turns.forEach(o => { this.knitted += 2 * (g.bakA + g.bakB + 2 * o); });
        this.events.push({ step: this.step, kind: 'shortRows', turns: op.turns.slice() });
        return;
      }
      case 'inc': {
        for (let t = 0; t < op.times; t++) {
          for (const k in op.per) {
            if (!(k in p.segs)) { this.err(`Det finnes ikke noe «${k}» å øke i.`); return; }
            p.segs[k] += op.per[k];
          }
          this.rows(op.every, phase);
        }
        return;
      }
      case 'dec': {
        for (let t = 0; t < op.times; t++) {
          const k = Object.keys(p.segs)[0];
          if (p.segs[k] - op.per < 4) { this.err('Det blir for få masker igjen til å felle.'); return; }
          p.segs[k] -= op.per;
          this.rows(op.every, phase);
        }
        return;
      }
      case 'divide': {
        const g = p.segs;
        if (!('venstre' in g)) return this.err('Arbeidet er ikke delt med raglanmerker.');
        this.pieces.ermeV = { segs: { alle: g.venstre }, state: 'held', rows: {} };
        this.pieces.ermeH = { segs: { alle: g.hoyre }, state: 'held', rows: {} };
        this.events.push({ step: this.step, kind: 'divide', bak: g.bakA + g.bakB, bakA: g.bakA, bakB: g.bakB, for: g.for, venstre: g.venstre, hoyre: g.hoyre });
        p.segs = { bakA: g.bakA, underV: op.under, for: g.for, underH: op.under, bakB: g.bakB };
        this.knitted += this.total() + 2 * op.under;
        return;
      }
      case 'sleeve': {
        const name = op.side === 'H' ? 'ermeH' : 'ermeV';
        const s = this.pieces[name];
        if (!s || s.state !== 'held') return this.err('Ermemaskene ligger ikke klare på en hjelpetråd.');
        s.state = 'live';
        this.active = name;
        return;
      }
      case 'pickUp': {
        p.segs.alle += op.n;
        this.knitted += op.n;
        this.events.push({ step: this.step, kind: 'pickUp', piece: this.active, n: op.n, total: this.total() });
        return;
      }
      case 'bindOff': {
        this.knitted += this.total();
        this.events.push({ step: this.step, kind: 'bindOff', piece: this.active, total: this.total() });
        p.state = 'off';
        return;
      }
      default:
        this.err(`Ukjent instruksjon: ${op.op}`);
    }
  },
};

// ─── the generator: top-down raglan in the round ────────────────────────────────────────────────────

function resolve(input) {
  const i = Object.assign({}, input || {});
  const yarn = YARNS[i.yarn] || YARNS.dk;
  const fit = FITS[i.fit] || FITS.normal;
  const body = Object.assign({}, SIZES[i.size] || SIZES.M, i.body || {});
  const st = +i.st || yarn.st, rd = +i.rd || yarn.rd;
  const rib = i.rib === '1x1' ? '1x1' : '2x2';
  const s = {
    size: SIZES[i.size] ? i.size : 'egne mål', fit: FITS[i.fit] ? i.fit : 'normal', yarn: YARNS[i.yarn] ? i.yarn : 'dk',
    st, rd, rib, R: rib === '1x1' ? 2 : 4,
    needle: +i.needle || yarn.needle, ribNeedle: +i.ribNeedle || yarn.rib, m50: +i.m50 || yarn.m50,
    shortRows: i.shortRows !== false,
    neckH: i.neckH || 3, hemH: i.hemH || 5, cuffH: i.cuffH || 5,
    body,
    chest: body.chest + fit.chest + (+i.chestAdj || 0),
    arm: body.arm + fit.arm,
    cuff: body.wrist + fit.cuff,
    neck: body.neck,
    yoke: body.armhole + 2 + fit.yoke,
    length: body.length + (+i.lengthAdj || 0),
    sleeve: body.sleeve - fit.yoke - Math.max(0, (fit.chest - 10) / 6) + (+i.sleeveAdj || 0),
  };
  return s;
}

function partsText(c) {
  return `bakstykket ${c.bak}, ermene ${c.venstre} + ${c.hoyre}, forstykket ${c.for}`;
}

function raglan(input) {
  const s = resolve(input);
  const { st, rd, R } = s;
  const toSt = cm => cm * st / 10, toRd = cm => cm * rd / 10;
  const notes = [];
  const ribTxt = s.rib === '1x1' ? '1 r, 1 vr' : '2 r, 2 vr';
  const P = mm(s.needle), PV = mm(s.ribNeedle);

  // Stitch counts. Every count that is split in two or ribbed is kept even (or a multiple of 4), so all
  // the parities work out without fudge stitches: N and B multiples of 4, A and Sl even.
  let N = Math.max(8, roundTo(toSt(s.neck), 4));
  const A = Math.max(2, roundTo(toSt(clamp(s.chest * 0.05, 3, 8)), 2));
  const B = Math.max(roundTo(toSt(s.chest), 4), 4 * Math.ceil((N + 2 * A + 8) / 4));
  const Sl = Math.max(roundTo(toSt(s.arm), 2), A + 4);
  let Wst = roundTo(toSt(s.cuff), R);
  if (Wst > Sl) Wst = floorTo(Sl, R);
  const Fy = B / 2 - A, Sy = Sl - A;

  let s0 = Math.max(2, roundTo(N / 6, 2));
  let f0 = N / 2 - s0;
  while (Sy - s0 < 0 && s0 > 2) { s0 -= 2; f0 += 2; }
  while (Fy - f0 < 0 && N > 8) {
    N -= 4; f0 = N / 2 - s0;
    if (f0 < 2) { s0 -= 2; f0 += 2; }
  }
  if (N < roundTo(toSt(s.neck), 4)) notes.push(`Halsen ble ${num(N * 10 / st)} cm, litt smalere enn ${num(s.neck)} cm, så bolen går opp.`);
  const nb = (Fy - f0) / 2, ns = (Sy - s0) / 2;
  const both = Math.min(nb, ns), bodyOnly = nb - both, sleeveOnly = ns - both;

  // Short rows raise the back neck about 2 cm: pairs of turns past markers 1 and 4.
  let turns = null;
  if (s.shortRows) {
    const pairs = clamp(Math.round(toRd(2) / 2), 2, 4);
    const limit = s0 + f0 / 2 - 1;
    const o1 = Math.max(2, Math.round(s0 / 2));
    let step = Math.max(2, Math.round(s0 / 4));
    while (step > 1 && o1 + (pairs - 1) * step > limit) step--;
    turns = [];
    for (let i = 0; i < pairs; i++) turns.push(o1 + i * step);
  }

  // The yoke: increases every other round; if they don't fit in the yoke depth, the last ones move to
  // every round (body first, then sleeves, then both).
  const setup = 1 + (turns ? 1 : 0);
  let Ry = Math.round(toRd(s.yoke));
  const nInc = both + bodyOnly + sleeveOnly;
  let squeeze = Math.max(0, setup + 2 * nInc - Ry);
  if (squeeze > nInc) {
    Ry += squeeze - nInc;
    squeeze = nInc;
    notes.push(`Bærestykket ble ${num(Ry * 10 / rd)} cm, dypere enn ${num(s.yoke)} cm, for at alle økningene skal få plass.`);
  }
  const sqBody = Math.min(squeeze, bodyOnly);
  const sqSleeve = Math.min(squeeze - sqBody, sleeveOnly);
  const sqBoth = squeeze - sqBody - sqSleeve;

  // Lengths in rows.
  const neckRows = Math.max(2, Math.round(toRd(s.neckH)));
  const hemRows = Math.max(2, Math.round(toRd(s.hemH)));
  const cuffRows = Math.max(2, Math.round(toRd(s.cuffH)));
  const frontRows = Math.round(toRd(s.length - s.hemH));
  const bodyRows = Math.max(Math.round(toRd(4)), frontRows - Ry);
  if (frontRows - Ry < Math.round(toRd(4))) notes.push('Bolen ble lengre enn bestilt, så det blir minst 4 cm glattstrikk under ermene.');
  const Rs = Math.round(toRd(s.sleeve - s.cuffH));

  // Sleeve decreases: start after ~3 cm, end at least ~2 cm before the cuff, evenly spaced.
  let D = (Sl - Wst) / 2;
  let p0 = Math.round(toRd(3)), every = 0;
  if (D > 0) {
    every = Math.floor((Rs - p0 - Math.round(toRd(2))) / D);
    if (every < 2) { p0 = Math.round(toRd(1.5)); every = Math.floor((Rs - p0) / D); }
    if (every < 1) {
      const Dmax = Math.max(0, Rs - p0);
      notes.push(`Ermet er for kort til ${D} fellingsomganger; mansjetten blir ${num((Sl - 2 * Dmax) * 10 / st)} cm i stedet for ${num(Wst * 10 / st)} cm.`);
      D = Dmax; Wst = Sl - 2 * D; every = 1;
    }
  }

  // ── the text, with ops and claims ──
  const sections = [];
  const sec = (id, title) => { const x = { id, title, steps: [] }; sections.push(x); return x; };
  let n = 0;
  const step = (x, o) => { n += 1; x.steps.push(Object.assign({ id: 's' + n }, o)); };

  const c = { bak: f0, venstre: s0, for: f0, hoyre: s0 };
  const tot = () => c.bak + c.venstre + c.for + c.hoyre;

  const hals = sec('hals', 'Halskant');
  step(hals, {
    phase: 'hals',
    text: `Legg opp **${N} m** på rundpinne ${PV} mm (40 cm). Sett sammen til en ring uten å vri maskene, og sett et merke for omgangsstart (midt bak).`,
    ops: [{ op: 'castOn', n: N }], claim: { total: N },
  });
  step(hals, {
    phase: 'hals',
    text: `Strikk vrangbord (${ribTxt}) rundt i ${num(s.neckH)} cm (${neckRows} omg).`,
    ops: [{ op: 'knit', rounds: neckRows, rib: R }], claim: { total: N }, rounds: neckRows,
  });

  const bs = sec('baerestykke', 'Bærestykke');
  const half = f0 / 2;
  step(bs, {
    phase: 'baerestykke',
    text: `Bytt til rundpinne ${P} mm. Strikk 1 omg rett, og sett samtidig ut fire raglanmerker: strikk ${half} m (bakstykket), **merke 1**, ${s0} m (venstre erme), **merke 2**, ${f0} m (forstykket), **merke 3**, ${s0} m (høyre erme), **merke 4**, ${half} m (bakstykket).`,
    ops: [{ op: 'mark', segs: { bakA: half, venstre: s0, for: f0, hoyre: s0, bakB: half } }],
    claim: { total: N, parts: Object.assign({}, c) }, rounds: 1,
  });
  if (turns) {
    const lines = [];
    turns.forEach((o, i) => {
      const a = 2 * i + 1;
      lines.push(`Vp ${a} (retten): ${i ? 'Lag DM, strikk' : 'Strikk'} rett til ${o} m forbi merke 1. Vend.`);
      lines.push(`Vp ${a + 1} (vrangen): Lag DM, strikk vrang til ${o} m forbi merke 4. Vend.`);
    });
    step(bs, {
      phase: 'baerestykke',
      text: `Forhøyning bak, vendepinner (vp) med tyske vendemasker (DM). Strikk hver DM som én maske når du kommer til den.\n${lines.join('\n')}\nLag DM og strikk rett til omgangsstart. Strikk 1 omg rett rundt.`,
      ops: [{ op: 'shortRows', turns: turns.slice() }, { op: 'knit', rounds: 1 }],
      claim: { total: N, parts: Object.assign({}, c) }, rounds: 2 * turns.length + 1, backRows: 2 * turns.length,
    });
  }

  const incA = 'Økeomgang A (8 m økt): *Strikk til 1 m før merket, øk 1 m, strikk 2 m, øk 1 m*, gjenta fra * til * ved alle fire merkene, og strikk ut omgangen.';
  const incB = 'Økeomgang B (bare bolen, 4 m økt): Strikk til 1 m før merke 1, øk 1 m. Strikk til merke 2, strikk 1 m, øk 1 m. Strikk til 1 m før merke 3, øk 1 m. Strikk til merke 4, strikk 1 m, øk 1 m, og strikk ut omgangen.';
  const incC = 'Økeomgang C (bare ermene, 4 m økt): Strikk til merke 1, strikk 1 m, øk 1 m. Strikk til 1 m før merke 2, øk 1 m. Strikk til merke 3, strikk 1 m, øk 1 m. Strikk til 1 m før merke 4, øk 1 m, og strikk ut omgangen.';
  const phase = (kind, times, ev) => {
    if (times <= 0) return;
    const per = kind === 'A' ? { bakA: 1, venstre: 2, for: 2, hoyre: 2, bakB: 1 }
      : kind === 'B' ? { bakA: 1, for: 2, bakB: 1 } : { venstre: 2, hoyre: 2 };
    if (kind !== 'C') { c.bak += 2 * times; c.for += 2 * times; }
    if (kind !== 'B') { c.venstre += 2 * times; c.hoyre += 2 * times; }
    const def = kind === 'A' ? incA : kind === 'B' ? incB : incC;
    const how = ev === 2
      ? `Strikk økeomgang ${kind} og så 1 omg rett. Gjenta disse 2 omgangene til sammen ${times} ${times === 1 ? 'gang' : 'ganger'}`
      : `Strikk økeomgang ${kind} på hver omgang, til sammen ${times} ${times === 1 ? 'gang' : 'ganger'}`;
    const first = !bs.steps.some(x => x.defines && x.defines.indexOf(kind) >= 0);
    step(bs, {
      phase: 'baerestykke', defines: first ? [kind] : [],
      text: `${first ? def + '\n' : ''}${how} = **${tot()} m** (${partsText(c)}).`,
      ops: [{ op: 'inc', per, times, every: ev }],
      claim: { total: tot(), parts: Object.assign({}, c) }, rounds: times * ev,
    });
  };
  phase('A', both - sqBoth, 2);
  phase('A', sqBoth, 1);
  phase('C', sleeveOnly - sqSleeve, 2);
  phase('C', sqSleeve, 1);
  phase('B', bodyOnly - sqBody, 2);
  phase('B', sqBody, 1);
  const used = setup + 2 * nInc - squeeze;
  step(bs, {
    phase: 'baerestykke',
    text: used < Ry
      ? `Strikk rett rundt uten økninger til bærestykket måler ${num(Ry * 10 / rd)} cm midt foran, målt fra halskanten (${Ry - used} omg til).`
      : `Bærestykket måler nå ${num(Ry * 10 / rd)} cm midt foran, målt fra halskanten.`,
    ops: [{ op: 'knitTo', rows: Ry }], claim: { total: tot(), parts: Object.assign({}, c) }, rounds: Ry - used,
  });

  const del = sec('deling', 'Deling til bol og ermer');
  step(del, {
    phase: 'bol',
    text: `Strikk de ${c.bak / 2} m på bakstykket til merke 1. Sett de ${c.venstre} m på venstre erme på en hjelpetråd, og legg opp **${A} m** under ermet. Strikk de ${c.for} m på forstykket. Sett de ${c.hoyre} m på høyre erme på en hjelpetråd, og legg opp **${A} m** under ermet. Strikk de siste ${c.bak / 2} m på bakstykket = **${B} m** på bolen. Ta bort raglanmerkene, og sett et merke midt i hver gruppe med nye masker (sidene).`,
    ops: [{ op: 'divide', under: A }], claim: { total: B },
  });

  const bol = sec('bol', 'Bol');
  step(bol, {
    phase: 'bol',
    text: `Strikk glattstrikk rundt til bolen måler ${num(bodyRows * 10 / rd)} cm fra delingen (${bodyRows} omg), ${num(s.hemH)} cm kortere enn ønsket lengde.`,
    ops: [{ op: 'knitTo', rows: bodyRows }], claim: { total: B }, rounds: bodyRows,
  });
  step(bol, {
    phase: 'bol',
    text: `Bytt til rundpinne ${PV} mm, og strikk vrangbord (${ribTxt}) rundt i ${num(s.hemH)} cm (${hemRows} omg). Fell av i vrangbordstrikk, ikke for stramt.`,
    ops: [{ op: 'knit', rounds: hemRows, rib: R }, { op: 'bindOff' }], claim: { total: B, off: true }, rounds: hemRows,
  });

  const sleeveSteps = (side) => {
    const name = side === 'V' ? 'venstre' : 'høyre';
    const out = [];
    out.push({
      phase: 'erme',
      text: `Sett de ${Sy} m på ${name} erme på pinne ${P} mm (strømpepinner eller kort rundpinne). Begynn midt under ermet: strikk opp ${A / 2} m i de siste ${A / 2} oppleggsmaskene, strikk ermets ${Sy} m, og strikk opp ${A / 2} m i de første ${A / 2} oppleggsmaskene = **${Sl} m**. Sett et merke for omgangsstart midt under ermet.`,
      ops: [{ op: 'sleeve', side }, { op: 'pickUp', n: A }], claim: { total: Sl },
    });
    if (D > 0) {
      out.push({
        phase: 'erme',
        text: `Strikk glattstrikk rundt i ${num(p0 * 10 / rd)} cm (${p0} omg).`,
        ops: [{ op: 'knit', rounds: p0 }], claim: { total: Sl }, rounds: p0,
      });
      out.push({
        phase: 'erme',
        text: `Fellingsomgang: Strikk 1 m, 2 m vridd rett sammen, strikk til 3 m før merket, 2 m rett sammen, strikk 1 m = 2 m felt.\n${every === 1 ? 'Strikk fellingsomgangen på hver omgang' : `Strikk fellingsomgangen og så ${every - 1} omg glattstrikk. Gjenta disse ${every} omgangene`} til sammen ${D} ${D === 1 ? 'gang' : 'ganger'} = **${Wst} m**.`,
        ops: [{ op: 'dec', per: 2, times: D, every }], claim: { total: Wst }, rounds: D * every,
      });
    }
    out.push({
      phase: 'erme',
      text: `Strikk til ermet måler ${num(Rs * 10 / rd)} cm fra delingen (${Rs} omg), ${num(s.cuffH)} cm kortere enn ønsket lengde.`,
      ops: [{ op: 'knitTo', rows: Rs }], claim: { total: Wst }, rounds: Math.max(0, Rs - (D > 0 ? p0 + D * every : 0)),
    });
    out.push({
      phase: 'erme',
      text: `Bytt til pinne ${PV} mm, og strikk vrangbord (${ribTxt}) rundt i ${num(s.cuffH)} cm (${cuffRows} omg). Fell av i vrangbordstrikk.`,
      ops: [{ op: 'knit', rounds: cuffRows, rib: R }, { op: 'bindOff' }], claim: { total: Wst, off: true }, rounds: cuffRows,
    });
    return out;
  };
  const ev = sec('ermer', 'Ermer');
  sleeveSteps('V').forEach(x => step(ev, Object.assign(x, { sub: 'Venstre erme' })));
  sleeveSteps('H').forEach((x, i) => step(ev, Object.assign(x, { sub: 'Høyre erme', same: i > 0 })));

  const fin = sec('ferdig', 'Montering');
  step(fin, {
    phase: 'ferdig',
    text: 'Sy igjen eventuelle hull under ermene, og fest alle tråder. Vask plagget slik garnet anbefaler, og legg det flatt til tørk i riktige mål.',
    ops: [], claim: null,
  });

  // ── order, finished measurements, materials ──
  const order = {
    chest: s.chest, arm: s.arm, cuff: s.cuff, neck: s.neck, yoke: s.yoke, length: s.length, sleeve: s.sleeve,
    st, rd, R, neckMin: 40,
  };
  const pattern = {
    kind: 'raglan', spec: s, order, notes, sections,
    counts: { N, A, B, Sl, Wst, s0, f0, Fy, Sy, both, bodyOnly, sleeveOnly, squeeze, Ry, bodyRows, hemRows, neckRows, cuffRows, Rs, D, every, p0, turns },
  };
  pattern.finished = finishedOf(pattern);
  pattern.materials = materialsOf(pattern);
  return pattern;
}

function finishedOf(p) {
  const { st, rd } = p.order, k = p.counts;
  return {
    chest: k.B * 10 / st, arm: k.Sl * 10 / st, cuff: k.Wst * 10 / st, neck: k.N * 10 / st,
    yoke: k.Ry * 10 / rd, length: (k.Ry + k.bodyRows + k.hemRows) * 10 / rd, sleeve: (k.Rs + k.cuffRows) * 10 / rd,
    backRaise: k.turns ? 2 * k.turns.length * 10 / rd : 0, neckband: k.neckRows * 10 / rd,
  };
}

function materialsOf(p) {
  const s = p.spec;
  const m = new Machine();
  p.sections.forEach(sec => sec.steps.forEach(x => { m.step = x.id; x.ops.forEach(o => m.run(o, x.phase)); }));
  const metres = m.knitted * loopCm(s.st, s.rd) / 100;
  const buy = metres * 1.1;
  const skeins = Math.ceil(buy / s.m50);
  return {
    stitches: m.knitted, metres: Math.round(metres / 10) * 10, buy: Math.round(buy / 10) * 10, skeins, grams: skeins * 50,
    needles: [`Rundpinne ${mm(s.needle)} mm, 40 og 80 cm`, `Rundpinne ${mm(s.ribNeedle)} mm, 40 og 80 cm`, `Strømpepinner ${mm(s.ribNeedle)} og ${mm(s.needle)} mm (eller lang rundpinne til magic loop)`],
    notions: ['5 maskemarkører (én i en annen farge)', 'Hjelpetråd', 'Stoppenål'],
  };
}

// ─── the Maskekontroll ──────────────────────────────────────────────────────────────────────────────

const CHECKS = [
  ['trinn', 'Masketallet stemmer etter hvert trinn'],
  ['fordeling', 'Maskene fordeler seg riktig mellom merkene'],
  ['gyldig', 'Alle instruksjoner lar seg strikke'],
  ['baerestykke', 'Økningene får plass i bærestykket'],
  ['bryst', 'Brystvidden blir som bestilt'],
  ['overarm', 'Overarmen blir som bestilt'],
  ['symmetri', 'For- og bakstykket blir like brede'],
  ['ermer', 'Ermene blir like'],
  ['fellinger', 'Fellingene på ermet får plass'],
  ['vrangbord', 'Vrangbordene går opp'],
  ['hals', 'Halsåpningen går over hodet'],
  ['vendepinner', 'Vendepinnene snur innenfor arbeidet'],
  ['lengde', 'Bolen og ermene får riktig lengde'],
  ['avfelling', 'Alle masker er felt av til slutt'],
];

function maskekontroll(pattern) {
  const o = pattern.order;
  const m = new Machine();
  const issues = [];                       // {check, step, msg}
  const add = (check, step, msg) => issues.push({ check, step, msg });
  const stepIndex = {};
  pattern.sections.forEach((sec, si) => sec.steps.forEach((x, i) => { stepIndex[x.id] = `${si + 1}.${i + 1}`; }));

  // A wrong count is reported where it starts: later steps that carry the same error forward (the claim
  // is off by the same amount as before) are not reported again.
  const offset = {};
  pattern.sections.forEach(sec => sec.steps.forEach(x => {
    m.step = x.id;
    const before = m.errors.length;
    x.ops.forEach(op => m.run(op, x.phase));
    if (m.errors.length > before) return;
    if (!x.claim) return;
    const real = m.total();
    if (x.claim.total != null) {
      const off = x.claim.total - real, prev = offset[m.active] || 0;
      if (off && off !== prev) add('trinn', x.id, `Trinn ${stepIndex[x.id]} sier ${x.claim.total} m, men det blir ${real} m.`);
      offset[m.active] = off;
    }
    if (x.claim.parts) {
      const parts = m.parts();
      const wrong = Object.keys(x.claim.parts).filter(k => parts[k] !== x.claim.parts[k]);
      if (wrong.length) {
        add('fordeling', x.id, `Trinn ${stepIndex[x.id]}: ${wrong.map(k => `${PART_NAMES[k] || k} skal ha ${x.claim.parts[k]} m, men får ${parts[k]}`).join('; ')}.`);
      }
    }
  }));

  m.errors.forEach(e => add('gyldig', e.step, e.msg));

  // The yoke: depth reached against the order, and no "knit until" that was already passed.
  const kr = m.pieces.kropp;
  const yokeRows = kr ? kr.rows.baerestykke || 0 : 0;
  const yokeCm = yokeRows * 10 / o.rd;
  m.overflow.filter(x => x.phase === 'baerestykke').forEach(x =>
    add('baerestykke', x.step, `Økningene trenger ${x.have} omganger, men bærestykket skal bare ha ${x.want} (${num(x.want * 10 / o.rd)} cm).`));
  if (Math.abs(yokeCm - o.yoke) > 1.5) {
    add('baerestykke', null, `Bærestykket blir ${num(yokeCm)} cm dypt; bestillingen var ${num(o.yoke)} cm.`);
  }

  // Division: widths and symmetry.
  const div = m.events.find(e => e.kind === 'divide');
  if (div) {
    const bodySts = div.bak + div.for + 2 * (kr.segs.underV || 0);
    const chest = bodySts * 10 / o.st;
    if (Math.abs(chest - o.chest) > 2) add('bryst', div.step, `Bolen får ${bodySts} m = ${num(chest)} cm; bestillingen var ${num(o.chest)} cm.`);
    if (div.bak !== div.for) add('symmetri', div.step, `Bakstykket har ${div.bak} m og forstykket ${div.for} m ved delingen.`);
    if (div.bakA !== div.bakB) add('symmetri', div.step, `De to halvdelene av bakstykket har ${div.bakA} og ${div.bakB} m.`);
  } else {
    add('symmetri', null, 'Oppskriften deler aldri arbeidet til bol og ermer.');
  }

  // Sleeves: width at the top, equal sleeves, decreases that fit.
  const picks = m.events.filter(e => e.kind === 'pickUp');
  picks.forEach(pk => {
    const arm = pk.total * 10 / o.st;
    if (Math.abs(arm - o.arm) > 2) add('overarm', pk.step, `Ermet får ${pk.total} m = ${num(arm)} cm rundt overarmen; bestillingen var ${num(o.arm)} cm.`);
  });
  const V = m.pieces.ermeV, H = m.pieces.ermeH;
  if (V && H) {
    const pv = picks.find(e => e.piece === 'ermeV'), ph = picks.find(e => e.piece === 'ermeH');
    if (pv && ph && pv.total !== ph.total) add('ermer', ph.step, `Venstre erme starter med ${pv.total} m, høyre med ${ph.total} m.`);
    const ov = m.events.find(e => e.kind === 'bindOff' && e.piece === 'ermeV'), oh = m.events.find(e => e.kind === 'bindOff' && e.piece === 'ermeH');
    if (ov && oh && ov.total !== oh.total) add('ermer', oh.step, `Venstre mansjett får ${ov.total} m, høyre ${oh.total} m.`);
    const rv = V.rows.erme || 0, rh = H.rows.erme || 0;
    if (rv !== rh) add('ermer', null, `Venstre erme blir ${rv} omganger langt, høyre ${rh}.`);
  }
  m.overflow.filter(x => x.phase === 'erme').forEach(x =>
    add('fellinger', x.step, `Fellingene trenger ${x.have} omganger, men ermet skal bare ha ${x.want} før vrangborden.`));

  // Ribbing: every ribbed section divisible by the rib repeat.
  m.ribChecks.forEach(r => {
    if (r.total % r.repeat) add('vrangbord', r.step, `${r.total} m går ikke opp i vrangbord med ${r.repeat} m i rapporten.`);
  });

  // Neck opening.
  const cast = m.events.find(e => e.kind === 'castOn');
  if (cast) {
    const neckCm = cast.n * 10 / o.st;
    if (neckCm < o.neckMin) add('hals', cast.step, `Halsåpningen blir ${num(neckCm)} cm. Under ${o.neckMin} cm er det trangt å få den over hodet.`);
  }

  // Lengths: body and sleeves within 1.5 cm of the order.
  if (kr) {
    const lengthCm = ((kr.rows.baerestykke || 0) + (kr.rows.bol || 0)) * 10 / o.rd;
    if (Math.abs(lengthCm - o.length) > 1.5) add('lengde', null, `Plagget blir ${num(lengthCm)} cm langt; bestillingen var ${num(o.length)} cm.`);
  }
  [['ermeV', 'Venstre'], ['ermeH', 'Høyre']].forEach(([k, label]) => {
    const p = m.pieces[k];
    if (!p) return;
    const cm = (p.rows.erme || 0) * 10 / o.rd;
    if (Math.abs(cm - o.sleeve) > 1.5) add('lengde', null, `${label} erme blir ${num(cm)} cm langt; bestillingen var ${num(o.sleeve)} cm.`);
  });

  // Everything bound off.
  const live = Object.keys(m.pieces).filter(k => m.pieces[k].state !== 'off');
  if (live.length) add('avfelling', null, `Det står igjen masker på ${live.map(k => k === 'kropp' ? 'bolen' : k === 'ermeV' ? 'venstre erme' : 'høyre erme').join(' og ')}.`);
  if (!m.pieces.ermeV || !m.pieces.ermeH) add('avfelling', null, 'Oppskriften strikker ikke begge ermene.');

  const results = CHECKS.map(([id, label]) => {
    const mine = issues.filter(x => x.check === id);
    return { id, label, ok: mine.length === 0, issues: mine };
  });
  const shortRows = m.events.find(e => e.kind === 'shortRows');
  const vp = results.find(r => r.id === 'vendepinner');
  vp.note = shortRows ? `${shortRows.turns.length} par vendepinner` : 'Ingen vendepinner i denne oppskriften';
  const byStep = {};
  issues.forEach(x => { if (x.step) (byStep[x.step] = byStep[x.step] || []).push(x); });
  return {
    ok: issues.length === 0, passed: results.filter(r => r.ok).length, total: results.length,
    results, issues, byStep, stepIndex, knitted: m.knitted,
  };
}

// ─── a typical AI draft: the same pattern with the mistakes language models make ───────────────────
// Each mutation changes what the text says (and so what the knitter would do), not the checker. The
// Maskekontroll then has to find the mistakes on its own.

function aiDraft(pattern) {
  const p = JSON.parse(JSON.stringify(pattern));
  const k = p.counts;
  const all = [].concat.apply([], p.sections.map(s => s.steps));

  // 1. A running total that is two stitches off after the first increase phase.
  const incStep = all.find(x => x.ops[0] && x.ops[0].op === 'inc');
  if (incStep) {
    const wrong = incStep.claim.total - 2;
    incStep.text = incStep.text.replace(`**${incStep.claim.total} m**`, `**${wrong} m**`);
    incStep.claim.total = wrong;
  }
  // 2. The second sleeve picks up two stitches fewer under the arm.
  const pickH = all.find(x => x.sub === 'Høyre erme' && x.ops.some(op => op.op === 'pickUp'));
  if (pickH) {
    const a = k.A / 2, b = a - 2;
    pickH.ops = pickH.ops.map(op => op.op === 'pickUp' ? { op: 'pickUp', n: a + b } : op);
    pickH.text = pickH.text.replace(`strikk opp ${a} m i de første ${a} oppleggsmaskene`, `strikk opp ${b} m i de første oppleggsmaskene`);
  }
  // 3. Sleeve decreases spaced too far apart for the sleeve length.
  const decs = all.filter(x => x.ops[0] && x.ops[0].op === 'dec');
  if (decs.length && k.D > 1) {
    const ev2 = Math.floor((k.Rs - k.p0) / k.D) + 1;
    decs.forEach(x => {
      x.ops[0].every = ev2;
      x.text = x.text.replace(/og så \d+ omg glattstrikk\. Gjenta disse \d+ omgangene/, `og så ${ev2 - 1} omg glattstrikk. Gjenta disse ${ev2} omgangene`)
        .replace('Strikk fellingsomgangen på hver omgang', `Strikk fellingsomgangen og så ${ev2 - 1} omg glattstrikk. Gjenta disse ${ev2} omgangene`);
    });
  }
  // 4. The cuff decreased to a count that does not fit the rib (one decrease round too many).
  const decV = decs[0];
  if (decV) {
    const t = decV.ops[0].times + 1, end = k.Sl - 2 * t;
    if (end % p.order.R) {
      decV.ops[0].times = t;
      decV.text = decV.text.replace(/til sammen \d+ ganger = \*\*\d+ m\*\*/, `til sammen ${t} ganger = **${end} m**`);
      decV.claim.total = end;
      all.filter(x => x.sub === 'Venstre erme' && x !== decV && x.claim && x.claim.total === k.Wst && !x.ops.some(op => op.op === 'pickUp'))
        .forEach(x => { x.claim.total = end; });
    }
  }
  p.draft = true;
  return p;
}

// ─── the order reader (prototype) ──────────────────────────────────────────────────────────────────
// Until a language model reads the order, a few words and numbers are recognised here, and everything
// is shown back to the knitter as "this is what Tella understood".

function readOrder(text) {
  const t = ' ' + String(text || '').toLowerCase().replace(/[“”«»"]/g, ' ') + ' ';
  const spec = {}, understood = [], unsupported = [];
  const B = '(?:^|[^a-zæøå0-9])', E = '(?=$|[^a-zæøå0-9])';
  const has = re => new RegExp(B + re + E).test(t);

  const other = [['kofte', 'kofter'], ['cardigan', 'kofter'], ['jakke', 'jakker'], ['lue', 'luer'], ['votte', 'votter'], ['vott', 'votter'],
    ['sokk', 'sokker'], ['skjerf', 'skjerf'], ['vest', 'vester'], ['teppe', 'tepper'], ['sjal', 'sjal'], ['pannebånd', 'pannebånd']];
  other.forEach(([w, plural]) => { if (new RegExp(B + w).test(t) && unsupported.indexOf(plural) < 0) unsupported.push(plural); });
  if (has('genser|raglan|raglangenser|sweater|pullover')) understood.push('Raglangenser');

  const sz = t.match(new RegExp(B + '(?:str\\.?|størrelse|size)\\s*(xxs|xs|s|m|l|xl|xxl|2xl|3xl|xxxl)' + E))
    || t.match(new RegExp(B + '(xxs|xs|xl|xxl|2xl|3xl|xxxl)' + E))
    || t.match(new RegExp(B + '(small|medium|large)' + E));
  if (sz) {
    const map = { small: 'S', medium: 'M', large: 'L', '2xl': 'XXL', xxxl: '3XL', xxs: 'XS' };
    spec.size = map[sz[1]] || sz[1].toUpperCase();
    understood.push(`Str. ${spec.size}`);
  }
  const chest = t.match(/bryst(?:vidde|mål|omkrets)?\D{0,14}(\d{2,3})/) || t.match(/(\d{2,3})\s*cm\s*(?:i\s*)?bryst/);
  if (chest && +chest[1] >= 50 && +chest[1] <= 160) {
    const c = +chest[1];
    let best = SIZE_ORDER[0];
    SIZE_ORDER.forEach(k => { if (Math.abs(SIZES[k].chest - c) < Math.abs(SIZES[best].chest - c)) best = k; });
    spec.size = best;
    spec.chestAdj = c - SIZES[best].chest;
    understood.push(`Brystvidde ${c} cm`);
  }
  if (has('tettsittende|tett|slim|figursydd|smal|ettersittende')) { spec.fit = 'tett'; understood.push('Tettsittende'); }
  else if (has('oversized|overdimensjonert|ekstra vid|veldig romslig|stor og god')) { spec.fit = 'oversized'; understood.push('Oversized'); }
  else if (has('romslig|løs|løstsittende|vid|god plass|avslappet')) { spec.fit = 'romslig'; understood.push('Romslig'); }

  if (has('tynt|tynn|sokkegarn|fingering|merinoull tynn')) { spec.yarn = 'tynt'; understood.push('Tynt garn'); }
  else if (has('sportsgarn|sport|babygarn')) { spec.yarn = 'sport'; understood.push('Sportsgarn'); }
  else if (has('tykt|tykk|chunky|bulky|grovt')) { spec.yarn = 'tykt'; understood.push('Tykt garn'); }
  else if (has('aran|worsted|middels')) { spec.yarn = 'middels'; understood.push('Middels tykt garn'); }
  else if (has('dk|lett garn|lettgarn')) { spec.yarn = 'dk'; understood.push('Lett garn (DK)'); }

  const g = t.match(/(\d{2})\s*(?:m|masker)\s*(?:på|per|pr\.?|=)?\s*10\s*cm/);
  if (g && +g[1] >= 8 && +g[1] <= 40) { spec.st = +g[1]; understood.push(`${g[1]} m på 10 cm`); }
  const nd = t.match(/pinne\s*(?:nr\.?|nummer)?\s*(\d{1,2}(?:[.,]\d{1,2})?)/);
  if (nd) {
    const v = parseFloat(nd[1].replace(',', '.'));
    if (v >= 2 && v <= 12) { spec.needle = v; understood.push(`Pinne ${num(v)}`); }
  }
  if (/1\s*r(?:ett)?\s*,?\s*1\s*vr/.test(t) || has('1x1|1 x 1')) { spec.rib = '1x1'; understood.push('Vrangbord 1 r, 1 vr'); }
  else if (/2\s*r(?:ett)?\s*,?\s*2\s*vr/.test(t) || has('2x2|2 x 2')) { spec.rib = '2x2'; understood.push('Vrangbord 2 r, 2 vr'); }
  if (has('uten vendepinner|ingen vendepinner|uten forhøyning')) { spec.shortRows = false; understood.push('Uten vendepinner'); }
  if (has('kort|cropped|kortere')) { spec.lengthAdj = -6; understood.push('Kortere bol'); }
  else if (has('lang|lengre|tunika')) { spec.lengthAdj = 6; understood.push('Lengre bol'); }
  if (has('trekvart|3/4|tre kvart')) { spec.sleeveAdj = -12; understood.push('Trekvart ermer'); }
  return { spec, understood, unsupported };
}

// ─── calculators ──────────────────────────────────────────────────────────────────────────────────────

function gaugeFromSwatch(sts, widthCm, rows, heightCm) {
  return { st: sts / widthCm * 10, rd: rows && heightCm ? rows / heightCm * 10 : null };
}

// What a pattern's measurement becomes at your gauge, and a needle hint.
function compareGauge(patternSt, yourSt, widthCm) {
  const factor = patternSt / yourSt;
  const diff = yourSt - patternSt;
  let hint = 'Strikkefastheten stemmer. Bruk pinnen du strikket prøvelappen med.';
  if (Math.abs(diff) >= 0.5) {
    const step = Math.abs(diff) >= 2.5 ? '1 mm' : '½ mm';
    hint = diff > 0
      ? `Du strikker fastere enn oppskriften. Prøv en pinne ${step} tykkere.`
      : `Du strikker løsere enn oppskriften. Prøv en pinne ${step} tynnere.`;
  }
  return { factor, width: widthCm != null ? widthCm * factor : null, diff, hint };
}

function convertStitches(n, fromSt, toSt, multiple) {
  const exact = n * toSt / fromSt;
  const m = Math.max(1, multiple || 1);
  const rounded = Math.max(m, Math.round(exact / m) * m);
  return { exact, rounded, cm: n * 10 / fromSt };
}

// Spread k increases or decreases evenly over n stitches. Returns segment sizes (stitches knitted
// before each increase/decrease), Norwegian instructions and a check of the arithmetic.
function evenly(n, k, opts) {
  const o = Object.assign({ kind: 'inc', round: true }, opts || {});
  n = Math.floor(n); k = Math.floor(k);
  if (!(n > 0) || !(k > 0)) return { error: 'Skriv inn antall masker og hvor mange du vil øke eller felle.' };
  if (o.kind === 'dec' && k > n / 2) return { error: `Du kan felle høyst ${Math.floor(n / 2)} m på én omgang når du strikker 2 sammen.` };
  if (o.kind === 'inc' && k > n) return { error: `Det går ikke å øke mer enn én gang per maske (${n}).` };
  const act = o.kind === 'inc' ? 'øk 1 m' : 'strikk 2 m rett sammen';
  const segs = [];   // stitches consumed by each group (for dec: including the 2 knitted together)
  let edges = null;
  if (o.round) {
    // Bresenham: k groups of q or q+1 stitches, the bigger ones spread out.
    const q = Math.floor(n / k), r = n % k;
    for (let i = 0; i < k; i++) segs.push(q + (Math.floor((i + 1) * r / k) - Math.floor(i * r / k)));
  } else {
    // Flat: increases sit between groups, with half-sized groups at the edges.
    const gaps = o.kind === 'inc' ? k - 1 : k;
    const q = o.kind === 'inc' ? Math.floor(n / k) : Math.max(2, Math.floor(n / (k + 0.5)));
    for (let i = 0; i < gaps; i++) segs.push(q);
    const rest = n - q * gaps;
    edges = [Math.floor(rest / 2), rest - Math.floor(rest / 2)];
  }
  const plain = g => o.kind === 'inc' ? g : g - 2;
  // Text: find the shortest repeating block.
  const phrase = g => plain(g) ? `strikk ${plain(g)} m, ${act}` : act;
  let text;
  const per = (() => {
    for (let p = 1; p <= Math.min(4, segs.length); p++) {
      if (segs.length % p) continue;
      if (segs.every((v, i) => v === segs[i % p])) return p;
    }
    return 0;
  })();
  const cap = s => s.charAt(0).toUpperCase() + s.slice(1);
  if (o.round) {
    if (per) {
      const block = segs.slice(0, per).map(phrase).join(', ');
      const reps = segs.length / per;
      text = reps === 1 ? cap(block) + '.' : `*${cap(block)}*, gjenta fra * til * ${reps} ganger.`;
    } else {
      const big = segs.filter(v => v === Math.max.apply(null, segs)).length, small = segs.length - big;
      const hi = Math.max.apply(null, segs), lo = Math.min.apply(null, segs);
      const times = x => `${x} ${x === 1 ? 'gang' : 'ganger'}`;
      text = `*${cap(phrase(hi))}*, gjenta ${times(big)}. *${cap(phrase(lo))}*, gjenta ${times(small)}.`;
    }
  } else if (o.kind === 'inc') {
    const q = segs[0];
    text = `Strikk ${edges[0]} m, ${act}, ` + (segs.length ? `*strikk ${q} m, ${act}*, gjenta ${segs.length} ${segs.length === 1 ? 'gang' : 'ganger'}, ` : '') + `strikk ${edges[1]} m.`;
  } else {
    const q = segs[0];
    const e = (v, tail) => v ? `strikk ${v} m${tail}` : '';
    text = cap([e(edges[0], ''), `*${phrase(q)}*, gjenta ${segs.length} ${segs.length === 1 ? 'gang' : 'ganger'}`, e(edges[1], '')].filter(Boolean).join(', ')) + '.';
  }
  // Check by counting.
  let worked = 0, after = 0;
  segs.forEach(g => { worked += g; after += o.kind === 'inc' ? g + 1 : g - 1; });
  if (edges) { worked += edges[0] + edges[1]; after += edges[0] + edges[1] + (o.kind === 'inc' ? 1 : 0); }
  const target = o.kind === 'inc' ? n + k : n - k;
  return { segs, edges, text, worked, after, target, ok: worked === n && after === target };
}

function needleRow(mmVal) {
  let best = NEEDLES[0];
  NEEDLES.forEach(r => { if (Math.abs(r[0] - mmVal) < Math.abs(best[0] - mmVal)) best = r; });
  return { mm: best[0], us: best[1], uk: best[2] };
}

function cycFor(stPer10) {
  return CYC.find(c => stPer10 >= c.st[0] && stPer10 <= c.st[1]) || (stPer10 > 40 ? CYC[0] : CYC[CYC.length - 1]);
}

function substitute(patternSkeins, patternMPerSkein, yourMPerSkein, yourGramsPerSkein) {
  const metres = patternSkeins * patternMPerSkein;
  const skeins = Math.ceil(metres / yourMPerSkein - 1e-9);
  return { metres, skeins, grams: yourGramsPerSkein ? skeins * yourGramsPerSkein : null, spare: skeins * yourMPerSkein - metres };
}

root.TellaMotor = {
  SIZES, SIZE_ORDER, FITS, FIT_ORDER, YARNS, YARN_ORDER, CYC, NEEDLES, CHECKS,
  resolve, raglan, maskekontroll, aiDraft, readOrder, Machine,
  gaugeFromSwatch, compareGauge, convertStitches, evenly, needleRow, cycFor, substitute,
  num, mm, loopCm,
};
})(typeof window !== 'undefined' ? window : this);
