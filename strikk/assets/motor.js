/* Tella · the engine (motor.js)
 *
 * Everything that is arithmetic, with no DOM: size and yarn tables, the needle chart, the generators (a top-down
 * raglan sweater and, since 2026-12-04, a hat knitted from the brim up and a pair of mittens), the Norwegian pattern
 * text, the Maskekontroll (pattern checker) and the calculators' maths. build(input) picks the garment.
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

// Hats: head circumference, height (brim edge to crown, as worn) and brim depth in cm, after the Craft Yarn
// Council's head and hat sizes.
const HAT_SIZES = {
  baby: { label: 'Baby', age: '6–18 mnd', head: 45, height: 16, brim: 3.5 },
  barn: { label: 'Barn', age: '2–6 år', head: 50, height: 18, brim: 4 },
  S:    { label: 'S', age: 'ungdom', head: 54, height: 20, brim: 4.5 },
  M:    { label: 'M', age: 'voksen', head: 56, height: 21, brim: 5 },
  L:    { label: 'L', age: 'voksen', head: 58, height: 22, brim: 5 },
  XL:   { label: 'XL', age: 'stor voksen', head: 60, height: 23, brim: 5 },
};
const HAT_SIZE_ORDER = ['baby', 'barn', 'S', 'M', 'L', 'XL'];
// A hat is knitted smaller than the head so it stays on (ease as a share of the head); a slouchy one is longer.
const HAT_FITS = {
  tett:    { label: 'Tettsittende', ease: -0.12, height: -1 },
  normal:  { label: 'Normal', ease: -0.08, height: 0 },
  romslig: { label: 'Romslig', ease: -0.02, height: 4 },
};
const HAT_FIT_ORDER = ['tett', 'normal', 'romslig'];

// Mittens: hand circumference (round the knuckles, without the thumb), hand length (wrist to the tip of the middle
// finger), thumb length and cuff depth in cm, after the Craft Yarn Council's hand sizes.
const MITT_SIZES = {
  barn2: { label: '2–4 år', age: 'barn', hand: 14, length: 12, thumb: 3.5, cuff: 4 },
  barn6: { label: '4–8 år', age: 'barn', hand: 16, length: 14, thumb: 4.5, cuff: 5 },
  S:     { label: 'S', age: 'dame, 8–12 år', hand: 17.5, length: 16.5, thumb: 5.5, cuff: 6 },
  M:     { label: 'M', age: 'dame, liten herre', hand: 19, length: 18, thumb: 6, cuff: 7 },
  L:     { label: 'L', age: 'herre', hand: 21, length: 19.5, thumb: 6.5, cuff: 7 },
  XL:    { label: 'XL', age: 'stor herre', hand: 23, length: 21, thumb: 7, cuff: 7 },
};
const MITT_SIZE_ORDER = ['barn2', 'barn6', 'S', 'M', 'L', 'XL'];
// Ease in cm round the hand: unlike a hat, a mitten is knitted a little wider than the hand.
const MITT_FITS = {
  tett:    { label: 'Tettsittende', ease: 0.5 },
  normal:  { label: 'Normal', ease: 1.5 },
  romslig: { label: 'Romslig', ease: 3 },
};
const MITT_FIT_ORDER = ['tett', 'normal', 'romslig'];

// Socks: foot circumference (round the ball of the foot), foot length (heel to the tip of the big toe), leg length
// (from the cast-on edge to the top of the heel flap) and cuff depth in cm, after the Craft Yarn Council's sock sizes
// and Norwegian shoe sizes.
const SOCK_SIZES = {
  barn2: { label: '2–4 år', age: 'barn, sko 24–27', foot: 15, length: 15.5, leg: 9, cuff: 3 },
  barn6: { label: '5–8 år', age: 'barn, sko 28–32', foot: 17, length: 18.5, leg: 11, cuff: 3 },
  S:     { label: 'S', age: 'sko 35–37', foot: 20, length: 23, leg: 14, cuff: 4 },
  M:     { label: 'M', age: 'sko 38–40', foot: 21.5, length: 25, leg: 15, cuff: 5 },
  L:     { label: 'L', age: 'sko 41–43', foot: 23, length: 27, leg: 16, cuff: 5 },
  XL:    { label: 'XL', age: 'sko 44–46', foot: 24.5, length: 29, leg: 17, cuff: 5 },
};
const SOCK_SIZE_ORDER = ['barn2', 'barn6', 'S', 'M', 'L', 'XL'];
// A sock is knitted smaller than the foot so it sits without wrinkles (ease as a share of the foot).
const SOCK_FITS = {
  tett:    { label: 'Tettsittende', ease: -0.12 },
  normal:  { label: 'Normal', ease: -0.08 },
  romslig: { label: 'Romslig', ease: -0.03 },
};
const SOCK_FIT_ORDER = ['tett', 'normal', 'romslig'];
const SOCK_YARNS = ['tynt', 'sport', 'dk', 'middels'];      // chunky socks don't fit in shoes

// ─── small helpers ──────────────────────────────────────────────────────────────────────────────────────

const clamp = (x, lo, hi) => Math.min(hi, Math.max(lo, x));
const roundTo = (x, m) => Math.round(x / m) * m;
const floorTo = (x, m) => Math.floor(x / m) * m;
const gcd = (a, b) => (b ? gcd(b, a % b) : Math.abs(a));
const lcm = (a, b) => a / gcd(a, b) * b;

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
  this.bands = [];           // colourwork bands: {step, piece, chart, phase}
  this.bandErrors = [];      // {step, msg}
  this.colorSts = {};        // stitches worked per contrast colour (key → count); the rest is the main colour
  this.floatSts = {};        // stitches spanned by each colour's floats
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
        const name = op.piece || 'kropp';
        this.pieces[name] = { segs: { alle: op.n }, state: 'live', rows: {} };
        this.active = name;
        this.knitted += op.n;
        this.events.push({ step: this.step, kind: 'castOn', n: op.n, piece: name });
        return;
      }
      case 'waste': {
        // A mitten's thumb opening: op.n stitches knitted with waste yarn from stitch op.at, then again with the yarn.
        if (!p || p.state !== 'live') return this.err('Det er ingen masker på pinnen å strikke.');
        const n = this.total();
        if (op.at < 0 || op.at + op.n > n) this.err(`Tommelåpningen går fra maske ${op.at + 1} til ${op.at + op.n}, men omgangen har bare ${n} m.`);
        this.pieces[op.piece] = { segs: { alle: 0 }, state: 'held', rows: {} };
        this.events.push({ step: this.step, kind: 'waste', piece: this.active, thumb: op.piece, at: op.at, n: op.n, total: n });
        return this.rows(1, phase);
      }
      case 'thumb': {
        const t = this.pieces[op.piece];
        if (!t || t.state !== 'held') return this.err('Det er ingen tommelåpning å strikke tommelen fra.');
        t.state = 'live';
        this.active = op.piece;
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
        const before = this.total();
        for (let t = 0; t < op.times; t++) {
          const k = Object.keys(p.segs)[0];
          if (p.segs[k] - op.per < 4) { this.err('Det blir for få masker igjen til å felle.'); return; }
          p.segs[k] -= op.per;
          this.rows(op.every, phase);
        }
        this.events.push({ step: this.step, kind: 'dec', piece: this.active, per: op.per, times: op.times, every: op.every, crown: op.crown || null, sides: !!op.sides, gusset: !!op.gusset, phase, before, after: this.total() });
        return;
      }
      case 'heelFlap': {
        // A sock's heel flap: op.sts stitches worked back and forth for op.rows rows; the rest (the instep) waits.
        if (!p || p.state !== 'live') return this.err('Det er ingen masker på pinnen å strikke hælen over.');
        const n = this.total();
        if (op.sts > n || op.sts < 8) return this.err(`Hælklaffen skal ha ${op.sts} m, men omgangen har ${n} m.`);
        p.instep = n - op.sts;
        p.segs = { alle: op.sts };
        this.events.push({ step: this.step, kind: 'heelFlap', piece: this.active, sts: op.sts, rows: op.rows, total: n });
        return this.rows(op.rows, phase);
      }
      case 'heelTurn': {
        // The heel turned with short rows, knitted stitch by stitch: row 1 knits op.past stitches past the middle, a
        // decrease and 1 more; row 2 purls back as far past the middle, a decrease and 1. Every later row works to the
        // gap, closes it with a decrease and knits 1 more (left out when no stitch is left), until the sides are used up.
        if (!p || p.state !== 'live' || p.instep == null) return this.err('Det er ingen hælklaff å felle hælen på.');
        const H = this.total(), a = op.past;
        if (H % 2) return this.err(`Hælklaffen har ${H} m; hælfellingen trenger et partall.`);
        let L = H / 2 - a - 3, R = L, sts = H - 2, rows = 2;
        if (L < 0) return this.err(`Hælfellingen går ${a} m forbi midten, men hælklaffen har bare ${H} m.`);
        this.knitted += (H / 2 + a + 3) + (2 * a + 5);
        let width = 2 * a + 4;
        while (L > 0 || R > 0) {
          [L, R].forEach((side, j) => {
            if (side <= 0) return;
            const use = Math.min(2, side);
            if (j === 0) L -= use; else R -= use;
            sts -= 1; rows += 1; width += use - 1; this.knitted += width + 1;
          });
        }
        p.segs = { alle: sts };
        p.turnRows = (p.turnRows || 0) + rows;
        this.events.push({ step: this.step, kind: 'heelTurn', piece: this.active, before: H, after: sts, rows, past: a });
        return;
      }
      case 'gusset': {
        // Pick up op.pick stitches along each side of the heel flap and bring the instep back: the round again.
        if (!p || p.state !== 'live' || p.instep == null) return this.err('Det er ingen vristmasker som venter.');
        const heel = this.total(), flap = this.events.filter(e => e.kind === 'heelFlap' && e.piece === this.active).pop();
        p.segs = { alle: heel + 2 * op.pick + p.instep };
        this.knitted += 2 * op.pick;
        this.events.push({ step: this.step, kind: 'gusset', piece: this.active, heel, pick: op.pick, instep: p.instep, flapRows: flap ? flap.rows : 0, leg: flap ? flap.total : 0, total: this.total() });
        p.instep = null;
        return;
      }
      case 'gather': {
        if (!p || p.state !== 'live') return this.err('Det er ingen masker på pinnen å trekke sammen.');
        this.events.push({ step: this.step, kind: 'gather', piece: this.active, total: this.total() });
        p.state = 'off';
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
      case 'colorwork': {
        if (!p || p.state !== 'live') return this.err('Det er ingen masker på pinnen å strikke.');
        const n = this.total();
        const bad = op.chart.findIndex(r => r.length !== n);
        if (bad >= 0) this.bandErrors.push({ step: this.step, msg: `Mønsterraden har ${op.chart[bad].length} m, men det er ${n} m på pinnen.` });
        this.bands.push({ step: this.step, piece: this.active, chart: op.chart, phase });
        op.chart.forEach(row => {
          const cnt = {};
          for (const ch of row) cnt[ch] = (cnt[ch] || 0) + 1;
          const keys = Object.keys(cnt);
          keys.forEach(k => {
            if (k !== '.') this.colorSts[k] = (this.colorSts[k] || 0) + cnt[k];
            if (keys.length > 1) this.floatSts[k] = (this.floatSts[k] || 0) + (row.length - cnt[k]);
          });
        });
        return this.rows(op.chart.length, phase);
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

// ─── colourwork: the knitting alphabet, the band, floats ──────────────────────────────────────────────

// Letters 7 rounds tall, mostly 5 stitches wide, drawn for stranded knitting ('#' = letter colour). In the band the
// name panel replaces the border on the 7 letter rounds only, edged by a two-stitch zigzag in the name colour each side
// (one stitch per round, so the name colour never floats far at the panel's edges, and the edge doesn't read as an «I»);
// the border runs on above and below the name.
const FONT = {
  A: ['.###.', '#...#', '#...#', '#####', '#...#', '#...#', '#...#'],
  B: ['####.', '#...#', '#...#', '####.', '#...#', '#...#', '####.'],
  C: ['.###.', '#...#', '#....', '#....', '#....', '#...#', '.###.'],
  D: ['####.', '#...#', '#...#', '#...#', '#...#', '#...#', '####.'],
  E: ['#####', '#....', '#....', '####.', '#....', '#....', '#####'],
  F: ['#####', '#....', '#....', '####.', '#....', '#....', '#....'],
  G: ['.###.', '#...#', '#....', '#.###', '#...#', '#...#', '.###.'],
  H: ['#...#', '#...#', '#...#', '#####', '#...#', '#...#', '#...#'],
  I: ['###', '.#.', '.#.', '.#.', '.#.', '.#.', '###'],
  J: ['..###', '...#.', '...#.', '...#.', '#..#.', '#..#.', '.##..'],
  K: ['#...#', '#..#.', '#.#..', '##...', '#.#..', '#..#.', '#...#'],
  L: ['#....', '#....', '#....', '#....', '#....', '#....', '#####'],
  M: ['#...#', '##.##', '#.#.#', '#.#.#', '#...#', '#...#', '#...#'],
  N: ['#...#', '##..#', '##..#', '#.#.#', '#..##', '#..##', '#...#'],
  O: ['.###.', '#...#', '#...#', '#...#', '#...#', '#...#', '.###.'],
  P: ['####.', '#...#', '#...#', '####.', '#....', '#....', '#....'],
  Q: ['.###.', '#...#', '#...#', '#...#', '#.#.#', '#..#.', '.##.#'],
  R: ['####.', '#...#', '#...#', '####.', '#.#..', '#..#.', '#...#'],
  S: ['.####', '#....', '#....', '.###.', '....#', '....#', '####.'],
  T: ['#####', '..#..', '..#..', '..#..', '..#..', '..#..', '..#..'],
  U: ['#...#', '#...#', '#...#', '#...#', '#...#', '#...#', '.###.'],
  V: ['#...#', '#...#', '#...#', '#...#', '.#.#.', '.#.#.', '..#..'],
  W: ['#...#', '#...#', '#...#', '#.#.#', '#.#.#', '##.##', '#...#'],
  X: ['#...#', '#...#', '.#.#.', '..#..', '.#.#.', '#...#', '#...#'],
  Y: ['#...#', '#...#', '.#.#.', '..#..', '..#..', '..#..', '..#..'],
  Z: ['#####', '....#', '...#.', '..#..', '.#...', '#....', '#####'],
  'Æ': ['.#####', '#..#..', '#..#..', '######', '#..#..', '#..#..', '#..###'],
  'Ø': ['.###.', '#..##', '#.#.#', '#.#.#', '#.#.#', '##..#', '.###.'],
  'Å': ['..#..', '.#.#.', '.###.', '#...#', '#####', '#...#', '#...#'],
  ' ': ['...', '...', '...', '...', '...', '...', '...'],
  '-': ['...', '...', '...', '###', '...', '...', '...'],
};
const FONT_H = 7;

// The name as a chart in display order (as read on the garment), '#' = letter.
function nameChart(text) {
  const chars = Array.from(String(text || '').toUpperCase());
  const missing = chars.filter(ch => !FONT[ch]);
  const glyphs = chars.filter(ch => FONT[ch]).map(ch => FONT[ch]);
  const rows = [];
  for (let r = 0; r < FONT_H; r++) rows.push(glyphs.map(g => g[r]).join('.'));
  return { rows, w: rows[0] ? rows[0].length : 0, h: FONT_H, missing: Array.from(new Set(missing)) };
}

const NAME_PAD = 2;   // background stitches each side of the name panel

// cw (from fromSpec): { motif: rows in display order ('.' = main colour), palette: {key: {name, hex}}, main,
// name: {text, color, technique} | null, sleeves }. Adds the band height and the vertical layout.
function prepColorwork(c) {
  const cw = Object.assign({ sleeves: true, gapCm: 2 }, c);
  cw.w = cw.motif[0].length;
  cw.h = cw.motif.length;
  cw.nameChart = cw.name ? nameChart(cw.name.text) : null;
  cw.H = Math.max(cw.h, cw.nameChart ? FONT_H + 2 : 0);
  cw.mTop = Math.floor((cw.H - cw.h) / 2);
  cw.nTop = Math.floor((cw.H - FONT_H) / 2);
  cw.c = Math.floor((cw.w - 1) / 2);
  return cw;
}

// One band round the piece, rows in knitting order (each new stitch sits to the left of the last as seen from
// outside, so display columns run backwards). The border is centred on the back and on the front (body) or on top
// of the arm (sleeve), and the partial repeats meet at one-stitch side seams (body: each side; sleeve: under the
// arm). A seam stitch is knitted in the round's pattern colour, which hides the jog and keeps floats short.
function composeBand(cw, n, where) {
  const w = cw.w, mod = (a, b) => ((a % b) + b) % b;
  const seams = where === 'body' ? [n / 4, 3 * n / 4] : [0];
  const centreOf = i => where === 'body' ? (i > n / 4 && i < 3 * n / 4 ? n / 2 : (i >= 3 * n / 4 ? n : 0)) : n / 2;
  let panel = null;
  if (where === 'body' && cw.nameChart) {
    const framed = cw.name.technique !== 'maskesting';
    const P = cw.nameChart.w + 2 * NAME_PAD + (framed ? 4 : 0);
    const start = n / 2 - Math.floor(P / 2);
    panel = { start, P, framed };
  }
  const rows = [];
  for (let r = 0; r < cw.H; r++) {
    let row = '';
    const mr = r - cw.mTop;
    const inMotif = mr >= 0 && mr < cw.h;
    const accent = inMotif ? (cw.motif[mr].replace(/\./g, '')[0] || '.') : '.';
    for (let i = 0; i < n; i++) {
      if (panel && r >= cw.nTop && r < cw.nTop + FONT_H && i >= panel.start && i < panel.start + panel.P) {
        const xp = panel.start + panel.P - 1 - i;                     // display column in the panel, 0 = left
        const x = xp - NAME_PAD - (panel.framed ? 2 : 0), nr = r - cw.nTop;
        let ch = '.';
        if (panel.framed && (xp < 2 || xp >= panel.P - 2)) {
          const outer = xp === 0 || xp === panel.P - 1;
          if (outer === (nr % 2 === 0)) ch = cw.name.color;               // the zigzag edge
        } else if (panel.framed && x >= 0 && x < cw.nameChart.w && cw.nameChart.rows[nr][x] === '#') ch = cw.name.color;
        row += ch;
        continue;
      }
      if (!inMotif) { row += '.'; continue; }
      if (seams.indexOf(i) >= 0) { row += accent; continue; }
      row += cw.motif[mr][mod(cw.c - (i - centreOf(i)), w)];
    }
    rows.push(row);
  }
  // Where the knitter starts the chart: at the round start (body: centre back) and right after each seam stitch.
  const rute = i => w - mod(cw.c - (i - centreOf(i)), w);
  return { rows, panel, seams, startRute: where === 'body' ? rute(0) : rute(1), afterSeamRute: where === 'body' ? rute(n / 4 + 1) : rute(1) };
}

// Longest float of each colour in each round (cyclic: knitted in the round). Returns the worst per row.
function floats(row) {
  const pos = {};
  for (let i = 0; i < row.length; i++) (pos[row[i]] = pos[row[i]] || []).push(i);
  const keys = Object.keys(pos);
  if (keys.length < 2) return { colors: keys.length, worst: 0, key: null };
  let worst = 0, key = null;
  keys.forEach(k => {
    const p = pos[k];
    for (let j = 0; j < p.length; j++) {
      const gap = (j + 1 < p.length ? p[j + 1] : p[0] + row.length) - p[j] - 1;
      if (gap > worst) { worst = gap; key = k; }
    }
  });
  return { colors: keys.length, worst, key };
}

// The design spec an AI (or a person) writes → the generator's input, with everything that can't be built listed.
function fromSpec(spec) {
  const issues = [];
  const x = spec || {};
  const pick = (v, ok, label) => { if (!ok.includes(v)) issues.push(`Ukjent ${label} «${v}». Lov: ${ok.join(', ')}.`); return v; };
  const hat = x.garment === 'lue', mitt = x.garment === 'votter', sock = x.garment === 'sokker';
  if (x.garment != null && x.garment !== 'genser' && !hat && !mitt && !sock) issues.push(`Ukjent plagg «${x.garment}». Lov: genser, lue, votter, sokker.`);
  if (hat) { pick(x.size, HAT_SIZE_ORDER, 'luestørrelse'); pick(x.fit, HAT_FIT_ORDER, 'passform for lue'); }
  else if (mitt) { pick(x.size, MITT_SIZE_ORDER, 'vottestørrelse'); pick(x.fit, MITT_FIT_ORDER, 'passform for votter'); }
  else if (sock) { pick(x.size, SOCK_SIZE_ORDER, 'sokkestørrelse'); pick(x.fit, SOCK_FIT_ORDER, 'passform for sokker'); }
  else { pick(x.size, SIZE_ORDER, 'størrelse'); pick(x.fit, FIT_ORDER, 'passform'); }
  pick(x.yarn, YARN_ORDER, 'garntype');
  if (sock && x.yarn === 'tykt') issues.push('Sokker strikkes ikke i tykt garn (chunky): de blir for tykke til sko. Lov: tynt, sport, dk, middels.');
  pick(x.rib, ['2x2', '1x1'], 'vrangbord');
  ['chest_adj_cm', 'length_adj_cm', 'sleeve_adj_cm'].forEach(k => {
    if (!hat && !mitt && !sock && x[k] != null && (!isFinite(x[k]) || Math.abs(x[k]) > 20)) issues.push(`${k} = ${x[k]} er utenfor ±20 cm.`);
  });
  ['hand_adj_cm', 'length_adj_cm'].forEach(k => {
    if (mitt && x[k] != null && (!isFinite(x[k]) || Math.abs(x[k]) > 5)) issues.push(`${k} = ${x[k]} er utenfor ±5 cm for votter.`);
  });
  ['foot_adj_cm', 'length_adj_cm'].forEach(k => {
    if (sock && x[k] != null && (!isFinite(x[k]) || Math.abs(x[k]) > 5)) issues.push(`${k} = ${x[k]} er utenfor ±5 cm for sokker.`);
  });
  if (sock && x.leg_adj_cm != null && (!isFinite(x.leg_adj_cm) || Math.abs(x.leg_adj_cm) > 10)) issues.push(`leg_adj_cm = ${x.leg_adj_cm} er utenfor ±10 cm.`);
  if (mitt && x.cuff != null && x.cuff !== 'kort' && x.cuff !== 'lang') issues.push(`Ukjent mansjett «${x.cuff}». Lov: kort, lang.`);
  ['head_adj_cm', 'height_adj_cm'].forEach(k => {
    if (hat && x[k] != null && (!isFinite(x[k]) || Math.abs(x[k]) > 10)) issues.push(`${k} = ${x[k]} er utenfor ±10 cm.`);
  });
  if (hat && x.brim != null && x.brim !== 'enkel' && x.brim !== 'brett') issues.push(`Ukjent bremm «${x.brim}». Lov: enkel, brett.`);
  const palette = {};
  (x.palette || []).forEach(c => {
    if (!/^[a-z]$/.test(c.key || '')) issues.push(`Fargenøkkelen «${c.key}» må være én liten bokstav a–z.`);
    else if (palette[c.key]) issues.push(`Fargenøkkelen «${c.key}» er brukt to ganger.`);
    if (!/^#[0-9a-fA-F]{6}$/.test(c.hex || '')) issues.push(`Fargen «${c.name}» har ugyldig hex «${c.hex}».`);
    palette[c.key] = { name: c.name, hex: c.hex };
  });
  if (!palette[x.main_color]) issues.push(`Bunnfargen «${x.main_color}» finnes ikke i paletten.`);
  const input = hat ? {
    garment: 'lue', size: x.size, fit: x.fit, yarn: x.yarn, rib: x.rib, brim: x.brim === 'brett' ? 'brett' : 'enkel', pompom: !!x.pompom,
    headAdj: +x.head_adj_cm || 0, heightAdj: +x.height_adj_cm || 0,
  } : mitt ? {
    garment: 'votter', size: x.size, fit: x.fit, yarn: x.yarn, rib: x.rib, cuff: x.cuff === 'lang' ? 'lang' : 'kort',
    handAdj: +x.hand_adj_cm || 0, lengthAdj: +x.length_adj_cm || 0,
  } : sock ? {
    garment: 'sokker', size: x.size, fit: x.fit, yarn: x.yarn, rib: x.rib,
    footAdj: +x.foot_adj_cm || 0, lengthAdj: +x.length_adj_cm || 0, legAdj: +x.leg_adj_cm || 0,
  } : {
    size: x.size, fit: x.fit, yarn: x.yarn, rib: x.rib, shortRows: x.short_rows !== false,
    chestAdj: +x.chest_adj_cm || 0, lengthAdj: +x.length_adj_cm || 0, sleeveAdj: +x.sleeve_adj_cm || 0,
  };
  const b = x.band;
  if (b) {
    const motif = (b.motif || []).map(r => String(r).replace(new RegExp(x.main_color || '#', 'g'), '.'));
    if (motif.length < 3 || motif.length > 30) issues.push(`Bordmønsteret har ${motif.length} rader; det må ha 3–30.`);
    const w = motif[0] ? motif[0].length : 0;
    if (motif.some(r => r.length !== w)) issues.push(`Radene i bordmønsteret er ikke like lange (${Array.from(new Set(motif.map(r => r.length))).join(', ')} m).`);
    if (w < 2 || w > 40) issues.push(`Bordmønsteret er ${w} m bredt; rapporten må være 2–40 m.`);
    const bad = Array.from(new Set(motif.join('').split('').filter(ch => ch !== '.' && !palette[ch])));
    if (bad.length) issues.push(`Bordmønsteret bruker tegn som ikke er i paletten: ${bad.join(' ')}.`);
    let name = null;
    if (b.name && b.name.text) {
      const nc = nameChart(b.name.text);
      if (nc.missing.length) issues.push(`Disse tegnene finnes ikke i strikkealfabetet: ${nc.missing.join(' ')}.`);
      if (!palette[b.name.color] || b.name.color === x.main_color) issues.push(`Navnefargen «${b.name.color}» må være en kontrastfarge i paletten.`);
      name = { text: String(b.name.text).toUpperCase(), color: b.name.color, technique: b.name.technique === 'maskesting' ? 'maskesting' : 'innstrikket' };
    }
    input.colorwork = { motif, palette, main: x.main_color, name, sleeves: !hat && !mitt && !sock && b.sleeves !== false };
  }
  return { ok: issues.length === 0, issues, input, palette };
}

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

const INC_TEXT = {
  A: '*Strikk til 1 m før merket, øk 1 m, strikk 2 m, øk 1 m*, gjenta fra * til * ved alle fire merkene, og strikk ut omgangen.',
  B: 'Strikk til 1 m før merke 1, øk 1 m. Strikk til merke 2, strikk 1 m, øk 1 m. Strikk til 1 m før merke 3, øk 1 m. Strikk til merke 4, strikk 1 m, øk 1 m, og strikk ut omgangen.',
  C: 'Strikk til merke 1, strikk 1 m, øk 1 m. Strikk til 1 m før merke 2, øk 1 m. Strikk til merke 3, strikk 1 m, øk 1 m. Strikk til 1 m før merke 4, øk 1 m, og strikk ut omgangen.',
};
const INC_WHAT = { A: 'bol og ermer, 8 m', B: 'bare bolen, 4 m', C: 'bare ermene, 4 m' };
const DEC_TEXT = 'Strikk 1 m, 2 m vridd rett sammen, strikk til 3 m før merket, 2 m rett sammen, strikk 1 m = 2 m felt.';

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

  // Colourwork: one band round the body a little below the underarm, the name at centre front, and the same
  // border round each sleeve at the same height, so the bands line up with the arms down.
  const cw = input && input.colorwork ? prepColorwork(input.colorwork) : null;
  const gap = cw ? Math.max(2, Math.round(toRd(cw.gapCm))) : 0;
  const bodyBand = cw ? composeBand(cw, B, 'body') : null;
  const sleeveBand = cw && cw.sleeves ? composeBand(cw, Sl, 'sleeve') : null;
  const bandEnd = cw ? gap + cw.H : 0;
  if (cw && bandEnd + Math.round(toRd(3)) > bodyRows) notes.push('Mønsterbordet er høyt i forhold til bolen. Vurder en lengre bol eller et lavere bord.');
  const colName = k => !cw ? '' : (k === '.' || k === cw.main) ? `bunnfargen (${cw.palette[cw.main].name})` : (cw.palette[k] ? cw.palette[k].name : k);

  // Sleeve decreases: start after ~3 cm (and after the band), end at least ~2 cm before the cuff, evenly spaced.
  let D = (Sl - Wst) / 2;
  let p0 = Math.max(Math.round(toRd(3)), sleeveBand ? bandEnd + Math.round(toRd(1.5)) : 0), every = 0;
  if (D > 0) {
    every = Math.floor((Rs - p0 - Math.round(toRd(2))) / D);
    if (every < 2) { p0 = Math.max(Math.round(toRd(1.5)), sleeveBand ? bandEnd : 0); every = Math.floor((Rs - p0) / D); }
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

  const incA = `Økeomgang A (8 m økt): ${INC_TEXT.A}`;
  const incB = `Økeomgang B (bare bolen, 4 m økt): ${INC_TEXT.B}`;
  const incC = `Økeomgang C (bare ermene, 4 m økt): ${INC_TEXT.C}`;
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
      ops: [{ op: 'inc', per, times, every: ev, kind }],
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
  if (bodyBand) {
    step(bol, { phase: 'bol', text: `Strikk ${gap} omg glattstrikk med ${colName('.')}.`, ops: [{ op: 'knit', rounds: gap }], claim: { total: B }, rounds: gap });
    const pnl = bodyBand.panel;
    const nameTxt = !cw.name ? '' : cw.name.technique === 'maskesting'
      ? `\nNavnefeltet: sett et merke etter ${pnl.start} m og et nytt etter ${pnl.P} m til, midt foran. Mellom merkene strikker du bare bunnfargen; navnet sys på med maskesting til slutt.`
      : `\nDiagram B (navnet «${cw.name.text}», ${pnl.P} m): sett et merke etter ${pnl.start} m og et nytt etter ${pnl.P} m til, så navnefeltet ligger midt foran. Mellom merkene strikker du diagram B i stedet for diagram A.`;
    step(bol, {
      phase: 'bol', colorwork: 'body',
      text: `Mønsterbord, ${cw.H} omg. Les diagrammene fra høyre mot venstre og ovenfra og ned, og hold høyst to farger på hver omgang.\nDiagram A (bordet, ${cw.w} m i rapporten) er midtstilt bak og foran. Begynn ved rute ${bodyBand.startRute} ved omgangsstart midt bak. Maskene med sidemerkene er sømmasker: strikk dem med mønsterfargen på omgangen, og begynn diagrammet igjen ved rute ${bodyBand.afterSeamRute} etter hver av dem.${nameTxt}`,
      ops: [{ op: 'colorwork', chart: bodyBand.rows }], claim: { total: B }, rounds: cw.H,
    });
  }
  step(bol, {
    phase: 'bol',
    text: `Strikk glattstrikk rundt${bodyBand ? ' med bunnfargen' : ''} til bolen måler ${num(bodyRows * 10 / rd)} cm fra delingen (${bodyRows} omg), ${num(s.hemH)} cm kortere enn ønsket lengde.`,
    ops: [{ op: 'knitTo', rows: bodyRows }], claim: { total: B }, rounds: bodyRows - bandEnd,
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
    if (sleeveBand) {
      out.push({ phase: 'erme', text: `Strikk ${gap} omg glattstrikk med bunnfargen.`, ops: [{ op: 'knit', rounds: gap }], claim: { total: Sl }, rounds: gap });
      out.push({
        phase: 'erme', colorwork: 'sleeve',
        text: `Mønsterbord som på bolen, ${cw.H} omg: den første masken på omgangen er sømmaske og strikkes med mønsterfargen. Strikk så diagram A rundt ermet fra rute ${sleeveBand.startRute}, så mønsteret blir midtstilt øverst på ermet.`,
        ops: [{ op: 'colorwork', chart: sleeveBand.rows }], claim: { total: Sl }, rounds: cw.H,
      });
    }
    if (D > 0) {
      if (!sleeveBand) out.push({
        phase: 'erme',
        text: `Strikk glattstrikk rundt i ${num(p0 * 10 / rd)} cm (${p0} omg).`,
        ops: [{ op: 'knit', rounds: p0 }], claim: { total: Sl }, rounds: p0,
      });
      else if (p0 > bandEnd) out.push({
        phase: 'erme',
        text: `Strikk glattstrikk med bunnfargen til ermet måler ${num(p0 * 10 / rd)} cm fra delingen (${p0 - bandEnd} omg til).`,
        ops: [{ op: 'knitTo', rows: p0 }], claim: { total: Sl }, rounds: p0 - bandEnd,
      });
      out.push({
        phase: 'erme',
        text: `Fellingsomgang: ${DEC_TEXT}\n${every === 1 ? 'Strikk fellingsomgangen på hver omgang' : `Strikk fellingsomgangen og så ${every - 1} omg glattstrikk. Gjenta disse ${every} omgangene`} til sammen ${D} ${D === 1 ? 'gang' : 'ganger'} = **${Wst} m**.`,
        ops: [{ op: 'dec', per: 2, times: D, every }], claim: { total: Wst }, rounds: D * every,
      });
    }
    out.push({
      phase: 'erme',
      text: `Strikk til ermet måler ${num(Rs * 10 / rd)} cm fra delingen (${Rs} omg), ${num(s.cuffH)} cm kortere enn ønsket lengde.`,
      ops: [{ op: 'knitTo', rows: Rs }], claim: { total: Wst }, rounds: Math.max(0, Rs - (D > 0 ? p0 + D * every : bandEnd)),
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
  if (cw && cw.name && cw.name.technique === 'maskesting') step(fin, {
    phase: 'ferdig',
    text: `Sy navnet «${cw.name.text}» med maskesting i ${colName(cw.name.color)} etter diagram B, midt foran i mønsterbordet.`,
    ops: [], claim: null,
  });
  step(fin, {
    phase: 'ferdig',
    text: 'Sy igjen eventuelle hull under ermene, og fest alle tråder. Vask plagget slik garnet anbefaler, og legg det flatt til tørk i riktige mål.',
    ops: [], claim: null,
  });

  // ── order, finished measurements, materials ──
  const order = {
    chest: s.chest, arm: s.arm, cuff: s.cuff, neck: s.neck, yoke: s.yoke, length: s.length, sleeve: s.sleeve,
    st, rd, R, neckMin: 40, frontSts: B / 2,
  };
  const pattern = {
    kind: 'raglan', spec: s, order, notes, sections,
    counts: { N, A, B, Sl, Wst, s0, f0, Fy, Sy, both, bodyOnly, sleeveOnly, squeeze, Ry, bodyRows, hemRows, neckRows, cuffRows, Rs, D, every, p0, turns, gap, bandEnd },
  };
  if (cw) pattern.colorwork = { palette: cw.palette, main: cw.main, motif: cw.motif, w: cw.w, h: cw.h, H: cw.H, nTop: cw.nTop, mTop: cw.mTop, gap, name: cw.name, nameChart: cw.nameChart, body: bodyBand, sleeve: sleeveBand };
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
  // Each colour: its own stitches plus the stitches its floats span on the wrong side.
  const loop = loopCm(s.st, s.rd), sw = 10 / s.st, cw = p.colorwork;
  let contrast = 0;
  const colors = [];
  Object.keys(m.colorSts).forEach(k => {
    contrast += m.colorSts[k];
    colors.push({ key: k, name: cw && cw.palette[k] ? cw.palette[k].name : k, hex: cw && cw.palette[k] ? cw.palette[k].hex : '#999999',
      metres: (m.colorSts[k] * loop + (m.floatSts[k] || 0) * sw) / 100 });
  });
  const mainMetres = ((m.knitted - contrast) * loop + (m.floatSts['.'] || 0) * sw) / 100;
  colors.unshift({ key: '.', name: cw ? cw.palette[cw.main].name : null, hex: cw ? cw.palette[cw.main].hex : null, metres: mainMetres });
  colors.forEach(c => { c.skeins = Math.max(1, Math.ceil(c.metres * 1.1 / s.m50)); c.metres = Math.max(10, Math.round(c.metres / 10) * 10); });
  const metres = colors.reduce((a, c) => a + c.metres, 0);
  const buy = metres * 1.1;
  const skeins = colors.reduce((a, c) => a + c.skeins, 0);
  return {
    stitches: m.knitted, metres: Math.round(metres / 10) * 10, buy: Math.round(buy / 10) * 10, skeins, grams: skeins * 50, colors,
    needles: [`Rundpinne ${mm(s.needle)} mm, 40 og 80 cm`, `Rundpinne ${mm(s.ribNeedle)} mm, 40 og 80 cm`, `Strømpepinner ${mm(s.ribNeedle)} og ${mm(s.needle)} mm (eller lang rundpinne til magic loop)`],
    notions: ['5 maskemarkører (én i en annen farge)', 'Hjelpetråd', 'Stoppenål'],
  };
}

// ─── the hat: in the round from the brim up ─────────────────────────────────────────────────────────

function resolveHat(input) {
  const i = Object.assign({}, input || {});
  const yarn = YARNS[i.yarn] || YARNS.dk, fit = HAT_FITS[i.fit] || HAT_FITS.normal, size = HAT_SIZES[i.size] || HAT_SIZES.M;
  const st = +i.st || yarn.st, rd = +i.rd || yarn.rd;
  const rib = i.rib === '1x1' ? '1x1' : '2x2';
  const head = size.head + (+i.headAdj || 0);
  return {
    garment: 'lue', size: HAT_SIZES[i.size] ? i.size : 'M', fit: HAT_FITS[i.fit] ? i.fit : 'normal', yarn: YARNS[i.yarn] ? i.yarn : 'dk',
    st, rd, rib, R: rib === '1x1' ? 2 : 4,
    needle: +i.needle || yarn.needle, ribNeedle: +i.ribNeedle || yarn.rib, m50: +i.m50 || yarn.m50,
    // Stranded fabric gives less, so a hat with a band gets less negative ease.
    head, circ: head * (1 + fit.ease + (i.colorwork ? 0.04 : 0)),
    height: size.height + fit.height + (+i.heightAdj || 0),
    brimH: size.brim, brim: i.brim === 'brett' ? 'brett' : 'enkel', pompom: !!i.pompom,
  };
}

function lue(input) {
  const s = resolveHat(input);
  const { st, rd, R } = s;
  const toSt = cm => cm * st / 10, toRd = cm => cm * rd / 10;
  const notes = [];
  const ribTxt = s.rib === '1x1' ? '1 r, 1 vr' : '2 r, 2 vr';
  const P = mm(s.needle), PV = mm(s.ribNeedle);

  // Stitches: a multiple of the crown sections (8, or 6 on a small hat), of the rib repeat and of 4, so a band can be
  // centred on the front and the back with a seam stitch in each side.
  const target = toSt(s.circ);
  const S = target >= 64 ? 8 : 6;
  const mult = lcm(lcm(S, R), 4);
  const N = Math.max(3 * mult, roundTo(target, mult));
  // The crown: a decrease round every other round for the first half, then every round, down to 2 stitches a section.
  const q = N / S, decs = q - 2, slow = Math.floor(decs / 2), fast = decs - slow;
  const crownRows = 2 * slow + fast;
  const brimVis = Math.max(3, Math.round(toRd(s.brimH)));
  const brimRows = s.brim === 'brett' ? 2 * brimVis : brimVis;
  const cw = input && input.colorwork ? prepColorwork(Object.assign({}, input.colorwork, { sleeves: false })) : null;
  const gap = cw ? Math.max(2, Math.round(toRd(1.5))) : 0;
  const bandEnd = cw ? gap + cw.H : 0;
  let bodyRows = Math.round(toRd(s.height)) - brimVis - crownRows;
  const minBody = cw ? bandEnd + Math.max(2, Math.round(toRd(1))) : Math.round(toRd(3));
  if (bodyRows < minBody) {
    bodyRows = minBody;
    notes.push(`Luen ble ${num((brimVis + bodyRows + crownRows) * 10 / rd)} cm høy, litt høyere enn ${num(s.height)} cm, så ${cw ? 'mønsterbordet' : 'luen'} får plass.`);
  }
  const band = cw ? composeBand(cw, N, 'body') : null;
  const colName = k => !cw ? '' : (k === '.' || k === cw.main) ? `bunnfargen (${cw.palette[cw.main].name})` : (cw.palette[k] ? cw.palette[k].name : k);

  const sections = [];
  const sec = (id, title) => { const x = { id, title, steps: [] }; sections.push(x); return x; };
  let n = 0;
  const step = (x, o) => { n += 1; x.steps.push(Object.assign({ id: 's' + n }, o)); };

  const bremm = sec('bremm', 'Bremmen');
  step(bremm, {
    phase: 'bremm',
    text: `Legg opp **${N} m** på rundpinne ${PV} mm (40 cm). Sett sammen til en ring uten å vri maskene, og sett et merke for omgangsstart (midt bak).`,
    ops: [{ op: 'castOn', n: N }], claim: { total: N },
  });
  step(bremm, {
    phase: 'bremm',
    text: `Strikk vrangbord (${ribTxt}) rundt i ${num(brimRows * 10 / rd)} cm (${brimRows} omg).${s.brim === 'brett' ? ` Bremmen brettes opp til slutt, så den blir dobbel og ${num(brimVis * 10 / rd)} cm høy.` : ''}`,
    ops: [{ op: 'knit', rounds: brimRows, rib: R }], claim: { total: N }, rounds: brimRows,
  });

  const body = sec('lue', 'Luen');
  if (band) {
    step(body, { phase: 'lue', text: `Bytt til rundpinne ${P} mm, og strikk ${gap} omg glattstrikk med ${colName('.')}.`, ops: [{ op: 'knit', rounds: gap }], claim: { total: N }, rounds: gap });
    const pnl = band.panel;
    const nameTxt = !cw.name ? '' : cw.name.technique === 'maskesting'
      ? `\nNavnefeltet: sett et merke etter ${pnl.start} m og et nytt etter ${pnl.P} m til, midt foran. Mellom merkene strikker du bare bunnfargen; navnet sys på med maskesting til slutt.`
      : `\nDiagram B (navnet «${cw.name.text}», ${pnl.P} m): sett et merke etter ${pnl.start} m og et nytt etter ${pnl.P} m til, så navnefeltet ligger midt foran. Mellom merkene strikker du diagram B i stedet for diagram A.`;
    step(body, {
      phase: 'lue', colorwork: 'body',
      text: `Mønsterbord, ${cw.H} omg. Les diagrammene fra høyre mot venstre og nedenfra og opp, og hold høyst to farger på hver omgang.\nDiagram A (bordet, ${cw.w} m i rapporten) er midtstilt bak og foran. Begynn ved rute ${band.startRute} ved omgangsstart midt bak. Maskene med sidemerkene er sømmasker: strikk dem med mønsterfargen på omgangen, og begynn diagrammet igjen ved rute ${band.afterSeamRute} etter hver av dem.${nameTxt}`,
      // Knitted from the bottom up, so the chart's bottom round comes first.
      ops: [{ op: 'colorwork', chart: band.rows.slice().reverse() }], claim: { total: N }, rounds: cw.H,
    });
  }
  step(body, {
    phase: 'lue',
    text: `${band ? 'Strikk glattstrikk med bunnfargen' : `Bytt til rundpinne ${P} mm, og strikk glattstrikk`} til luen måler ${num((brimRows + bodyRows) * 10 / rd)} cm fra oppleggskanten (${bodyRows} omg over bremmen).`,
    ops: [{ op: 'knitTo', rows: bodyRows }], claim: { total: N }, rounds: bodyRows - bandEnd,
  });

  const krone = sec('krone', 'Toppen');
  const decTxt = `Fellingsomgang: *strikk til 2 m før merket, strikk 2 m rett sammen*, gjenta ved alle merkene = ${S} m felt.`;
  const afterSlow = N - S * slow;
  if (slow > 0) step(krone, {
    phase: 'krone',
    text: `Sett ${S - 1} merker til, så luen er delt i ${S} like deler med ${q} m i hver (merket for omgangsstart er det første).\n${decTxt}\nStrikk fellingsomgangen og så 1 omg glattstrikk. Gjenta disse 2 omgangene til sammen ${slow} ${slow === 1 ? 'gang' : 'ganger'} = **${afterSlow} m**.`,
    ops: [{ op: 'dec', per: S, times: slow, every: 2, crown: S }], claim: { total: afterSlow }, rounds: 2 * slow,
  });
  step(krone, {
    phase: 'krone',
    text: `${slow > 0 ? '' : `Sett ${S - 1} merker til, så luen er delt i ${S} like deler med ${q} m i hver.\n${decTxt}\n`}Strikk fellingsomgangen på hver omgang, til sammen ${fast} ${fast === 1 ? 'gang' : 'ganger'} = **${2 * S} m**. Bytt til strømpepinner (eller magic loop) når det blir for trangt på rundpinnen.`,
    ops: [{ op: 'dec', per: S, times: fast, every: 1, crown: S }], claim: { total: 2 * S }, rounds: fast,
  });
  step(krone, {
    phase: 'krone', title: 'Trekk sammen toppen',
    text: `Klipp tråden, og træ den gjennom de siste ${2 * S} m to ganger. Trekk godt sammen, og fest tråden på vrangen.`,
    ops: [{ op: 'gather' }], claim: { total: 2 * S, off: true },
  });

  const small = s.size === 'baby' || s.size === 'barn';
  const pomCm = small ? 5 : 7, pomM = Math.max(10, Math.round((small ? 6 : 12) * s.m50 / 50 / 5) * 5);
  const fin = sec('ferdig', 'Montering');
  if (cw && cw.name && cw.name.technique === 'maskesting') step(fin, {
    phase: 'ferdig', title: 'Navnet',
    text: `Sy navnet «${cw.name.text}» med maskesting i ${colName(cw.name.color)} etter diagram B, midt foran i mønsterbordet.`, ops: [], claim: null,
  });
  if (s.pompom) step(fin, {
    phase: 'ferdig', title: 'Dusken',
    text: `Lag en dusk på ca. ${pomCm} cm${cw ? ' i ' + colName('.') : ''} (det går med ca. ${pomM} m garn), og sy den godt fast på toppen.`, ops: [], claim: null,
  });
  step(fin, {
    phase: 'ferdig', title: 'Montering',
    text: `Fest alle tråder${s.brim === 'brett' ? ', og brett opp bremmen' : ''}. Vask luen slik garnet anbefaler, og legg den flat til tørk.`, ops: [], claim: null,
  });

  const order = {
    circ: s.circ, head: s.head, height: s.height, st, rd, R, frontSts: N / 2, brim: s.brim,
    circTol: Math.max(2, 10 * mult / st / 2 + 0.5),      // the stitch count moves in steps of `mult`
  };
  const pattern = {
    kind: 'lue', spec: s, order, notes, sections,
    counts: { N, S, q, slow, fast, crownRows, brimRows, brimVis, bodyRows, gap, bandEnd, mult, B: N },
  };
  if (cw) pattern.colorwork = { palette: cw.palette, main: cw.main, motif: cw.motif, w: cw.w, h: cw.h, H: cw.H, nTop: cw.nTop, mTop: cw.mTop, gap, name: cw.name, nameChart: cw.nameChart, body: band, sleeve: null };
  pattern.finished = { circ: N * 10 / st, height: (brimVis + bodyRows + crownRows) * 10 / rd, crown: crownRows * 10 / rd, brim: brimVis * 10 / rd, pompom: s.pompom ? pomCm : 0 };
  const mat = pattern.materials = materialsOf(pattern);
  if (s.pompom) {                                          // the pompom, in the main colour
    mat.colors[0].metres += pomM;
    mat.colors[0].skeins = Math.max(1, Math.ceil(mat.colors[0].metres * 1.1 / s.m50));
    mat.metres = mat.colors.reduce((a, c) => a + c.metres, 0);
    mat.buy = Math.round(mat.metres * 1.1 / 10) * 10;
    mat.skeins = mat.colors.reduce((a, c) => a + c.skeins, 0);
    mat.grams = mat.skeins * 50;
  }
  mat.needles = [`Rundpinne ${PV} mm, 40 cm`, `Rundpinne ${P} mm, 40 cm`, `Strømpepinner ${P} mm (eller lang rundpinne til magic loop) til toppen`];
  mat.notions = [`${S} maskemarkører (én i en annen farge)`, 'Stoppenål'].concat(s.pompom ? ['Duskemaker eller to pappskiver'] : []);
  return pattern;
}

// ─── mittens: a pair, in the round from the cuff up, the thumb knitted afterwards from waste yarn ────────

function resolveMitten(input) {
  const i = Object.assign({}, input || {});
  const yarn = YARNS[i.yarn] || YARNS.dk, fit = MITT_FITS[i.fit] || MITT_FITS.normal, size = MITT_SIZES[i.size] || MITT_SIZES.M;
  const st = +i.st || yarn.st, rd = +i.rd || yarn.rd;
  const rib = i.rib === '1x1' ? '1x1' : '2x2';
  const hand = size.hand + (+i.handAdj || 0);
  return {
    garment: 'votter', size: MITT_SIZES[i.size] ? i.size : 'M', fit: MITT_FITS[i.fit] ? i.fit : 'normal', yarn: YARNS[i.yarn] ? i.yarn : 'dk',
    st, rd, rib, R: rib === '1x1' ? 2 : 4,
    needle: +i.needle || yarn.needle, ribNeedle: +i.ribNeedle || yarn.rib, m50: +i.m50 || yarn.m50,
    // Stranded fabric stretches less, so a mitten with a band gets a centimetre more.
    hand, circ: hand + fit.ease + (i.colorwork ? 1 : 0),
    length: size.length + 1 + (+i.lengthAdj || 0),          // cuff to tip, with room for the fingertips
    thumbLen: size.thumb + 0.5, thumbAt: Math.max(2.5, 0.3 * size.length),
    cuff: i.cuff === 'lang' ? 'lang' : 'kort', cuffH: size.cuff + (i.cuff === 'lang' ? 3 : 0),
  };
}

function votter(input) {
  const s = resolveMitten(input);
  const { st, rd, R } = s;
  const toSt = cm => cm * st / 10, toRd = cm => cm * rd / 10;
  const notes = [];
  const ribTxt = s.rib === '1x1' ? '1 r, 1 vr' : '2 r, 2 vr';
  const P = mm(s.needle), PV = mm(s.ribNeedle);

  // A multiple of 4: two equal halves (the back of the hand, then the palm; the round starts at the side), a band
  // centred on each half, and four decreases a round at the top. The thumb gets 2T + 2 stitches, about 40 % of the hand.
  const n = Math.max(20, roundTo(toSt(s.circ), 4)), half = n / 2;
  const T = clamp(Math.round((0.4 * n - 2) / 2), 4, half - 4);
  const thumbSts = 2 * T + 2;
  const cuffRows = Math.max(4, Math.round(toRd(s.cuffH)));
  const thumbRow = Math.max(3, Math.round(toRd(s.thumbAt)));      // plain rounds above the cuff before the opening round
  // The top: 2 decreases at each side, every other round for the first third, then every round, down to 8 stitches.
  const D = (n - 8) / 4, slow = Math.floor(D / 3), fast = D - slow, topRows = 2 * slow + fast;
  const cw = input && input.colorwork ? prepColorwork(Object.assign({}, input.colorwork, { sleeves: false })) : null;
  const gap = cw ? 2 : 0;
  const bandEnd = cw ? thumbRow + 1 + gap + cw.H : 0;              // hand rounds up to the end of the band
  let handRows = Math.round(toRd(s.length)) - topRows;            // above the cuff, the opening round included
  const minHand = cw ? bandEnd + 2 : thumbRow + 1 + Math.max(2, Math.round(toRd(2)));
  if (handRows < minHand) {
    handRows = minHand;
    notes.push(`Vottene ble ${num((handRows + topRows) * 10 / rd)} cm lange over vrangborden, litt lengre enn ${num(s.length)} cm, så ${cw ? 'mønsterbordet' : 'handen'} får plass.`);
  }
  // The thumb: knitted to its length, then halved once (small thumbs) or twice, and gathered.
  const thumbRows = Math.max(4, Math.round(toRd(s.thumbLen)));
  const twice = thumbSts >= 16, h1 = thumbSts / 2, h2 = twice ? Math.ceil(h1 / 2) : h1, thumbTop = twice ? 3 : 1;
  const band = cw ? composeBand(cw, n, 'body') : null;
  // composeBand centres the border on stitch 0 and n/2 with seams at n/4 and 3n/4; a mitten's round starts at the side,
  // so turn it by a quarter: the back of the hand first, centred on n/4, the palm centred on 3n/4.
  const turn = row => row.slice(n / 4) + row.slice(0, n / 4);
  const chart = band ? band.rows.map(turn).reverse() : null;      // knitted from the chart's bottom round up
  const colName = k => !cw ? '' : (k === '.' || k === cw.main) ? `bunnfargen (${cw.palette[cw.main].name})` : (cw.palette[k] ? cw.palette[k].name : k);

  const sections = [];
  const sec = (id, title) => { const x = { id, title, steps: [] }; sections.push(x); return x; };
  let k = 0;
  const step = (x, o) => { k += 1; x.steps.push(Object.assign({ id: 's' + k }, o)); };
  const decTxt = `Fellingsomgang: på håndryggen og i håndflaten: strikk 1 m, 2 m vridd rett sammen, strikk til det gjenstår 3 m av halvdelen, 2 m rett sammen, strikk 1 m = 4 m felt.`;
  const mitten = (side) => {
    const H = side === 'H', name = H ? 'Høyre vott' : 'Venstre vott', piece = H ? 'vottH' : 'vottV', thumb = H ? 'tommelH' : 'tommelV';
    const sc = sec(H ? 'hoyre' : 'venstre', name), sub = name;
    const at = H ? half + 1 : n - 1 - T;
    step(sc, {
      phase: 'mansjett', sub,
      text: `Legg opp **${n} m** på strømpepinner ${PV} mm (eller en lang rundpinne til magic loop). Fordel maskene med ${half} m til håndryggen (pinne 1 og 2) og ${half} m til håndflaten (pinne 3 og 4). Omgangen begynner på siden.`,
      ops: [{ op: 'castOn', n, piece }], claim: { total: n },
    });
    step(sc, { phase: 'mansjett', sub, text: `Strikk vrangbord (${ribTxt}) rundt i ${num(cuffRows * 10 / rd)} cm (${cuffRows} omg).`, ops: [{ op: 'knit', rounds: cuffRows, rib: R }], claim: { total: n }, rounds: cuffRows });
    step(sc, { phase: 'hand', sub, text: `Bytt til strømpepinner ${P} mm, og strikk glattstrikk i ${num(thumbRow * 10 / rd)} cm (${thumbRow} omg).`, ops: [{ op: 'knit', rounds: thumbRow }], claim: { total: n }, rounds: thumbRow });
    step(sc, {
      phase: 'hand', sub, title: 'Tommelåpning',
      text: H
        ? `Tommelåpning: strikk de ${half} m på håndryggen og 1 m til. Strikk de neste **${T} m** med en hjelpetråd i en annen farge, sett dem tilbake på venstre pinne, og strikk dem på nytt med garnet. Strikk ut omgangen.`
        : `Tommelåpning: strikk til det gjenstår ${T + 1} m av omgangen. Strikk de neste **${T} m** med en hjelpetråd i en annen farge, sett dem tilbake på venstre pinne, og strikk dem på nytt med garnet. Strikk den siste masken.`,
      ops: [{ op: 'waste', n: T, at, piece: thumb }], claim: { total: n }, rounds: 1,
    });
    if (band) {
      step(sc, { phase: 'hand', sub, text: `Strikk ${gap} omg glattstrikk med ${colName('.')}.`, ops: [{ op: 'knit', rounds: gap }], claim: { total: n }, rounds: gap });
      const nameTxt = !cw.name ? '' : cw.name.technique === 'maskesting'
        ? `\nNavnefeltet er midt på håndryggen: der strikker du bare bunnfargen; navnet sys på med maskesting til slutt.`
        : `\nDiagram B («${cw.name.text}», ${band.panel.P} m) står midt på håndryggen: begynn det etter ${band.panel.start - n / 4} m, og strikk det i stedet for diagram A.`;
      step(sc, {
        phase: 'hand', sub, colorwork: 'body',
        text: `Mønsterbord, ${cw.H} omg. Les diagrammene fra høyre mot venstre og nedenfra og opp, og hold høyst to farger på hver omgang.\nDiagram A (${cw.w} m i rapporten) er midtstilt på håndryggen og i håndflaten. Den første masken på hver halvdel er sømmaske: strikk den med mønsterfargen på omgangen.${nameTxt}`,
        ops: [{ op: 'colorwork', chart }], claim: { total: n }, rounds: cw.H,
      });
    }
    step(sc, {
      phase: 'hand', sub,
      text: `Strikk glattstrikk${band ? ' med bunnfargen' : ''} til votten måler ${num(handRows * 10 / rd)} cm over vrangborden (${handRows} omg), eller dekker lillefingeren.`,
      ops: [{ op: 'knitTo', rows: handRows }], claim: { total: n }, rounds: handRows - (band ? bandEnd : thumbRow + 1),
    });
    const afterSlow = n - 4 * slow;
    if (slow > 0) step(sc, {
      phase: 'topp', sub,
      text: `${decTxt}\nStrikk fellingsomgangen og så 1 omg glattstrikk. Gjenta disse 2 omgangene til sammen ${slow} ${slow === 1 ? 'gang' : 'ganger'} = **${afterSlow} m**.`,
      ops: [{ op: 'dec', per: 4, times: slow, every: 2, sides: true }], claim: { total: afterSlow }, rounds: 2 * slow,
    });
    step(sc, {
      phase: 'topp', sub,
      text: `${slow > 0 ? '' : decTxt + '\n'}Strikk fellingsomgangen på hver omgang, til sammen ${fast} ${fast === 1 ? 'gang' : 'ganger'} = **8 m**.`,
      ops: [{ op: 'dec', per: 4, times: fast, every: 1, sides: true }], claim: { total: 8 }, rounds: fast,
    });
    step(sc, { phase: 'topp', sub, title: 'Trekk sammen toppen', text: 'Klipp tråden, træ den gjennom de 8 m, trekk sammen, og fest tråden på vrangen.', ops: [{ op: 'gather' }], claim: { total: 8, off: true } });
    step(sc, {
      phase: 'tommel', sub, title: 'Tommelen på pinnene',
      text: `Tommel: trekk ut hjelpetråden forsiktig, og sett de ${T} m under og de ${T} m over åpningen på strømpepinner ${P} mm. Strikk opp 1 m i hver side av åpningen = **${thumbSts} m**.`,
      ops: [{ op: 'thumb', piece: thumb }, { op: 'pickUp', n: thumbSts, title: 'Tommelen på pinnene' }], claim: { total: thumbSts },
    });
    step(sc, {
      phase: 'tommel', sub,
      text: `Strikk glattstrikk rundt til tommelen måler ${num((thumbRows - thumbTop) * 10 / rd)} cm (${thumbRows - thumbTop} omg), eller nesten dekker tommelen.`,
      ops: [{ op: 'knit', rounds: thumbRows - thumbTop }], claim: { total: thumbSts }, rounds: thumbRows - thumbTop,
    });
    step(sc, {
      phase: 'tommel', sub,
      text: twice
        ? `*2 m rett sammen*, gjenta omgangen rundt = ${h1} m. Strikk 1 omg. *2 m rett sammen*, gjenta omgangen rundt${h1 % 2 ? ', og strikk den siste masken' : ''} = **${h2} m**.`
        : `*2 m rett sammen*, gjenta omgangen rundt = **${h1} m**.`,
      ops: twice ? [{ op: 'dec', per: h1, times: 1, every: 1, halve: true }, { op: 'knit', rounds: 1 }, { op: 'dec', per: h1 - h2, times: 1, every: 1, halve: true }]
        : [{ op: 'dec', per: h1, times: 1, every: 1, halve: true }],
      claim: { total: h2 }, rounds: thumbTop,
    });
    step(sc, { phase: 'tommel', sub, title: 'Trekk sammen tommelen', text: `Klipp tråden, træ den gjennom de ${h2} m, trekk sammen, og fest tråden.`, ops: [{ op: 'gather' }], claim: { total: h2, off: true } });
  };
  mitten('H');
  mitten('V');
  const fin = sec('ferdig', 'Montering');
  if (cw && cw.name && cw.name.technique === 'maskesting') step(fin, {
    phase: 'ferdig', title: 'Navnet',
    text: `Sy «${cw.name.text}» med maskesting i ${colName(cw.name.color)} etter diagram B, midt på håndryggen på begge vottene.`, ops: [], claim: null,
  });
  step(fin, {
    phase: 'ferdig', title: 'Montering',
    text: 'Fest alle tråder, og bruk trådendene ved tommelen til å stramme opp eventuelle hull i hjørnene. Vask vottene slik garnet anbefaler, og legg dem flate til tørk.', ops: [], claim: null,
  });

  const order = {
    circ: s.circ, hand: s.hand, length: s.length, thumbLen: s.thumbLen, st, rd, R, frontSts: half,
    circTol: Math.max(1.5, 10 * 4 / st / 2 + 0.5),      // the stitch count moves in steps of 4
  };
  const pattern = {
    kind: 'votter', spec: s, order, notes, sections,
    counts: { n, half, T, thumbSts, cuffRows, thumbRow, handRows, topRows, slow, fast, thumbRows, thumbTop, h1, h2, gap, bandEnd, B: n },
  };
  if (cw) pattern.colorwork = { palette: cw.palette, main: cw.main, motif: cw.motif, w: cw.w, h: cw.h, H: cw.H, nTop: cw.nTop, mTop: cw.mTop, gap, name: cw.name, nameChart: cw.nameChart, body: band, sleeve: null };
  pattern.finished = { circ: n * 10 / st, length: (handRows + topRows) * 10 / rd, cuff: cuffRows * 10 / rd, top: topRows * 10 / rd, thumb: thumbRows * 10 / rd, thumbCirc: thumbSts * 10 / st, thumbAt: (thumbRow + 1) * 10 / rd };
  const mat = pattern.materials = materialsOf(pattern);
  mat.needles = [`Strømpepinner ${PV} mm`, `Strømpepinner ${P} mm (eller lang rundpinne til magic loop)`];
  mat.notions = ['Hjelpetråd i en annen farge (glatt bomull er fint)', 'Stoppenål'];
  return pattern;
}

// ─── socks: a pair, in the round from the cuff down, heel flap and gusset, a round toe ──────────────────

function resolveSock(input) {
  const i = Object.assign({}, input || {});
  const yarn = YARNS[i.yarn] || YARNS.tynt, fit = SOCK_FITS[i.fit] || SOCK_FITS.normal, size = SOCK_SIZES[i.size] || SOCK_SIZES.M;
  const st = +i.st || yarn.st, rd = +i.rd || yarn.rd;
  const rib = i.rib === '1x1' ? '1x1' : '2x2';
  const foot = size.foot + (+i.footAdj || 0);
  return {
    garment: 'sokker', size: SOCK_SIZES[i.size] ? i.size : 'M', fit: SOCK_FITS[i.fit] ? i.fit : 'normal', yarn: YARNS[i.yarn] ? i.yarn : 'tynt',
    st, rd, rib, R: rib === '1x1' ? 2 : 4,
    needle: +i.needle || yarn.needle, ribNeedle: +i.ribNeedle || yarn.rib, m50: +i.m50 || yarn.m50,
    // Stranded fabric stretches less and must still pass over the heel, so a sock with a band gets 5 % more.
    foot, circ: foot * (1 + fit.ease) * (i.colorwork ? 1.05 : 1),
    footLen: size.length + (+i.lengthAdj || 0) - 1,       // a sock is knitted a centimetre shorter than the foot
    legLen: size.leg + (+i.legAdj || 0), cuffH: size.cuff,
  };
}

function sokker(input) {
  const s = resolveSock(input);
  const { st, rd, R } = s;
  const toSt = cm => cm * st / 10, toRd = cm => cm * rd / 10;
  const notes = [];
  const ribTxt = s.rib === '1x1' ? '1 r, 1 vr' : '2 r, 2 vr';
  const P = mm(s.needle), PV = mm(s.ribNeedle);

  // A multiple of 4: the front of the leg and the instep first (half = n/2), then the back of the leg, where the heel
  // flap is knitted over the other half; the round starts at the side. A band is centred front and back.
  const n = Math.max(24, roundTo(toSt(s.circ), 4)), half = n / 2, H = half;
  const cuffRows = Math.max(4, Math.round(toRd(s.cuffH)));
  const cw = input && input.colorwork ? prepColorwork(Object.assign({}, input.colorwork, { sleeves: false })) : null;
  const gap = cw ? 2 : 0;
  let legRows = Math.max(cuffRows + 4, Math.round(toRd(s.legLen)));     // cast-on to the heel flap, the cuff included
  const minLeg = cw ? cuffRows + gap + cw.H + 2 : cuffRows + 4;
  if (legRows < minLeg) {
    legRows = minLeg;
    notes.push(`Leggen ble ${num(legRows * 10 / rd)} cm lang, litt lengre enn ${num(s.legLen)} cm, så mønsterbordet får plass.`);
  }
  // The heel: a slip-stitch flap as many rows as it has stitches (square), turned 2 stitches past the middle, and one
  // stitch picked up for every second row along each side.
  const flapRows = H, past = 2, pick = flapRows / 2;
  let Ls = H / 2 - past - 3, heelSts = H - 2 - 2 * Math.ceil(Ls / 2), turnRows = 2 + 2 * Math.ceil(Ls / 2);
  const gussetDecs = heelSts / 2;
  // The toe: like a mitten top, 4 decreases a round at the sides, every other round for the first third.
  const D = (n - 8) / 4, slow = Math.floor(D / 3), fast = D - slow, toeRows = 2 * slow + fast;
  let footRows = Math.round(toRd(s.footLen)) - turnRows - toeRows;     // rounds from the pick-up to the toe
  if (footRows < 2 * gussetDecs + 2) {
    footRows = 2 * gussetDecs + 2;
    notes.push(`Foten ble ${num((footRows + turnRows + toeRows) * 10 / rd)} cm lang, litt lengre enn ${num(s.footLen)} cm, så kilen får plass.`);
  }
  const band = cw ? composeBand(cw, n, 'body') : null;
  // composeBand centres on stitch 0 and n/2; a sock's round starts at the side, so turn it by a quarter: the front of
  // the leg first, centred on n/4, the back centred on 3n/4. Knitted from the top down, the chart's top round first.
  const turn = row => row.slice(n / 4) + row.slice(0, n / 4);
  const chart = band ? band.rows.map(turn) : null;
  const colName = k => !cw ? '' : (k === '.' || k === cw.main) ? `bunnfargen (${cw.palette[cw.main].name})` : (cw.palette[k] ? cw.palette[k].name : k);

  const sections = [];
  const sec = (id, title) => { const x = { id, title, steps: [] }; sections.push(x); return x; };
  let k = 0;
  const step = (x, o) => { k += 1; x.steps.push(Object.assign({ id: 's' + k }, o)); };
  const toeTxt = 'Fellingsomgang: på vristen og under foten: strikk 1 m, 2 m vridd rett sammen, strikk til det gjenstår 3 m av halvdelen, 2 m rett sammen, strikk 1 m = 4 m felt.';
  const afterGusset = heelSts + 2 * pick + half;
  const sock = (side) => {
    const first = side === 1, name = first ? 'Første sokk' : 'Andre sokk', piece = first ? 'sokk1' : 'sokk2';
    const sc = sec(first ? 'sokk1' : 'sokk2', name), sub = name;
    step(sc, {
      phase: 'mansjett', sub,
      text: `Legg opp **${n} m** på strømpepinner ${PV} mm (eller en lang rundpinne til magic loop), ikke for stramt. Fordel maskene med ${half} m til forsiden (pinne 1 og 2) og ${half} m til baksiden (pinne 3 og 4). Omgangen begynner på siden.`,
      ops: [{ op: 'castOn', n, piece }], claim: { total: n },
    });
    step(sc, { phase: 'mansjett', sub, text: `Strikk vrangbord (${ribTxt}) rundt i ${num(cuffRows * 10 / rd)} cm (${cuffRows} omg).`, ops: [{ op: 'knit', rounds: cuffRows, rib: R }], claim: { total: n }, rounds: cuffRows });
    if (band) {
      step(sc, { phase: 'legg', sub, text: `Bytt til strømpepinner ${P} mm, og strikk ${gap} omg glattstrikk med ${colName('.')}.`, ops: [{ op: 'knit', rounds: gap }], claim: { total: n }, rounds: gap });
      const nameTxt = !cw.name ? '' : cw.name.technique === 'maskesting'
        ? `\nNavnefeltet er midt foran på leggen: der strikker du bare bunnfargen; navnet sys på med maskesting til slutt.`
        : `\nDiagram B («${cw.name.text}», ${band.panel.P} m) står midt foran på leggen: begynn det etter ${band.panel.start - n / 4} m, og strikk det i stedet for diagram A.`;
      step(sc, {
        phase: 'legg', sub, colorwork: 'body',
        text: `Mønsterbord, ${cw.H} omg. Les diagrammene fra høyre mot venstre og ovenfra og ned, og hold høyst to farger på hver omgang.\nDiagram A (${cw.w} m i rapporten) er midtstilt foran og bak på leggen. Den første masken på hver halvdel er sømmaske: strikk den med mønsterfargen på omgangen.${nameTxt}`,
        ops: [{ op: 'colorwork', chart }], claim: { total: n }, rounds: cw.H,
      });
    }
    const legPlain = legRows - cuffRows;
    step(sc, {
      phase: 'legg', sub,
      text: `${band ? '' : `Bytt til strømpepinner ${P} mm, og s`}${band ? 'S' : ''}trikk glattstrikk${band ? ' med bunnfargen' : ''} til leggen måler ${num(legRows * 10 / rd)} cm fra oppleggskanten (${legPlain} omg over vrangborden).`,
      ops: [{ op: 'knitTo', rows: legPlain }], claim: { total: n }, rounds: legPlain - (band ? gap + cw.H : 0),
    });
    step(sc, {
      phase: 'hael', sub, title: 'Hælklaffen',
      text: `Hælklaff: strikk de ${half} m på forsiden, og la dem hvile (de er vristen). Hælen strikkes fram og tilbake over de **${H} m** på baksiden.\nPinne 1 (retten): *ta 1 m løs vrangvis, strikk 1 r*, gjenta pinnen ut. Pinne 2 (vrangen): ta 1 m løs vrangvis, strikk vrang pinnen ut.\nGjenta disse 2 pinnene, til sammen ${flapRows} pinner (${num(flapRows * 10 / rd)} cm), og slutt med en pinne fra vrangen. Det blir ${pick} løse kantmasker på hver side.`,
      ops: [{ op: 'heelFlap', sts: H, rows: flapRows }], claim: { total: H }, rows: flapRows,
    });
    step(sc, {
      phase: 'hael', sub, title: 'Hælfelling',
      text: `Hælfelling, med vendepinner fra retten:\nPinne 1: strikk ${H / 2 + past} m rett, 2 m vridd rett sammen, 1 r. Snu.\nPinne 2: ta 1 m løs, strikk ${2 * past + 1} m vrang, 2 m vrang sammen, 1 vr. Snu.\nPinne 3: ta 1 m løs, strikk rett til 1 m før glippen, 2 m vridd rett sammen (masken før og etter glippen), 1 r. Snu.\nPinne 4: ta 1 m løs, strikk vrang til 1 m før glippen, 2 m vrang sammen, 1 vr. Snu.\nGjenta pinne 3 og 4 til alle maskene på sidene er strikket inn (er det ingen maske igjen til «1 r» eller «1 vr», sløyfer du den), til sammen ${turnRows} pinner = **${heelSts} m**.`,
      ops: [{ op: 'heelTurn', past }], claim: { total: heelSts }, rows: turnRows,
    });
    step(sc, {
      phase: 'fot', sub, title: 'Kilemaskene',
      text: `Strikk rett over de ${heelSts} hælmaskene, og strikk opp ${pick} m langs siden av hælklaffen (1 m i hver løse kantmaske). Strikk de ${half} vristmaskene. Strikk opp ${pick} m langs den andre siden av hælklaffen, og strikk rett til der vristmaskene begynner = **${afterGusset} m**. Omgangen begynner nå ved vristen: ${half} m vrist og ${afterGusset - half} m under foten.`,
      ops: [{ op: 'gusset', pick }], claim: { total: afterGusset },
    });
    step(sc, {
      phase: 'fot', sub, title: 'Kilen',
      text: `Kilefelling: strikk de ${half} vristmaskene, 1 r, 2 m vridd rett sammen, strikk til det gjenstår 3 m av omgangen, 2 m rett sammen, 1 r = 2 m felt.\nStrikk kilefellingen og så 1 omg glattstrikk. Gjenta disse 2 omgangene til sammen ${gussetDecs} ganger = **${n} m**.`,
      ops: [{ op: 'dec', per: 2, times: gussetDecs, every: 2, gusset: true }], claim: { total: n }, rounds: 2 * gussetDecs,
    });
    step(sc, {
      phase: 'fot', sub,
      text: `Strikk glattstrikk til foten måler ${num((footRows + turnRows) * 10 / rd)} cm fra bakkanten av hælen (${footRows} omg fra kilemaskene), eller til det mangler ${num(toeRows * 10 / rd)} cm til tuppen av stortåen.`,
      ops: [{ op: 'knitTo', rows: footRows }], claim: { total: n }, rounds: footRows - 2 * gussetDecs,
    });
    const afterSlow = n - 4 * slow;
    if (slow > 0) step(sc, {
      phase: 'taa', sub,
      text: `Tåfelling. ${toeTxt}\nStrikk fellingsomgangen og så 1 omg glattstrikk. Gjenta disse 2 omgangene til sammen ${slow} ${slow === 1 ? 'gang' : 'ganger'} = **${afterSlow} m**.`,
      ops: [{ op: 'dec', per: 4, times: slow, every: 2, sides: true }], claim: { total: afterSlow }, rounds: 2 * slow,
    });
    step(sc, {
      phase: 'taa', sub,
      text: `${slow > 0 ? '' : 'Tåfelling. ' + toeTxt + '\n'}Strikk fellingsomgangen på hver omgang, til sammen ${fast} ${fast === 1 ? 'gang' : 'ganger'} = **8 m**.`,
      ops: [{ op: 'dec', per: 4, times: fast, every: 1, sides: true }], claim: { total: 8 }, rounds: fast,
    });
    step(sc, { phase: 'taa', sub, title: 'Trekk sammen tåen', text: 'Klipp tråden, træ den gjennom de 8 m, trekk sammen, og fest tråden på vrangen.', ops: [{ op: 'gather' }], claim: { total: 8, off: true } });
  };
  sock(1);
  sock(2);
  const fin = sec('ferdig', 'Montering');
  if (cw && cw.name && cw.name.technique === 'maskesting') step(fin, {
    phase: 'ferdig', title: 'Navnet',
    text: `Sy «${cw.name.text}» med maskesting i ${colName(cw.name.color)} etter diagram B, midt foran på leggen på begge sokkene.`, ops: [], claim: null,
  });
  step(fin, {
    phase: 'ferdig', title: 'Montering',
    text: 'Fest alle tråder, og bruk trådendene i hjørnene ved kilen til å stramme opp eventuelle hull. Vask sokkene slik garnet anbefaler, og legg dem flate til tørk (eller på sokkeformer).', ops: [], claim: null,
  });

  const order = {
    circ: s.circ, foot: s.foot, footLen: s.footLen, legLen: s.legLen, st, rd, R, frontSts: half,
    circTol: Math.max(1.5, 10 * 4 / st / 2 + 0.5),      // the stitch count moves in steps of 4
  };
  const pattern = {
    kind: 'sokker', spec: s, order, notes, sections,
    counts: { n, half, H, cuffRows, legRows, flapRows, past, pick, heelSts, turnRows, gussetDecs, afterGusset, footRows, toeRows, slow, fast, gap, B: n },
  };
  if (cw) pattern.colorwork = { palette: cw.palette, main: cw.main, motif: cw.motif, w: cw.w, h: cw.h, H: cw.H, nTop: cw.nTop, mTop: cw.mTop, gap, name: cw.name, nameChart: cw.nameChart, body: band, sleeve: null };
  pattern.finished = { circ: n * 10 / st, leg: legRows * 10 / rd, cuff: cuffRows * 10 / rd, flap: flapRows * 10 / rd, foot: (turnRows + footRows + toeRows) * 10 / rd, toe: toeRows * 10 / rd };
  const mat = pattern.materials = materialsOf(pattern);
  mat.needles = [`Strømpepinner ${PV} mm`, `Strømpepinner ${P} mm (eller lang rundpinne til magic loop)`];
  mat.notions = ['To maskemarkører', 'Stoppenål'];
  return pattern;
}

// Every garment the engine can make, and the version of its round plan (logg.html warns mid-project when it changes).
const LUE_ENGINE = 'lue-2026-12-04', VOTT_ENGINE = 'votter-2026-12-04', SOKK_ENGINE = 'sokker-2026-12-26';
function build(input) {
  const g = input && input.garment;
  return g === 'lue' ? lue(input) : g === 'votter' ? votter(input) : g === 'sokker' ? sokker(input) : raglan(input);
}
function engineOf(input) {
  const g = input && input.garment;
  return g === 'lue' ? LUE_ENGINE : g === 'votter' ? VOTT_ENGINE : g === 'sokker' ? SOKK_ENGINE : ENGINE;
}

// ─── the round plan: the pattern unrolled, one task per round, row or action ──────────────────────────
// What the knitter does next, in knitting order: every round (with its own instruction and the stitch count after
// it), every short row, and the one-off actions (cast on, divide, pick up, bind off, finishing). Colourwork rounds
// carry the round's colours in knitting order, cut into segments at the markers. The tracker (logg.html) walks it.
// ENGINE changes whenever the plan of an existing design could change, so the tracker can warn a knitter mid-project.
const ENGINE = 'raglan-2026-12-03';

function bandSegments(row, where, n, panel, nameRow) {
  const out = [];
  const cut = (from, to, label) => { if (to > from) out.push({ label, from, to, rle: rle(row.slice(from, to)) }); };
  if (where === 'sleeve') {
    cut(0, 1, 'Sømmasken under ermet');
    cut(1, n, 'Rundt ermet');
    return out;
  }
  if (where === 'mitten' || where === 'sock') {
    const h = n / 2, ps = panel ? panel.start - n / 4 : 0;     // the name panel, turned like the round
    const A = where === 'sock' ? 'Forsiden av leggen' : 'Håndryggen', Bk = where === 'sock' ? 'Baksiden av leggen' : 'Håndflaten';
    cut(0, 1, 'Sømmasken på siden');
    if (panel && nameRow) { cut(1, ps, A); cut(ps, ps + panel.P, 'Navnefeltet'); cut(ps + panel.P, h, A); }
    else cut(1, h, A);
    cut(h, h + 1, 'Sømmasken på andre siden');
    cut(h + 1, n, Bk);
    return out;
  }
  const q = n / 4, t = 3 * n / 4, hat = where === 'hat';
  const back = hat ? 'Bak' : 'Bakstykket', front = hat ? 'Foran' : 'Forstykket';
  cut(0, q, `${back}, mot venstre side`);
  cut(q, q + 1, 'Sømmasken i venstre side');
  if (panel && nameRow) {
    cut(q + 1, panel.start, front);
    cut(panel.start, panel.start + panel.P, 'Navnefeltet');
    cut(panel.start + panel.P, t, front);
  } else cut(q + 1, t, front);
  cut(t, t + 1, 'Sømmasken i høyre side');
  cut(t + 1, n, `${back}, til omgangsstart`);
  return out;
}
function rle(str) {
  const out = [];
  for (const ch of str) { if (out.length && out[out.length - 1][0] === ch) out[out.length - 1][1]++; else out.push([ch, 1]); }
  return out;
}

function roundPlan(p) {
  const tasks = [], rows = {}, s = p.spec, k = p.counts, cw = p.colorwork;
  const ribTxt = s.rib === '1x1' ? '1 r, 1 vr' : '2 r, 2 vr';
  const PART = { hals: 'Halskanten', baerestykke: 'Bærestykket', bol: 'Bolen', ferdig: 'Montering', bremm: 'Bremmen', lue: 'Luen', krone: 'Toppen',
    mansjett: 'Mansjetten', hand: 'Handen', topp: 'Toppen', tommel: 'Tommelen', legg: 'Leggen', hael: 'Hælen', fot: 'Foten', taa: 'Tåen' };
  const FROM = { baerestykke: 'fra halskanten', bol: 'fra delingen', erme: 'fra delingen', lue: 'over bremmen', hand: 'over vrangborden', tommel: 'fra tommelåpningen', legg: 'over vrangborden', fot: 'fra kilemaskene' };
  const up = p.kind === 'lue' || p.kind === 'votter';      // hats and mittens are knitted from the bottom up
  let piece = 'kropp', sts = 0;
  p.sections.forEach((sec, si) => sec.steps.forEach((x, i) => {
    const idx = `${si + 1}.${i + 1}`, first = tasks.length;
    const part = x.phase === 'erme' ? x.sub : (p.kind === 'votter' || p.kind === 'sokker') && x.sub ? `${x.sub}, ${PART[x.phase].toLowerCase()}` : PART[x.phase];
    const add = (kind, title, text, extra) => tasks.push(Object.assign({ kind, title, text, piece, part, phase: x.phase, step: x.id, idx, sts }, extra || {}));
    const round = (title, text, extra) => {
      const r = (rows[piece] = rows[piece] || {});
      r[x.phase] = (r[x.phase] || 0) + 1;
      const cm = r[x.phase] * 10 / s.rd;
      add('round', title, text, Object.assign({ n: r[x.phase], cm: FROM[x.phase] ? { v: cm, from: FROM[x.phase] } : null }, extra || {}));
    };
    const phaseRows = () => ((rows[piece] || {})[x.phase] || 0);
    if (!x.ops.length) add('action', x.title || (x.colorwork ? 'Navnet' : 'Montering'), x.text);
    let prev = null, ribSeen = false;
    x.ops.forEach(op => {
      switch (op.op) {
        case 'castOn': sts = op.n; piece = op.piece || 'kropp'; add('action', 'Legg opp', x.text); break;
        case 'waste': round(x.title || 'Tommelåpning', x.text); break;
        case 'thumb': piece = op.piece; sts = 0; break;
        case 'heelFlap':
          sts = op.sts;
          for (let r = 0; r < op.rows; r++) add('row', `Hælklaff, pinne ${r + 1} av ${op.rows} (${r % 2 ? 'vrangen' : 'retten'})`,
            r % 2 ? 'Ta 1 m løs vrangvis, strikk vrang pinnen ut. Snu.' : `${r ? '' : `Strikk de ${k.half} m på forsiden og la dem hvile. `}*Ta 1 m løs vrangvis, strikk 1 r*, gjenta over de ${op.sts} hælmaskene. Snu.`);
          break;
        case 'heelTurn': {
          const H = sts, a = op.past;
          add('row', 'Hælfelling, pinne 1 (retten)', `Strikk ${H / 2 + a} m rett, 2 m vridd rett sammen, 1 r. Snu.`);
          add('row', 'Hælfelling, pinne 2 (vrangen)', `Ta 1 m løs, strikk ${2 * a + 1} m vrang, 2 m vrang sammen, 1 vr. Snu.`);
          let L = H / 2 - a - 3, R = L, j = 2;
          sts = H - 2;
          while (L > 0 || R > 0) {
            if (L > 0) { const last = L < 2; L -= Math.min(2, L); sts -= 1; j += 1; add('row', `Hælfelling, pinne ${j} (retten)`, `Ta 1 m løs, strikk rett til 1 m før glippen, 2 m vridd rett sammen${last ? '' : ', 1 r'}. Snu.`, { sts }); }
            if (R > 0) { const last = R < 2; R -= Math.min(2, R); sts -= 1; j += 1; add('row', `Hælfelling, pinne ${j} (vrangen)`, `Ta 1 m løs, strikk vrang til 1 m før glippen, 2 m vrang sammen${last ? '' : ', 1 vr'}. Snu.`, { sts }); }
          }
          break;
        }
        case 'gusset': sts = x.claim.total; add('action', 'Kilemaskene', x.text); break;
        case 'mark': round('Sett ut raglanmerker', x.text); break;
        case 'knit':
          for (let r = 0; r < op.rounds; r++) {
            if (op.rib) round('Vrangbord', r === 0 && !ribSeen ? x.text.split('Fell av')[0].trim() : `Strikk vrangbord (${ribTxt}) rundt.`);
            else if (prev === 'shortRows') round('Rett omgang', 'Lag DM og strikk rett til omgangsstart. Strikk så 1 omgang rett rundt, og strikk hver DM som én maske når du kommer til den.');
            else round('Rett omgang', cw && (x.phase === 'bol' || x.phase === 'erme') ? `Strikk rett rundt med ${colorName(cw, '.')}.` : 'Strikk rett rundt.');
            ribSeen = ribSeen || !!op.rib;
          }
          break;
        case 'shortRows':
          op.turns.forEach((o, j) => {
            add('row', `Vendepinne ${2 * j + 1} (retten)`, `${j ? 'Lag DM, strikk' : 'Strikk'} rett til ${o} m forbi merke 1. Vend.`);
            add('row', `Vendepinne ${2 * j + 2} (vrangen)`, `Lag DM, strikk vrang til ${o} m forbi merke 4. Vend.`);
          });
          break;
        case 'inc': {
          const per = Object.values(op.per).reduce((a, b) => a + b, 0);
          for (let t = 0; t < op.times; t++) {
            sts += per;
            round(`Økeomgang ${op.kind}`, INC_TEXT[op.kind], { cycle: [t + 1, op.times], what: INC_WHAT[op.kind] });
            for (let e = 1; e < op.every; e++) round('Rett omgang', 'Strikk rett rundt, uten økninger.', { cycle: [t + 1, op.times], after: 'økeomgang' });
          }
          break;
        }
        case 'knitTo': {
          const need = op.rows - phaseRows();
          if (need <= 0) add('action', 'Mål arbeidet', x.text);
          for (let r = 0; r < need; r++) round('Rett omgang', x.phase === 'baerestykke' ? 'Strikk rett rundt, uten økninger.' : `Strikk rett rundt${cw ? ' med ' + colorName(cw, '.') : ''}.`);
          break;
        }
        case 'divide': sts = x.claim.total; add('action', 'Del til bol og ermer', x.text); break;
        case 'colorwork': {
          const where = x.colorwork, n = sts;
          op.chart.forEach((row, r) => {
            const d = up ? op.chart.length - 1 - r : r;          // the round's row in the charts as drawn (top first)
            const nameRow = !!(cw.name && d >= cw.nTop && d < cw.nTop + FONT_H);
            round(`Mønsterbord, omgang ${r + 1} av ${op.chart.length}`, where === 'body'
              ? 'Strikk omgangen slik stripen viser, fra omgangsstart midt bak. Hold høyst to farger, og fang lange flottører.'
              : 'Strikk omgangen slik stripen viser, fra sømmasken under ermet.',
              { cw: { r, d, H: op.chart.length, where, mRow: d - cw.mTop, nRow: nameRow ? d - cw.nTop : null,
                segs: bandSegments(row, where !== 'body' ? where : p.kind === 'lue' ? 'hat' : p.kind === 'votter' ? 'mitten' : p.kind === 'sokker' ? 'sock' : where, n, cw.body.panel, nameRow) } });
          });
          break;
        }
        case 'sleeve': piece = op.side === 'H' ? 'ermeH' : 'ermeV'; sts = k.Sy; break;
        case 'pickUp': sts += op.n; add('action', op.title || 'Ermet på pinnene', x.text); break;
        case 'dec':
          for (let t = 0; t < op.times; t++) {
            const before = sts;
            sts -= op.per;
            // A hat's crown: each section loses one stitch, so the round reads in numbers.
            const txt = op.gusset ? `Strikk de ${k.half} vristmaskene, 1 r, 2 m vridd rett sammen, strikk til det gjenstår 3 m, 2 m rett sammen, 1 r = ${sts} m.`
              : op.crown ? `*Strikk ${before / op.crown - 2} m, strikk 2 m rett sammen*, gjenta fra * til * ${op.crown} ganger = ${sts} m.`
              : op.sides ? `${p.kind === 'sokker' ? 'På vristen og under foten' : 'På håndryggen og i håndflaten'}: strikk 1 m, 2 m vridd rett sammen, strikk ${before / 2 - 6} m, 2 m rett sammen, strikk 1 m = ${sts} m.`
                : op.halve ? `*2 m rett sammen*, gjenta omgangen rundt${before % 2 ? ', og strikk den siste masken' : ''} = ${sts} m.` : DEC_TEXT;
            round(op.gusset ? 'Kilefelling' : 'Fellingsomgang', txt, { cycle: [t + 1, op.times] });
            for (let e = 1; e < op.every; e++) round('Rett omgang', `Strikk rett rundt${cw ? ' med ' + colorName(cw, '.') : ''}.`, { cycle: [t + 1, op.times], after: 'fellingsomgang' });
          }
          break;
        case 'bindOff': add('action', 'Fell av', 'Fell av i vrangbordstrikk, rett over rett og vrang over vrang, og ikke for stramt.', { off: true }); sts = 0; break;
        case 'gather': add('action', x.title || 'Trekk sammen toppen', x.text, { off: true }); sts = 0; break;
        default: break;
      }
      prev = op.op;
    });
    for (let j = first; j < tasks.length; j++) tasks[j].ofStep = [j - first + 1, tasks.length - first];
  }));
  tasks.forEach((t, i) => { t.i = i; });
  return tasks;
}
function colorName(cw, key) {
  const k = key === '.' ? cw.main : key;
  return cw.palette[k] ? cw.palette[k].name : k;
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
  ['monster', 'Mønsterbordet går opp i masketallet'],
  ['farger', 'Høyst to farger på hver omgang'],
  ['flottorer', 'Ingen lange flottører'],
  ['navn', 'Navnet får plass og kan strikkes'],
  ['lengde', 'Bolen og ermene får riktig lengde'],
  ['avfelling', 'Alle masker er felt av til slutt'],
];

// Knit a pattern's steps in the simulator and hold every claim against it (every garment). A wrong count is reported
// where it starts: later steps that carry the same error forward (the claim is off by the same amount as before) are
// not reported again.
function knitSteps(pattern, add) {
  const m = new Machine(), stepIndex = {};
  pattern.sections.forEach((sec, si) => sec.steps.forEach((x, i) => { stepIndex[x.id] = `${si + 1}.${i + 1}`; }));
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
  return { m, stepIndex };
}

// Every ribbed section divisible by the rib repeat.
function ribChecks(m, add) {
  m.ribChecks.forEach(r => {
    if (r.total % r.repeat) add('vrangbord', r.step, `${r.total} m går ikke opp i vrangbord med ${r.repeat} m i rapporten.`);
  });
}

// Colourwork: the chart fits the round and the piece, two colours a round, short floats, a name that fits the front.
// Returns the longest float.
function colourChecks(m, pattern, add, bodyPhase, piece) {
  const o = pattern.order, cwp = pattern.colorwork, FLOAT_MAX = 7;
  let worstFloat = 0;
  const cname = k => !cwp ? k : (k === '.' ? cwp.palette[cwp.main].name : (cwp.palette[k] ? cwp.palette[k].name : k));
  m.bandErrors.forEach(e => add('monster', e.step, e.msg));
  if (!cwp) return 0;
  m.overflow.filter(x => x.phase === bodyPhase).forEach(x =>
    add('monster', x.step, `Mønsterbordet trenger ${x.have} omg på ${piece}, men ${piece} har bare ${x.want} omg${bodyPhase === 'bol' ? ' før vrangborden' : ' før toppen'}.`));
  const said = new Set();
  const once = (check, step, msg) => { if (!said.has(msg)) { said.add(msg); add(check, step, msg); } };
  const up = pattern.kind === 'lue';
  m.bands.forEach(b => b.chart.forEach((row, r) => {
    const f = floats(row), d = up ? b.chart.length - 1 - r : r;
    if (f.colors > 2) once('farger', b.step, `Omgang ${r + 1} i mønsterbordet har ${f.colors} farger (${Array.from(new Set(row)).map(cname).join(', ')}); i flerfargestrikk holder du høyst to.`);
    const nameRow = cwp.name && d >= cwp.nTop && d < cwp.nTop + FONT_H;
    if (f.worst > FLOAT_MAX) once('flottorer', b.step, `Omgang ${r + 1}: ${cname(f.key)} flyter over ${f.worst} m på vrangen${f.worst > 40 ? ' (fargen brukes nesten ikke på den omgangen, men må bæres hele veien rundt)' : ''}.` +
      (nameRow && f.key === cwp.name.color ? ` Navnet står på omgang ${up ? b.chart.length - cwp.nTop - FONT_H + 1 : cwp.nTop + 1}–${up ? b.chart.length - cwp.nTop : cwp.nTop + FONT_H}: bruk navnefargen i bordet også der, minst hver 8. maske, eller sy navnet på med maskesting.` : ''));
    worstFloat = Math.max(worstFloat, f.worst);
  }));
  if (cwp.name) {
    const nc = cwp.nameChart;
    if (nc.missing.length) add('navn', null, `Strikkealfabetet mangler ${nc.missing.join(' ')}.`);
    if (nc.w + 2 * NAME_PAD > 0.8 * o.frontSts) add('navn', null, `Navnet er ${nc.w} m bredt, men ${up ? 'luen har bare ' + o.frontSts + ' m foran' : 'forstykket har bare ' + o.frontSts + ' m'}.`);
  }
  return worstFloat;
}

function verdict(checkList, issues, m, stepIndex, notes) {
  const results = checkList.map(([id, label]) => {
    const mine = issues.filter(x => x.check === id);
    return { id, label, ok: mine.length === 0, issues: mine };
  });
  Object.keys(notes).forEach(id => { const r = results.find(x => x.id === id); if (r && (r.ok || notes[id].always)) r.note = notes[id].text; });
  const byStep = {};
  issues.forEach(x => { if (x.step) (byStep[x.step] = byStep[x.step] || []).push(x); });
  return {
    ok: issues.length === 0, passed: results.filter(r => r.ok).length, total: results.length,
    results, issues, byStep, stepIndex, knitted: m.knitted,
  };
}
const colourNotes = (cwp, worstFloat, plain) => !cwp
  ? { monster: { text: plain }, farger: { text: plain }, flottorer: { text: plain }, navn: { text: plain } }
  : {
    monster: { text: `${cwp.H} omg, rapport på ${cwp.w} m${cwp.sleeve ? ', også på ermene' : ''}` },
    farger: { text: 'To farger på hver omgang' },
    flottorer: { text: `Lengste flottør ${worstFloat} m${worstFloat > 5 ? '; fang den midt på' : ''}` },
    navn: { text: cwp.name ? `«${cwp.name.text}», ${cwp.nameChart.w} m bredt${cwp.name.technique === 'maskesting' ? ', sys på med maskesting' : ', strikket inn'}` : 'Uten navn' },
  };

function maskekontroll(pattern) {
  if (pattern.kind === 'lue') return hatKontroll(pattern);
  if (pattern.kind === 'votter') return mittenKontroll(pattern);
  if (pattern.kind === 'sokker') return sockKontroll(pattern);
  const o = pattern.order;
  const issues = [];                       // {check, step, msg}
  const add = (check, step, msg) => issues.push({ check, step, msg });
  const { m, stepIndex } = knitSteps(pattern, add);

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

  ribChecks(m, add);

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

  const worstFloat = colourChecks(m, pattern, add, 'bol', 'bolen');

  // Everything bound off.
  const live = Object.keys(m.pieces).filter(k => m.pieces[k].state !== 'off');
  if (live.length) add('avfelling', null, `Det står igjen masker på ${live.map(k => k === 'kropp' ? 'bolen' : k === 'ermeV' ? 'venstre erme' : 'høyre erme').join(' og ')}.`);
  if (!m.pieces.ermeV || !m.pieces.ermeH) add('avfelling', null, 'Oppskriften strikker ikke begge ermene.');

  const shortRows = m.events.find(e => e.kind === 'shortRows');
  return verdict(CHECKS, issues, m, stepIndex, Object.assign(
    { vendepinner: { always: true, text: shortRows ? `${shortRows.turns.length} par vendepinner` : 'Ingen vendepinner i denne oppskriften' } },
    colourNotes(pattern.colorwork, worstFloat, 'Ensfarget genser, uten mønsterbord')));
}

const HAT_CHECKS = [
  ['trinn', 'Masketallet stemmer etter hvert trinn'],
  ['gyldig', 'Alle instruksjoner lar seg strikke'],
  ['vidde', 'Luen blir så vid som bestilt'],
  ['vrangbord', 'Vrangborden går opp'],
  ['monster', 'Mønsterbordet går opp i masketallet'],
  ['farger', 'Høyst to farger på hver omgang'],
  ['flottorer', 'Ingen lange flottører'],
  ['navn', 'Navnet får plass og kan strikkes'],
  ['fellinger', 'Fellingene går opp i toppen'],
  ['topp', 'Toppen blir rund, ikke flat eller spiss'],
  ['hoyde', 'Luen får riktig høyde'],
  ['avslutning', 'Toppen kan trekkes pent sammen'],
];

function hatKontroll(pattern) {
  const o = pattern.order, issues = [];
  const add = (check, step, msg) => issues.push({ check, step, msg });
  const { m, stepIndex } = knitSteps(pattern, add);
  const kr = m.pieces.kropp;
  const cast = m.events.find(e => e.kind === 'castOn');
  const decs = m.events.filter(e => e.kind === 'dec');
  const S = decs.length ? decs[0].crown || decs[0].per : null;
  const n0 = cast ? cast.n : 0;

  // Width: the round against the order (a little smaller than the head, so the hat stays on).
  if (cast) {
    const cm = n0 * 10 / o.st;
    if (Math.abs(cm - o.circ) > o.circTol) add('vidde', cast.step, `Luen får ${n0} m = ${num(cm)} cm rundt; bestillingen var ${num(o.circ)} cm (${num(o.head)} cm rundt hodet, minus litt så den sitter).`);
  }
  ribChecks(m, add);

  // The crown: equal sections, one decrease in each on every decrease round.
  if (!decs.length) add('fellinger', null, 'Oppskriften feller aldri til toppen.');
  decs.forEach(d => { if (d.crown && d.per !== d.crown) add('fellinger', d.step, `Toppen er delt i ${d.crown} deler, men fellingsomgangen feller ${d.per} m.`); });
  if (cast && S && n0 % S) add('fellinger', cast.step, `${n0} m går ikke opp i ${S} like deler til toppen.`);

  // The crown's depth against the hat's radius: too fast and it lies flat and puckers, too slow and it gets a point.
  const crownRows = kr ? kr.rows.krone || 0 : 0, crownCm = crownRows * 10 / o.rd;
  const radius = (n0 ? n0 * 10 / o.st : o.circ) / (2 * Math.PI);
  const firstDec = decs[0] && decs[0].step;
  if (decs.length && crownCm < 0.55 * radius) add('topp', firstDec, `Toppen blir bare ${num(crownCm)} cm høy, så fellingene går for fort: den blir flat og rynker seg. Fell på annenhver omgang lenger.`);
  else if (crownCm > 1.25 * radius) add('topp', firstDec, `Toppen blir ${num(crownCm)} cm høy, så fellingene går for sakte, og luen får en spiss.`);

  // Height as worn: the brim (half of it when it is folded), the body and the crown.
  if (kr) {
    const brim = kr.rows.bremm || 0, vis = o.brim === 'brett' ? brim / 2 : brim;
    const cm = (vis + (kr.rows.lue || 0) + crownRows) * 10 / o.rd;
    if (Math.abs(cm - o.height) > 1.5) add('hoyde', null, `Luen blir ${num(cm)} cm høy; bestillingen var ${num(o.height)} cm.`);
  }

  const worstFloat = colourChecks(m, pattern, add, 'lue', 'luen');

  // The top: few enough stitches left to pull together without a hole, and nothing left on the needle.
  const g = m.events.find(e => e.kind === 'gather');
  if (!g) add('avslutning', null, 'Toppen blir aldri trukket sammen.');
  else if (S && g.total > 3 * S) add('avslutning', g.step, `Det er ${g.total} m igjen når toppen skal trekkes sammen, og det blir et hull. Fell til ${2 * S} m først.`);
  if (Object.keys(m.pieces).some(k => m.pieces[k].state !== 'off') && g) add('avslutning', null, 'Det står igjen masker på pinnen.');

  const k = pattern.counts;
  return verdict(HAT_CHECKS, issues, m, stepIndex, Object.assign({
    vidde: { text: `${n0} m = ${num(n0 * 10 / o.st)} cm rundt, til ${num(o.head)} cm hode` },
    vrangbord: { text: `${n0} m i ${o.R === 2 ? '1 r, 1 vr' : '2 r, 2 vr'}` },
    fellinger: { text: S ? `${S} deler med ${n0 / S} m, ${decs.reduce((a, d) => a + d.times, 0)} fellingsomganger` : '' },
    topp: { text: `${num(crownCm)} cm topp` },
    hoyde: { text: `${num(((o.brim === 'brett' ? (kr.rows.bremm || 0) / 2 : (kr.rows.bremm || 0)) + (kr.rows.lue || 0) + crownRows) * 10 / o.rd)} cm høy` },
    avslutning: { text: g ? `${g.total} m trekkes sammen` : '' },
  }, colourNotes(pattern.colorwork, worstFloat, 'Ensfarget lue, uten mønsterbord')));
}

const MITT_CHECKS = [
  ['trinn', 'Masketallet stemmer etter hvert trinn'],
  ['gyldig', 'Alle instruksjoner lar seg strikke'],
  ['vidde', 'Vottene blir så vide som bestilt'],
  ['vrangbord', 'Vrangbordene går opp'],
  ['monster', 'Mønsterbordet går opp i masketallet'],
  ['farger', 'Høyst to farger på hver omgang'],
  ['flottorer', 'Ingen lange flottører'],
  ['navn', 'Navnet får plass på håndryggen'],
  ['tommel', 'Tommelen sitter i håndflaten og blir passe vid'],
  ['lengde', 'Vottene og tomlene blir passe lange'],
  ['topp', 'Toppen blir rund, ikke flat eller spiss'],
  ['par', 'Vottene blir et par: like store, med tomlene speilvendt'],
  ['avslutning', 'Topp og tommel trekkes pent sammen'],
];

function mittenKontroll(pattern) {
  const o = pattern.order, issues = [];
  const add = (check, step, msg) => issues.push({ check, step, msg });
  const { m, stepIndex } = knitSteps(pattern, add);
  const label = { vottH: 'høyre vott', vottV: 'venstre vott', tommelH: 'tommelen på høyre vott', tommelV: 'tommelen på venstre vott' };
  const casts = m.events.filter(e => e.kind === 'castOn');

  // Width round the hand.
  casts.forEach(c => {
    const cm = c.n * 10 / o.st;
    if (Math.abs(cm - o.circ) > o.circTol) add('vidde', c.step, `${label[c.piece] || 'Votten'}: ${c.n} m = ${num(cm)} cm rundt; bestillingen var ${num(o.circ)} cm (${num(o.hand)} cm rundt handen, pluss litt så den er god å ha på).`);
  });
  ribChecks(m, add);

  // The thumb: an opening in the palm (the second half of the round), not too wide, and a thumb about 40 % of the hand.
  const wastes = m.events.filter(e => e.kind === 'waste');
  if (wastes.length < 2) add('tommel', null, 'Oppskriften lager ikke tommelåpning på begge vottene.');
  wastes.forEach(w => {
    const half = w.total / 2;
    if (w.at < half || w.at + w.n > w.total) add('tommel', w.step, `Tommelåpningen på ${label[w.piece]} ligger på håndryggen; den skal ligge i håndflaten (den andre halvdelen av omgangen).`);
    if (w.n > half - 4) add('tommel', w.step, `Tommelåpningen er ${w.n} m, nesten hele håndflaten.`);
  });
  m.events.filter(e => e.kind === 'pickUp' && /^tommel/.test(e.piece)).forEach(pk => {
    const cm = pk.total * 10 / o.st, ratio = cm / o.circ;
    if (ratio < 0.32 || ratio > 0.5) add('tommel', pk.step, `Tommelen får ${pk.total} m = ${num(cm)} cm rundt, ${Math.round(ratio * 100)} % av handen; den skal være omtrent 40 %.`);
  });

  // Lengths: the hand above the cuff, and each thumb.
  ['vottH', 'vottV'].forEach(key => {
    const pc = m.pieces[key];
    if (!pc) return;
    const cm = ((pc.rows.hand || 0) + (pc.rows.topp || 0)) * 10 / o.rd;
    if (Math.abs(cm - o.length) > 1.5) add('lengde', null, `${label[key].replace(/^./, c => c.toUpperCase())} blir ${num(cm)} cm lang over vrangborden; bestillingen var ${num(o.length)} cm.`);
  });
  ['tommelH', 'tommelV'].forEach(key => {
    const pc = m.pieces[key];
    if (!pc) return;
    const cm = (pc.rows.tommel || 0) * 10 / o.rd;
    if (Math.abs(cm - o.thumbLen) > 1) add('lengde', null, `${label[key].replace(/^./, c => c.toUpperCase())} blir ${num(cm)} cm lang; bestillingen var ${num(o.thumbLen)} cm.`);
  });

  // The top: decreases at both sides, and a depth against the width: too fast and it is flat, too slow and pointed.
  const tops = m.events.filter(e => e.kind === 'dec' && /^vott/.test(e.piece));
  tops.forEach(d => { if (d.per !== 4) add('topp', d.step, `Toppen felles med 2 m på hver side, altså 4 m på hver fellingsomgang, men her felles ${d.per}.`); });
  ['vottH', 'vottV'].forEach(key => {
    const pc = m.pieces[key];
    if (!pc) return;
    const cast = casts.find(c => c.piece === key), w = cast ? cast.n * 10 / o.st : o.circ;
    const cm = (pc.rows.topp || 0) * 10 / o.rd;
    if (cm < 0.12 * w) add('topp', null, `Toppen på ${label[key]} blir bare ${num(cm)} cm: fellingene går for fort, og toppen blir flat.`);
    else if (cm > 0.27 * w) add('topp', null, `Toppen på ${label[key]} blir ${num(cm)} cm: fellingene går for sakte, og votten blir spiss.`);
  });

  // A pair: equal mittens, thumbs mirrored (one just after the middle of the round, the other just before the end).
  const H = m.pieces.vottH, V = m.pieces.vottV;
  if (!H || !V) add('par', null, 'Oppskriften strikker ikke begge vottene.');
  else {
    const cH = casts.find(c => c.piece === 'vottH'), cV = casts.find(c => c.piece === 'vottV');
    if (cH && cV && cH.n !== cV.n) add('par', cV.step, `Høyre vott har ${cH.n} m, venstre ${cV.n} m.`);
    ['mansjett', 'hand', 'topp'].forEach(ph => { if ((H.rows[ph] || 0) !== (V.rows[ph] || 0)) add('par', null, `${ph === 'mansjett' ? 'Mansjettene' : ph === 'hand' ? 'Hendene' : 'Toppene'} blir ulikt lange: ${H.rows[ph] || 0} og ${V.rows[ph] || 0} omg.`); });
    const tH = m.pieces.tommelH, tV = m.pieces.tommelV;
    if (tH && tV && (tH.rows.tommel || 0) !== (tV.rows.tommel || 0)) add('par', null, `Tomlene blir ulikt lange: ${tH.rows.tommel || 0} og ${tV.rows.tommel || 0} omg.`);
    const wH = wastes.find(w => w.piece === 'vottH'), wV = wastes.find(w => w.piece === 'vottV');
    if (wH && wV) {
      if (wH.at === wV.at) add('par', wV.step, 'Tommelåpningen ligger på samme sted på begge vottene, så det blir to høyre votter. Legg den på venstre vott speilvendt.');
      else if (wH.at - wH.total / 2 !== wV.total - (wV.at + wV.n)) add('par', wV.step, 'Tomlene sitter ikke speilvendt: de ligger ulikt langt fra siden.');
    }
  }

  const worstFloat = colourChecks(m, pattern, add, 'hand', 'handen');

  // Tops and thumbs gathered, nothing left on a needle.
  const gathers = m.events.filter(e => e.kind === 'gather');
  gathers.forEach(g => { if (g.total > (/^tommel/.test(g.piece) ? 10 : 12)) add('avslutning', g.step, `Det er ${g.total} m igjen når ${/^tommel/.test(g.piece) ? 'tommelen' : 'toppen'} skal trekkes sammen, og det blir et hull.`); });
  const live = Object.keys(m.pieces).filter(key => m.pieces[key].state !== 'off');
  if (live.length) add('avslutning', null, `Det står igjen masker på ${live.map(key => label[key] || key).join(' og ')}.`);

  const k = pattern.counts, cH = casts[0];
  const topCm = H ? (H.rows.topp || 0) * 10 / o.rd : 0, lenCm = H ? ((H.rows.hand || 0) + (H.rows.topp || 0)) * 10 / o.rd : 0;
  return verdict(MITT_CHECKS, issues, m, stepIndex, Object.assign({
    vidde: { text: cH ? `${cH.n} m = ${num(cH.n * 10 / o.st)} cm rundt, til ${num(o.hand)} cm hånd` : '' },
    vrangbord: { text: cH ? `${cH.n} m i ${o.R === 2 ? '1 r, 1 vr' : '2 r, 2 vr'}` : '' },
    tommel: { text: `Åpning på ${k.T} m i håndflaten, tommel på ${k.thumbSts} m` },
    lengde: { text: `${num(lenCm)} cm over vrangborden, tommel ${num(k.thumbRows * 10 / o.rd)} cm` },
    topp: { text: `${num(topCm)} cm topp, 2 m felt på hver side` },
    par: { text: 'Høyre og venstre, tomlene speilvendt' },
    avslutning: { text: `8 m på toppen, ${k.h2} m på tommelen` },
  }, colourNotes(pattern.colorwork, worstFloat, 'Ensfargede votter, uten mønsterbord')));
}

const SOCK_CHECKS = [
  ['trinn', 'Masketallet stemmer etter hvert trinn'],
  ['gyldig', 'Alle instruksjoner lar seg strikke'],
  ['vidde', 'Sokkene blir så vide som bestilt'],
  ['vrangbord', 'Vrangbordene går opp'],
  ['monster', 'Mønsterbordet går opp i masketallet'],
  ['farger', 'Høyst to farger på hver omgang'],
  ['flottorer', 'Ingen lange flottører'],
  ['navn', 'Navnet får plass foran på leggen'],
  ['hael', 'Hælklaffen og hælfellingen går opp'],
  ['kile', 'Kilen plukker opp hele hælklaffen og feller tilbake til leggens masketall'],
  ['lengde', 'Leggen og foten blir passe lange'],
  ['taa', 'Tåen blir rund, ikke flat eller spiss'],
  ['par', 'Sokkene blir et par: like store'],
  ['avslutning', 'Tåen trekkes pent sammen'],
];

function sockKontroll(pattern) {
  const o = pattern.order, issues = [];
  const add = (check, step, msg) => issues.push({ check, step, msg });
  const { m, stepIndex } = knitSteps(pattern, add);
  const label = { sokk1: 'den første sokken', sokk2: 'den andre sokken' };
  const Cap = s => s.replace(/^./, c => c.toUpperCase());
  const casts = m.events.filter(e => e.kind === 'castOn');

  // Width round the leg and foot.
  casts.forEach(c => {
    const cm = c.n * 10 / o.st;
    if (Math.abs(cm - o.circ) > o.circTol) add('vidde', c.step, `${Cap(label[c.piece] || 'sokken')}: ${c.n} m = ${num(cm)} cm rundt; bestillingen var ${num(o.circ)} cm (${num(o.foot)} cm rundt foten, minus litt så sokken sitter).`);
  });
  ribChecks(m, add);

  // The heel: a flap over half the round, about as many rows as stitches, turned so a third or more stays in the middle.
  const flaps = m.events.filter(e => e.kind === 'heelFlap'), turns = m.events.filter(e => e.kind === 'heelTurn');
  if (flaps.length < 2) add('hael', null, 'Oppskriften strikker ikke hælklaff på begge sokkene.');
  flaps.forEach(f => {
    const share = f.sts / f.total;
    if (share < 0.45 || share > 0.55) add('hael', f.step, `Hælklaffen på ${label[f.piece]} har ${f.sts} av ${f.total} m; den skal ha omtrent halvparten.`);
    if (Math.abs(f.rows - f.sts) > 4) add('hael', f.step, `Hælklaffen på ${label[f.piece]} er ${f.rows} pinner høy over ${f.sts} m; med løse kantmasker skal den ha omtrent like mange pinner som masker, ellers blir hælen for ${f.rows < f.sts ? 'grunn' : 'dyp'}.`);
    if (f.rows % 2) add('hael', f.step, `Hælklaffen på ${label[f.piece]} har ${f.rows} pinner; den skal slutte med en pinne fra vrangen (et partall), så hælfellingen begynner på retten.`);
  });
  turns.forEach(t => {
    if (t.after < t.before / 3 || t.after > 0.75 * t.before) add('hael', t.step, `Hælfellingen på ${label[t.piece]} gir ${t.after} m av ${t.before}; hælen blir ${t.after < t.before / 3 ? 'spiss' : 'flat'}.`);
  });

  // The gusset: one stitch per two flap rows on each side, and decreased back to the leg's stitch count.
  const gussets = m.events.filter(e => e.kind === 'gusset');
  gussets.forEach(g => {
    const want = g.flapRows / 2;
    if (Math.abs(g.pick - want) > 1) add('kile', g.step, `${Cap(label[g.piece])}: ${g.pick} m plukkes opp på hver side, men hælklaffen har ${want} kantmasker; det blir ${g.pick < want ? 'hull langs hælen' : 'for mange masker'}.`);
  });
  ['sokk1', 'sokk2'].forEach(key => {
    const g = gussets.find(e => e.piece === key), c = casts.find(e => e.piece === key);
    if (!g || !c) return;
    const decs = m.events.filter(e => e.kind === 'dec' && e.piece === key && e.gusset);
    const after = decs.length ? decs[decs.length - 1].after : g.total;
    if (after !== c.n) add('kile', decs.length ? decs[decs.length - 1].step : g.step, `Kilen på ${label[key]} ender på ${after} m, men leggen har ${c.n} m; foten blir ${after > c.n ? 'for vid' : 'for trang'}.`);
  });

  // Lengths: the leg from the cast-on edge, and the foot from the back of the heel (the heel turn runs along the sole).
  ['sokk1', 'sokk2'].forEach(key => {
    const pc = m.pieces[key];
    if (!pc) return;
    const leg = ((pc.rows.mansjett || 0) + (pc.rows.legg || 0)) * 10 / o.rd;
    if (Math.abs(leg - o.legLen) > 1.5) add('lengde', null, `Leggen på ${label[key]} blir ${num(leg)} cm; bestillingen var ${num(o.legLen)} cm.`);
    const foot = ((pc.turnRows || 0) + (pc.rows.fot || 0) + (pc.rows.taa || 0)) * 10 / o.rd;
    if (Math.abs(foot - o.footLen) > 1.5) add('lengde', null, `Foten på ${label[key]} blir ${num(foot)} cm fra hælen til tuppen; den skal være ${num(o.footLen)} cm (en centimeter kortere enn foten).`);
  });

  // The toe: decreases at both sides, and a depth against the width: too fast and it is flat, too slow and pointed.
  const toes = m.events.filter(e => e.kind === 'dec' && e.phase === 'taa');
  toes.forEach(d => { if (d.per !== 4) add('taa', d.step, `Tåen felles med 2 m på hver side, altså 4 m på hver fellingsomgang, men her felles ${d.per}.`); });
  ['sokk1', 'sokk2'].forEach(key => {
    const pc = m.pieces[key];
    if (!pc) return;
    const cast = casts.find(c => c.piece === key), w = cast ? cast.n * 10 / o.st : o.circ;
    const cm = (pc.rows.taa || 0) * 10 / o.rd;
    if (cm < 0.15 * w) add('taa', null, `Tåen på ${label[key]} blir bare ${num(cm)} cm: fellingene går for fort, og tåen blir flat.`);
    else if (cm > 0.3 * w) add('taa', null, `Tåen på ${label[key]} blir ${num(cm)} cm: fellingene går for sakte, og tåen blir spiss.`);
  });

  // A pair: two equal socks.
  const A = m.pieces.sokk1, B = m.pieces.sokk2;
  if (!A || !B) add('par', null, 'Oppskriften strikker ikke begge sokkene.');
  else {
    const c1 = casts.find(c => c.piece === 'sokk1'), c2 = casts.find(c => c.piece === 'sokk2');
    if (c1 && c2 && c1.n !== c2.n) add('par', c2.step, `Den første sokken har ${c1.n} m, den andre ${c2.n} m.`);
    const PH = { mansjett: 'Mansjettene', legg: 'Leggene', hael: 'Hælklaffene', fot: 'Føttene', taa: 'Tærne' };
    Object.keys(PH).forEach(ph => { if ((A.rows[ph] || 0) !== (B.rows[ph] || 0)) add('par', null, `${PH[ph]} blir ulikt lange: ${A.rows[ph] || 0} og ${B.rows[ph] || 0} omg.`); });
    if ((A.turnRows || 0) !== (B.turnRows || 0)) add('par', null, `Hælene felles ulikt: ${A.turnRows || 0} og ${B.turnRows || 0} vendepinner.`);
  }

  const worstFloat = colourChecks(m, pattern, add, 'legg', 'leggen');

  const gathers = m.events.filter(e => e.kind === 'gather');
  if (gathers.length < 2) add('avslutning', null, 'Tåen trekkes ikke sammen på begge sokkene.');
  gathers.forEach(g => { if (g.total > 12) add('avslutning', g.step, `Det er ${g.total} m igjen når tåen skal trekkes sammen, og det blir et hull.`); });
  const live = Object.keys(m.pieces).filter(key => m.pieces[key].state !== 'off');
  if (live.length) add('avslutning', null, `Det står igjen masker på ${live.map(key => label[key] || key).join(' og ')}.`);

  const k = pattern.counts, c1 = casts[0];
  const legCm = A ? ((A.rows.mansjett || 0) + (A.rows.legg || 0)) * 10 / o.rd : 0;
  const footCm = A ? ((A.turnRows || 0) + (A.rows.fot || 0) + (A.rows.taa || 0)) * 10 / o.rd : 0, toeCm = A ? (A.rows.taa || 0) * 10 / o.rd : 0;
  return verdict(SOCK_CHECKS, issues, m, stepIndex, Object.assign({
    vidde: { text: c1 ? `${c1.n} m = ${num(c1.n * 10 / o.st)} cm rundt, til ${num(o.foot)} cm fot` : '' },
    vrangbord: { text: c1 ? `${c1.n} m i ${o.R === 2 ? '1 r, 1 vr' : '2 r, 2 vr'}` : '' },
    hael: { text: `Klaff på ${k.H} m × ${k.flapRows} pinner, felt til ${k.heelSts} m` },
    kile: { text: `${k.pick} m opp på hver side, ${k.gussetDecs} kilefellinger til ${k.n} m` },
    lengde: { text: `Legg ${num(legCm)} cm, fot ${num(footCm)} cm` },
    taa: { text: `${num(toeCm)} cm tå, 2 m felt på hver side` },
    par: { text: 'To like sokker' },
    avslutning: { text: '8 m på tåen' },
  }, colourNotes(pattern.colorwork, worstFloat, 'Ensfargede sokker, uten mønsterbord')));
}

// The socks' typical draft: a gusset that picks up too few stitches along the flap while the text still counts them
// all, a toe that decreases every round from the start, and feet knitted 3 cm short.
function sockDraft(pattern) {
  const p = JSON.parse(JSON.stringify(pattern)), k = p.counts;
  const all = [].concat.apply([], p.sections.map(s => s.steps));
  all.filter(x => x.ops[0] && x.ops[0].op === 'gusset').forEach(x => {
    x.ops[0].pick = k.pick - 3;
    x.text = x.text.replace(/strikk opp (\d+) m langs/g, `strikk opp ${k.pick - 3} m langs`).replace(/Strikk opp (\d+) m langs/g, `Strikk opp ${k.pick - 3} m langs`);
  });
  all.filter(x => x.phase === 'taa' && x.ops[0] && x.ops[0].op === 'dec' && x.ops[0].every === 2).forEach(x => {
    x.ops[0].every = 1;
    x.text = x.text.replace('Strikk fellingsomgangen og så 1 omg glattstrikk. Gjenta disse 2 omgangene', 'Strikk fellingsomgangen på hver omgang,');
  });
  const short = Math.round(3 * p.order.rd / 10);
  all.filter(x => x.phase === 'fot' && x.ops[0] && x.ops[0].op === 'knitTo').forEach(x => {
    x.ops[0].rows -= short;
    x.text = x.text.replace(/\((\d+) omg fra kilemaskene\)/, `(${x.ops[0].rows} omg fra kilemaskene)`);
  });
  p.draft = true;
  return p;
}

// ─── a typical AI draft: the same pattern with the mistakes language models make ───────────────────
// Each mutation changes what the text says (and so what the knitter would do), not the checker. The
// Maskekontroll then has to find the mistakes on its own.

function aiDraft(pattern) {
  if (pattern.kind === 'lue') return hatDraft(pattern);
  if (pattern.kind === 'votter') return mittenDraft(pattern);
  if (pattern.kind === 'sokker') return sockDraft(pattern);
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

// The hat's typical draft: two stitches too many at the cast-on (the rib and the crown sections don't come out), a
// crown that decreases on every round from the start (a flat top that puckers), and too few decreases (a hole on top).
function hatDraft(pattern) {
  const p = JSON.parse(JSON.stringify(pattern)), k = p.counts;
  const all = [].concat.apply([], p.sections.map(s => s.steps));
  const cast = all.find(x => x.ops[0] && x.ops[0].op === 'castOn');
  cast.ops = [{ op: 'castOn', n: k.N + 2 }];
  cast.claim.total = k.N + 2;
  cast.text = cast.text.replace(`**${k.N} m**`, `**${k.N + 2} m**`);
  const slow = all.find(x => x.ops[0] && x.ops[0].op === 'dec' && x.ops[0].every === 2);
  if (slow) {
    slow.ops[0].every = 1;
    slow.text = slow.text.replace('Strikk fellingsomgangen og så 1 omg glattstrikk. Gjenta disse 2 omgangene til sammen', 'Strikk fellingsomgangen på hver omgang, til sammen');
  }
  const fast = all.find(x => x.ops[0] && x.ops[0].op === 'dec' && x !== slow);
  const gather = all.find(x => x.ops[0] && x.ops[0].op === 'gather');
  const cut = fast ? Math.min(3, fast.ops[0].times - 1) : 0;
  if (cut >= 2) {
    const t = fast.ops[0].times - cut, end = (2 + cut) * k.S;
    fast.ops[0].times = t;
    fast.text = fast.text.replace(/til sammen \d+ gang(?:er)? = \*\*\d+ m\*\*/, `til sammen ${t} ganger = **${end} m**`);
    fast.claim.total = end;
    gather.claim.total = end;
    gather.text = gather.text.replace(`de siste ${2 * k.S} m`, `de siste ${end} m`);
  }
  p.draft = true;
  return p;
}

// The mittens' typical draft: the left thumb placed exactly like the right one (two right mittens), a thumb that picks
// up no stitches in the corners while the text still counts them, and hands knitted 3 cm short.
function mittenDraft(pattern) {
  const p = JSON.parse(JSON.stringify(pattern)), k = p.counts;
  const all = [].concat.apply([], p.sections.map(s => s.steps));
  const wasteV = all.find(x => x.sub === 'Venstre vott' && x.ops[0] && x.ops[0].op === 'waste');
  if (wasteV) {
    wasteV.ops[0].at = k.half + 1;
    wasteV.text = `Tommelåpning: strikk de ${k.half} m på håndryggen og 1 m til. Strikk de neste **${k.T} m** med en hjelpetråd i en annen farge, sett dem tilbake på venstre pinne, og strikk dem på nytt med garnet. Strikk ut omgangen.`;
  }
  const pick = all.find(x => x.ops.some(op => op.op === 'pickUp'));
  if (pick) {
    pick.ops = pick.ops.map(op => op.op === 'pickUp' ? Object.assign({}, op, { n: 2 * k.T }) : op);
    pick.text = pick.text.replace(' Strikk opp 1 m i hver side av åpningen', '');
  }
  const short = Math.round(3 * p.order.rd / 10);
  all.filter(x => x.ops[0] && x.ops[0].op === 'knitTo').forEach(x => {
    x.ops[0].rows -= short;
    x.text = x.text.replace(/måler [\d,]+ cm over vrangborden \(\d+ omg\)/, `måler ${num(x.ops[0].rows * 10 / p.order.rd)} cm over vrangborden (${x.ops[0].rows} omg)`);
  });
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

  const other = [['kofte', 'kofter'], ['cardigan', 'kofter'], ['jakke', 'jakker'], ['hanske', 'hansker'], ['vante', 'vanter'],
    ['skjerf', 'skjerf'], ['vest', 'vester'], ['teppe', 'tepper'], ['sjal', 'sjal'], ['pannebånd', 'pannebånd']];
  other.forEach(([w, plural]) => { if (new RegExp(B + w).test(t) && unsupported.indexOf(plural) < 0) unsupported.push(plural); });
  const hat = has('lue|lua|luer|hue|topplue|toppluer|beanie|strikkelue');
  const mittWords = 'vott|votter|votten|vottene|votte|tommelvott|tommelvotter|selbuvotter|labber';
  const mitt = !hat && has(mittWords);
  if (hat && has(mittWords)) unsupported.push('votter (én ting om gangen)');      // one garment per design
  const sock = !hat && !mitt && has('sokk|sokker|sokken|sokkene|ullsokk|ullsokker|raggsokk|raggsokker|strømpe|strømper|knestrømper');
  if (sock) {
    spec.garment = 'sokker'; understood.push('Sokker');
    const age = t.match(/(\d{1,2})\s*(?:år|års)/), shoe = t.match(/(?:skostørrelse|sko|str\.?|størrelse)\s*(\d{2})/);
    if (age && +age[1] <= 4) { spec.size = 'barn2'; understood.push(`Barn, ${age[1]} år`); }
    else if (age && +age[1] <= 8) { spec.size = 'barn6'; understood.push(`Barn, ${age[1]} år`); }
    else if (shoe && +shoe[1] >= 22 && +shoe[1] <= 48) {
      const z = +shoe[1];
      spec.size = z <= 27 ? 'barn2' : z <= 32 ? 'barn6' : z <= 37 ? 'S' : z <= 40 ? 'M' : z <= 43 ? 'L' : 'XL'; understood.push(`Skostørrelse ${z}`);
    } else if (has('herre|mann|pappa|bestefar|morfar|farfar')) { spec.size = 'L'; understood.push('Herrestørrelse'); }
    if (has('raggsokk|raggsokker|tykke|tykk')) { spec.yarn = 'middels'; understood.push('Tykt sokkegarn'); }
    else spec.yarn = spec.yarn || 'tynt';
  }
  if (mitt) {
    spec.garment = 'votter'; understood.push('Votter');
    const age = t.match(/(\d{1,2})\s*(?:år|års)/);
    if (age && +age[1] <= 4) { spec.size = 'barn2'; understood.push(`Barn, ${age[1]} år`); }
    else if (age && +age[1] <= 8) { spec.size = 'barn6'; understood.push(`Barn, ${age[1]} år`); }
    else if (age && +age[1] <= 12) { spec.size = 'S'; understood.push(`${age[1]} år`); }
    else if (has('herre|mann|pappa|bestefar|morfar|farfar')) { spec.size = 'L'; understood.push('Herrestørrelse'); }
    if (has('lang mansjett|lange mansjetter|lang vrangbord|lange vrangborder')) { spec.cuff = 'lang'; understood.push('Lang mansjett'); }
  }
  if (hat) {
    spec.garment = 'lue'; understood.push('Lue');
    if (has('dusk|dusken|pompong|pompom|pom-pom')) { spec.pompom = true; understood.push('Dusk på toppen'); }
    if (has('brett|brettekant|oppbrett|oppbrettet|dobbel bremm')) { spec.brim = 'brett'; understood.push('Dobbel bremm'); }
    const age = t.match(/(\d{1,2})\s*(?:år|års)/), months = has('baby|spedbarn|nyfødt') || /\d{1,2}\s*(?:mnd|måneder)/.test(t);
    if (months) { spec.size = 'baby'; understood.push('Babystørrelse'); }
    else if (age && +age[1] <= 6) { spec.size = 'barn'; understood.push(`Barn, ${age[1]} år`); }
    else if (age && +age[1] <= 13) { spec.size = 'S'; understood.push(`${age[1]} år`); }
    const head = t.match(/(?:hode|hodeomkrets)\D{0,14}(\d{2})/);
    if (head && +head[1] >= 36 && +head[1] <= 66) {
      let best = HAT_SIZE_ORDER[0];
      HAT_SIZE_ORDER.forEach(z => { if (Math.abs(HAT_SIZES[z].head - head[1]) < Math.abs(HAT_SIZES[best].head - head[1])) best = z; });
      spec.size = best; spec.headAdj = +head[1] - HAT_SIZES[best].head; understood.push(`Hodeomkrets ${head[1]} cm`);
    }
  } else if (has('genser|raglan|raglangenser|sweater|pullover')) understood.push('Raglangenser');

  const sz = t.match(new RegExp(B + '(?:str\\.?|størrelse|size)\\s*(xxs|xs|s|m|l|xl|xxl|2xl|3xl|xxxl)' + E))
    || t.match(new RegExp(B + '(xxs|xs|xl|xxl|2xl|3xl|xxxl)' + E))
    || t.match(new RegExp(B + '(small|medium|large)' + E));
  if (sz && !((hat || mitt || sock) && spec.size)) {
    const map = { small: 'S', medium: 'M', large: 'L', '2xl': 'XXL', xxxl: '3XL', xxs: 'XS' };
    spec.size = map[sz[1]] || sz[1].toUpperCase();
    if (hat || mitt || sock) spec.size = { XS: 'S', XXL: 'XL', '3XL': 'XL' }[spec.size] || spec.size;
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
  else if (!hat && !mitt && !sock && has('oversized|overdimensjonert|ekstra vid|veldig romslig|stor og god')) { spec.fit = 'oversized'; understood.push('Oversized'); }
  else if (has('romslig|løs|løstsittende|vid|god plass|avslappet|slouch|slouchy')) { spec.fit = 'romslig'; understood.push(hat ? 'Romslig (slouch)' : 'Romslig'); }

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
  if (hat || mitt || sock) return { spec, understood, unsupported };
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

// The front of the body band as seen on the garment (display order), for previews. sewn: paint a name that is
// sewn on afterwards (maskesting) as it will look when done; crop: keep only the middle stitches.
function frontPreview(p, opts) {
  const o = opts || {}, cw = p.colorwork;
  if (!cw) return null;
  const B = p.counts.B, a = B / 4, b = 3 * B / 4;
  let rows = cw.body.rows.map(r => r.slice(a, b).split('').reverse().join(''));
  const pnl = cw.body.panel;
  if (o.sewn && cw.name && cw.name.technique === 'maskesting' && pnl) {
    rows = rows.map((r, ri) => {
      const nr = ri - cw.nTop;
      if (nr < 0 || nr >= FONT_H) return r;
      const arr = r.split('');
      for (let j = 0; j < cw.nameChart.w; j++) {
        if (cw.nameChart.rows[nr][j] !== '#') continue;
        const x = (b - 1) - (pnl.start + pnl.P - 1 - (j + NAME_PAD));
        if (x >= 0 && x < arr.length) arr[x] = cw.name.color;
      }
      return arr.join('');
    });
  }
  if (o.crop && o.crop < rows[0].length) {
    const c0 = Math.floor((rows[0].length - o.crop) / 2);
    rows = rows.map(r => r.slice(c0, c0 + o.crop));
  }
  return rows;
}

// One call for an AI design: read the spec, build the pattern, run the Maskekontroll. Used by the model trial.
function evaluateSpec(spec) {
  const f = fromSpec(spec);
  const all = (spec && spec.garment === 'lue' ? HAT_CHECKS : spec && spec.garment === 'votter' ? MITT_CHECKS : spec && spec.garment === 'sokker' ? SOCK_CHECKS : CHECKS).length;
  if (!f.ok) return { ok: false, stage: 'spec', passed: 0, total: all, failed: ['bestilling'], issues: f.issues.map(msg => ({ check: 'bestilling', msg })) };
  let p;
  try { p = build(f.input); } catch (e) { return { ok: false, stage: 'motor', passed: 0, total: all, failed: ['motor'], issues: [{ check: 'motor', msg: String(e && e.message || e) }] }; }
  const r = maskekontroll(p);
  return {
    ok: r.ok, stage: 'kontroll', passed: r.passed, total: r.total, failed: r.results.filter(x => !x.ok).map(x => x.id),
    issues: r.issues.map(i => ({ check: i.check, msg: i.msg })), notes: p.notes,
    kind: p.kind, finished: p.finished, order: p.order, counts: p.counts, materials: p.materials,
    preview: frontPreview(p, { sewn: true }), palette: f.palette, main: spec.main_color,
  };
}

root.TellaMotor = {
  SIZES, SIZE_ORDER, FITS, FIT_ORDER, YARNS, YARN_ORDER, CYC, NEEDLES, CHECKS,
  HAT_SIZES, HAT_SIZE_ORDER, HAT_FITS, HAT_FIT_ORDER, HAT_CHECKS, MITT_SIZES, MITT_SIZE_ORDER, MITT_FITS, MITT_FIT_ORDER, MITT_CHECKS,
  SOCK_SIZES, SOCK_SIZE_ORDER, SOCK_FITS, SOCK_FIT_ORDER, SOCK_YARNS, SOCK_CHECKS,
  resolve, raglan, resolveHat, lue, resolveMitten, votter, resolveSock, sokker, build, engineOf, LUE_ENGINE, VOTT_ENGINE, SOKK_ENGINE, maskekontroll, aiDraft, readOrder, Machine,
  FONT, nameChart, prepColorwork, composeBand, floats, fromSpec, evaluateSpec, frontPreview,
  roundPlan, ENGINE,
  gaugeFromSwatch, compareGauge, convertStitches, evenly, needleRow, cycFor, substitute,
  num, mm, loopCm,
};
})(typeof window !== 'undefined' ? window : this);
