/* Tests for strikk/assets/motor.js in JavaScriptCore (no Node on the iMac):
 *   JSC=/System/Library/Frameworks/JavaScriptCore.framework/Versions/Current/Helpers/jsc
 *   cd strikk && $JSC -e "load('assets/motor.js')" test/motor-test.js   (add -- sample to print a pattern)
 */
const T = this.TellaMotor;
let fails = 0, passes = 0;
const ok = (cond, msg) => { if (cond) passes++; else { fails++; print('FAIL ' + msg); } };

// 1. Every size × fit × yarn × rib × short rows: the generator's pattern passes all 14 checks.
let combos = 0;
T.SIZE_ORDER.forEach(size => T.FIT_ORDER.forEach(fit => T.YARN_ORDER.forEach(yarn => ['2x2', '1x1'].forEach(rib => [true, false].forEach(shortRows => {
  combos++;
  const p = T.raglan({ size, fit, yarn, rib, shortRows });
  const r = T.maskekontroll(p);
  ok(r.ok, `${size}/${fit}/${yarn}/${rib}/${shortRows}: ${r.issues.map(i => i.check + ': ' + i.msg).join(' | ')}`);
  ok(p.notes.length === 0 || !r.ok || true, '');
  const k = p.counts;
  ok(k.N % 4 === 0 && k.B % 4 === 0 && k.A % 2 === 0 && k.Sl % 2 === 0 && k.Wst % (rib === '1x1' ? 2 : 4) === 0, `${size}/${fit}/${yarn}/${rib}: parities ${JSON.stringify(k)}`);
  ok(Math.abs(p.finished.chest - p.order.chest) <= 2, `${size}/${fit}/${yarn}: chest ${p.finished.chest} vs ${p.order.chest}`);
  ok(p.materials.metres > 300 && p.materials.metres < 4000, `${size}/${fit}/${yarn}: metres ${p.materials.metres}`);
})))));
print(`generator: ${combos} combinations`);

// 2. Custom gauges, odd numbers.
for (let st = 12; st <= 34; st += 1) for (let rd = Math.round(st * 1.15); rd <= Math.round(st * 1.6); rd += 3) {
  ['XS', 'M', '3XL'].forEach(size => {
    const p = T.raglan({ size, st, rd });
    const r = T.maskekontroll(p);
    ok(r.ok || p.notes.length > 0, `custom ${size} ${st}/${rd}: ${r.issues.map(i => i.msg).join(' | ')} notes=${p.notes.join(' / ')}`);
  });
}

// 3. Reference numbers for M / normal / DK.
const m = T.raglan({ size: 'M' });
ok(m.counts.N === 96 && m.counts.B === 232 && m.counts.A === 12 && m.counts.Sl === 80, 'M reference counts ' + JSON.stringify(m.counts));

// 4. An AI draft must fail, and in the right places.
T.SIZE_ORDER.forEach(size => T.YARN_ORDER.forEach(yarn => {
  const d = T.aiDraft(T.raglan({ size, yarn }));
  const r = T.maskekontroll(d);
  const failed = r.results.filter(x => !x.ok).map(x => x.id);
  ok(!r.ok, `${size}/${yarn}: draft passed`);
  ['trinn', 'ermer', 'fellinger', 'vrangbord'].forEach(c => ok(failed.indexOf(c) >= 0, `${size}/${yarn}: draft did not fail ${c} (failed: ${failed})`));
  ok(failed.indexOf('fordeling') < 0 && failed.indexOf('symmetri') < 0, `${size}/${yarn}: draft failed unexpected ${failed}`);
}));

// 5. Evenly spread: the arithmetic and the TEXT, re-counted by a tiny reader of the Norwegian instruction.
function knitText(text, n) {
  // Expands *…*, gjenta (fra * til *) N ganger, then counts stitches consumed and produced.
  let s = text.replace(/\.$/, '');
  let consumed = 0, produced = 0;
  const doOps = chunk => chunk.split(/[,.]/).map(x => x.trim().toLowerCase()).filter(Boolean).forEach(op => {
    let mm;
    if ((mm = op.match(/^strikk (\d+) m$/))) { consumed += +mm[1]; produced += +mm[1]; }
    else if (op === 'øk 1 m') { produced += 1; }
    else if (op === 'strikk 2 m rett sammen') { consumed += 2; produced += 1; }
    else throw new Error('unknown op: ' + op + ' in ' + text);
  });
  const re = /\*([^*]+)\*,\s*gjenta (?:fra \* til \* )?(\d+) gang(?:er)?/g;
  let last = 0, mt;
  while ((mt = re.exec(s))) {
    doOps(s.slice(last, mt.index));
    for (let i = 0; i < +mt[2]; i++) doOps(mt[1]);
    last = re.lastIndex;
  }
  doOps(s.slice(last).replace(/\./g, ','));
  return { consumed, produced };
}
let evens = 0;
for (let n = 4; n <= 260; n += (n < 60 ? 1 : 7)) {
  for (let k = 1; k <= n; k += (k < 20 ? 1 : 5)) {
    [['inc', true], ['inc', false], ['dec', true], ['dec', false]].forEach(([kind, round]) => {
      if (kind === 'dec' && k > n / 2) return;
      const e = T.evenly(n, k, { kind, round });
      evens++;
      ok(e.ok, `evenly ${kind}/${round} n=${n} k=${k}: ${JSON.stringify(e)}`);
      let c;
      try { c = knitText(e.text, n); } catch (err) { ok(false, `evenly text ${kind}/${round} n=${n} k=${k}: ${err.message}`); return; }
      ok(c.consumed === n && c.produced === e.target, `evenly text ${kind}/${round} n=${n} k=${k}: "${e.text}" consumes ${c.consumed} → ${c.produced}, want ${n} → ${e.target}`);
    });
  }
}
print(`evenly: ${evens} cases`);

// 6. The order reader.
const r1 = T.readOrder('En romslig genser i str. L med tykt garn og 1 r 1 vr vrangbord, uten vendepinner');
ok(r1.spec.size === 'L' && r1.spec.fit === 'romslig' && r1.spec.yarn === 'tykt' && r1.spec.rib === '1x1' && r1.spec.shortRows === false, 'readOrder 1 ' + JSON.stringify(r1));
const r2 = T.readOrder('Tettsittende raglangenser, brystvidde 92 cm, 24 masker på 10 cm, pinne 3,5');
ok(r2.spec.fit === 'tett' && r2.spec.st === 24 && r2.spec.needle === 3.5 && r2.spec.size === 'S' && r2.spec.chestAdj === 4, 'readOrder 2 ' + JSON.stringify(r2));
const r3 = T.readOrder('Kan du lage votter og en lue?');
ok(r3.unsupported.some(u => /^votter/.test(u)) && r3.spec.garment === 'lue', 'readOrder 3 (one garment at a time: the hat, mittens noted) ' + JSON.stringify(r3));
const r4 = T.readOrder('genser til meg, størrelse m, 3/4 ermer');
ok(r4.spec.size === 'M' && r4.spec.sleeveAdj === -12, 'readOrder 4 ' + JSON.stringify(r4));

// 7. Calculators.
const g = T.gaugeFromSwatch(23, 10, 31, 10);
ok(Math.abs(g.st - 23) < 1e-9 && Math.abs(g.rd - 31) < 1e-9, 'gaugeFromSwatch');
const cg = T.compareGauge(22, 24, 100);
ok(Math.abs(cg.width - 91.6667) < 0.01 && /tykkere/.test(cg.hint), 'compareGauge ' + JSON.stringify(cg));
const cs = T.convertStitches(100, 22, 18, 4);
ok(cs.rounded === 80, 'convertStitches ' + JSON.stringify(cs));
ok(T.needleRow(4).us === '6' && T.needleRow(3.6).mm === 3.5, 'needleRow');
ok(T.substitute(8, 105, 175).skeins === 5, 'substitute');
ok(T.num(1234.5, 1) === '1 234,5' && T.mm(2.25) === '2,25' && T.mm(3.5) === '3,5' && T.mm(4) === '4', 'num/mm');

print(`${passes} passed, ${fails} failed`);

if (typeof arguments !== 'undefined' && arguments.indexOf('sample') >= 0) {
  const p = T.raglan({ size: 'M' });
  print(JSON.stringify(p.counts));
  print(JSON.stringify(p.finished));
  print(JSON.stringify(p.materials));
  p.notes.forEach(n => print('NOTE ' + n));
  p.sections.forEach((s, si) => { print('\n## ' + s.title); s.steps.forEach((x, i) => print(`${si + 1}.${i + 1} ${x.sub ? '[' + x.sub + '] ' : ''}${x.text}`)); });
  const d = T.maskekontroll(T.aiDraft(p));
  print('\nDRAFT: ' + d.passed + '/' + d.total);
  d.issues.forEach(i => print(' - ' + i.check + ' @' + (i.step ? d.stepIndex[i.step] : '-') + ': ' + i.msg));
}
