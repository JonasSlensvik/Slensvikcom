/* Socks (motor.js sokker): every variant passes every check, the typical AI draft is caught, the round plan agrees
 * with the simulator piece by piece, and specs and orders for socks are read right. JavaScriptCore:
 *   cd strikk && $JSC -e "load('assets/motor.js')" test/sock-test.js [-- show]
 */
const T = this.TellaMotor;
let fails = 0, passes = 0;
const ok = (cond, msg) => { if (cond) passes++; else { fails++; if (fails < 40) print('FAIL ' + msg); } };

function checkPlan(p, label) {
  const plan = T.roundPlan(p);
  const m = new T.Machine();
  p.sections.forEach(sec => sec.steps.forEach(x => { m.step = x.id; x.ops.forEach(o => m.run(o, x.phase)); }));
  ['sokk1', 'sokk2'].forEach(piece => ['mansjett', 'legg', 'fot', 'taa'].forEach(phase => {
    const n = plan.filter(t => t.kind === 'round' && t.piece === piece && t.phase === phase).length, want = m.pieces[piece].rows[phase] || 0;
    ok(n === want, `${label}: ${piece}/${phase} has ${n} rounds, the simulator ${want}`);
  }));
  ['sokk1', 'sokk2'].forEach(piece => {
    const rows = plan.filter(t => t.kind === 'row' && t.piece === piece).length;
    ok(rows === p.counts.flapRows + p.counts.turnRows, `${label}: ${piece} has ${rows} heel rows, want ${p.counts.flapRows + p.counts.turnRows}`);
    ok(m.pieces[piece].turnRows === p.counts.turnRows, `${label}: turn rows ${m.pieces[piece].turnRows} vs ${p.counts.turnRows}`);
  });
  p.sections.forEach(sec => sec.steps.forEach(x => {
    if (!x.claim) return;
    const last = plan.filter(t => t.step === x.id).pop();
    ok(last && (x.claim.off ? last.off : last.sts === x.claim.total), `${label}: step ${x.id} ends on ${last && last.sts}, claims ${x.claim.total}`);
  }));
  ok(plan[0].title === 'Legg opp' && plan[plan.length - 1].kind === 'action', `${label}: starts with the cast-on, ends with an action`);
  ok(plan.filter(t => t.off).length === 2, `${label}: two toes gathered`);
  ok(plan.every(t => t.phase === 'ferdig' || /^(Første|Andre) sokk, /.test(t.part)), `${label}: each task says which sock`);
  plan.filter(t => t.title === 'Fellingsomgang').forEach(t => {
    const mm = t.text.match(/strikk 1 m, 2 m vridd rett sammen, strikk (\d+) m, 2 m rett sammen, strikk 1 m = (\d+) m/);
    ok(mm && 2 * (+mm[1] + 4) === +mm[2] && +mm[2] === t.sts, `${label}: toe decrease text ${t.text}`);
  });
  plan.filter(t => t.title === 'Kilefelling').forEach(t => { ok(/= (\d+) m\.$/.test(t.text) && +t.text.match(/= (\d+) m\.$/)[1] === t.sts, `${label}: gusset text ${t.text}`); });
  ok(plan.every((t, i) => t.i === i && t.title && t.text && t.part && t.ofStep), `${label}: task fields`);
  if (p.colorwork) {
    const band = plan.filter(t => t.cw);
    ok(band.length === 2 * p.colorwork.H, `${label}: band rounds on both socks`);
    band.forEach(t => {
      const n = t.cw.segs.reduce((a, s) => a + (s.to - s.from), 0);
      if (n !== t.sts) ok(false, `${label}: band round ${t.cw.r} covers ${n} of ${t.sts}`);
    });
  }
}

// 1. Every size × fit × yarn × rib passes all checks.
let variants = 0;
T.SOCK_SIZE_ORDER.forEach(size => T.SOCK_FIT_ORDER.forEach(fit => T.SOCK_YARNS.forEach(yarn => ['2x2', '1x1'].forEach(rib => [0, 4, -3].forEach(adj => {
  const input = { garment: 'sokker', size, fit, yarn, rib, legAdj: adj, lengthAdj: adj > 0 ? 2 : -2 };
  const label = `${size}/${fit}/${yarn}/${rib}/${adj}`;
  const p = T.build(input), r = T.maskekontroll(p);
  variants++;
  ok(p.kind === 'sokker' && r.total === T.SOCK_CHECKS.length, `${label}: kind ${p.kind}, ${r.total} checks`);
  ok(r.ok, `${label}: ${r.issues.map(i => i.check + ': ' + i.msg).join(' | ')}`);
  checkPlan(p, label);
  ok(T.engineOf(input) === T.SOKK_ENGINE, `${label}: engine`);
})))));

// 2. Colourwork: a border, with and without a name, on a few sizes.
const motif = ['a.a.a.', '......', '.a..a.', 'aa..aa', '.a..a.', 'a.aa.a', '.a..a.', 'aa..aa', '.a..a.', '......', 'a.a.a.'];
const motif4 = ['a...', '.a.a', '..a.', '.a.a', 'a...'];
const palette = { m: { name: 'grå', hex: '#888888' }, a: { name: 'hvit', hex: '#ffffff' }, r: { name: 'rød', hex: '#aa2222' } };
let cwN = 0;
['barn6', 'S', 'M', 'L', 'XL'].forEach(size => ['tynt', 'sport'].forEach(yarn => [null, { text: 'JS', color: 'a', technique: 'innstrikket' }].forEach(name => {
  if (name && size === 'XL') return;     // this 6-stitch border floats 8 grey stitches at the XL width: a real issue, the checker says so
  const input = { garment: 'sokker', size, fit: 'normal', yarn, rib: '2x2', colorwork: { motif: !name && (size === 'XL' || size === 'barn6') ? motif4 : motif, palette, main: 'm', name } };
  const p = T.build(input), r = T.maskekontroll(p), label = `cw ${size}/${yarn}/${name ? name.text : '-'}`;
  cwN++;
  ok(r.ok, `${label}: ${r.issues.map(i => i.check + ': ' + i.msg).join(' | ')}`);
  checkPlan(p, label);
})));

// 3. The typical AI draft is caught: trinn/kile (gusset short), taa (flat toe), lengde (feet short).
['S', 'M', 'L'].forEach(size => {
  const p = T.build({ garment: 'sokker', size, fit: 'normal', yarn: 'tynt', rib: '2x2' });
  const d = T.aiDraft(p), r = T.maskekontroll(d), failed = r.results.filter(x => !x.ok).map(x => x.id);
  ['kile', 'lengde', 'taa'].forEach(c => ok(failed.indexOf(c) >= 0, `draft ${size}: ${c} should fail (failed: ${failed})`));
  ok(failed.indexOf('par') < 0, `draft ${size}: both socks are wrong the same way, still a pair`);
});
// Two different socks, and a flap over the whole round, are caught.
(() => {
  const p = JSON.parse(JSON.stringify(T.build({ garment: 'sokker', size: 'M', fit: 'normal', yarn: 'tynt', rib: '2x2' })));
  const steps = [].concat.apply([], p.sections.map(s => s.steps));
  const flap2 = steps.filter(x => x.ops[0] && x.ops[0].op === 'heelFlap')[1];
  flap2.ops[0].rows -= 6;
  const r = T.maskekontroll(p), failed = r.results.filter(x => !x.ok).map(x => x.id);
  ok(failed.indexOf('par') >= 0 && failed.indexOf('hael') >= 0, `short second flap: par + hael fail (${failed})`);
})();

// 4. Specs and orders.
const spec = { garment: 'sokker', size: 'L', fit: 'normal', yarn: 'tynt', rib: '2x2', main_color: 'm', palette: [{ key: 'm', name: 'grå', hex: '#888888' }, { key: 'a', name: 'hvit', hex: '#ffffff' }],
  band: { motif: ['m a m', 'aaaaa'].map(r => r.replace(/ /g, 'm')).concat(['mamam']), name: null }, leg_adj_cm: 3, foot_adj_cm: 1 };
const ev = T.evaluateSpec(spec);
ok(ev.ok && ev.total === T.SOCK_CHECKS.length && ev.kind === 'sokker', `evaluateSpec: ${JSON.stringify(ev.issues)}`);
ok(!T.fromSpec(Object.assign({}, spec, { size: 'XXL' })).ok, 'a sweater size on socks is refused');
ok(!T.fromSpec(Object.assign({}, spec, { yarn: 'tykt' })).ok, 'chunky socks are refused');
ok(!T.fromSpec(Object.assign({}, spec, { leg_adj_cm: 30 })).ok, 'leg_adj_cm out of range is refused');
const o1 = T.readOrder('Ullsokker til pappa, skostørrelse 44, tynt garn');
ok(o1.spec.garment === 'sokker' && o1.spec.size === 'XL' && o1.spec.yarn === 'tynt', `order 1: ${JSON.stringify(o1.spec)}`);
const o2 = T.readOrder('raggsokker til en på 6 år');
ok(o2.spec.garment === 'sokker' && o2.spec.size === 'barn6' && o2.spec.yarn === 'middels', `order 2: ${JSON.stringify(o2.spec)}`);
ok(T.readOrder('en lue og sokker').spec.garment === 'lue', 'a hat order stays a hat');

if (typeof arguments !== 'undefined' && arguments.indexOf('show') >= 0) {
  const p = T.build({ garment: 'sokker', size: 'M', fit: 'normal', yarn: 'tynt', rib: '2x2' });
  print(JSON.stringify(p.counts)); print(JSON.stringify(p.finished));
  p.sections.forEach(s => { print('## ' + s.title); s.steps.forEach(x => print('- ' + x.text)); });
  print(JSON.stringify(T.maskekontroll(p).results.map(r => [r.id, r.ok, r.note])));
}
print(`${variants} variants, ${cwN} colourwork pairs: ${passes} passed, ${fails} failed`);
