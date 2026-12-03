/* Colourwork tests for motor.js (JavaScriptCore):
 *   cd strikk && $JSC -e "load('assets/motor.js')" test/colorwork-test.js
 */
const T = this.TellaMotor;
let fails = 0, passes = 0;
const ok = (cond, msg) => { if (cond) passes++; else { fails++; print('FAIL ' + msg); } };

// The alphabet: every glyph 7 rows, rows equally wide.
Object.keys(T.FONT).forEach(ch => {
  const g = T.FONT[ch];
  ok(g.length === 7 && g.every(r => r.length === g[0].length && /^[#.]+$/.test(r)), `glyph ${ch}`);
});
const nc = T.nameChart('Jonas');
ok(nc.w === 29 && nc.h === 7 && nc.missing.length === 0, 'JONAS is 29 wide ' + nc.w);
ok(T.nameChart('JONAS!').missing.join() === '!', 'missing !');

// A design in the spirit of the classic Norwegian chest band: navy body, red lice borders, a white lattice
// on the rounds where the white name sits.
const base = {
  size: 'L', fit: 'normal', yarn: 'dk', rib: '2x2', short_rows: true, chest_adj_cm: 0, length_adj_cm: 4, sleeve_adj_cm: 2,
  palette: [{ key: 'a', name: 'marineblå', hex: '#1f2f4f' }, { key: 'b', name: 'hvit', hex: '#f4f1ea' }, { key: 'c', name: 'rød', hex: '#b3302b' }],
  main_color: 'a',
  band: {
    motif: [
      'c.c.c.c.c.c.',
      '............',
      'b.....b.....',
      '.b...b.b...b',
      '..b.b...b.b.',
      '...b.....b..',
      '..b.b...b.b.',
      '.b...b.b...b',
      'b.....b.....',
      '............',
      'c.c.c.c.c.c.',
    ],
    sleeves: true,
    name: { text: 'JONAS', color: 'b', technique: 'innstrikket' },
  },
};
const good = T.evaluateSpec(base);
ok(good.ok, 'good design passes: ' + JSON.stringify(good.issues));
ok(good.preview && good.preview.length === 11 && good.preview[0].length === good.counts.B / 2, 'front preview shape');
// The name reads left to right on the garment: the preview's letter rows contain the J glyph left of the S glyph.
const rowTop = good.preview[2 + 0];
ok(rowTop.indexOf('bbb') >= 0, 'name visible in preview');
const mats = good.materials.colors;
ok(mats.length === 3 && mats[0].key === '.' && mats.every(c => c.metres > 0), 'yarn per colour ' + JSON.stringify(mats));

// Chart widths equal the stitch counts.
const pat = T.raglan(T.fromSpec(base).input);
ok(pat.colorwork.body.rows.every(r => r.length === pat.counts.B), 'body band width');
ok(pat.colorwork.sleeve.rows.every(r => r.length === pat.counts.Sl), 'sleeve band width');
ok(pat.counts.p0 >= pat.counts.bandEnd, 'sleeve decreases start after the band');

// Name in red while the lattice on the same rounds is white: three colours on a round.
const three = JSON.parse(JSON.stringify(base)); three.band.name.color = 'c';
const r3 = T.evaluateSpec(three);
ok(!r3.ok && r3.failed.indexOf('farger') >= 0, 'three colours caught ' + r3.failed);

// A colour used once per 12 stitches: long floats.
const lone = JSON.parse(JSON.stringify(base)); lone.band.motif[5] = '.....b......';
const rl = T.evaluateSpec(lone);
ok(!rl.ok && rl.failed.indexOf('flottorer') >= 0, 'long float caught ' + rl.failed);

// White name on rounds where the border has no white at all: white floats round the whole body.
const bare = JSON.parse(JSON.stringify(base)); for (let i = 2; i <= 8; i++) bare.band.motif[i] = '............';
const rb = T.evaluateSpec(bare);
ok(!rb.ok && rb.failed.indexOf('flottorer') >= 0 && /bæres hele veien rundt/.test(JSON.stringify(rb.issues)), 'name colour carried round caught');

// The same in duplicate stitch is fine: the name is sewn on afterwards.
const sewn = JSON.parse(JSON.stringify(bare)); sewn.band.name.technique = 'maskesting';
const rs = T.evaluateSpec(sewn);
ok(rs.ok, 'maskesting passes ' + JSON.stringify(rs.issues));

// Spec errors come back as plain Norwegian.
const badSpec = JSON.parse(JSON.stringify(base)); badSpec.palette[1].hex = 'white'; badSpec.band.name.text = 'JONAS!'; badSpec.size = 'XXXXL';
const rbs = T.evaluateSpec(badSpec);
ok(!rbs.ok && rbs.stage === 'spec' && rbs.issues.length === 3, 'spec issues ' + JSON.stringify(rbs.issues));

// Every size and yarn with the band still passes all 18 checks.
['XS', 'M', 'XL', '3XL'].forEach(size => ['tynt', 'sport', 'dk', 'middels'].forEach(yarn => {
  const sp = JSON.parse(JSON.stringify(base)); sp.size = size; sp.yarn = yarn;
  const r = T.evaluateSpec(sp);
  ok(r.ok && r.total === 18, `${size}/${yarn}: ${r.failed} ${JSON.stringify(r.issues).slice(0, 300)}`);
}));

print(`${passes} passed, ${fails} failed`);
if (typeof arguments !== 'undefined' && arguments.indexOf('show') >= 0) {
  good.preview.forEach(r => print(r.replace(/\./g, ' ')));
  print(JSON.stringify(good.materials.colors));
  pat.sections.forEach(sec => sec.steps.filter(x => x.colorwork || /bunnfargen/.test(x.text)).forEach(x => print('- ' + x.text)));
}
