/* sky.js — the weather and the heat on the World page's globe (28 Dec 2026; ENEXT docs/watch.md). Drawn over the land and under ships, sites and names:
     clouds   what weather satellites see, every three hours (contains modified EUMETSAT data, through Live Cloud Maps, CC0)
     rain     what NASA's rain satellites measured, about five hours ago (GPM IMERG, through GIBS); snow is pale violet
     wind     ten metres up, from NOAA's model for this hour (api.globe_layers): streaks that move with it, amber from gale, red from storm. They ride on
              the globe, and only the clock moves them: turning or zooming takes them along with the land and never makes the wind blow faster
     heat     every hot spot two NASA satellites saw in the last 24 hours (FIRMS, api.globe_layers): fires, flares, smelters, volcanoes
   Clouds, rain and heat are drawn by the graphics card into one picture that is kept until the view changes; only the wind moves.
     const sky = Sky.create({ reduce, phone, api, onLoad })     sky.on = { clouds, rain, wind, heat }     sky.draw(ctx, view, now)
     sky.windAt(lon, lat) → { ms, from } | null     sky.heatAt(lon, lat, degrees) → { mw, lon, lat } | null     view = { lon, lat, R, cx, cy, W, H, zoom } */
(function () {
  'use strict';
  const RAD = Math.PI / 180, CLOUD = (w) => `https://clouds.matteason.co.uk/images/${w}x${w / 2}/clouds.jpg?t=${Math.floor(Date.now() / 108e5)}`;      // a new picture every three hours
  const RAIN = (w) => `https://gibs.earthdata.nasa.gov/wms/epsg4326/best/wms.cgi?SERVICE=WMS&VERSION=1.3.0&REQUEST=GetMap&LAYERS=IMERG_Precipitation_Rate&STYLES=&CRS=EPSG:4326&BBOX=-90,-180,90,180&WIDTH=${w}&HEIGHT=${w / 2}&FORMAT=image/png&TRANSPARENT=TRUE`;

  const QUAD = 'attribute vec2 a; void main(){ gl_Position = vec4(a, 0., 1.); }';
  // every pixel of the disc back to its place on earth, then what the satellites saw there
  const SKY = `precision highp float; uniform vec2 uC, uV; uniform float uR, uD, uA, uB, uH; uniform sampler2D tC, tR, tM;
    void main(){ vec2 p = (gl_FragCoord.xy / uD - uC) / uR; float r = dot(p, p); if (r > 1.) discard; float z = sqrt(1. - r), s = sin(uV.y), c = cos(uV.y);
      float lat = asin(clamp(p.y * c + z * s, -1., 1.)), lon = uV.x + atan(p.x, z * c - p.y * s), la = abs(lat); vec2 uv = vec2(lon / 6.2831853 + .5, .5 - lat / 3.14159265); float rim = smoothstep(0., .3, z); vec4 o = vec4(0.);
      if (uA > 0.) { float k = texture2D(tC, uv).r, m = texture2D(tM, uv).r, cold = smoothstep(.55, .95, la);      // cold ground is as white as cloud to a heat camera: in the north, cloud is what stands out from its surroundings
        float a = mix(smoothstep(.40, .97, k), smoothstep(.015, .20, k - m) * .85, cold) * uA * rim * mix(1., .4, smoothstep(1.2, 1.42, la)); o = vec4(vec3(.80, .87, .97) * a, a); }
      if (uB > 0.) { vec4 q = texture2D(tR, uv); if (q.a > .02) { vec3 e = q.rgb / q.a; float t = clamp(e.r * (.62 + .38 * (1. - e.g)), 0., 1.); bool snow = e.b > max(e.r, e.g * .92); vec3 w = snow ? vec3(.80, .76, 1.) : t < .45 ? mix(vec3(.13, .47, .96), vec3(.42, .90, 1.), t / .45) : mix(vec3(1., .78, .30), vec3(1., .33, .36), (t - .45) / .55);
        float a = q.a * uB * rim * (snow ? .42 : .5 + .5 * t); o = vec4(w * a, a) + o * (1. - a); } }
      gl_FragColor = o * uH; }`;
  // a glow for every hot spot, sized by its strength; behind the globe it is thrown away
  const HOT = `attribute vec3 a; uniform vec2 uC, uV, uW; uniform float uR, uD, uZ; varying float h;
    void main(){ float l = radians(a.x) - uV.x, p = radians(a.y), s = sin(uV.y), c = cos(uV.y), z = s * sin(p) + c * cos(p) * cos(l); vec2 q = (uC + vec2(cos(p) * sin(l), c * sin(p) - s * cos(p) * cos(l)) * uR) / uW * 2. - 1.;
      gl_Position = z > .03 ? vec4(q, 0., 1.) : vec4(3., 3., 0., 1.); h = clamp(log2(1. + a.z) / 9., 0., 1.); gl_PointSize = uD * (2.0 + 6.4 * h) * uZ; }`;
  const GLOW = `precision mediump float; varying float h; void main(){ float d = length(gl_PointCoord - .5) * 2.; if (d > 1.) discard; float a = pow(1. - d, 1.7) * (.42 + .5 * h) + (d < .28 ? .35 : 0.); gl_FragColor = vec4(mix(vec3(1., .40, .10), vec3(1., .86, .58), h * .9 + (d < .28 ? .25 : 0.)) * a, a * .55); }`;
  // a ribbon for every streak: its last places on earth, widest and brightest at the head. a, b, c: the place before, this one, the next; e: which side, and how many places back
  const GUST = `precision highp float; attribute vec4 a, b, c; attribute vec2 e; uniform mat3 uM; uniform vec2 uC, uW; uniform float uR, uD, uP, uG, uL; varying vec4 ink; varying vec2 w;
    void main(){ vec3 p = uM * b.xyz; vec2 d = (uM * (a.xyz - c.xyz)).xy; float l = length(d); vec2 side = l > 1e-7 ? vec2(-d.y, d.x) / l : vec2(0.);
      float ms = floor(b.w) * .25, young = fract(b.w) / .98, k = 1. - clamp((e.y < .5 ? 0. : uP + (e.y - 1.) * uG) / uL, 0., 1.), hw = (ms < 17. ? .50 + .010 * ms : .82) * (.40 + .60 * k), out_ = hw + .5 / uD;
      gl_Position = vec4((uC + p.xy * uR + side * e.x * out_) / uW * 2. - 1., 0., 1.);
      vec3 rgb = ms < 17. ? mix(vec3(.56, .77, .92), vec3(.94, .98, 1.), smoothstep(4., 16., ms)) : ms < 25. ? vec3(1., .77, .41) : vec3(1., .44, .41);
      float al = (ms < 17. ? mix(.26, .88, smoothstep(2., 15., ms)) : .96) * pow(k, 1.35) * young * smoothstep(.03, .24, p.z); ink = vec4(rgb * al, al); w = vec2(e.x * out_, out_); }`;
  const LINE = `precision mediump float; uniform float uE; varying vec4 ink; varying vec2 w; void main(){ gl_FragColor = ink * clamp((w.y - abs(w.x)) * uE, 0., 1.); }`;

  function create({ reduce, phone, api, onLoad }) {
    const on = { clouds: true, rain: true, wind: true, heat: true }, ok = { clouds: false, rain: false, wind: false, heat: false }, at = {}, D = Math.min(window.devicePixelRatio || 1, phone ? 1.5 : 1.75);
    const how = { alpha: true, premultipliedAlpha: true, antialias: false }, cv = document.createElement('canvas'), gl = cv.getContext('webgl', Object.assign({ preserveDrawingBuffer: true }, how)), pics = {};
    const wv = document.createElement('canvas'), wg = gl && wv.getContext('webgl', Object.assign({ preserveDrawingBuffer: true }, how)), wx = wg ? null : wv.getContext('2d'); let P = null, Q = null, buf = null, pts = null, n = 0, texC = null, texR = null, texM = null, key = '', dirty = true, slow = 0, A = null;
    const program = (g, v, f, names) => { const p = g.createProgram(); for (const [t, src] of [[g.VERTEX_SHADER, v], [g.FRAGMENT_SHADER, f]]) { const o = g.createShader(t); g.shaderSource(o, src); g.compileShader(o); if (!g.getShaderParameter(o, g.COMPILE_STATUS) && !g.isContextLost()) console.error('sky', g.getShaderInfoLog(o)); g.attachShader(p, o); }
      g.linkProgram(p); const u = {}, a = {}; for (let i = 0; i < g.getProgramParameter(p, g.ACTIVE_UNIFORMS); i++) { const k = g.getActiveUniform(p, i).name; u[k] = g.getUniformLocation(p, k); } for (const k of names) a[k] = g.getAttribLocation(p, k); g.enable(g.BLEND); g.blendFunc(g.ONE, g.ONE_MINUS_SRC_ALPHA); return { p, u, a }; };
    const full = (g, b, data) => { g.bindBuffer(g.ARRAY_BUFFER, b); g.bufferData(g.ARRAY_BUFFER, data, g.STATIC_DRAW); return b; };
    function wake() { P = program(gl, QUAD, SKY, ['a']); Q = program(gl, HOT, GLOW, ['a']); buf = full(gl, gl.createBuffer(), new Float32Array([-1, -1, 3, -1, -1, 3])); for (const k in pics) paint(k); if (H) pts = full(gl, gl.createBuffer(), H); dirty = true; }
    function wakeWind() { A = program(wg, GUST, LINE, ['a', 'b', 'c', 'e']); A.v = wg.createBuffer(); A.e = null; }
    const done = (k, t) => { ok[k] = true; at[k] = t; dirty = true; if (onLoad) onLoad(k); };
    const texture = (im) => { const t = gl.createTexture(); gl.bindTexture(gl.TEXTURE_2D, t); gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, im); gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.REPEAT); gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE); gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR); gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR); return t; };
    function paint(k) { const im = pics[k]; gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, k === 'rain'); if (k === 'rain') { texR = texture(im); return; } texC = texture(im); const c = document.createElement('canvas'); c.width = 64; c.height = 32; const q = c.getContext('2d'); q.imageSmoothingQuality = 'high'; q.drawImage(im, 0, 0, 64, 32); texM = texture(c); }      // texM: the surroundings, blurred
    const picture = (k, url) => { if (!gl) return; const im = new Image(); im.crossOrigin = 'anonymous'; im.onload = () => { pics[k] = im; paint(k); done(k, null); }; im.onerror = () => { if (onLoad) onLoad(k); }; im.src = url; };
    const bytes = (b) => { const s = atob(b), u = new Uint8Array(s.length); for (let i = 0; i < s.length; i++) u[i] = s.charCodeAt(i); return u; };
    let U = null, V = null, G = null, H = null;                   // the wind's grid, and the hot spots as [lon, lat, MW]
    function load() {
      picture('clouds', CLOUD(phone ? 1024 : 2048)); picture('rain', RAIN(phone ? 1024 : 2048));
      api('globe_layers?select=layer,at,doc').then((R) => { for (const r of R || []) {
        if (r.layer === 'wind') { G = r.doc; U = new Int8Array(bytes(G.u).buffer); V = new Int8Array(bytes(G.v).buffer); done('wind', r.at); }
        if (r.layer === 'heat') { const a = new Int16Array(bytes(r.doc.p).buffer), m = a.length / 3; H = new Float32Array(a.length); for (let i = 0; i < m; i++) { H[3 * i] = a[3 * i] / 100; H[3 * i + 1] = a[3 * i + 1] / 100; H[3 * i + 2] = a[3 * i + 2]; } n = m; if (gl) pts = full(gl, gl.createBuffer(), H); done('heat', r.at); } } }).catch(() => {});
    }
    /* the wind at a place, between the four grid points around it: east and north, metres a second */
    let eU = 0, eV = 0; function uv(lon, lat) { const x = ((lon % 360 + 360) % 360) / G.step, y = Math.max(0, Math.min(G.ny - 1.001, (90 - lat) / G.step)), i = Math.floor(x), j = Math.floor(y), fx = x - i, fy = y - j, a = j * G.nx + i % G.nx, b = j * G.nx + (i + 1) % G.nx, c = a + G.nx, d = b + G.nx, p = (1 - fx) * (1 - fy) * G.k, q = fx * (1 - fy) * G.k, r = (1 - fx) * fy * G.k, t = fx * fy * G.k; eU = U[a] * p + U[b] * q + U[c] * r + U[d] * t; eV = V[a] * p + V[b] * q + V[c] * r + V[d] * t; }
    const windAt = (lon, lat) => { if (!ok.wind) return null; uv(lon, lat); return { ms: Math.hypot(eU, eV), from: ['north', 'north-east', 'east', 'south-east', 'south', 'south-west', 'west', 'north-west'][Math.round(((Math.atan2(-eU, -eV) / RAD + 360) % 360) / 45) % 8] }; };
    function heatAt(lon, lat, deg) { if (!H) return null; const c = Math.cos(lat * RAD); let best = deg * deg, k = -1; for (let i = 0; i < n; i++) { const y = H[3 * i + 1] - lat; if (y > deg || y < -deg) continue; let x = Math.abs(H[3 * i] - lon); if (x > 180) x = 360 - x; x *= c; const q = x * x + y * y; if (q < best) { best = q; k = i; } } return k < 0 ? null : { lon: H[3 * k], lat: H[3 * k + 1], mw: H[3 * k + 2] }; }

    /* clouds, rain, heat: one picture, redrawn when the view or a layer changes */
    function still(v) {
      const k = [v.lon.toFixed(3), v.lat.toFixed(3), v.R.toFixed(1), v.cx, v.cy, v.W, v.H, on.clouds && ok.clouds, on.rain && ok.rain, on.heat && ok.heat].join(); if (k === key && !dirty) return; key = k; dirty = false;
      const w = Math.round(v.W * D), h = Math.round(v.H * D); if (cv.width !== w || cv.height !== h) { cv.width = w; cv.height = h; } gl.viewport(0, 0, w, h); gl.clearColor(0, 0, 0, 0); gl.clear(gl.COLOR_BUFFER_BIT);
      const cy = v.H - v.cy, far = v.zoom > 9 ? Math.max(.35, 1 - (v.zoom - 9) / 30) : 1;
      if ((on.clouds && ok.clouds) || (on.rain && ok.rain)) { const u = P.u; gl.useProgram(P.p); gl.uniform2f(u.uC, v.cx, cy); gl.uniform2f(u.uV, v.lon * RAD, v.lat * RAD); gl.uniform1f(u.uR, v.R); gl.uniform1f(u.uD, D); gl.uniform1f(u.uH, far); const near = Math.min(1, Math.max(0, Math.log2(Math.max(1, v.zoom)) / 2.5)); gl.uniform1f(u.uA, on.clouds && ok.clouds ? .46 - .16 * near : 0); gl.uniform1f(u.uB, on.rain && ok.rain ? .82 - .30 * near : 0);
        gl.activeTexture(gl.TEXTURE0); gl.bindTexture(gl.TEXTURE_2D, texC); gl.uniform1i(u.tC, 0); gl.activeTexture(gl.TEXTURE1); gl.bindTexture(gl.TEXTURE_2D, texR); gl.uniform1i(u.tR, 1); gl.activeTexture(gl.TEXTURE2); gl.bindTexture(gl.TEXTURE_2D, texM); gl.uniform1i(u.tM, 2); gl.bindBuffer(gl.ARRAY_BUFFER, buf); gl.enableVertexAttribArray(P.a.a); gl.vertexAttribPointer(P.a.a, 2, gl.FLOAT, false, 0, 0); gl.drawArrays(gl.TRIANGLES, 0, 3); }
      if (on.heat && ok.heat && pts) { const u = Q.u; gl.useProgram(Q.p); gl.uniform2f(u.uC, v.cx, cy); gl.uniform2f(u.uV, v.lon * RAD, v.lat * RAD); gl.uniform2f(u.uW, v.W, v.H); gl.uniform1f(u.uR, v.R); gl.uniform1f(u.uD, D); gl.uniform1f(u.uZ, Math.min(2.4, .85 + .32 * Math.log2(Math.max(1, v.zoom)))); gl.bindBuffer(gl.ARRAY_BUFFER, pts); gl.enableVertexAttribArray(Q.a.a); gl.vertexAttribPointer(Q.a.a, 3, gl.FLOAT, false, 0, 0); gl.drawArrays(gl.POINTS, 0, n); }
    }

    /* the wind. Every streak keeps its last nine places on earth, so the globe can turn and zoom under it: the tail is drawn from where it was over the ground, not from
       where it was on the screen, and how far the head goes is PACE × the wind × the time that has passed, whatever the reader is doing. (Until 28 Dec 2026 each picture of a
       moving globe pushed it a tenth of a second ahead: three to four times too fast.) It starts anywhere on the visible globe, lives a few seconds and fades. */
    const TAIL = 9, GAP = .085, PACE = 4.6; let S = null, last = 0, slot = 0, phase = 0, seen = 0, few = 1, vk = '';
    const eye = (v) => { const a = v.lon * RAD, b = v.lat * RAD, sa = Math.sin(a), ca = Math.cos(a), sb = Math.sin(b), cb = Math.cos(b); return [-sa, ca, 0, -sb * ca, -sb * sa, cb, cb * ca, cb * sa, sb]; };      // from earth to the reader: right, up, towards you
    function put(v, i, x, y) {                                    // start a streak at this pixel; false when that is not on the globe
      const X = (x - v.cx) / v.R, Y = (v.cy - y) / v.R, r = X * X + Y * Y; if (r > .985) return false; const E = v.E, z = Math.sqrt(1 - r), a = E[0] * X + E[3] * Y + E[6] * z, b = E[1] * X + E[4] * Y + E[7] * z, c = E[2] * X + E[5] * Y + E[8] * z, h = 3 * i;
      S.lat[i] = Math.asin(Math.max(-1, Math.min(1, c))) / RAD; S.lon[i] = Math.atan2(b, a) / RAD; S.p[h] = a; S.p[h + 1] = b; S.p[h + 2] = c; for (let j = 0, m = h * TAIL; j < TAIL; j++, m += 3) { S.t[m] = a; S.t[m + 1] = b; S.t[m + 2] = c; } S.age[i] = 0; S.ms[i] = 0; S.life[i] = .9 + Math.random() * 2.1; return true;
    }
    function born(v, i, q) {                                      // anywhere on the visible globe; while zooming out (q < 1) along the edges first, where land has just come into view
      const x0 = Math.max(0, v.cx - v.R), x1 = Math.min(v.W, v.cx + v.R), y0 = Math.max(0, v.cy - v.R), y1 = Math.min(v.H, v.cy + v.R);
      for (let t = 0; t < 9; t++) { let x = x0 + Math.random() * (x1 - x0), y = y0 + Math.random() * (y1 - y0); if (q < 1 && !t) { const dx = x - v.cx || 1e-6, dy = y - v.cy || 1e-6, m = Math.min((dx > 0 ? v.W - v.cx : v.cx) / Math.abs(dx), (dy > 0 ? v.H - v.cy : v.cy) / Math.abs(dy)) * (q + (1 - q) * Math.random()); x = v.cx + dx * m; y = v.cy + dy * m; } if (put(v, i, x, y)) return; }
      S.life[i] = 0; S.age[i] = 0;
    }
    function breeze(v, dt) {
      const N = S.n, E = v.E, T = S.t, p = S.p, q = seen ? v.R / seen : 1, k = PACE * dt / (v.R * RAD), wrap = (x, w) => ((x % w) + w) % w; seen = v.R;
      if (q !== 1) for (let i = 0, h = 0, m = 0; i < N; i++, h += 3) for (let j = 0; j < TAIL; j++, m += 3) { T[m] = p[h] + (T[m] - p[h]) / q; T[m + 1] = p[h + 1] + (T[m + 1] - p[h + 1]) / q; T[m + 2] = p[h + 2] + (T[m + 2] - p[h + 2]) / q; }      // a tail is as long after a zoom as before it
      for (let i = 0, h = 0; i < N; i++, h += 3) {
        if ((S.life[i] -= dt) <= 0) { born(v, i, 1); continue; } if (q < 1 && Math.random() > q * q) { born(v, i, q); continue; }
        uv(S.lon[i], S.lat[i]); const la = S.lat[i] + eV * k; if (la > 88 || la < -88) { born(v, i, 1); continue; }
        const lo = S.lon[i] + eU * k / Math.max(.05, Math.cos(la * RAD)), f = la * RAD, l = lo * RAD, c = Math.cos(f), a = c * Math.cos(l), b = c * Math.sin(l), d = Math.sin(f); if (E[6] * a + E[7] * b + E[8] * d < .04) { born(v, i, 1); continue; }
        const x = v.cx + v.R * (E[0] * a + E[1] * b), y = v.cy - v.R * (E[3] * a + E[4] * b + E[5] * d); if (x < -20 || y < -20 || x > v.W + 20 || y > v.H + 20) { if (q > 1 || !put(v, i, wrap(x, v.W), wrap(y, v.H))) born(v, i, 1); continue; }      // carried out of the picture on one side: the next starts on the other, where the land comes in
        S.lon[i] = lo; S.lat[i] = la; S.age[i] += dt; S.ms[i] = Math.sqrt(eU * eU + eV * eV); p[h] = a; p[h + 1] = b; p[h + 2] = d;
      }
      phase += dt; if (phase >= GAP) { phase %= GAP; slot = (slot + TAIL - 1) % TAIL; for (let i = 0, h = 0, m = 3 * slot; i < N; i++, h += 3, m += 3 * TAIL) { T[m] = p[h]; T[m + 1] = p[h + 1]; T[m + 2] = p[h + 2]; } }
    }
    const young = (i) => Math.max(0, Math.min(1, S.age[i] / .3, S.life[i] / .35));
    function ribbons(v) {                                         // one long strip of triangles: head, nine places back, and a point without width at either end that joins it to the next
      const N = S.n, V = S.v, T = S.t, p = S.p; let k = 8; for (let i = 0, h = 0; i < N; i++, h += 3) { const w = Math.floor(Math.min(99, S.ms[i]) * 4) + .98 * young(i); for (let r = 0; r < 4; r++, k += 4) { V[k] = p[h]; V[k + 1] = p[h + 1]; V[k + 2] = p[h + 2]; V[k + 3] = w; }
        for (let j = 0; j <= TAIL; j++) { const m = (i * TAIL + (slot + Math.min(j, TAIL - 1)) % TAIL) * 3; for (let r = 0; r < 2; r++, k += 4) { V[k] = T[m]; V[k + 1] = T[m + 1]; V[k + 2] = T[m + 2]; V[k + 3] = w; } } }
      const g = wg, u = A.u, E = v.E, at = A.a, F = g.FLOAT, w = Math.round(v.W * D), h = Math.round(v.H * D); if (wv.width !== w || wv.height !== h) { wv.width = w; wv.height = h; } g.viewport(0, 0, w, h); g.clearColor(0, 0, 0, 0); g.clear(g.COLOR_BUFFER_BIT); g.useProgram(A.p);
      if (!A.e || A.cap !== S.cap) { const e = new Float32Array(S.cap * (TAIL + 3) * 4); let m = 0; for (let i = 0; i < S.cap; i++) for (let j = 0; j < TAIL + 3; j++) for (const side of [-1, 1]) { e[m++] = j && j < TAIL + 2 ? side : 0; e[m++] = Math.max(0, Math.min(TAIL, j - 1)); } A.e = full(g, A.e || g.createBuffer(), e); A.cap = S.cap; }
      g.uniformMatrix3fv(u.uM, false, [E[0], E[3], E[6], E[1], E[4], E[7], E[2], E[5], E[8]]); g.uniform2f(u.uC, v.cx, v.H - v.cy); g.uniform2f(u.uW, v.W, v.H); g.uniform1f(u.uR, v.R); g.uniform1f(u.uD, D); g.uniform1f(u.uE, D); g.uniform1f(u.uP, phase); g.uniform1f(u.uG, GAP); g.uniform1f(u.uL, GAP * (TAIL - 1));
      g.bindBuffer(g.ARRAY_BUFFER, A.v); g.bufferData(g.ARRAY_BUFFER, V.subarray(0, k + 8), g.DYNAMIC_DRAW); [at.a, at.b, at.c].forEach((l, j) => { g.enableVertexAttribArray(l); g.vertexAttribPointer(l, 4, F, false, 0, 32 * j); }); g.bindBuffer(g.ARRAY_BUFFER, A.e); g.enableVertexAttribArray(at.e); g.vertexAttribPointer(at.e, 2, F, false, 0, 0); g.drawArrays(g.TRIANGLE_STRIP, 0, N * (TAIL + 3) * 2);
    }
    const INK = [[6, '150,200,235', .34], [12, '176,222,250', .6], [17, '232,246,255', .85], [25, '255,196,104', .95], [999, '255,112,104', .98]];
    function pen(v) {                                             // no graphics card: fewer streaks, the same clock
      const w = Math.round(v.W * D), h = Math.round(v.H * D), E = v.E, L = INK.map(() => [[], [], []]); if (wv.width !== w || wv.height !== h) { wv.width = w; wv.height = h; } wx.setTransform(D, 0, 0, D, 0, 0); wx.clearRect(0, 0, v.W, v.H); wx.lineWidth = 1.2;
      for (let i = 0; i < S.n; i++) { let b = 0; while (S.ms[i] > INK[b][0]) b++; const f = young(i); let X = 0, Y = 0; for (let j = -1; j < TAIL; j += 2) { const A = j < 0 ? S.p : S.t, m = j < 0 ? 3 * i : (i * TAIL + (slot + j) % TAIL) * 3, x = v.cx + v.R * (E[0] * A[m] + E[1] * A[m + 1]), y = v.cy - v.R * (E[3] * A[m] + E[4] * A[m + 1] + E[5] * A[m + 2]); if (j >= 0) { const a = f * (1 - j / TAIL); if (a > .12) L[b][a > .7 ? 0 : a > .38 ? 1 : 2].push(X, Y, x, y); } X = x; Y = y; } }
      L.forEach((K, b) => K.forEach((a, t) => { if (!a.length) return; wx.beginPath(); for (let i = 0; i < a.length; i += 4) { wx.moveTo(a[i], a[i + 1]); wx.lineTo(a[i + 2], a[i + 3]); } wx.strokeStyle = `rgba(${INK[b][1]},${INK[b][2] * [1, .55, .22][t]})`; wx.stroke(); }));
    }
    function blow(v, now) {
      const N = Math.round(few * Math.min(wg ? (phone ? 800 : 2600) : 900, v.W * v.H / 300)); if (!S || S.cap < N) { const f = (k) => new Float32Array(N * k); S = { cap: N, lon: f(1), lat: f(1), age: f(1), life: f(1), ms: f(1), p: f(3), t: f(3 * TAIL), v: wg ? new Float32Array((N * (TAIL + 3) * 2 + 4) * 4) : null }; vk = ''; } S.n = N; v.E = eye(v);
      if (reduce) { const k = [v.lon.toFixed(2), v.lat.toFixed(2), v.R.toFixed(1), v.W, v.H].join(); if (k === vk) return; vk = k; seen = v.R; phase = 0; for (let i = 0; i < N; i++) born(v, i, 1); for (let t = 0; t < TAIL + 2; t++) { for (let i = 0; i < N; i++) S.life[i] = 2; breeze(v, GAP); } }      // no motion wanted: the same streaks, standing still
      else { const dt = last ? Math.max(0, Math.min(.1, (now - last) / 1000)) : .016; last = Math.max(last, now); breeze(v, dt); }
      if (wg) ribbons(v); else pen(v);
    }
    function byHand(ctx, v) { const s = Math.sin(v.lat * RAD), c = Math.cos(v.lat * RAD); ctx.save(); ctx.globalCompositeOperation = 'lighter'; for (let i = 0; i < Math.min(n, 1200); i++) { const l = (H[3 * i] - v.lon) * RAD, p = H[3 * i + 1] * RAD, cp = Math.cos(p); if (s * Math.sin(p) + c * cp * Math.cos(l) < .04) continue; const h = Math.min(1, Math.log2(1 + H[3 * i + 2]) / 9); ctx.fillStyle = `rgba(255,${110 + Math.round(90 * h)},${40 + Math.round(80 * h)},.55)`; ctx.beginPath(); ctx.arc(v.cx + v.R * cp * Math.sin(l), v.cy - v.R * (c * Math.sin(p) - s * cp * Math.cos(l)), .8 + 2 * h, 0, 7); ctx.fill(); } ctx.restore(); }
    function draw(ctx, v, now) {
      if (!gl && on.heat && ok.heat) byHand(ctx, v);
      if (gl && ((on.clouds && ok.clouds) || (on.rain && ok.rain) || (on.heat && ok.heat))) { still(v); ctx.drawImage(cv, 0, 0, v.W, v.H); }
      const t0 = performance.now(); if (on.wind && ok.wind) { blow(v, now); ctx.save(); if (v.zoom > 14) ctx.globalAlpha = Math.max(.25, 1 - (v.zoom - 14) / 30); ctx.drawImage(wv, 0, 0, v.W, v.H); ctx.restore(); }
      slow = slow * .95 + (performance.now() - t0) * .05; if (slow > 13 && few > .4) { few *= .7; slow = 6; }
    }
    for (const [c, g, up] of [[cv, gl, wake], [wv, wg, wakeWind]]) if (g) { up(); c.addEventListener('webglcontextlost', (e) => e.preventDefault()); c.addEventListener('webglcontextrestored', () => { up(); if (onLoad) onLoad(''); }); }
    return { on, ok, at, load, draw, windAt, heatAt, get heatCells() { return n; } };
  }
  window.Sky = { create };
})();
