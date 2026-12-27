/* sky.js — the weather and the heat on the World page's globe (28 Dec 2026; ENEXT docs/watch.md). Drawn over the land and under ships, sites and names:
     clouds   what weather satellites see, every three hours (contains modified EUMETSAT data, through Live Cloud Maps, CC0)
     rain     what NASA's rain satellites measured, about five hours ago (GPM IMERG, through GIBS); snow is pale violet
     wind     ten metres up, from NOAA's model for this hour (api.globe_layers): streaks that move with it, amber from gale, red from storm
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

  function create({ reduce, phone, api, onLoad }) {
    const on = { clouds: true, rain: true, wind: true, heat: true }, ok = { clouds: false, rain: false, wind: false, heat: false }, at = {}, D = Math.min(window.devicePixelRatio || 1, phone ? 1.5 : 1.75);
    const cv = document.createElement('canvas'), gl = cv.getContext('webgl', { alpha: true, premultipliedAlpha: true, preserveDrawingBuffer: true, antialias: false }), wv = document.createElement('canvas'), wx = wv.getContext('2d'); let P = null, Q = null, buf = null, pts = null, n = 0, texC = null, texR = null, texM = null, key = '', dirty = true, slow = 0;
    if (gl) {
      const prog = (v, f) => { const p = gl.createProgram(); for (const [t, s] of [[gl.VERTEX_SHADER, v], [gl.FRAGMENT_SHADER, f]]) { const o = gl.createShader(t); gl.shaderSource(o, s); gl.compileShader(o); if (!gl.getShaderParameter(o, gl.COMPILE_STATUS)) console.error('sky', gl.getShaderInfoLog(o)); gl.attachShader(p, o); } gl.linkProgram(p); const u = {}; for (let i = 0; i < gl.getProgramParameter(p, gl.ACTIVE_UNIFORMS); i++) { const k = gl.getActiveUniform(p, i).name; u[k] = gl.getUniformLocation(p, k); } return { p, u, a: gl.getAttribLocation(p, 'a') }; };
      P = prog(QUAD, SKY); Q = prog(HOT, GLOW); buf = gl.createBuffer(); gl.bindBuffer(gl.ARRAY_BUFFER, buf); gl.bufferData(gl.ARRAY_BUFFER, new Float32Array([-1, -1, 3, -1, -1, 3]), gl.STATIC_DRAW); gl.enable(gl.BLEND); gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
    }
    const done = (k, t) => { ok[k] = true; at[k] = t; dirty = true; if (onLoad) onLoad(k); };
    const picture = (k, url, premul) => { if (!gl) return; const im = new Image(); im.crossOrigin = 'anonymous'; im.onload = () => { const t = gl.createTexture(); gl.bindTexture(gl.TEXTURE_2D, t); gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, !!premul); gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, im);
      gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.REPEAT); gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE); gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR); gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR); if (k === 'clouds') { texC = t; const c = document.createElement('canvas'); c.width = 64; c.height = 32; const q = c.getContext('2d'); q.imageSmoothingQuality = 'high'; q.drawImage(im, 0, 0, 64, 32); texM = gl.createTexture(); gl.bindTexture(gl.TEXTURE_2D, texM); gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, c); gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.REPEAT); gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE); gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR); gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR); } else texR = t; done(k, null); }; im.onerror = () => { if (onLoad) onLoad(k); }; im.src = url; };
    const bytes = (b) => { const s = atob(b), u = new Uint8Array(s.length); for (let i = 0; i < s.length; i++) u[i] = s.charCodeAt(i); return u; };
    let U = null, V = null, G = null, H = null;                   // the wind's grid, and the hot spots as [lon, lat, MW]
    function load() {
      picture('clouds', CLOUD(phone ? 1024 : 2048)); picture('rain', RAIN(phone ? 1024 : 2048), true);
      api('globe_layers?select=layer,at,doc').then((R) => { for (const r of R || []) {
        if (r.layer === 'wind') { G = r.doc; U = new Int8Array(bytes(G.u).buffer); V = new Int8Array(bytes(G.v).buffer); done('wind', r.at); }
        if (r.layer === 'heat') { const a = new Int16Array(bytes(r.doc.p).buffer), m = a.length / 3; H = new Float32Array(a.length); for (let i = 0; i < m; i++) { H[3 * i] = a[3 * i] / 100; H[3 * i + 1] = a[3 * i + 1] / 100; H[3 * i + 2] = a[3 * i + 2]; } n = m; if (gl) { pts = gl.createBuffer(); gl.bindBuffer(gl.ARRAY_BUFFER, pts); gl.bufferData(gl.ARRAY_BUFFER, H, gl.STATIC_DRAW); } done('heat', r.at); } } }).catch(() => {});
    }
    /* the wind at a place, between the four grid points around it */
    function uv(lon, lat) { const x = ((lon % 360 + 360) % 360) / G.step, y = Math.max(0, Math.min(G.ny - 1.001, (90 - lat) / G.step)), i = Math.floor(x), j = Math.floor(y), fx = x - i, fy = y - j, a = j * G.nx + i % G.nx, b = j * G.nx + (i + 1) % G.nx, c = a + G.nx, d = b + G.nx, w = (A) => ((A[a] * (1 - fx) + A[b] * fx) * (1 - fy) + (A[c] * (1 - fx) + A[d] * fx) * fy) * G.k; return [w(U), w(V)]; }
    const windAt = (lon, lat) => { if (!ok.wind) return null; const [u, v] = uv(lon, lat); return { ms: Math.hypot(u, v), from: ['north', 'north-east', 'east', 'south-east', 'south', 'south-west', 'west', 'north-west'][Math.round(((Math.atan2(-u, -v) / RAD + 360) % 360) / 45) % 8] }; };
    function heatAt(lon, lat, deg) { if (!H) return null; const c = Math.cos(lat * RAD); let best = deg * deg, k = -1; for (let i = 0; i < n; i++) { const y = H[3 * i + 1] - lat; if (y > deg || y < -deg) continue; let x = Math.abs(H[3 * i] - lon); if (x > 180) x = 360 - x; x *= c; const q = x * x + y * y; if (q < best) { best = q; k = i; } } return k < 0 ? null : { lon: H[3 * k], lat: H[3 * k + 1], mw: H[3 * k + 2] }; }

    /* clouds, rain, heat: one picture, redrawn when the view or a layer changes */
    function still(v) {
      const k = [v.lon.toFixed(3), v.lat.toFixed(3), v.R.toFixed(1), v.cx, v.cy, v.W, v.H, on.clouds && ok.clouds, on.rain && ok.rain, on.heat && ok.heat].join(); if (k === key && !dirty) return; key = k; dirty = false;
      const w = Math.round(v.W * D), h = Math.round(v.H * D); if (cv.width !== w || cv.height !== h) { cv.width = w; cv.height = h; } gl.viewport(0, 0, w, h); gl.clearColor(0, 0, 0, 0); gl.clear(gl.COLOR_BUFFER_BIT);
      const cy = v.H - v.cy, far = v.zoom > 9 ? Math.max(.35, 1 - (v.zoom - 9) / 30) : 1;
      if ((on.clouds && ok.clouds) || (on.rain && ok.rain)) { const u = P.u; gl.useProgram(P.p); gl.uniform2f(u.uC, v.cx, cy); gl.uniform2f(u.uV, v.lon * RAD, v.lat * RAD); gl.uniform1f(u.uR, v.R); gl.uniform1f(u.uD, D); gl.uniform1f(u.uH, far); const near = Math.min(1, Math.max(0, Math.log2(Math.max(1, v.zoom)) / 2.5)); gl.uniform1f(u.uA, on.clouds && ok.clouds ? .46 - .16 * near : 0); gl.uniform1f(u.uB, on.rain && ok.rain ? .82 - .30 * near : 0);
        gl.activeTexture(gl.TEXTURE0); gl.bindTexture(gl.TEXTURE_2D, texC); gl.uniform1i(u.tC, 0); gl.activeTexture(gl.TEXTURE1); gl.bindTexture(gl.TEXTURE_2D, texR); gl.uniform1i(u.tR, 1); gl.activeTexture(gl.TEXTURE2); gl.bindTexture(gl.TEXTURE_2D, texM); gl.uniform1i(u.tM, 2); gl.bindBuffer(gl.ARRAY_BUFFER, buf); gl.enableVertexAttribArray(P.a); gl.vertexAttribPointer(P.a, 2, gl.FLOAT, false, 0, 0); gl.drawArrays(gl.TRIANGLES, 0, 3); }
      if (on.heat && ok.heat && pts) { const u = Q.u; gl.useProgram(Q.p); gl.uniform2f(u.uC, v.cx, cy); gl.uniform2f(u.uV, v.lon * RAD, v.lat * RAD); gl.uniform2f(u.uW, v.W, v.H); gl.uniform1f(u.uR, v.R); gl.uniform1f(u.uD, D); gl.uniform1f(u.uZ, Math.min(2.4, .85 + .32 * Math.log2(Math.max(1, v.zoom)))); gl.bindBuffer(gl.ARRAY_BUFFER, pts); gl.enableVertexAttribArray(Q.a); gl.vertexAttribPointer(Q.a, 3, gl.FLOAT, false, 0, 0); gl.drawArrays(gl.POINTS, 0, n); }
    }

    /* the wind: streaks born all over the visible disc, carried along, gone after a couple of seconds */
    const INK = [[6, 'rgba(150,200,235,.30)'], [12, 'rgba(176,222,250,.55)'], [17, 'rgba(232,246,255,.80)'], [25, 'rgba(255,196,104,.92)'], [999, 'rgba(255,112,104,.98)']]; let S = null, last = 0, vk = '', few = 1;
    function born(v, i) { for (let t = 0; t < 12; t++) { const x = Math.random() * v.W, y = Math.random() * v.H, X = (x - v.cx) / v.R, Y = (v.cy - y) / v.R, r = X * X + Y * Y; if (r > .97) continue; const z = Math.sqrt(1 - r), s = Math.sin(v.lat * RAD), c = Math.cos(v.lat * RAD); S.lat[i] = Math.asin(Y * c + z * s) / RAD; S.lon[i] = v.lon + Math.atan2(X, z * c - Y * s) / RAD; S.x[i] = x; S.y[i] = y; S.life[i] = .6 + Math.random() * 2.2; return; } S.life[i] = 0; }
    function step(v, dt, stroke) {
      const s = Math.sin(v.lat * RAD), c = Math.cos(v.lat * RAD), L = INK.map(() => []), px = v.R * RAD;
      for (let i = 0; i < S.n; i++) { if ((S.life[i] -= dt) <= 0) { born(v, i); continue; } const [u, w] = uv(S.lon[i], S.lat[i]), m = Math.hypot(u, w), k = 4.6 * dt / px, la = S.lat[i] + w * k; if (la > 88 || la < -88) { S.life[i] = 0; continue; } const lo = S.lon[i] + u * k / Math.max(.12, Math.cos(la * RAD)), l = (lo - v.lon) * RAD, p = la * RAD, cp = Math.cos(p), z = s * Math.sin(p) + c * cp * Math.cos(l); if (z < .06) { S.life[i] = 0; continue; }
        const x = v.cx + v.R * cp * Math.sin(l), y = v.cy - v.R * (c * Math.sin(p) - s * cp * Math.cos(l)); S.lon[i] = lo; S.lat[i] = la; if (x < -20 || y < -20 || x > v.W + 20 || y > v.H + 20) { S.life[i] = 0; continue; } if (stroke) { let b = 0; while (m > INK[b][0]) b++; L[b].push(S.x[i], S.y[i], x, y); } S.x[i] = x; S.y[i] = y; }
      if (stroke) L.forEach((a, b) => { if (!a.length) return; wx.beginPath(); for (let i = 0; i < a.length; i += 4) { wx.moveTo(a[i], a[i + 1]); wx.lineTo(a[i + 2], a[i + 3]); } wx.strokeStyle = INK[b][1]; wx.lineWidth = b > 2 ? 1.5 : 1.05; wx.stroke(); });
    }
    function blow(v, now) {
      const w = Math.round(v.W * D), h = Math.round(v.H * D), N = Math.round(few * Math.min(phone ? 800 : 2600, v.W * v.H / 300)); if (wv.width !== w || wv.height !== h) { wv.width = w; wv.height = h; wx.setTransform(D, 0, 0, D, 0, 0); wx.lineCap = 'round'; vk = ''; }
      if (!S || S.n !== N) { S = { n: N, lon: new Float32Array(N), lat: new Float32Array(N), x: new Float32Array(N), y: new Float32Array(N), life: new Float32Array(N) }; vk = ''; }
      const k = [v.lon.toFixed(2), v.lat.toFixed(2), v.R.toFixed(0), v.cx, v.cy].join(), moved = k !== vk, dt = Math.min(.05, (now - last) / 1000 || .016); last = now;
      if (reduce) { if (!moved) return; vk = k; wx.clearRect(0, 0, v.W, v.H); for (let i = 0; i < N; i++) { born(v, i); S.life[i] = 9; } for (let t = 0; t < 16; t++) step(v, .03, true); return; }      // no motion wanted: the same streaks, standing still
      if (moved) { vk = k; wx.clearRect(0, 0, v.W, v.H); const s = Math.sin(v.lat * RAD), c = Math.cos(v.lat * RAD); for (let i = 0; i < N; i++) { const l = (S.lon[i] - v.lon) * RAD, p = S.lat[i] * RAD, cp = Math.cos(p), z = s * Math.sin(p) + c * cp * Math.cos(l); S.x[i] = v.cx + v.R * cp * Math.sin(l); S.y[i] = v.cy - v.R * (c * Math.sin(p) - s * cp * Math.cos(l)); if (z < .06 || S.x[i] < 0 || S.y[i] < 0 || S.x[i] > v.W || S.y[i] > v.H) S.life[i] = Math.random() * .3; } for (let t = 0; t < 5; t++) step(v, .02, true); return; }
      wx.globalCompositeOperation = 'destination-in'; wx.fillStyle = `rgba(0,0,0,${Math.pow(.045, dt / .75).toFixed(3)})`; wx.fillRect(0, 0, v.W, v.H); wx.globalCompositeOperation = 'source-over'; step(v, dt, true);
    }
    function byHand(ctx, v) { const s = Math.sin(v.lat * RAD), c = Math.cos(v.lat * RAD); ctx.save(); ctx.globalCompositeOperation = 'lighter'; for (let i = 0; i < Math.min(n, 1200); i++) { const l = (H[3 * i] - v.lon) * RAD, p = H[3 * i + 1] * RAD, cp = Math.cos(p); if (s * Math.sin(p) + c * cp * Math.cos(l) < .04) continue; const h = Math.min(1, Math.log2(1 + H[3 * i + 2]) / 9); ctx.fillStyle = `rgba(255,${110 + Math.round(90 * h)},${40 + Math.round(80 * h)},.55)`; ctx.beginPath(); ctx.arc(v.cx + v.R * cp * Math.sin(l), v.cy - v.R * (c * Math.sin(p) - s * cp * Math.cos(l)), .8 + 2 * h, 0, 7); ctx.fill(); } ctx.restore(); }
    function draw(ctx, v, now) {
      if (!gl && on.heat && ok.heat) byHand(ctx, v);
      if (gl && ((on.clouds && ok.clouds) || (on.rain && ok.rain) || (on.heat && ok.heat))) { still(v); ctx.drawImage(cv, 0, 0, v.W, v.H); }
      const t0 = performance.now(); if (on.wind && ok.wind) { blow(v, now); ctx.save(); if (v.zoom > 14) ctx.globalAlpha = Math.max(.25, 1 - (v.zoom - 14) / 30); ctx.drawImage(wv, 0, 0, v.W, v.H); ctx.restore(); }
      slow = slow * .95 + (performance.now() - t0) * .05; if (slow > 13 && few > .4) { few *= .7; slow = 6; }
    }
    return { on, ok, at, load, draw, windAt, heatAt, get heatCells() { return n; } };
  }
  window.Sky = { create };
})();
