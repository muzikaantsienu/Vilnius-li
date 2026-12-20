// Paleidimas: node server.js   (Node 18+, jokių papildomų bibliotekų)
// /          -> bet kuris .html failas aplanke (Vilniuslivetest.html ir pan.)
// /gps       -> stops.lt gyvi duomenys (perduodami)
// /stops     -> visos stotelės (iš GTFS)
// /stop?id=  -> artimiausi atvykimai į stotelę pagal tvarkaraštį (iš GTFS)
const http = require("http"), fs = require("fs"), path = require("path"), zlib = require("zlib");
const { Readable } = require("stream");

const GPS = "https://stops.lt/vilnius/gps_full.txt";
const GTFS = "https://www.stops.lt/vilnius/vilnius/gtfs.zip";
let gpsCache = { t: 0, body: "" };

// ---------- GTFS ----------
let DB = null, loading = false, loadErr = "";

function vilniusNow() {
  const p = {};
  for (const x of new Intl.DateTimeFormat("en-GB", { timeZone: "Europe/Vilnius", hour12: false,
    year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit" }).formatToParts(new Date()))
    p[x.type] = x.value;
  const utc = Date.UTC(+p.year, +p.month - 1, +p.day);
  const ymd = d => { const x = new Date(d); return x.getUTCFullYear() * 10000 + (x.getUTCMonth() + 1) * 100 + x.getUTCDate(); };
  return { today: ymd(utc), tomorrow: ymd(utc + 864e5), wd: new Date(utc).getUTCDay(), wd2: new Date(utc + 864e5).getUTCDay(),
    sec: (+p.hour % 24) * 3600 + +p.minute * 60 + +p.second };
}

function readZip(buf) {
  let e = buf.length - 22;
  while (e >= 0 && buf.readUInt32LE(e) !== 0x06054b50) e--;
  if (e < 0) throw new Error("Netinkamas zip");
  const n = buf.readUInt16LE(e + 10);
  let p = buf.readUInt32LE(e + 16);
  const files = {};
  for (let i = 0; i < n; i++) {
    if (buf.readUInt32LE(p) !== 0x02014b50) break;
    const method = buf.readUInt16LE(p + 10), csize = buf.readUInt32LE(p + 20);
    const nl = buf.readUInt16LE(p + 28), el = buf.readUInt16LE(p + 30), cl = buf.readUInt16LE(p + 32);
    const off = buf.readUInt32LE(p + 42), name = buf.toString("utf8", p + 46, p + 46 + nl);
    const lnl = buf.readUInt16LE(off + 26), lel = buf.readUInt16LE(off + 28);
    const start = off + 30 + lnl + lel;
    files[name.split("/").pop()] = { method, data: buf.subarray(start, start + csize) };
    p += 46 + nl + el + cl;
  }
  return files;
}

function splitCsv(l) {
  if (l.indexOf('"') < 0) return l.split(",");
  const out = []; let cur = "", q = false;
  for (let i = 0; i < l.length; i++) {
    const c = l[i];
    if (q) { if (c === '"') { if (l[i + 1] === '"') { cur += '"'; i++; } else q = false; } else cur += c; }
    else if (c === '"') q = true; else if (c === ",") { out.push(cur); cur = ""; } else cur += c;
  }
  out.push(cur); return out;
}

function eachRow(f, cb) {
  return new Promise((res, rej) => {
    if (!f) return res();
    const src = Readable.from([f.data]);
    const s = f.method === 8 ? src.pipe(zlib.createInflateRaw()) : src;
    const dec = new TextDecoder("utf-8"); let left = "", head = null;
    const line = l => {
      l = l.replace(/\r$/, ""); if (!l) return;
      if (!head) { head = {}; splitCsv(l.replace(/^\uFEFF/, "")).forEach((h, i) => head[h.trim()] = i); return; }
      cb(splitCsv(l), head);
    };
    s.on("data", c => { const a = (left + dec.decode(c, { stream: true })).split("\n"); left = a.pop(); for (const l of a) line(l); });
    s.on("end", () => { if (left) line(left); res(); });
    s.on("error", rej);
  });
}

const tsec = s => { const a = s.split(":"); return a.length < 3 ? -1 : +a[0] * 3600 + +a[1] * 60 + +a[2]; };

async function loadGtfs() {
  if (loading) return; loading = true;
  try {
    console.log("GTFS: keliama…");
    let buf;
    const local = process.env.GTFS_FILE || path.join(__dirname, "gtfs.zip");
    try {
      if (process.env.GTFS_FILE) throw new Error("naudojamas vietinis failas");
      const r = await fetch(GTFS, { signal: AbortSignal.timeout(90000) });
      if (!r.ok) throw new Error("HTTP " + r.status);
      buf = Buffer.from(await r.arrayBuffer());
      console.log("GTFS: parsisiųsta iš stops.lt");
    } catch (e) {
      if (!fs.existsSync(local)) throw e;
      console.log("GTFS: naudojamas vietinis failas (" + e.message + ")");
      buf = fs.readFileSync(local);
    }
    const z = readZip(buf), now = vilniusNow();
    const routes = new Map(), rnames = [], rtype = [], rlong = [], rcol = [];
    await eachRow(z["routes.txt"], (c, h) => { routes.set(c[h.route_id], rnames.length); rnames.push(c[h.route_short_name] || c[h.route_id]); rtype.push(+c[h.route_type] || 3); rlong.push(c[h.route_long_name] || ""); rcol.push(c[h.route_color] || ""); });
    let agency = {};
    await eachRow(z["agency.txt"], (c, h) => { agency = { name: c[h.agency_name], url: c[h.agency_url], phone: c[h.agency_phone] }; });
    // aktyvios paslaugos šiandien ir rytoj
    const cal = [], exc = new Map();
    await eachRow(z["calendar.txt"], (c, h) => cal.push([c[h.service_id], ["sunday","monday","tuesday","wednesday","thursday","friday","saturday"].map(d => c[h[d]] === "1"), +c[h.start_date], +c[h.end_date]]));
    await eachRow(z["calendar_dates.txt"], (c, h) => { const k = c[h.service_id] + "|" + c[h.date]; exc.set(k, c[h.exception_type]); });
    const active = (sid, date, wd) => {
      const e = exc.get(sid + "|" + date); if (e === "2") return false; if (e === "1") return true;
      return cal.some(r => r[0] === sid && r[1][wd] && date >= r[2] && date <= r[3]);
    };
    const validTo = cal.reduce((m, r) => Math.max(m, r[3]), 0);
    const sids = new Set(cal.map(r => r[0])); for (const k of exc.keys()) sids.add(k.split("|")[0]);
    const act = new Map(); for (const s of sids) act.set(s, [active(s, now.today, now.wd), active(s, now.tomorrow, now.wd2)]);
    const heads = [], hidx = new Map(), trips = new Map(), shCount = new Map(), repOf = new Map();
    await eachRow(z["trips.txt"], (c, h) => {
      const ri = routes.get(c[h.route_id]) ?? 0;
      const sh = h.shape_id !== undefined ? c[h.shape_id] : "", dir = h.direction_id !== undefined ? c[h.direction_id] : "0";
      const hs = (h.trip_headsign !== undefined ? c[h.trip_headsign] : "") || "";
      if (sh) { const k = ri + "|" + dir + "|" + sh; shCount.set(k, (shCount.get(k) || 0) + 1); if (!repOf.has(k)) repOf.set(k, [c[h.trip_id], hs]); }
      const a = act.get(c[h.service_id]); if (!a || (!a[0] && !a[1])) return;
      if (!hidx.has(hs)) { hidx.set(hs, heads.length); heads.push(hs); }
      trips.set(c[h.trip_id], [ri, hidx.get(hs), a[0], a[1]]);
    });
    // kiekvienam maršrutui ir krypčiai: dažniausia trasa (shape) ir jos pavyzdinė kelionė
    const best = new Map();
    for (const [k, n] of shCount) { const [ri, dir] = k.split("|"); const bk = ri + "|" + dir; if (!best.has(bk) || best.get(bk)[0] < n) best.set(bk, [n, k]); }
    const needShapes = new Set(), repTrips = new Map();
    for (const [, [, k]] of best) { const [ri, dir, sh] = k.split("|"); needShapes.add(sh); const r = repOf.get(k); repTrips.set(r[0], { ri: +ri, dir, sh, h: r[1], st: [] }); }
    const stops = [], ent = new Map();
    await eachRow(z["stops.txt"], (c, h) => { stops.push([c[h.stop_id], c[h.stop_name], +(+c[h.stop_lat]).toFixed(6), +(+c[h.stop_lon]).toFixed(6)]); });
    const shapePts = new Map();
    await eachRow(z["shapes.txt"], (c, h) => {
      const id = c[h.shape_id]; if (!needShapes.has(id)) return;
      let a = shapePts.get(id); if (!a) shapePts.set(id, a = []);
      a.push([+c[h.shape_pt_sequence], +(+c[h.shape_pt_lat]).toFixed(5), +(+c[h.shape_pt_lon]).toFixed(5)]);
    });
    await eachRow(z["stop_times.txt"], (c, h) => {
      const rt = repTrips.get(c[h.trip_id]); if (rt) rt.st.push([+c[h.stop_sequence], c[h.stop_id]]);
      const t = trips.get(c[h.trip_id]); if (!t) return;
      let s = tsec(c[h.arrival_time] || ""); if (s < 0) s = tsec(c[h.departure_time] || ""); if (s < 0) return;
      const sid = c[h.stop_id]; let a = ent.get(sid); if (!a) ent.set(sid, a = []);
      if (t[2]) a.push(s, t[0], t[1]);
      if (t[3] && s < 21600) a.push(s + 86400, t[0], t[1]);
    });
    for (const a of ent.values()) { // rūšiuoti pagal laiką
      const rows = []; for (let i = 0; i < a.length; i += 3) rows.push([a[i], a[i + 1], a[i + 2]]);
      rows.sort((x, y) => x[0] - y[0]); a.length = 0; for (const r of rows) a.push(r[0], r[1], r[2]);
    }
    const RT = new Map();
    for (const rt of repTrips.values()) {
      const pts = (shapePts.get(rt.sh) || []).sort((x, y) => x[0] - y[0]).map(x => [x[1], x[2]]);
      const line = pts.filter((p, i) => !i || p[0] !== pts[i - 1][0] || p[1] !== pts[i - 1][1]);
      const key = String(rnames[rt.ri]).toLowerCase();
      if (!RT.has(key)) RT.set(key, { name: rnames[rt.ri], type: rtype[rt.ri], dirs: [] });
      RT.get(key).dirs.push({ h: rt.h, line, stops: rt.st.sort((x, y) => x[0] - y[0]).map(x => x[1]) });
    }
    const seen = new Map();
    rnames.forEach((n, i) => { const k = String(n).toLowerCase(); if (!seen.has(k)) seen.set(k, { n, l: rlong[i], t: rtype[i], c: rcol[i], h: [] }); });
    for (const [k, r] of RT) { const o = seen.get(k); if (o) o.h = [...new Set(r.dirs.map(d => d.h).filter(Boolean))]; }
    const info = { agency, validTo, date: now.today, stops: stops.length, routes: [...seen.values()], loaded: new Date().toISOString() };
    DB = { date: now.today, stops, stopsJson: JSON.stringify(stops), infoJson: JSON.stringify(info), ent, rnames, rtype, heads, RT };
    console.log("GTFS paruošta: stotelių", stops.length, ", maršrutų", rnames.length, ", trasų", RT.size);
    loadErr = "";
  } catch (e) { loadErr = String(e.message || e); console.log("GTFS klaida:", loadErr); }
  loading = false;
}

const hhmm = s => { s %= 86400; return String(Math.floor(s / 3600)).padStart(2, "0") + ":" + String(Math.floor(s / 60) % 60).padStart(2, "0"); };

function departures(id) {
  const a = DB.ent.get(id) || [], now = vilniusNow().sec, out = [];
  for (let i = 0; i < a.length && out.length < 20; i += 3) {
    if (a[i] < now - 30) continue;
    const o = { r: DB.rnames[a[i + 1]], ty: DB.rtype[a[i + 1]], h: DB.heads[a[i + 2]], t: hhmm(a[i]), m: Math.max(0, Math.round((a[i] - now) / 60)) };
    if (!out.some(x => x.t === o.t && x.r === o.r && x.h === o.h)) out.push(o);
  }
  return out;
}

// ---------- serveris ----------
const send = (res, code, type, body) => { res.writeHead(code, { "Content-Type": type + "; charset=utf-8", "Access-Control-Allow-Origin": "*", "Cache-Control": "no-store" }); res.end(body); };

http.createServer(async (req, res) => {
  const u = new URL(req.url, "http://x");
  if (u.pathname === "/gps") {
    try {
      if (Date.now() - gpsCache.t > 5000) {
        const r = await fetch(GPS); if (!r.ok) throw new Error("HTTP " + r.status);
        gpsCache = { t: Date.now(), body: await r.text() };
      }
      return send(res, 200, "text/plain", gpsCache.body);
    } catch (e) { return send(res, 502, "text/plain", "Nepavyko gauti duomenu: " + e.message); }
  }
  if (u.pathname === "/stops" || u.pathname === "/stop" || u.pathname === "/route" || u.pathname === "/info") {
    if (DB && DB.date !== vilniusNow().today && !loading) loadGtfs(); // nauja diena: perkrauti fone
    if (!DB) { if (!loading && !loadErr) loadGtfs(); return send(res, 503, "application/json", JSON.stringify({ loading, error: loadErr })); }
    if (u.pathname === "/info") return send(res, 200, "application/json", DB.infoJson);
    if (u.pathname === "/route") return send(res, 200, "application/json", JSON.stringify(DB.RT.get((u.searchParams.get("name") || "").toLowerCase()) || null));
    if (u.pathname === "/stops") return send(res, 200, "application/json", DB.stopsJson);
    return send(res, 200, "application/json", JSON.stringify(departures(u.searchParams.get("id") || "")));
  }
  // Puslapis: ima bet kurį .html failą šiame aplanke (pirmenybė: index, Vilniuslivetest, vilnius-live)
  let files = [];
  try { files = fs.readdirSync(__dirname).filter(f => f.toLowerCase().endsWith(".html")); } catch (e) {}
  const want = ["index.html", "vilniuslivetest.html", "vilnius-live.html"];
  const pick = want.map(w => files.find(f => f.toLowerCase() === w)).find(Boolean) || files[0];
  if (!pick) return send(res, 500, "text/plain", "Aplanke nera nei vieno .html failo");
  fs.readFile(path.join(__dirname, pick), (err, data) => {
    if (err) return send(res, 500, "text/plain", "Nepavyko nuskaityti " + pick);
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" }); res.end(data);
  });
}).listen(process.env.PORT || 3000, () => console.log("Veikia, prievadas " + (process.env.PORT || 3000)));

loadGtfs();
setInterval(() => { if (DB && DB.date !== vilniusNow().today) loadGtfs(); }, 600000);
