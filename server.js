const http = require("http");
const fs = require("fs");
const path = require("path");
const os = require("os");
const AdmZip = require("adm-zip");

const PORT = process.env.PORT || 3000;
const HTML_PATH = path.join(__dirname, "vilnius-live.html");

const GPS_SRC = "https://stops.lt/vilnius/gps_full.txt";
const GTFS_SOURCES = [
  "https://files.mobilitydatabase.org/mdb-1044/mdb-1044-202612200015/mdb-1044-202612200015.zip",
  "https://www.stops.lt/vilnius/vilnius/gtfs.zip",
];

const WORK_DIR = path.join(os.tmpdir(), "vilnius-gtfs-cache");
const ZIP_PATH = path.join(WORK_DIR, "gtfs.zip");
const EXTRACT_DIR = path.join(WORK_DIR, "extracted");

let gpsCache = { t: 0, body: "" };
let gpsInFlight = null;

const gtfs = {
  loaded: false,
  sourceUsed: "",
  stops: new Map(),          // stop_id -> { id, code, name, lat, lon }
  routes: new Map(),         // route_id -> { id, shortName, longName, type }
  trips: new Map(),          // trip_id -> { id, routeId, serviceId, headsign, directionId, shapeId }
  stopTimesByStop: new Map(),// stop_id -> [{ tripId, arrival, departure, seq }]
  stopTimesByTrip: new Map(),// trip_id -> [{ stopId, arrival, departure, seq }]
  shapes: new Map(),         // shape_id -> [{ lat, lon, seq }]
  calendar: new Map(),       // service_id -> { days: [0..6], start, end }
  calendarDates: new Map(),  // service_id -> Map(YYYYMMDD -> exceptionType)
};

function parseCsvLine(line) {
  const out = [];
  let cur = "";
  let inQuotes = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i];
    if (ch === '"') {
      if (inQuotes && line[i + 1] === '"') {
        cur += '"';
        i++;
      } else {
        inQuotes = !inQuotes;
      }
    } else if (ch === "," && !inQuotes) {
      out.push(cur);
      cur = "";
    } else {
      cur += ch;
    }
  }
  out.push(cur);
  return out;
}

function readGtfsCsv(filePath, onRow) {
  if (!fs.existsSync(filePath)) return;
  const raw = fs.readFileSync(filePath, "utf8").replace(/^\uFEFF/, "");
  const lines = raw.split(/\r?\n/).filter(Boolean);
  if (lines.length < 2) return;
  const headers = parseCsvLine(lines[0]).map((h) => h.trim());
  for (let i = 1; i < lines.length; i++) {
    const cols = parseCsvLine(lines[i]);
    const row = {};
    for (let j = 0; j < headers.length; j++) row[headers[j]] = (cols[j] || "").trim();
    onRow(row);
  }
}

async function downloadFirstAvailableGtfs() {
  fs.mkdirSync(WORK_DIR, { recursive: true });
  for (const url of GTFS_SOURCES) {
    try {
      const res = await fetch(url, {
        headers: { "User-Agent": "VilniusEnthusiastTracker/2.0" },
        signal: AbortSignal.timeout(30000),
      });
      if (!res.ok) continue;
      const buf = Buffer.from(await res.arrayBuffer());
      if (buf.length < 1000) continue;
      fs.writeFileSync(ZIP_PATH, buf);
      return url;
    } catch (_) {
      // bandom kitą šaltinį
    }
  }
  if (fs.existsSync(ZIP_PATH)) return "cached-local-zip";
  throw new Error("Nepavyko atsisiųsti nei vieno GTFS archyvo.");
}

async function initGtfs() {
  try {
    const src = await downloadFirstAvailableGtfs();
    fs.rmSync(EXTRACT_DIR, { recursive: true, force: true });
    fs.mkdirSync(EXTRACT_DIR, { recursive: true });
    const zip = new AdmZip(ZIP_PATH);
    zip.extractAllTo(EXTRACT_DIR, true);

    gtfs.stops.clear();
    gtfs.routes.clear();
    gtfs.trips.clear();
    gtfs.stopTimesByStop.clear();
    gtfs.stopTimesByTrip.clear();
    gtfs.shapes.clear();
    gtfs.calendar.clear();
    gtfs.calendarDates.clear();

    readGtfsCsv(path.join(EXTRACT_DIR, "stops.txt"), (r) => {
      const lat = Number(r.stop_lat), lon = Number(r.stop_lon);
      if (!r.stop_id || Number.isNaN(lat) || Number.isNaN(lon)) return;
      gtfs.stops.set(r.stop_id, {
        id: r.stop_id,
        code: r.stop_code || "",
        name: r.stop_name || r.stop_id,
        lat,
        lon,
      });
    });

    readGtfsCsv(path.join(EXTRACT_DIR, "routes.txt"), (r) => {
      gtfs.routes.set(r.route_id, {
        id: r.route_id,
        shortName: r.route_short_name || r.route_id,
        longName: r.route_long_name || "",
        type: Number(r.route_type ?? 3),
      });
    });

    readGtfsCsv(path.join(EXTRACT_DIR, "trips.txt"), (r) => {
      gtfs.trips.set(r.trip_id, {
        id: r.trip_id,
        routeId: r.route_id,
        serviceId: r.service_id,
        headsign: r.trip_headsign || "",
        directionId: r.direction_id || "0",
        shapeId: r.shape_id || "",
      });
    });

    readGtfsCsv(path.join(EXTRACT_DIR, "calendar.txt"), (r) => {
      gtfs.calendar.set(r.service_id, {
        days: [
          Number(r.monday || 0),
          Number(r.tuesday || 0),
          Number(r.wednesday || 0),
          Number(r.thursday || 0),
          Number(r.friday || 0),
          Number(r.saturday || 0),
          Number(r.sunday || 0),
        ],
        start: r.start_date || "00000000",
        end: r.end_date || "99999999",
      });
    });

    readGtfsCsv(path.join(EXTRACT_DIR, "calendar_dates.txt"), (r) => {
      if (!gtfs.calendarDates.has(r.service_id)) {
        gtfs.calendarDates.set(r.service_id, new Map());
      }
      gtfs.calendarDates.get(r.service_id).set(r.date, Number(r.exception_type));
    });

    readGtfsCsv(path.join(EXTRACT_DIR, "stop_times.txt"), (r) => {
      const item = {
        stopId: r.stop_id,
        arrival: r.arrival_time || r.departure_time,
        departure: r.departure_time || r.arrival_time,
        seq: Number(r.stop_sequence || 0),
      };
      if (!gtfs.stopTimesByStop.has(r.stop_id)) gtfs.stopTimesByStop.set(r.stop_id, []);
      gtfs.stopTimesByStop.get(r.stop_id).push({ ...item, tripId: r.trip_id });

      if (!gtfs.stopTimesByTrip.has(r.trip_id)) gtfs.stopTimesByTrip.set(r.trip_id, []);
      gtfs.stopTimesByTrip.get(r.trip_id).push(item);
    });

    for (const arr of gtfs.stopTimesByTrip.values()) {
      arr.sort((a, b) => a.seq - b.seq);
    }

    readGtfsCsv(path.join(EXTRACT_DIR, "shapes.txt"), (r) => {
      if (!gtfs.shapes.has(r.shape_id)) gtfs.shapes.set(r.shape_id, []);
      gtfs.shapes.get(r.shape_id).push({
        lat: Number(r.shape_pt_lat),
        lon: Number(r.shape_pt_lon),
        seq: Number(r.shape_pt_sequence || 0),
      });
    });
    for (const pts of gtfs.shapes.values()) pts.sort((a, b) => a.seq - b.seq);

    gtfs.sourceUsed = src;
    gtfs.loaded = true;
    console.log(`GTFS įkeltas (${src}): ${gtfs.stops.size} stotelių, ${gtfs.routes.size} maršrutų, ${gtfs.trips.size} reisų.`);
  } catch (err) {
    console.error("GTFS klaida:", err.message);
  }
}

function isServiceActiveOnDate(serviceId, yyyymmdd) {
  const exc = gtfs.calendarDates.get(serviceId)?.get(yyyymmdd);
  if (exc === 1) return true;
  if (exc === 2) return false;
  const cal = gtfs.calendar.get(serviceId);
  if (!cal) return gtfs.calendar.size === 0;
  if (yyyymmdd < cal.start || yyyymmdd > cal.end) return false;
  const y = Number(yyyymmdd.slice(0, 4));
  const m = Number(yyyymmdd.slice(4, 6)) - 1;
  const d = Number(yyyymmdd.slice(6, 8));
  const dow = (new Date(Date.UTC(y, m, d)).getUTCDay() + 6) % 7; // 0 = Mon
  return cal.days[dow] === 1;
}

function timeToSec(t) {
  const [h, m, s] = String(t || "0:0:0").split(":").map(Number);
  return (h || 0) * 3600 + (m || 0) * 60 + (s || 0);
}

function getVilniusNowParts() {
  const now = new Date();
  const fmt = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Europe/Vilnius",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  });
  const parts = Object.fromEntries(fmt.formatToParts(now).map((p) => [p.type, p.value]));
  const yyyymmdd = `${parts.year}${parts.month}${parts.day}`;
  const sec = Number(parts.hour) * 3600 + Number(parts.minute) * 60 + Number(parts.second);
  return { yyyymmdd, sec };
}

async function getGpsData() {
  if (Date.now() - gpsCache.t <= 5000 && gpsCache.body) {
    return { body: gpsCache.body, stale: false };
  }
  if (!gpsInFlight) {
    gpsInFlight = (async () => {
      const r = await fetch(GPS_SRC, {
        headers: { "User-Agent": "VilniusEnthusiastTracker/2.0" },
        signal: AbortSignal.timeout(8000),
      });
      if (!r.ok) throw new Error("HTTP " + r.status);
      const body = await r.text();
      gpsCache = { t: Date.now(), body };
      return body;
    })().finally(() => { gpsInFlight = null; });
  }
  try {
    return { body: await gpsInFlight, stale: false };
  } catch (e) {
    if (gpsCache.body) return { body: gpsCache.body, stale: true };
    throw e;
  }
}

function sendJson(res, status, payload) {
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Access-Control-Allow-Origin": "*",
    "Cache-Control": "no-store",
  });
  res.end(JSON.stringify(payload));
}

http.createServer(async (req, res) => {
  const parsed = new URL(req.url, `http://localhost:${PORT}`);
  const p = parsed.pathname;

  if (p === "/gps") {
    try {
      const { body, stale } = await getGpsData();
      res.writeHead(200, {
        "Content-Type": "text/plain; charset=utf-8",
        "Access-Control-Allow-Origin": "*",
        "X-Cache": stale ? "stale" : "fresh",
      });
      res.end(body);
    } catch (e) {
      res.writeHead(502, { "Content-Type": "text/plain; charset=utf-8" });
      res.end("GPS klaida: " + e.message);
    }
    return;
  }

  if (p === "/api/meta") {
    return sendJson(res, 200, {
      loaded: gtfs.loaded,
      sourceUsed: gtfs.sourceUsed,
      stops: gtfs.stops.size,
      routes: gtfs.routes.size,
      trips: gtfs.trips.size,
    });
  }

  if (p === "/api/stops") {
    return sendJson(res, 200, Array.from(gtfs.stops.values()));
  }

  if (p === "/api/routes") {
    const list = Array.from(gtfs.routes.values()).sort((a, b) =>
      a.shortName.localeCompare(b.shortName, "lt", { numeric: true })
    );
    return sendJson(res, 200, list);
  }

  if (p === "/api/arrivals") {
    const stopId = parsed.searchParams.get("stop_id") || "";
    const { yyyymmdd, sec } = getVilniusNowParts();
    const raw = gtfs.stopTimesByStop.get(stopId) || [];
    const items = [];
    for (const st of raw) {
      const trip = gtfs.trips.get(st.tripId);
      if (!trip || !isServiceActiveOnDate(trip.serviceId, yyyymmdd)) continue;
      const depSec = timeToSec(st.departure || st.arrival);
      if (depSec < sec - 60 || depSec > sec + 3 * 3600) continue;
      const route = gtfs.routes.get(trip.routeId);
      items.push({
        tripId: trip.id,
        routeId: trip.routeId,
        routeShortName: route?.shortName || trip.routeId,
        routeType: route?.type ?? 3,
        headsign: trip.headsign,
        directionId: trip.directionId,
        shapeId: trip.shapeId,
        seq: st.seq,
        arrival: st.arrival,
        departure: st.departure,
        inMin: Math.max(0, Math.round((depSec - sec) / 60)),
        depSec,
      });
    }
    items.sort((a, b) => a.depSec - b.depSec);
    return sendJson(res, 200, { stop: gtfs.stops.get(stopId) || null, arrivals: items.slice(0, 40) });
  }

  if (p === "/api/trip") {
    const tripId = parsed.searchParams.get("trip_id") || "";
    const trip = gtfs.trips.get(tripId);
    if (!trip) return sendJson(res, 404, { error: "Reisas nerastas" });
    const route = gtfs.routes.get(trip.routeId);
    const sts = (gtfs.stopTimesByTrip.get(tripId) || []).map((st) => {
      const stop = gtfs.stops.get(st.stopId);
      return {
        seq: st.seq,
        stopId: st.stopId,
        stopName: stop?.name || st.stopId,
        stopCode: stop?.code || "",
        lat: stop?.lat,
        lon: stop?.lon,
        arrival: st.arrival,
        departure: st.departure,
      };
    });
    return sendJson(res, 200, {
      trip,
      route,
      shape: gtfs.shapes.get(trip.shapeId) || [],
      stops: sts,
    });
  }

  if (p === "/api/schedule") {
    const routeId = parsed.searchParams.get("route_id") || "";
    const dir = parsed.searchParams.get("direction_id") ?? "all";
    const date = (parsed.searchParams.get("date") || getVilniusNowParts().yyyymmdd).replace(/-/g, "");
    const trips = Array.from(gtfs.trips.values()).filter(
      (t) =>
        t.routeId === routeId &&
        (dir === "all" || t.directionId === dir) &&
        isServiceActiveOnDate(t.serviceId, date)
    );
    const rows = trips
      .map((t) => {
        const sts = gtfs.stopTimesByTrip.get(t.id) || [];
        const first = sts[0];
        const last = sts[sts.length - 1];
        return {
          tripId: t.id,
          directionId: t.directionId,
          headsign: t.headsign,
          startTime: first?.departure || "",
          endTime: last?.arrival || "",
          firstStop: gtfs.stops.get(first?.stopId)?.name || "",
          lastStop: gtfs.stops.get(last?.stopId)?.name || "",
          stopCount: sts.length,
        };
      })
      .sort((a, b) => timeToSec(a.startTime) - timeToSec(b.startTime));
    return sendJson(res, 200, { route: gtfs.routes.get(routeId) || null, date, trips: rows });
  }

  if (p === "/" || p === "/index.html" || p === "/vilnius-live.html") {
    fs.readFile(HTML_PATH, (err, data) => {
      if (err) {
        res.writeHead(500, { "Content-Type": "text/plain; charset=utf-8" });
        return res.end("Nerastas vilnius-live.html");
      }
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
      res.end(data);
    });
    return;
  }

  res.writeHead(404);
  res.end("Not Found");
}).listen(PORT, "0.0.0.0", async () => {
  console.log(`Serveris veikia: http://localhost:${PORT}`);
  await initGtfs();
});
