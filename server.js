const http = require("http"), fs = require("fs"), path = require("path");
const SRC = "https://stops.lt/vilnius/gps_full.txt";
let cache = { t: 0, body: "" };

http.createServer(async (req, res) => {
  if (req.url.startsWith("/gps")) {
    try {
      if (Date.now() - cache.t > 5000) {
        const r = await fetch(SRC);
        if (!r.ok) throw new Error("HTTP " + r.status);
        cache = { t: Date.now(), body: await r.text() };
      }
      res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8", "Access-Control-Allow-Origin": "*" });
      res.end(cache.body);
    } catch (e) {
      res.writeHead(502);
      res.end("Nepavyko gauti duomenu: " + e.message);
    }
    return;
  }
  fs.readFile(path.join(__dirname, "vilnius-live.html"), (err, data) => {
    if (err) { res.writeHead(500); return res.end("Nerastas vilnius-live.html"); }
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
    res.end(data);
  });
}).listen(process.env.PORT || 3000);
