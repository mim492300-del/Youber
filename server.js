// Сервер RustX: пересылает игрокам положения друг друга и помнит, что уже сломано
const http = require("http");
const { WebSocketServer } = require("ws");

const MAX_PLAYERS = 8;
const MAX_LOG = 2000;
const GROUPS = ["trees", "stones", "barrels", "bushes"];

const players = new Map(); // номер -> соединение
let log = []; // удары по миру, новый игрок получает их все
let nextId = 1;

const web = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end(`RustX server OK. Игроков: ${players.size}/${MAX_PLAYERS}\n`);
});
const wss = new WebSocketServer({ server: web, maxPayload: 1024 });

const send = (ws, data) => ws.readyState === 1 && ws.send(JSON.stringify(data));
const others = (id, data) => players.forEach((ws, other) => other !== id && send(ws, data));
const num = (v) => (Number.isFinite(v) ? v : 0);
const vec = (v) => (Array.isArray(v) ? [num(v[0]), num(v[1]), num(v[2])] : [0, 0, 0]);

wss.on("connection", (ws) => {
  if (players.size >= MAX_PLAYERS) return ws.close(4000, "full");
  const id = nextId++;
  players.set(id, ws);
  ws.alive = true;
  ws.on("pong", () => (ws.alive = true));
  ws.on("error", () => {});
  send(ws, { t: "welcome", id, log });

  ws.on("message", (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m) return;
    if (m.t === "move") {
      others(id, { t: "move", id, p: vec(m.p), r: num(m.r) });
    } else if (m.t === "hit" && GROUPS.includes(m.g) && Number.isInteger(m.i)) {
      const hit = { t: "hit", g: m.g, i: m.i, p: vec(m.p), n: vec(m.n) };
      if (log.length < MAX_LOG) log.push(hit);
      others(id, hit);
    }
  });

  ws.on("close", () => {
    players.delete(id);
    others(id, { t: "left", id });
    if (players.size === 0) log = []; // все вышли: мир снова целый
  });
});

// убираем тех, у кого пропала связь
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.alive) return ws.terminate();
    ws.alive = false;
    ws.ping();
  });
}, 30000);

const port = process.env.PORT || 10000;
web.listen(port, "0.0.0.0", () => console.log("listening on " + port));
