// Сервер RustX: ключи альфа-теста, ники, инвентарь и общий мир (хранятся в Neon)
const http = require("http");
const { WebSocketServer } = require("ws");
const { Pool } = require("pg");

const MAX_PLAYERS = 8;
const MAX_LOG = 2000;
const GROUPS = ["trees", "stones", "barrels", "bushes"];
const RESET_HOURS = Number(process.env.WORLD_RESET_HOURS) || 24; // когда мир снова становится целым

// урон: [в голову, в тело, дальность удара в метрах]
const DAMAGE = {
  revolver: [70, 35, 120], ak: [60, 30, 120], bow: [75, 50, 120], rock: [20, 10, 6],
  spear: [50, 25, 6], hatchet: [30, 15, 6], pickaxe: [34, 17, 6], iron_hatchet: [40, 20, 6],
};
const players = new Map(); // номер -> соединение
const sleepers = new Map(); // ключ -> спящий персонаж вышедшего игрока
let writes = Promise.resolve(); // записи о спящих идут в базу строго по очереди
let log = []; // удары по миру, новый игрок получает их все
let started = Date.now(); // когда начался этот мир
let nextId = 1;
let ready = false; // база подключена
let saveTimer = null;
const fails = new Map(); // адрес -> неверные ключи за 10 минут

const db = new Pool({ connectionString: process.env.DATABASE_URL, max: 3, connectionTimeoutMillis: 15000, query_timeout: 10000 });
db.on("error", (e) => console.log("база: " + e.message)); // Neon закрывает простаивающие соединения

async function init() {
  if (!process.env.DATABASE_URL) return console.log("НЕТ DATABASE_URL: добавьте его в Render → Environment");
  await db.query(`CREATE TABLE IF NOT EXISTS players(
    key text PRIMARY KEY, active boolean NOT NULL DEFAULT true,
    nick text, inventory jsonb, seen timestamptz)`);
  await db.query("ALTER TABLE players ADD COLUMN IF NOT EXISTS sleep jsonb");
  await db.query(`CREATE TABLE IF NOT EXISTS world(
    id int PRIMARY KEY, log jsonb NOT NULL, started timestamptz NOT NULL)`);
  const world = await db.query("SELECT log, started FROM world WHERE id = 1");
  if (world.rows.length) {
    log = world.rows[0].log;
    started = new Date(world.rows[0].started).getTime();
  }
  const asleep = await db.query("SELECT upper(key) AS key, sleep FROM players WHERE active AND sleep IS NOT NULL");
  asleep.rows.forEach((r) => sleepers.set(r.key, { ...r.sleep, id: nextId++ }));
  ready = true;
  console.log("база подключена");
}

function saveWorld() {
  clearTimeout(saveTimer);
  saveTimer = null;
  return db.query(
    `INSERT INTO world(id, log, started) VALUES (1, $1, $2)
     ON CONFLICT (id) DO UPDATE SET log = $1, started = $2`,
    [JSON.stringify(log), new Date(started)]
  ).catch((e) => console.log("мир не сохранён: " + e.message));
}

function saveSleep(key, s) {
  const value = s ? JSON.stringify({ n: s.n, p: s.p, r: s.r, hp: s.hp }) : null;
  writes = writes
    .then(() => db.query("UPDATE players SET sleep = $2 WHERE upper(key) = $1", [key, value]))
    .catch((e) => console.log("спящий не сохранён: " + e.message));
  return writes;
}

// игрок вышел: его персонаж остаётся спать на месте
function fallAsleep(ws) {
  if (!ws.moved || ws.banned) return;
  const s = { id: ws.id, n: ws.nick, p: ws.pos, r: ws.rot, hp: ws.hp };
  sleepers.set(ws.key, s);
  saveSleep(ws.key, s);
  others(ws.id, { t: "sleep", ...s });
}

const web = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end(`RustX server ${ready ? "OK" : "без базы"}. Игроков: ${players.size}/${MAX_PLAYERS}\n`);
});
const wss = new WebSocketServer({ server: web, maxPayload: 4096 });

const send = (ws, data) => ws.readyState === 1 && ws.send(JSON.stringify(data));
const others = (id, data) => players.forEach((ws, other) => other !== id && send(ws, data));
const num = (v) => (Number.isFinite(v) ? v : 0);
const vec = (v) => (Array.isArray(v) ? [num(v[0]), num(v[1]), num(v[2])] : [0, 0, 0]);
const text = (v, max) => (typeof v === "string" ? v.replace(/[\u0000-\u001f\u007f]/g, "").trim().slice(0, max) : "");

function goodInventory(m) {
  return Array.isArray(m.items) && Array.isArray(m.counts) &&
    m.items.length === m.counts.length && m.items.length <= 64 &&
    m.items.every((v) => typeof v === "string" && v.length <= 24) &&
    m.counts.every((v) => Number.isInteger(v) && v >= 0 && v <= 1000000);
}

const goodResearch = (v) => (Array.isArray(v) ? v.filter((x) => typeof x === "string" && x.length <= 24).slice(0, 64) : []);

// от этого числа зависит, в каких бочках лежат трубы
const luck = Math.floor(Math.random() * 1e9);

async function login(ws, m, ip) {
  console.log("вход: получен ключ");
  if (!ready) return ws.close(4003, "no db");
  const now = Date.now();
  const bad = fails.get(ip);
  if (bad && now - bad.since < 600000 && bad.count >= 10) return ws.close(4001, "key");
  const key = text(m.key, 40).replace(/ /g, "").toUpperCase();
  const found = await db.query("SELECT nick, inventory FROM players WHERE upper(key) = $1 AND active", [key]);
  if (ws.readyState !== 1) return;
  console.log("вход: ключ " + (found.rows.length ? "найден" : "НЕ найден в базе"));
  if (!found.rows.length) {
    if (!bad || now - bad.since >= 600000) fails.set(ip, { since: now, count: 1 });
    else bad.count++;
    return ws.close(4001, "key");
  }
  // тот же ключ уже в игре (например, старое оборвавшееся соединение): выкидываем старое
  players.forEach((old, id) => {
    if (old.key === key) {
      players.delete(id);
      others(id, { t: "left", id });
      fallAsleep(old);
      old.close(4002, "replaced");
    }
  });
  if (players.size >= MAX_PLAYERS) return ws.close(4000, "full");
  if (players.size === 0 && now - started > RESET_HOURS * 3600000) {
    log = [];
    started = now;
    sleepers.forEach((s, k) => saveSleep(k, null)); // новый мир: спящих тоже нет
    sleepers.clear();
    saveWorld();
  }
  const row = found.rows[0];
  ws.id = nextId++;
  ws.hp = 100;
  ws.pos = [0, 0, 0];
  ws.struck = 0;
  ws.rot = 0;
  // просыпаемся там, где уснули
  const me = sleepers.get(key) || null;
  if (me) {
    sleepers.delete(key);
    saveSleep(key, null);
    others(ws.id, { t: "left", id: me.id });
    ws.pos = me.p;
    ws.rot = me.r;
    ws.hp = me.hp;
    ws.moved = true;
  }
  ws.key = key;
  ws.nick = text(m.nick, 16) || row.nick || "Игрок " + ws.id;
  const names = {};
  players.forEach((p, id) => (names[id] = p.nick));
  players.set(ws.id, ws);
  const welcome = { t: "welcome", id: ws.id, luck, log, names, inventory: row.inventory, me, sleepers: [...sleepers.values()] };
  send(ws, welcome);
  console.log("вход: приветствие отправлено, байт: " + Buffer.byteLength(JSON.stringify(welcome)));
  others(ws.id, { t: "name", id: ws.id, n: ws.nick });
  await db.query("UPDATE players SET nick = $2, seen = now() WHERE upper(key) = $1", [key, ws.nick]);
}

wss.on("connection", (ws, req) => {
  const ip = String(req.headers["x-forwarded-for"] || req.socket.remoteAddress).split(",")[0].trim();
  ws.alive = true;
  ws.on("pong", () => (ws.alive = true));
  ws.on("error", () => {});
  let asked = false;
  const limit = setTimeout(() => !ws.id && ws.close(4001, "key"), 30000);

  ws.on("message", (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m) return;
    if (!ws.id) {
      if (m.t === "login" && !asked) {
        asked = true;
        login(ws, m, ip).catch((e) => { console.log("вход: " + e.message); ws.close(1011, "error"); });
      }
      return;
    }
    if (players.get(ws.id) !== ws) return;
    if (m.t === "move") {
      ws.pos = vec(m.p);
      ws.rot = num(m.r);
      ws.moved = true;
      others(ws.id, { t: "move", id: ws.id, p: ws.pos, r: ws.rot });
    } else if (m.t === "chat") {
      const msg = text(m.text, 80);
      if (!msg || Date.now() - (ws.said || 0) < 1000) return; // не чаще раза в секунду
      ws.said = Date.now();
      players.forEach((p) => send(p, { t: "chat", n: ws.nick, text: msg }));
    } else if (m.t === "build") {
      // поставленный верстак видят все, и те, кто зайдёт позже
      if (log.filter((h) => h.t === "build").length >= 500) return;
      const built = { t: "build", p: vec(m.p), r: num(m.r), k: ["furnace", "foundation", "wall", "doorway", "door", "cupboard", "floor"].includes(m.k) ? m.k : "workbench" };
      log.push(built);
      saveTimer ||= setTimeout(saveWorld, 3000);
      others(ws.id, built);
    } else if (m.t === "hit" && m.g === "bags" && Number.isInteger(m.i)) {
      // мешочек со скрапом получает только первый, кто его поднял
      if (log.some((h) => h.g === "bags" && h.i === m.i)) return;
      const hit = { t: "hit", g: "bags", i: m.i };
      log.push(hit);
      saveTimer ||= setTimeout(saveWorld, 3000);
      others(ws.id, hit);
      send(ws, { t: "loot", i: m.i });
    } else if (m.t === "hit" && GROUPS.includes(m.g) && Number.isInteger(m.i)) {
      const hit = { t: "hit", g: m.g, i: m.i, p: vec(m.p), n: vec(m.n) };
      if (log.length < MAX_LOG) {
        log.push(hit);
        saveTimer ||= setTimeout(saveWorld, 3000);
      }
      others(ws.id, hit);
    } else if (m.t === "dmg" && Object.hasOwn(DAMAGE, m.w)) {
      const asleep = [...sleepers].find(([, s]) => s.id === m.id);
      const target = players.get(m.id) || (asleep && { pos: asleep[1].p, hp: asleep[1].hp });
      const [head, body, range] = DAMAGE[m.w];
      if (!target || target === ws || Date.now() - ws.struck < (m.w === "ak" ? 100 : 200)) return;
      if (Math.hypot(...ws.pos.map((v, i) => v - target.pos[i])) > range) return;
      ws.struck = Date.now();
      const d = m.head ? head : body;
      target.hp -= d;
      send(ws, { t: "done", d, head: !!m.head });
      if (asleep) {
        const [key, s] = asleep;
        s.hp = target.hp;
        if (s.hp > 0) return void saveSleep(key, s);
        sleepers.delete(key); // спящего убили: хозяин появится заново
        saveSleep(key, null);
        return void players.forEach((p) => send(p, { t: "left", id: s.id }));
      }
      if (target.hp > 0) return send(target, { t: "hp", hp: target.hp });
      target.hp = 100;
      send(target, { t: "dead" });
    } else if (m.t === "inv" && goodInventory(m)) {
      db.query("UPDATE players SET inventory = $2, seen = now() WHERE upper(key) = $1",
        [ws.key, JSON.stringify({ items: m.items, counts: m.counts, research: goodResearch(m.research) })])
        .catch((e) => console.log("инвентарь не сохранён: " + e.message));
    }
  });

  console.log("новое подключение");
  ws.on("close", (code) => {
    console.log("подключение закрыто, код " + code);
    clearTimeout(limit);
    if (ws.id && players.get(ws.id) === ws) {
      players.delete(ws.id);
      others(ws.id, { t: "left", id: ws.id });
      fallAsleep(ws);
    }
  });
});

// убираем тех, у кого пропала связь; отключённые в базе ключи выкидываем из игры
setInterval(async () => {
  wss.clients.forEach((ws) => {
    if (!ws.alive) return ws.terminate();
    ws.alive = false;
    ws.ping();
  });
  if (!ready || !players.size) return;
  try {
    const on = await db.query("SELECT upper(key) AS key FROM players WHERE active");
    const allowed = new Set(on.rows.map((r) => r.key));
    players.forEach((ws) => {
      if (allowed.has(ws.key)) return;
      ws.banned = true;
      ws.close(4001, "key");
    });
  } catch (e) {
    console.log("база: " + e.message);
  }
}, 30000);

// Render останавливает сервер: успеваем записать мир
process.on("SIGTERM", async () => {
  players.forEach(fallAsleep);
  await writes;
  if (saveTimer) await saveWorld();
  process.exit(0);
});

const port = process.env.PORT || 10000;
// порт открываем сразу: иначе, пока база не отвечает, Render считает сервер мёртвым
web.listen(port, "0.0.0.0", () => console.log("listening on " + port));

// база не ответила: пишем причину и пробуем снова
const connect = () => init().catch((e) => {
  console.log("база не подключилась: " + (e.message || e.code));
  setTimeout(connect, 10000);
});
connect();
