// server.js
// Запуск: npm start  (в package.json "type":"module")
// ENV: PORT=3000 DATA_DIR=./data LLM_URL=http://127.0.0.1:8080 API_KEY=supersecret

import fs from "fs";
import path from "path";
import http from "http";
import express from "express";
import { WebSocketServer } from "ws";
import fetch from "node-fetch";
import { fileURLToPath } from "url";

// ---------- конфиг ----------
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PORT = process.env.PORT || 3000;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, "data");
const LLM_URL = process.env.LLM_URL || "http://127.0.0.1:8080"; // llama-server
const API_KEY = process.env.API_KEY || ""; // если задан, требуем Bearer

const MODEL_NAME = "Qwen2.5-7B-Instruct-Q4_K_M.gguf";
const AUTOSUMMARY_EVERY_TURNS = 6;
const MAX_TOKENS = 800;

// ---------- утилиты ----------
if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });

function safeJSON(s) { try { return JSON.parse(s); } catch { return null; } }
function savePath(roomId) { return path.join(DATA_DIR, `room_${roomId}.json`); }

// очередь на комнату: исключает гонки запросов к LLM
const queues = new Map(); // roomId -> Promise
function enqueue(roomId, fn) {
  const tail = queues.get(roomId) || Promise.resolve();
  const next = tail.then(fn).catch(err => console.error("Queue err:", err));
  queues.set(roomId, next);
  return next;
}

// ---------- память комнат ----------
const rooms = new Map();

function newRoomState(roomId) {
  return {
    roomId,
    seed: (Math.random() * 1e9) | 0,
    turn: 0,
    players: {}, // playerId -> {name, sheet, connected}
    world: { time: { day: 1, season: "spring", year: 1 } },
    scene: "Вход в приключение.",
    pos: { x: 400, y: 300 },
    reveals: [],      // [{center:[x,y], radius}]
    truths: [],       // «канон»
    summary: "",      // автосводка
    log: []           // короткий лог
  };
}

function loadRoom(roomId) {
  if (rooms.has(roomId)) return rooms.get(roomId);
  const file = savePath(roomId);
  const st = fs.existsSync(file) ? JSON.parse(fs.readFileSync(file, "utf8")) : newRoomState(roomId);
  rooms.set(roomId, st);
  return st;
}

function persist(roomId) {
  const st = rooms.get(roomId);
  if (st) fs.writeFileSync(savePath(roomId), JSON.stringify(st, null, 2), "utf8");
}

// ---------- LLM ----------
async function chatLLM(messages, opts = {}) {
  const body = {
    model: MODEL_NAME,
    messages,
    temperature: opts.temperature ?? 0.7,
    max_tokens: opts.max_tokens ?? MAX_TOKENS,
    stream: false
  };
  const r = await fetch(`${LLM_URL}/v1/chat/completions`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body)
  });
  if (!r.ok) {
    const t = await r.text().catch(() => "");
    throw new Error(`LLM HTTP ${r.status}: ${t.slice(0, 200)}`);
  }
  const j = await r.json();
  return j.choices?.[0]?.message?.content?.trim() || "";
}

function systemPrompt() {
  return `
Ты — ВЕДУЩИЙ настольной ролевой игры (DnD-like). Игроков 1–3. Пиши по-русски.
Игровой цикл: КОРОТКАЯ СЦЕНА (100–160 слов) → ЯСНЫЙ ВОПРОС ИГРОКАМ.
Всегда соблюдай управляющие теги:

1) Скрытые броски мастера:
<GMROLL>{"who":"gm","dice":"d20","dc":15,"skill":"Perception","result":12,"outcome":"fail"}</GMROLL>

2) Запрос броска от игрока:
<ASKROLL>{"who":"any|@playerId","dice":"1d20+3","reason":"Stealth vs guards"}</ASKROLL>

3) Карта (перемещения/раскрытие):
<MAP>{"move":{"who":"party","to":[512,380]},"reveal":{"center":[512,380],"radius":120}}</MAP>

4) Канон («истины»):
<TRUTH>{"text":"В долине поселение орков, вожак Ург"}</TRUTH>

Всегда заканчивай сцену явным вопросом игрокам. Любой ввод трактуй в сеттинге (хаотические артефакты — ок, без порнографии).
`;
}

function buildHistory(room, userInput, playerId) {
  const truths = room.truths.map((t, i) => `${i + 1}) ${t}`).join("\n") || "—";
  const last = room.log.slice(-14).join("\n");
  const pos = room.pos || { x: 400, y: 300 };
  const who = room.players[playerId]?.name || playerId;

  return [
    { role: "system", content: systemPrompt() },
    {
      role: "system", content:
`Канон:
${truths}

Краткая сводка:
${room.summary || "—"}

Последние события:
${last}

Местоположение группы: (${pos.x},${pos.y}); сид карты: ${room.seed}.
Текущая сцена: ${room.scene}
Игрок говорит: ${who}`
    },
    { role: "user", content: userInput }
  ];
}

async function autoSummary(room) {
  const messages = [
    { role: "system", content: "Сожми последние события в 5–10 пунктов, сохраняя факты и имена. Кратко, без воды." },
    { role: "user", content: room.log.slice(-30).join("\n") }
  ];
  const res = await chatLLM(messages, { temperature: 0.3, max_tokens: 300 });
  room.summary = res.trim();
}

// ---------- HTTP/WS сервер ----------
const app = express();
app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization");
  res.setHeader("Access-Control-Allow-Methods", "GET,POST,OPTIONS");
  if (req.method === "OPTIONS") return res.end();
  if (API_KEY) {
    const token = (req.headers.authorization || "").replace(/^Bearer\s+/i, "").trim();
    if (token !== API_KEY) return res.status(401).json({ error: "unauthorized" });
  }
  next();
});
app.use(express.json({ limit: "2mb" }));

app.get("/health", (_req, res) => res.json({ ok: true }));

// старт новой главы (опционально)
app.post("/gm/start", async (req, res) => {
  const roomId = (req.body?.roomId || "default").trim();
  const room = loadRoom(roomId);
  room.scene = "Начальная локация: трактир у переправы.";
  room.log.push("GM: Начало новой главы.");
  try {
    const text = await chatLLM([
      { role: "system", content: systemPrompt() },
      { role: "user", content: "Сгенерируй стартовую сцену и закончи вопросом игрокам." }
    ]);
    broadcast(roomId, { type: "gm:reply", text });
  } catch (e) { console.error(e); }
  persist(roomId);
  res.json({ ok: true });
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

function broadcast(roomId, data) {
  wss.clients.forEach(ws => {
    if (ws.readyState === 1 && ws.roomId === roomId) {
      ws.send(JSON.stringify(data));
    }
  });
}

wss.on("connection", (ws) => {
  let roomId = "default";
  let playerId = "p" + Math.random().toString(36).slice(2);

  ws.on("message", async raw => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    if (msg.type === "join") {
      roomId = (msg.roomId || "default").trim();
      playerId = (msg.playerId || playerId).trim();
      ws.roomId = roomId;

      const room = loadRoom(roomId);
      const name = (msg.name || playerId).trim();
      room.players[playerId] = { ...(room.players[playerId] || {}), name, connected: true, sheet: room.players[playerId]?.sheet || {} };
      room.log.push(`Игрок ${name} вошёл в комнату ${roomId}`);
      persist(roomId);

      ws.send(JSON.stringify({ type: "state", state: room }));
      broadcast(roomId, { type: "presence", players: room.players });
      return;
    }

    const room = loadRoom(roomId);
    if (!room) return;

    if (msg.type === "map:updateSeed") {
      room.seed = msg.seed | 0;
      persist(roomId);
      broadcast(roomId, { type: "map:seed", seed: room.seed });
      return;
    }

    if (msg.type === "player:sheet") {
      const p = room.players[playerId] || (room.players[playerId] = { name: "Игрок", sheet: {} });
      p.sheet = { ...(p.sheet || {}), ...(msg.sheet || {}) };
      persist(roomId);
      broadcast(roomId, { type: "player:update", playerId, sheet: p.sheet, players: room.players });
      return;
    }

    if (msg.type === "dice:public") {
      const res = rollDice(msg.formula || "1d20");
      room.log.push(`Бросок: ${msg.formula} = ${res.total} [${res.parts.join(", ")}]`);
      persist(roomId);
      broadcast(roomId, { type: "dice:public", by: room.players[playerId]?.name || playerId, formula: msg.formula, result: res });
      return;
    }

    if (msg.type === "truths:add") {
      const t = String(msg.text || "").trim();
      if (t) room.truths.push(t);
      persist(roomId);
      broadcast(roomId, { type: "truths", truths: room.truths });
      return;
    }

    if (msg.type === "gm:prompt") {
      const isPrivate = !!msg.private;
      enqueue(roomId, async () => {
        room.turn += 1;
        const history = buildHistory(room, msg.userInput || "", playerId);
        let answer;
        try { answer = await chatLLM(history); }
        catch (e) {
          console.error(e);
          const err = "Мастер задумался и уронил перо. Повтори последнюю реплику.";
          if (isPrivate) return ws.send(JSON.stringify({ type: "gm:reply", text: err, private: true }));
          return broadcast(roomId, { type: "gm:reply", text: err });
        }

        // распарсим служебные теги
        const gmrolls = [...answer.matchAll(/<GMROLL>([\s\S]*?)<\/GMROLL>/g)].map(m => safeJSON(m[1]));
        const askrolls = [...answer.matchAll(/<ASKROLL>([\s\S]*?)<\/ASKROLL>/g)].map(m => safeJSON(m[1]));
        const mapOps = [...answer.matchAll(/<MAP>([\s\S]*?)<\/MAP>/g)].map(m => safeJSON(m[1]));
        const truths = [...answer.matchAll(/<TRUTH>([\s\S]*?)<\/TRUTH>/g)].map(m => safeJSON(m[1])?.text).filter(Boolean);

        let text = answer
          .replace(/<GMROLL>[\s\S]*?<\/GMROLL>/g, "")
          .replace(/<ASKROLL>[\s\S]*?<\/ASKROLL>/g, "")
          .replace(/<MAP>[\s\S]*?<\/MAP>/g, "")
          .replace(/<TRUTH>[\s\S]*?<\/TRUTH>/g, "")
          .trim();

        // применим эффекты карты/канона
        truths.forEach(t => room.truths.push(t));
        mapOps.forEach(op => {
          if (op?.move?.to) room.pos = { x: Math.max(0, op.move.to[0] | 0), y: Math.max(0, op.move.to[1] | 0) };
          if (op?.reveal?.center && op.reveal.radius) {
            room.reveals.push({ center: op.reveal.center, radius: Math.max(16, op.reveal.radius | 0) });
          }
        });

        // лог
        const uname = room.players[playerId]?.name || playerId;
        room.log.push(`${uname}: ${msg.userInput}`);
        room.log.push(`GM: ${text.slice(0, 180)}${text.length > 180 ? "…" : ""}`);

        // автосводка
        if (room.turn % AUTOSUMMARY_EVERY_TURNS === 0) {
          try { await autoSummary(room); } catch (e) { console.warn("autosummary", e.message); }
        }

        persist(roomId);

        const payload = {
          type: "gm:reply",
          text,
          gmrolls,
          askrolls,
          mapOps,
          turn: room.turn,
          summary: room.summary,
          truths: room.truths,
          pos: room.pos,
          reveals: room.reveals
        };

        if (isPrivate) {
          if (ws.readyState === 1) ws.send(JSON.stringify({ ...payload, private: true }));
        } else {
          broadcast(roomId, payload);
        }
      });
      return;
    }
  });

  ws.on("close", () => {
    const room = roomId ? rooms.get(roomId) : null;
    if (room && playerId && room.players[playerId]) {
      room.players[playerId].connected = false;
      persist(roomId);
      broadcast(roomId, { type: "presence", players: room.players });
    }
  });
});

// ---------- кости ----------
function rollDice(formula) {
  const tokens = String(formula || "1d20").toLowerCase().replace(/\s+/g, "").split("+");
  let total = 0; const parts = [];
  for (const tok of tokens) {
    if (tok.includes("d")) {
      const [cStr, dStr] = tok.split("d");
      const c = Math.max(1, parseInt(cStr || "1", 10));
      const faces = Math.max(2, parseInt(dStr || "6", 10));
      for (let i = 0; i < c; i++) {
        const r = 1 + Math.floor(Math.random() * faces);
        parts.push(`${faces}:${r}`); total += r;
      }
    } else {
      const n = parseInt(tok, 10) || 0;
      parts.push(`+${n}`); total += n;
    }
  }
  return { total, parts };
}

server.listen(PORT, () => {
  console.log(`DNDeus backend on http://localhost:${PORT}`);
});
