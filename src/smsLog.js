// Journal des SMS (Redis) : un enregistrement par SMS envoyé (une partie d'un envoi groupé = un SMS),
// mis à jour par l'accusé de réception de l'opérateur. Lu par GET /logs (API interne).
const Redis = require("ioredis");

const redis = new Redis(process.env.REDIS_URL || "redis://ussd-redis:6379");
redis.on("error", err => console.error("Redis journal SMS :", err.message));

const ZSET = "sms:logs";
const KEEP_DAYS = 30;
const KEEP_MAX = 50000;
const MID_TTL_S = 3 * 24 * 3600;

const key = id => `sms:log:${id}`;
const newId = () => `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;

/** Type d'envoi : code de connexion, message isolé, ou quiz quotidien (groupé). */
function kindOf(type, message) {
  if (type === "bulk-message") return "bulk";
  return /\bOTP\b|code de connexion/i.test(message || "") ? "otp" : "message";
}

/** Aperçu sans secret : les codes de connexion sont masqués. */
function previewOf(kind, message) {
  const text = String(message || "").replace(/\s+/g, " ").trim().slice(0, 160);
  return kind === "otp" ? text.replace(/\d{4,8}/g, "••••••") : text;
}

/** Statut à partir de l'état de l'accusé (stat:XXXXXXX). */
function statusOf(stat) {
  switch ((stat || "").toUpperCase()) {
    case "DELIVRD": return "delivered";
    case "REJECTD": return "rejected";
    case "UNDELIV": case "EXPIRED": case "DELETED": case "UNKNOWN": return "undelivered";
    default: return "submitted";   // ACCEPTD, ENROUTE… : toujours en route
  }
}

let writes = 0;
async function create(entry) {
  const id = newId();
  const at = Date.now();
  try {
    const fields = { id, at, status: "submitted", ...entry };
    for (const k of Object.keys(fields)) if (fields[k] == null) delete fields[k];
    await redis.multi().hset(key(id), fields).zadd(ZSET, at, id).exec();
    if (++writes % 200 === 0) trim().catch(() => {});
  } catch (err) {
    console.error("Journal SMS (création) :", err.message);
  }
  return id;
}

async function update(id, fields) {
  try {
    const clean = Object.fromEntries(Object.entries(fields).filter(([, v]) => v != null));
    await redis.hset(key(id), clean);
    if (fields.message_id) await redis.set(`sms:mid:${fields.message_id}`, id, "EX", MID_TTL_S);
  } catch (err) {
    console.error("Journal SMS (mise à jour) :", err.message);
  }
}

/** Accusé de réception reçu de l'opérateur. */
async function receipt(messageId, stat, err) {
  try {
    const id = await redis.get(`sms:mid:${messageId}`);
    if (!id) return false;
    await redis.hset(key(id), {
      status: statusOf(stat), receipt_at: Date.now(), receipt_stat: stat || "", receipt_err: err || "",
    });
    return true;
  } catch (e) {
    console.error("Journal SMS (accusé) :", e.message);
    return false;
  }
}

async function trim() {
  const old = await redis.zrangebyscore(ZSET, "-inf", Date.now() - KEEP_DAYS * 86400000);
  const n = await redis.zcard(ZSET);
  const extra = n - old.length > KEEP_MAX ? await redis.zrange(ZSET, 0, n - old.length - KEEP_MAX - 1) : [];
  const ids = [...old, ...extra];
  for (let i = 0; i < ids.length; i += 500) {
    const part = ids.slice(i, i + 500);
    await redis.multi().del(...part.map(key)).zrem(ZSET, ...part).exec();
  }
}

const iso = ms => (ms ? new Date(Number(ms)).toISOString() : null);
function toPublic(h) {
  return {
    id: h.id, at: iso(h.at), phone: h.phone || "", kind: h.kind || "message",
    part: Number(h.part || 1), parts: Number(h.parts || 1), preview: h.preview || "",
    status: h.status || "submitted", message_id: h.message_id || null, error: h.error || null,
    receipt_at: iso(h.receipt_at), receipt_stat: h.receipt_stat || null, receipt_err: h.receipt_err || null,
  };
}

/** Lecture paginée (plus récents d'abord), filtres optionnels. */
async function list({ phone, status, kind, limit = 50, before } = {}) {
  limit = Math.min(Math.max(Number(limit) || 50, 1), 200);
  const failed = ["rejected", "undelivered", "failed"];
  const match = h =>
    (!phone || (h.phone || "").includes(phone)) &&
    (!kind || h.kind === kind) &&
    (!status || (status === "failures" ? failed.includes(h.status) : h.status === status));
  const out = [];
  let max = before ? `(${Number(before)}` : "+inf";
  let scanned = 0;
  let exhausted = false;
  while (out.length < limit && scanned < 20000) {
    const ids = await redis.zrevrangebyscore(ZSET, max, "-inf", "WITHSCORES", "LIMIT", 0, 500);
    if (!ids.length) { exhausted = true; break; }
    const pipe = redis.pipeline();
    const pairs = [];
    for (let i = 0; i < ids.length; i += 2) { pairs.push([ids[i], ids[i + 1]]); pipe.hgetall(key(ids[i])); }
    const res = await pipe.exec();
    for (let i = 0; i < pairs.length; i++) {
      scanned++;
      max = `(${pairs[i][1]}`;
      const h = res[i][1];
      if (h && h.id && match(h)) { out.push(toPublic(h)); if (out.length >= limit) break; }
    }
    if (ids.length < 1000) { if (out.length < limit) exhausted = true; break; }
  }
  const last = out.at(-1);
  return { logs: out, next_before: !exhausted && last ? new Date(last.at).getTime() : null };
}

async function stats(hours = 24) {
  const since = Date.now() - hours * 3600000;
  const ids = await redis.zrangebyscore(ZSET, since, "+inf");
  const s = { since: iso(since), total: ids.length, delivered: 0, failed: 0, awaiting: 0 };
  for (let i = 0; i < ids.length; i += 1000) {
    const pipe = redis.pipeline();
    ids.slice(i, i + 1000).forEach(id => pipe.hget(key(id), "status"));
    for (const [, st] of await pipe.exec()) {
      if (st === "delivered") s.delivered++;
      else if (st === "submitted") s.awaiting++;
      else s.failed++;
    }
  }
  return s;
}

module.exports = { kindOf, previewOf, statusOf, create, update, receipt, list, stats, redis };
