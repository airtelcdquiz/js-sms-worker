require("dotenv").config();
const smpp = require("smpp");
const smsLog = require("./smsLog");

/**
 * Une seule session SMPP « transceiver », ouverte à la demande et gardée :
 * elle envoie les SMS (avec demande d'accusé de réception) et reçoit les accusés.
 * Si elle tombe, la suivante est rouverte au prochain envoi, ou tout de suite
 * s'il reste des accusés à recevoir.
 */
const SMPP_HOST = process.env.SMPP_HOST;
const SMPP_PORT = Number(process.env.SMPP_PORT);
const SYSTEM_ID = process.env.SMPP_SYSTEM_ID;
const PASSWORD = process.env.SMPP_PASSWORD;
const SOURCE_ADDR = process.env.SMPP_SOURCE_ADDR;

const SUBMIT_TIMEOUT_MS = 30000;
const KEEP_LISTENING_MS = 15 * 60 * 1000;   // après un envoi, on reste connecté pour les accusés

let current = null;   // { session, ready: Promise<session> }
let lastSendAt = 0;

function text(sm) {
  if (!sm) return "";
  if (Buffer.isBuffer(sm)) return sm.toString();
  if (sm.message != null) return String(sm.message);
  return String(sm);
}

function onDeliver(pdu) {
  const body = text(pdu.short_message);
  const isReceipt = (pdu.esm_class & 0x04) === 0x04 || /\bstat:/i.test(body);
  if (!isReceipt) return;
  const id = (pdu.receipted_message_id || (body.match(/\bid:(\S+)/i) || [])[1] || "").trim();
  const stat = (pdu.message_state != null && !/\bstat:/i.test(body)) ? String(pdu.message_state) : (body.match(/\bstat:(\w+)/i) || [])[1];
  const err = (body.match(/\berr:(\S+)/i) || [])[1];
  if (!id) return;
  smsLog.receipt(id, stat, err).then(found => {
    if (stat && stat.toUpperCase() !== "DELIVRD") console.log(`Accusé ${stat}${err ? ` err:${err}` : ""} pour ${id}${found ? "" : " (inconnu)"}`);
  });
}

function drop(session) {
  if (current && current.session === session) current = null;
  try { session.close(); } catch (_) { /* déjà fermée */ }
}

function connect() {
  if (current) return current.ready;
  const session = new smpp.Session({ host: SMPP_HOST, port: SMPP_PORT, auto_enquire_link_period: 30000, connectTimeout: 20000 });
  const entry = { session, ready: null };
  current = entry;
  entry.ready = new Promise((resolve, reject) => {
    let bound = false;
    session.on("connect", () => {
      session.bind_transceiver(
        { system_id: SYSTEM_ID, password: PASSWORD, interface_version: 1, addr_ton: 5, addr_npi: 1 },
        pdu => {
          if (pdu.command_status !== 0) { drop(session); return reject(new Error(`Bind refusé : ${pdu.command_status}`)); }
          bound = true;
          console.log("Session SMPP ouverte (émission + accusés)");
          resolve(session);
        },
      );
    });
    session.on("deliver_sm", pdu => { session.send(pdu.response()); onDeliver(pdu); });
    session.on("enquire_link", pdu => session.send(pdu.response()));
    session.on("unbind", pdu => { session.send(pdu.response()); drop(session); });
    session.on("error", err => {
      console.error("Erreur session SMPP :", err.message || err);
      drop(session);
      if (!bound) reject(err instanceof Error ? err : new Error(String(err)));
    });
    session.on("close", () => {
      const wasCurrent = current && current.session === session;
      if (wasCurrent) current = null;
      if (!bound) reject(new Error("Connexion SMPP fermée avant l'ouverture de session"));
      // Accusés encore attendus : on se reconnecte pour les recevoir.
      else if (wasCurrent && Date.now() - lastSendAt < KEEP_LISTENING_MS) {
        setTimeout(() => { if (!current) connect().catch(() => {}); }, 5000);
      }
    });
  });
  entry.ready.catch(() => {});
  return entry.ready;
}

/** Envoie un SMS. log = { phone, kind, part, parts, preview, job_id } pour le journal. Retourne le message_id. */
async function sendSMS(phoneNumber, message, log = {}) {
  const kind = log.kind || smsLog.kindOf("message", message);
  const logId = await smsLog.create({
    phone: String(phoneNumber), kind, part: log.part || 1, parts: log.parts || 1,
    preview: smsLog.previewOf(kind, message), job_id: log.job_id,
  });
  lastSendAt = Date.now();
  try {
    const session = await connect();
    const messageId = await new Promise((resolve, reject) => {
      const timer = setTimeout(() => { drop(session); reject(new Error("Pas de réponse de l'opérateur (submit)")); }, SUBMIT_TIMEOUT_MS);
      session.submit_sm(
        {
          source_addr: SOURCE_ADDR, source_addr_ton: 5, source_addr_npi: 0,
          dest_addr_ton: 1, dest_addr_npi: 1, destination_addr: phoneNumber,
          short_message: message,
          registered_delivery: 1,   // demande l'accusé de réception
        },
        resp => {
          clearTimeout(timer);
          if (resp.command_status === 0) resolve(resp.message_id);
          else reject(new Error(`Envoi refusé par l'opérateur : ${resp.command_status}`));
        },
      );
    });
    await smsLog.update(logId, { message_id: messageId });
    return messageId;
  } catch (err) {
    await smsLog.update(logId, { status: "failed", error: err.message || String(err) });
    throw err;
  }
}

// Envoi séquentiel d'un tableau de messages (quiz quotidien)
const sendMultipleSMS = async (phoneNumber, messages, log = {}) => {
  for (let i = 0; i < messages.length; i++) {
    try {
      await sendSMS(phoneNumber, messages[i], { ...log, kind: "bulk", part: i + 1, parts: messages.length });
      console.log(`SMS ${i + 1}/${messages.length} confirmé pour +${phoneNumber}`);
    } catch (err) {
      console.error(`Échec de l'envoi du SMS ${i + 1} à +${phoneNumber}:`, err.message);
    }
  }
};

module.exports = { sendSMS, sendMultipleSMS };
