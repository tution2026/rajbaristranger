// রাজবাড়ী স্ট্রেঞ্জার — Vercel ব্যাকএন্ড (Node ফাংশন + Upstash Redis)
const crypto = require('crypto');

const URL_ = process.env.UPSTASH_REDIS_REST_URL || process.env.KV_REST_API_URL;
const TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || process.env.KV_REST_API_TOKEN;
const ADMIN_URL = process.env.ADMIN_SUPPORT_URL || '';
const ADMIN_KEY = process.env.ADMIN_KEY || '';
const ANY = 'সবাই';

async function R(cmds) {
  const res = await fetch(URL_ + '/pipeline', {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + TOKEN, 'Content-Type': 'application/json' },
    body: JSON.stringify(cmds.map((c) => c.map(String))),
  });
  const j = await res.json();
  if (!Array.isArray(j)) throw new Error(j.error || 'redis error');
  return j.map((x) => { if (x.error) throw new Error(x.error); return x.result; });
}
const H = (a) => {
  if (!a) return {};
  if (!Array.isArray(a)) return a;
  const o = {};
  for (let i = 0; i < a.length; i += 2) o[a[i]] = a[i + 1];
  return o;
};
const clean = (s) => String(s || '').replace(/[^\w-]/g, '').slice(0, 40);
const closeCmds = (rid) => [['HSET', 'r:' + rid, 'status', 'closed'], ['EXPIRE', 'r:' + rid, 120], ['DEL', 'm:' + rid]];
const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));

// ফোন নম্বর, লিংক ও সোশ্যাল আইডি আটকানো
function bad(t) {
  const bn = '০১২৩৪৫৬৭৮৯';
  const n = t.replace(/[০-৯]/g, (d) => bn.indexOf(d));
  const d = n.replace(/(?<=\d)[\s.\-_,]+(?=\d)/g, '');
  if (/(?:\+?88)?01[3-9]\d{8}/.test(d)) return 'ফোন নম্বর শেয়ার করা যাবে না।';
  if (/https?:|www\.|\b[a-z0-9-]+\.(com|net|org|xyz|me|bd|link|info|co)\b|@[a-z0-9_.]{3,}/i.test(n)) return 'লিংক বা সোশ্যাল আইডি শেয়ার করা যাবে না।';
  return '';
}

const matched = (rid, h, uid) => ({ ok: true, matched: true, room_id: rid, partner_uid: h.a === uid ? h.b : h.a, interest: h.interest, admin_support: ADMIN_URL });

// ---------- অশ্লীল কথা শনাক্ত ও নিষেধাজ্ঞা ----------
// শব্দ যোগ করতে চাইলে নিচের দুটো তালিকায় যোগ করুন।
const EXACT = new Set(['bal', 'baal', 'luccha', 'lucha', 'lucca', 'sex', 'sexy', 'nude', 'nudes', 'porn', 'xxx', 'pussy', 'fuck', 'fuk', 'fck', 'bitch', 'chod', 'chodna', 'chodon', 'chuda', 'chudi', 'banchod',
  'বাল', 'লুচ্চা', 'মাগি', 'মাগী', 'মাগির', 'চোদ', 'চুদ', 'সেক্স', 'পর্ন', 'ন্যুড', 'গুদ', 'গুদে', 'গুদের', 'ধোন', 'ধোনের', 'পোদ', 'পোদে', 'খানকি', 'খানকির']);
const PART_R = ['bokachoda', 'bokachod', 'bokacoda', 'khanki', 'khankir', 'chudmara', 'chudbo', 'chudir', 'chudte', 'haramzada', 'haramjada', 'madarchod', 'motherchod'];
const PART_B = ['বোকাচোদা', 'বোকাচুদা', 'চুদি', 'চুদব', 'চুদমু', 'চুদা', 'চোদা', 'চোদন', 'খানকি', 'হারামজাদা', 'মাদারচোদ', 'মাদারচুদ'];

function foul(text) {
  const t = text.toLowerCase().replace(/@/g, 'a').replace(/\$/g, 's').replace(/0/g, 'o').replace(/(.)\1{2,}/gu, '$1');
  const found = new Set();
  for (const w of t.split(/[^\p{L}\p{M}\p{N}]+/u).filter(Boolean)) {
    if (EXACT.has(w) || PART_R.some((p) => w.includes(p)) || PART_B.some((p) => w.includes(p))) found.add(w);
  }
  const compact = t.replace(/[^a-z]+/g, '');
  for (const p of PART_R) if (compact.includes(p)) found.add(p);
  return [...found].slice(0, 8);
}
const pub = (r, now) => ({ ...r, left: Math.max(0, r.until - now) });
async function getBan(uid) {
  const v = (await R([['GET', 'ban:' + uid]]))[0];
  return v ? JSON.parse(v) : null;
}
// প্রথমবার ২৪ ঘণ্টা; আবার করলে ৪৮, ৯৬... সর্বোচ্চ ৭ দিন
async function applyBan(uid, words, now) {
  const [n] = await R([['INCR', 'off:' + uid], ['EXPIRE', 'off:' + uid, 2592000]]);
  const hrs = Math.min(24 * 2 ** (n - 1), 168);
  const rec = { until: now + hrs * 3600, words, n };
  await R([['SET', 'ban:' + uid, JSON.stringify(rec), 'EX', hrs * 3600], ['ZREM', 'q', uid], ['DEL', 'u:' + uid]]);
  return rec;
}

async function findOpenRoom(uid) {
  const rid = (await R([['GET', 'u:' + uid]]))[0];
  if (!rid) return null;
  const h = H((await R([['HGETALL', 'r:' + rid]]))[0]);
  return h.status === 'open' ? { rid, h } : null;
}

async function doMatch(uid, int, skip, now) {
  const open = await findOpenRoom(uid);
  if (open) return matched(open.rid, open.h, uid);
  // একসাথে দুজন ম্যাচ করতে গেলে যাতে ডাবল রুম না হয়, তাই ছোট লক
  const lock = (await R([['SET', 'lock:m', '1', 'NX', 'PX', '2500']]))[0];
  if (!lock) return { ok: true, matched: false, admin_support: ADMIN_URL };
  try {
    const again = await findOpenRoom(uid);
    if (again) return matched(again.rid, again.h, uid);
    const list = (await R([['ZRANGEBYSCORE', 'q', now - 8, '+inf', 'LIMIT', 0, 30]]))[0] || [];
    const cands = list.filter((c) => c !== uid && c !== skip);
    if (cands.length) {
      const info = await R(cands.flatMap((c) => [['HMGET', 'us:' + c, 'interest', 'skip'], ['SISMEMBER', 'b:' + c, uid], ['SISMEMBER', 'b:' + uid, c]]));
      for (let i = 0; i < cands.length; i++) {
        const [it, sk] = info[i * 3] || [];
        if (info[i * 3 + 1] || info[i * 3 + 2] || sk === uid) continue;
        if (int === ANY || it === ANY || it === int) {
          const c = cands[i];
          const rid = crypto.randomBytes(8).toString('hex');
          const ri = int !== ANY ? int : it || ANY;
          await R([
            ['ZREM', 'q', c, uid],
            ['HSET', 'r:' + rid, 'a', c, 'b', uid, 'interest', ri, 'status', 'open', 'created', now, 'seen_a', 0, 'seen_b', 0, 'typ_a', 0, 'typ_b', 0],
            ['EXPIRE', 'r:' + rid, 3600],
            ['SET', 'u:' + c, rid, 'EX', 3600],
            ['SET', 'u:' + uid, rid, 'EX', 3600],
            ['HSET', 'us:' + c, 'skip', ''],
            ['HSET', 'us:' + uid, 'skip', ''],
          ]);
          return matched(rid, { a: c, b: uid, interest: ri }, uid);
        }
      }
    }
    await R([
      ['HSET', 'us:' + uid, 'interest', int, ...(skip ? ['skip', skip] : [])],
      ['EXPIRE', 'us:' + uid, 300],
      ['ZADD', 'q', now, uid],
    ]);
    return { ok: true, matched: false, admin_support: ADMIN_URL };
  } finally {
    await R([['DEL', 'lock:m']]).catch(() => {});
  }
}

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  let body = req.body;
  if (typeof body === 'string') { try { body = JSON.parse(body); } catch (_) { body = {}; } }
  const q = { ...(req.query || {}), ...(body && typeof body === 'object' ? body : {}) };
  const act = String(q.action || '');
  const uid = clean(q.uid);
  const rid = clean(q.room_id);
  const now = Math.floor(Date.now() / 1000);
  const int = String(q.interest || '').trim().slice(0, 30) || ANY;

  try {
    if (!URL_ || !TOKEN) return res.json({ ok: false, message: 'Redis সেটআপ হয়নি (README দেখুন)।' });

    if (act === 'admin') {
      if (!ADMIN_KEY || q.key !== ADMIN_KEY) return res.status(403).send('নিষিদ্ধ');
      const rows = (await R([['LRANGE', 'reports', 0, 99]]))[0] || [];
      const html = rows.map((s) => { const r = JSON.parse(s); return `<div style="border:1px solid #ccc;border-radius:10px;padding:10px;margin:10px 0"><b>${new Date(r.ts * 1000).toLocaleString('bn-BD', { timeZone: 'Asia/Dhaka' })}</b> — কারণ: ${esc(r.reason)}<pre style="white-space:pre-wrap">${esc(r.log)}</pre></div>`; }).join('');
      return res.setHeader('Content-Type', 'text/html; charset=utf-8').send(`<meta name="viewport" content="width=device-width"><body style="font-family:sans-serif;max-width:700px;margin:auto;padding:12px"><h2>রিপোর্ট করা চ্যাট</h2>${html || 'কোনো রিপোর্ট নেই'}`);
    }
    if (!uid) return res.json({ ok: false });

    if (act === 'presence') {
      const r = await R([['ZADD', 'online', now, uid], ['ZREMRANGEBYSCORE', 'online', '-inf', now - 40], ['ZCARD', 'online'], ['GET', 'ban:' + uid]]);
      return res.json({ ok: true, online_users: r[2], admin_support: ADMIN_URL, banned: r[3] ? pub(JSON.parse(r[3]), now) : undefined });
    }

    if (act === 'match') {
      const b = await getBan(uid);
      if (b) return res.json({ ok: true, matched: false, banned: pub(b, now) });
      return res.json(await doMatch(uid, int, clean(q.skip_uid), now));
    }

    if (act === 'msgs') {
      const after = Math.max(0, parseInt(q.after_id, 10) || 0);
      const [hr, lr] = await R([['HGETALL', 'r:' + rid], ['LRANGE', 'm:' + rid, after, -1]]);
      const h = H(hr);
      if (!h.a) return res.json({ ok: true, msgs: [], room_status: 'closed' });
      if (h.a !== uid && h.b !== uid) return res.json({ ok: false });
      const me = h.a === uid ? 'a' : 'b';
      const ot = me === 'a' ? 'b' : 'a';
      let status = h.status;
      const cmds = [['HSET', 'r:' + rid, 'ping_' + me, now]];
      if (status === 'open' && now - (Number(h['ping_' + ot]) || Number(h.created) || now) > 30) { status = 'closed'; cmds.push(...closeCmds(rid)); }
      await R(cmds);
      const msgs = (lr || []).map((s, i) => ({ ...JSON.parse(s), id: after + i + 1 }));
      return res.json({ ok: true, msgs, partner_seen_id: Number(h['seen_' + ot]) || 0, partner_typing: Number(h['typ_' + ot]) > now - 4, room_status: status, reacts: h.rx ? JSON.parse(h.rx) : {} });
    }

    // বাকি অ্যাকশনগুলোর জন্য রুমের সদস্য হতে হবে
    const h = H((await R([['HGETALL', 'r:' + rid]]))[0]);
    const member = h.a && (h.a === uid || h.b === uid);

    if (act === 'send') {
      if (!member || h.status !== 'open') return res.json({ ok: false, message: 'চ্যাট শেষ হয়ে গেছে।' });
      const t = String(q.text || '').trim().slice(0, 1000);
      if (!t) return res.json({ ok: false, message: 'খালি মেসেজ পাঠানো যায় না।' });
      const b0 = await getBan(uid);
      if (b0) return res.json({ ok: false, banned: pub(b0, now) });
      const fw = foul(t);
      if (fw.length) {
        const rec = await applyBan(uid, fw, now);
        await R(closeCmds(rid));
        return res.json({ ok: false, banned: pub(rec, now) });
      }
      const m = bad(t);
      if (m) return res.json({ ok: false, message: m });
      const [cnt] = await R([['INCR', 'rl:' + uid], ['EXPIRE', 'rl:' + uid, 5, 'NX']]);
      if (cnt > 5) return res.json({ ok: false, message: 'একটু ধীরে পাঠান।' });
      const [len] = await R([['RPUSH', 'm:' + rid, JSON.stringify({ sender: uid, text: t, ts: now })], ['EXPIRE', 'm:' + rid, 3600]]);
      return res.json({ ok: true, msg: { id: len, text: t, ts: now } });
    }

    if (act === 'react') {
      const id = parseInt(q.msg_id, 10) || 0;
      if (!member || h.status !== 'open' || id < 1) return res.json({ ok: false });
      const rx = h.rx ? JSON.parse(h.rx) : {};
      const set = new Set(rx[id] || []);
      if (set.has(uid)) set.delete(uid); else set.add(uid);
      if (set.size) rx[id] = [...set]; else delete rx[id];
      await R([['HSET', 'r:' + rid, 'rx', JSON.stringify(rx)]]);
      return res.json({ ok: true });
    }

    if (act === 'seen' || act === 'typing') {
      if (!member) return res.json({ ok: false });
      const me = h.a === uid ? 'a' : 'b';
      await R([act === 'seen' ? ['HSET', 'r:' + rid, 'seen_' + me, parseInt(q.last_id, 10) || 0] : ['HSET', 'r:' + rid, 'typ_' + me, q.typing ? now : 0]]);
      return res.json({ ok: true });
    }

    if (act === 'next' || act === 'leave') {
      const cmds = [['DEL', 'u:' + uid], ['ZREM', 'q', uid]];
      if (member && h.status === 'open') cmds.push(...closeCmds(rid));
      await R(cmds);
      return res.json({ ok: true });
    }

    if (act === 'block' || act === 'report') {
      const tg = clean(q.target_uid);
      if (member && tg) {
        const cmds = [['SADD', 'b:' + uid, tg], ['EXPIRE', 'b:' + uid, 604800]];
        if (act === 'report') {
          const lines = (await R([['LRANGE', 'm:' + rid, -200, -1]]))[0] || [];
          const log = lines.map((s) => { const m = JSON.parse(s); return (m.sender === uid ? 'রিপোর্টকারী' : 'অভিযুক্ত') + ': ' + m.text; }).join('\n');
          cmds.push(['LPUSH', 'reports', JSON.stringify({ ts: now, reason: String(q.reason || '').slice(0, 100), log })], ['LTRIM', 'reports', 0, 199]);
        }
        if (h.status === 'open') cmds.push(...closeCmds(rid));
        await R(cmds);
      }
      return res.json({ ok: true });
    }
    return res.json({ ok: false });
  } catch (e) {
    return res.json({ ok: false, message: 'সার্ভারে সমস্যা হয়েছে, আবার চেষ্টা করুন।' });
  }
};
