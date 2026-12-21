import { Redis } from '@upstash/redis';
import { randomUUID } from 'node:crypto';

// Reads KV_REST_API_URL / KV_REST_API_TOKEN (Vercel Marketplace)
// or UPSTASH_REDIS_REST_URL / UPSTASH_REDIS_REST_TOKEN (manual).
const redis = Redis.fromEnv();

const TTL_MS = 15000;                 // online / waiting staleness window
const ONLINE = 'vr:online';           // zset clientId -> last seen ms
const WAITING = 'vr:waiting';         // zset clientId -> queued ms
const roomKey = id => `vr:room:${id}`;
const inboxKey = id => `vr:inbox:${id}`;
const matchKey = id => `vr:match:${id}`;

const ID_RE = /^[0-9a-fA-F-]{36}$/;
const TYPES = new Set(['offer', 'answer', 'ice', 'extend', 'end']);

// Atomic pairing: prune stale, enqueue self, pick a partner, remove BOTH from the queue.
// Prefers anyone who is not lastPartnerId; falls back to lastPartnerId so 2 testers never get stuck.
const PAIR_LUA = `
redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, ARGV[3])
redis.call('ZADD', KEYS[1], ARGV[2], ARGV[1])
local list = redis.call('ZRANGE', KEYS[1], 0, -1)
local pick = nil
local fallback = nil
for _, id in ipairs(list) do
  if id ~= ARGV[1] then
    if id ~= ARGV[4] then
      pick = id
      break
    elseif not fallback then
      fallback = id
    end
  end
end
if not pick then pick = fallback end
if not pick then return false end
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[1], pick)
return pick
`;

async function touchOnline(id, now) {
  const p = redis.pipeline();
  p.zadd(ONLINE, { score: now, member: id });
  p.zremrangebyscore(ONLINE, 0, now - TTL_MS);
  p.zcard(ONLINE);
  const r = await p.exec();
  return Number(r[2]) || 0;
}

function parseBody(req) {
  let b = req.body;
  if (typeof b === 'string') { try { b = JSON.parse(b); } catch { b = {}; } }
  return b && typeof b === 'object' ? b : {};
}

function normMsg(m) {
  if (typeof m === 'string') { try { return JSON.parse(m); } catch { return null; } }
  return m && typeof m === 'object' ? m : null;
}

export default async function handler(req, res) {
  res.setHeader('Cache-Control', 'no-store, max-age=0');
  if (req.method !== 'POST') return res.status(405).json({ error: 'POST only' });

  const body = parseBody(req);
  const action = String(body.action || '');
  const id = String(body.clientId || '');
  if (!ID_RE.test(id)) return res.status(400).json({ error: 'bad clientId' });

  const now = Date.now();

  try {
    switch (action) {

      case 'heartbeat': {
        const online = await touchOnline(id, now);
        return res.status(200).json({ ok: true, online });
      }

      case 'join': {
        const last = ID_RE.test(String(body.lastPartnerId || '')) ? String(body.lastPartnerId) : '';
        const clr = redis.pipeline();
        clr.del(inboxKey(id));
        clr.del(matchKey(id));
        await clr.exec();

        const online = await touchOnline(id, now);
        const partner = await redis.eval(
          PAIR_LUA,
          [WAITING],
          [id, String(now), String(now - TTL_MS), last]
        );

        if (!partner) return res.status(200).json({ matched: false, online });

        const roomId = randomUUID();
        await redis.set(roomKey(roomId), { a: id, b: partner }, { nx: true, ex: 600 });
        // Tell the waiting side (it learns this on its next poll)
        await redis.set(matchKey(partner), { roomId, partnerId: id, initiator: partner > id }, { ex: 60 });

        return res.status(200).json({
          matched: true,
          roomId,
          partnerId: partner,
          initiator: id > partner,   // lexicographically higher id makes the offer
          online
        });
      }

      case 'poll': {
        const roomId = ID_RE.test(String(body.roomId || '')) ? String(body.roomId) : '';
        const tx = redis.multi();
        tx.zadd(ONLINE, { score: now, member: id });                    // 0
        tx.zremrangebyscore(ONLINE, 0, now - TTL_MS);                   // 1
        tx.zcard(ONLINE);                                               // 2
        tx.zadd(WAITING, { xx: true }, { score: now, member: id });     // 3 refresh only if still waiting
        tx.getdel(matchKey(id));                                        // 4
        tx.lrange(inboxKey(id), 0, -1);                                 // 5
        tx.del(inboxKey(id));                                           // 6
        if (roomId) tx.expire(roomKey(roomId), 600);                    // 7
        const r = await tx.exec();

        const match = normMsg(r[4]);
        const messages = (Array.isArray(r[5]) ? r[5] : []).map(normMsg).filter(Boolean);
        return res.status(200).json({
          online: Number(r[2]) || 0,
          match: match && match.roomId ? match : null,
          messages
        });
      }

      case 'signal': {
        const to = String(body.to || '');
        const roomId = String(body.roomId || '');
        const msg = body.msg;
        if (!ID_RE.test(to) || !ID_RE.test(roomId) || to === id) return res.status(400).json({ error: 'bad target' });
        if (!msg || typeof msg !== 'object' || !TYPES.has(msg.type)) return res.status(400).json({ error: 'bad type' });
        if (JSON.stringify(msg).length > 16000) return res.status(413).json({ error: 'too large' });

        const room = normMsg(await redis.get(roomKey(roomId)));
        const ok = room && ((room.a === id && room.b === to) || (room.b === id && room.a === to));
        if (!ok) return res.status(403).json({ error: 'not in room' });

        const out = { type: msg.type, from: id, roomId, ts: now };
        if (typeof msg.sdp === 'string') out.sdp = msg.sdp.slice(0, 12000);
        if (msg.candidate && typeof msg.candidate === 'object') out.candidate = msg.candidate;
        if (typeof msg.reason === 'string') out.reason = msg.reason.slice(0, 20);

        const tx = redis.multi();
        tx.rpush(inboxKey(to), out);
        tx.ltrim(inboxKey(to), -200, -1);
        tx.expire(inboxKey(to), 60);
        tx.zadd(ONLINE, { score: now, member: id });
        tx.zremrangebyscore(ONLINE, 0, now - TTL_MS);
        tx.zcard(ONLINE);
        const r = await tx.exec();
        return res.status(200).json({ ok: true, online: Number(r[5]) || 0 });
      }

      case 'cancel': {
        await redis.zrem(WAITING, id);
        const online = await touchOnline(id, now);
        return res.status(200).json({ ok: true, online });
      }

      case 'leave': {
        const p = redis.pipeline();
        p.zrem(WAITING, id);
        p.zrem(ONLINE, id);
        p.del(inboxKey(id));
        p.del(matchKey(id));
        await p.exec();
        return res.status(200).json({ ok: true });
      }

      default:
        return res.status(400).json({ error: 'unknown action' });
    }
  } catch (err) {
    return res.status(500).json({ error: 'server error', detail: String(err && err.message || err).slice(0, 200) });
  }
}
