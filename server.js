
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const crypto = require('crypto');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  transports: ['websocket', 'polling'],
  pingInterval: 25000,
  pingTimeout: 20000
});

const PORT = process.env.PORT || 3000;
const rooms = new Map();
const players = new Map();

app.get('/', (_req, res) => res.json({
  game: 'Terra Incognita Network Server',
  status: 'online',
  rooms: publicRooms().length,
  stage: 'room discovery and player position sync'
}));
app.get('/health', (_req, res) => res.json({ ok: true }));

function makeCode() {
  let code;
  do { code = 'TI-' + crypto.randomBytes(3).toString('hex').toUpperCase(); }
  while (rooms.has(code));
  return code;
}

function publicRooms() {
  return [...rooms.values()].map(r => ({
    id: r.id,
    name: r.name,
    players: r.players.size,
    max: r.max,
    hasPassword: !!r.password,
    seed: r.seed,
    mode: r.mode
  }));
}

function sendRoomList() {
  io.emit('server:list', publicRooms());
}

function roomPlayers(room) {
  return [...room.players].map(id => {
    const p = players.get(id);
    return p ? {
      id,
      name: p.name,
      x: p.x,
      y: p.y,
      face: p.face,
      held: p.held || null,
      profile: p.profile || null,
      dim: p.dim || 'o'
    } : null;
  }).filter(Boolean);
}

function leaveRoom(socket) {
  const oldId = socket.data.roomId;
  if (!oldId) return;

  const room = rooms.get(oldId);
  socket.leave(oldId);
  socket.data.roomId = null;

  if (!room) return;

  room.players.delete(socket.id);

  if (room.owner === socket.id) {
    io.to(oldId).emit('room:closed');

    for (const id of room.players) {
      const peer = io.sockets.sockets.get(id);
      if (peer) peer.data.roomId = null;
    }

    rooms.delete(oldId);
  } else {
    io.to(oldId).emit('player:left', socket.id);
  }

  sendRoomList();
}

// Проверка сетевых предметов: ID предмета должен принадлежать создавшему его клиенту.
function cleanWorldItem(raw, socketId) {
  if (!raw || typeof raw !== 'object') return null;
  const id = String(raw.id || '');
  if (!id || id.length > 100) return null;
  const action = raw.action;
  if (action === 'upsert') {
    if (!id.startsWith(socketId + ':drop:')) return null;
    const key = String(raw.key || '');
    const x = Number(raw.x), y = Number(raw.y);
    const count = Math.trunc(Number(raw.count));
    if (!/^[a-zA-Z0-9_:-]{1,64}$/.test(key)) return null;
    if (!Number.isFinite(x) || !Number.isFinite(y) ||
        Math.abs(x) > 10000000 || Math.abs(y) > 10000000) return null;
    if (!Number.isFinite(count) || count < 1 || count > 9999) return null;
    return {
      action: 'upsert', id, key, x, y, count,
      dim: String(raw.dim || 'o').slice(0, 16)
    };
  }
  if (action === 'remove') {
    return { action: 'remove', id, pickedBy: socketId };
  }
  return null;
}

io.on('connection', socket => {
  players.set(socket.id, {
    name: 'Игрок',
    x: 0,
    y: 0,
    face: { x: 1, y: 0 },
    held: null,
    dim: 'o',
    profile: null
  });

  socket.emit('server:list', publicRooms());
  socket.on('server:list', () => socket.emit('server:list', publicRooms()));

  socket.on('room:create', (data = {}, reply = () => {}) => {
    leaveRoom(socket);

    const max = Math.max(2, Math.min(500, Number(data.max) || 8));

    const room = {
      id: makeCode(),
      name: String(data.name || 'Мой сервер').slice(0, 28),
      password: String(data.password || '').slice(0, 32),
      max,
      seed: String(data.seed || String(crypto.randomInt(1, 1000000000))).slice(0, 32),
      mode: data.mode === 'creative' ? 'creative' : 'survival',
      owner: socket.id,
      players: new Set([socket.id]),
      messages: [],
      patches: new Map(),
      items: new Map(),
      mobs: [],
      entities: new Map(),
      chests: new Map(),
      chestRevs: new Map(),
      chestOps: new Map(),
      clock: null,
      created: Date.now()
    };

    rooms.set(room.id, room);
    socket.join(room.id);
    socket.data.roomId = room.id;

    reply({
      ok: true,
      room: {
        id: room.id,
        name: room.name,
        max: room.max,
        seed: room.seed,
        mode: room.mode,
        owner: room.owner
      }
    });

    socket.emit('room:players', roomPlayers(room));
    socket.emit('chat:history', room.messages);
    sendRoomList();
  });

  socket.on('room:join', (data = {}, reply = () => {}) => {
    const id = String(data.id || '').toUpperCase();
    const room = rooms.get(id);

    if (!room) {
      return reply({
        ok: false,
        error: 'Сервер не найден или уже закрыт.'
      });
    }

    if (room.password && String(data.password || '') !== room.password) {
      return reply({ ok: false, error: 'Неверный пароль.' });
    }

    if (room.players.size >= room.max) {
      return reply({
        ok: false,
        error: 'На сервере нет свободных мест.'
      });
    }

    leaveRoom(socket);

    room.players.add(socket.id);
    socket.join(id);
    socket.data.roomId = id;

    reply({
      ok: true,
      room: {
        id: room.id,
        name: room.name,
        max: room.max,
        seed: room.seed,
        mode: room.mode,
        owner: room.owner
      },
      players: roomPlayers(room)
    });

    socket.emit('chat:history', room.messages || []);
    socket.emit('world:snapshot', [...room.patches.values()]);
    socket.emit('world:entities', [...(room.entities || new Map()).values()]);
    socket.emit('world:items', [...(room.items || new Map()).values()].map(item => ({ action: 'upsert', ...item })));
    socket.emit('world:chests', [...(room.chests || new Map()).entries()].map(([key, inv]) => ({ key, inv, rev: (room.chestRevs || new Map()).get(key) || 0 })));
    if (room.clock) socket.emit('world:clock', room.clock);

    socket.to(id).emit(
      'player:update',
      Object.assign({ id: socket.id }, players.get(socket.id))
    );

    io.to(id).emit('room:players', roomPlayers(room));
    sendRoomList();
  });

  socket.on('player:update', data => {
    const roomId = socket.data.roomId;
    const room = rooms.get(roomId);
    const p = players.get(socket.id);

    if (!room || !p || !data) return;

    const x = Number(data.x);
    const y = Number(data.y);

    if (
      !Number.isFinite(x) ||
      !Number.isFinite(y) ||
      Math.abs(x) > 10000000 ||
      Math.abs(y) > 10000000
    ) return;

    p.x = x;
    p.y = y;
    p.dim = String(data.dim || 'o').slice(0, 16);
    p.name = String(data.name || 'Игрок').replace(/[<>]/g, '').slice(0, 20);
    if (data.profile && typeof data.profile === 'object') {
      const color = v => /^#[0-9a-fA-F]{6}$/.test(String(v || '')) ? String(v) : null;
      const style = ['short', 'long', 'hood', 'bald'].includes(data.profile.hairStyle) ? data.profile.hairStyle : 'short';
      p.profile = {
        skin: color(data.profile.skin) || '#e8c09a',
        hair: color(data.profile.hair) || '#5a3a20',
        shirt: color(data.profile.shirt) || '#4a7ab0',
        pants: color(data.profile.pants) || '#303d58',
        hairStyle: style
      };
    }

    if (
      data.face &&
      Number.isFinite(Number(data.face.x)) &&
      Number.isFinite(Number(data.face.y))
    ) {
      p.face = {
        x: Number(data.face.x),
        y: Number(data.face.y)
      };
    }

    p.held = data.held && typeof data.held.key === 'string'
      ? { key: data.held.key.slice(0, 64) }
      : null;

    // Надёжная отправка обновлений игрока.
    socket.to(roomId).emit(
      'player:update',
      Object.assign({ id: socket.id }, p)
    );
  });


  // Общие изменения тайлов хранятся в комнате и рассылаются всем участникам.
  socket.on('world:patch', patch => {
    const room = rooms.get(socket.data.roomId);
    if (!room || !patch || typeof patch.dim !== 'string') return;
    const x = Math.trunc(Number(patch.x)), y = Math.trunc(Number(patch.y));
    if (!Number.isFinite(x) || !Number.isFinite(y) || Math.abs(x) > 1e7 || Math.abs(y) > 1e7) return;
    if (patch.type === 'damage') {
      const hp = Number(patch.hp);
      if (!Number.isFinite(hp)) return;
      const clean = { type: 'damage', dim: patch.dim.slice(0, 16), x, y, hp };
      room.patches.set(clean.dim + '|' + x + ',' + y, clean);
      if (room.patches.size > 12000) room.patches.delete(room.patches.keys().next().value);
      io.to(room.id).emit('world:patch', clean);
      return;
    }
    if (patch.type !== 'tile') return;
    const clean = { type: 'tile', dim: patch.dim.slice(0, 16), x, y };
    for (const k of ['g','o','m','f']) if (Number.isInteger(patch[k])) clean[k] = patch[k];
    room.patches.set(clean.dim + '|' + x + ',' + y, clean);
    if (room.patches.size > 12000) room.patches.delete(room.patches.keys().next().value);
    io.to(room.id).emit('world:patch', clean);
  });

  // Общие динамические сущности: мобов, NPC, лут, транспорт и снаряды
  // симулирует только владелец комнаты; сервер хранит последний снимок.
  socket.on('world:entities', list => {
    const room = rooms.get(socket.data.roomId);
    if (!room || room.owner !== socket.id || !Array.isArray(list)) return;
    if (!room.entities) room.entities = new Map();
    const next = new Map();
    for (const raw of list.slice(0, 2500)) {
      if (!raw || typeof raw !== 'object') continue;
      const id = String(raw.id || '');
      const kind = String(raw.k || '');
      const x = Number(raw.x), y = Number(raw.y);
      if (!id || id.length > 100 || !['mob','npc','drop','veh','proj','tnt'].includes(kind)) continue;
      if (!Number.isFinite(x) || !Number.isFinite(y) || Math.abs(x) > 1e7 || Math.abs(y) > 1e7) continue;
      let clean;
      try { clean = JSON.parse(JSON.stringify(raw)); } catch (_) { continue; }
      if (JSON.stringify(clean).length > 12000) continue;
      clean.id = id;
      clean.k = kind;
      clean.x = x;
      clean.y = y;
      clean.dim = String(raw.dim || 'o').slice(0, 16);
      next.set(id, clean);
    }
    room.entities = next;
    socket.to(room.id).emit('world:entities', [...next.values()]);
  });

  socket.on('world:entityRemove', raw => {
    const room = rooms.get(socket.data.roomId);
    if (!room || !raw || raw.id === undefined) return;
    const id = String(raw.id);
    if (!room.entities || !room.entities.has(id)) return;
    room.entities.delete(id);
    io.to(room.id).emit('world:entityRemove', { id, kind: String(raw.kind || '').slice(0, 16) });
  });

  // Server-authoritative chest transactions. A revision prevents stale clients
  // from overwriting newer contents; op IDs make retries idempotent.
  socket.on('chest:get', raw => {
    const room = rooms.get(socket.data.roomId);
    if (!room || !raw || typeof raw.key !== 'string') return;
    const key = raw.key.slice(0, 100);
    if (!room.chests.has(key)) {
      socket.emit('chest:missing', { key });
      return;
    }
    socket.emit('chest:state', { key, inv: room.chests.get(key), rev: room.chestRevs.get(key) || 0 });
  });

  // First initialization wins. A second player's late initialization can never
  // replace a chest that another player has already initialized or modified.
  socket.on('chest:init', raw => {
    const room = rooms.get(socket.data.roomId);
    if (!room || !raw || typeof raw.key !== 'string' || !Array.isArray(raw.inv)) return;
    const key = raw.key.slice(0, 100);
    if (!room.chests.has(key)) {
      const inv = raw.inv.slice(0, 60).map(slot => {
        if (!slot || typeof slot !== 'object') return null;
        const i = Math.trunc(Number(slot.i)), n = Math.trunc(Number(slot.n));
        const d = slot.d === undefined ? undefined : Number(slot.d);
        if (!Number.isInteger(i) || i < 1 || i > 10000 || !Number.isInteger(n) || n < 1 || n > 9999) return null;
        const clean = { i, n };
        if (Number.isFinite(d)) clean.d = Math.max(0, Math.min(100000, d));
        return clean;
      });
      room.chests.set(key, inv);
      room.chestRevs.set(key, 1);
      io.to(room.id).emit('chest:state', { key, inv, rev: 1 });
    }
    socket.emit('chest:state', { key, inv: room.chests.get(key), rev: room.chestRevs.get(key) || 0 });
  });

  socket.on('chest:move', raw => {
    const room = rooms.get(socket.data.roomId);
    if (!room || !raw || typeof raw.key !== 'string' || typeof raw.opId !== 'string') return;
    const key = raw.key.slice(0, 100), opId = raw.opId.slice(0, 120);
    if (!opId) return;
    if (!room.chests.has(key)) { socket.emit('chest:missing', { key }); return; }
    if (!room.chestOps) room.chestOps = new Map();
    const cached = room.chestOps.get(opId);
    if (cached) { socket.emit('chest:result', cached); return; }
    const inv = room.chests.get(key);
    const action = raw.action;
    let result = { ok: false, opId, key, action, error: 'Операция не выполнена.' };
    if (action === 'take') {
      const slot = Math.trunc(Number(raw.slot));
      if (slot >= 0 && slot < inv.length && inv[slot]) {
        const item = inv[slot];
        inv[slot] = null;
        result = { ok: true, opId, key, action, item: { ...item }, slot };
      } else result.error = 'Предмет уже забрали или ячейка пуста.';
    } else if (action === 'put') {
      const item = raw.item;
      const i = Math.trunc(Number(item && item.i));
      const n = Math.trunc(Number(item && item.n));
      const maxStack = Math.max(1, Math.min(9999, Math.trunc(Number(raw.maxStack) || 1)));
      const d = item && item.d === undefined ? undefined : Number(item && item.d);
      if (Number.isInteger(i) && i > 0 && i <= 10000 && Number.isInteger(n) && n > 0 && n <= 9999) {
        let remaining = n;
        if (maxStack > 1 && !item.e) {
          for (const slot of inv) {
            if (slot && slot.i === i && !slot.e && slot.d === d && slot.n < maxStack) {
              const moved = Math.min(remaining, maxStack - slot.n);
              slot.n += moved; remaining -= moved;
              if (!remaining) break;
            }
          }
        }
        if (remaining > 0) {
          const empty = inv.findIndex(slot => !slot);
          if (empty >= 0) {
            const moved = Math.min(remaining, maxStack);
            const clean = { i, n: moved };
            if (Number.isFinite(d)) clean.d = Math.max(0, Math.min(100000, d));
            inv[empty] = clean;
            remaining -= moved;
          }
        }
        const accepted = n - remaining;
        if (accepted > 0) result = { ok: true, opId, key, action, accepted, itemIndex: i };
        else result.error = 'Хранилище полно.';
      }
    }
    if (result.ok) {
      const rev = (room.chestRevs.get(key) || 0) + 1;
      room.chestRevs.set(key, rev);
      result.rev = rev;
      result.inv = inv.map(slot => slot ? { ...slot } : null);
      io.to(room.id).emit('chest:state', { key, inv: result.inv, rev });
    }
    room.chestOps.set(opId, result);
    if (room.chestOps.size > 5000) room.chestOps.delete(room.chestOps.keys().next().value);
    socket.emit('chest:result', result);
  });

  socket.on('world:clock', raw => {
    const room = rooms.get(socket.data.roomId);
    if (!room || room.owner !== socket.id || !raw || !Number.isFinite(Number(raw.gt))) return;
    room.clock = {
      gt: Number(raw.gt), wx: String(raw.wx || 'clear').slice(0, 24),
      wxT: Number(raw.wxT) || 90, seed: String(raw.seed || room.seed).slice(0, 32),
      dim: String(raw.dim || 'o').slice(0, 16)
    };
    socket.to(room.id).emit('world:clock', room.clock);
  });

  // Ближний PvP-удар: цель должна быть в той же комнате и измерении.
  socket.on('pvp:hit', raw => {
    const room = rooms.get(socket.data.roomId);
    if (!room || !raw || typeof raw.targetId !== 'string' || raw.targetId === socket.id) return;
    const attacker = players.get(socket.id);
    const target = players.get(raw.targetId);
    if (!attacker || !target || !room.players.has(raw.targetId)) return;
    if ((attacker.dim || 'o') !== (target.dim || 'o')) return;
    const distance = Math.hypot((attacker.x || 0) - (target.x || 0), (attacker.y || 0) - (target.y || 0));
    if (distance > 3.2) return;
    const dmg = Math.max(1, Math.min(80, Number(raw.dmg) || 0));
    io.to(raw.targetId).emit('pvp:damage', { dmg, from: socket.id });
  });

  socket.on('world:mobhit', hit => {
    const room = rooms.get(socket.data.roomId);
    if (!room || !hit || typeof hit.id !== 'string') return;
    if (room.owner === socket.id) return;
    const owner = io.sockets.sockets.get(room.owner);
    if (owner) owner.emit('world:mobhit', {
      id: hit.id.slice(0, 48),
      dmg: Math.max(0, Math.min(500, Number(hit.dmg) || 0)),
      opts: hit.opts && typeof hit.opts === 'object' ? hit.opts : {}
    });
  });

  // Только владелец комнаты управляет популяцией существ.
  socket.on('world:mobs', list => {
    const room = rooms.get(socket.data.roomId);
    if (!room || room.owner !== socket.id || !Array.isArray(list)) return;
    room.mobs = list.slice(0, 100).filter(m =>
      m && typeof m.key === 'string' &&
      Number.isFinite(m.x) && Number.isFinite(m.y) &&
      Number.isFinite(m.hp)
    ).map(m => ({
      id: String(m.id).slice(0, 48), key: m.key.slice(0, 48),
      x: m.x, y: m.y, hp: m.hp, maxhp: m.maxhp,
      ang: Number(m.ang) || 0, tamed: !!m.tamed, age: Number(m.age) || 1,
      fedT: Number(m.fedT) || 0, sheared: Number(m.sheared) || 0,
      dim: String(m.dim || 'o').slice(0, 16)
    }));
    socket.to(room.id).emit('world:mobs', room.mobs);
  });

  // Выпавшие предметы — общее состояние комнаты.
  // Сервер хранит их, чтобы новые участники тоже увидели лежащий лут.
  socket.on('world:item', raw => {
    const room = rooms.get(socket.data.roomId);
    if (!room) return;
    room.items = room.items || new Map();
    const item = cleanWorldItem(raw, socket.id);
    if (!item) return;

    if (item.action === 'upsert') {
      // Не позволяем бесконечно раздувать состояние комнаты.
      if (!room.items.has(item.id) && room.items.size >= 5000) return;
      room.items.set(item.id, {
        id: item.id, key: item.key, x: item.x, y: item.y,
        count: item.count, dim: item.dim
      });
      io.to(room.id).emit('world:item', item);
      return;
    }

    // Удаление атомарное: два игрока не смогут подобрать один предмет.
    const existing = room.items.get(item.id);
    if (!existing) return;
    room.items.delete(item.id);
    io.to(room.id).emit('world:item', {
      action: 'remove',
      id: item.id,
      pickedBy: socket.id,
      item: { key: existing.key, count: existing.count }
    });
  });

  socket.on('world:sync', () => {
    const room = rooms.get(socket.data.roomId);
    if (!room) return;
    socket.emit('world:snapshot', [...room.patches.values()]);
    socket.emit('world:items', [...(room.items || new Map()).values()].map(item => ({
      action: 'upsert', ...item
    })));
    socket.emit('world:mobs', room.mobs || []);
  });

  // Отправка сообщения в чат.
  socket.on('chat:send', raw => {
    const roomId = socket.data.roomId;
    const room = rooms.get(roomId);
    const player = players.get(socket.id);

    if (!room || !player || typeof raw !== 'string') return;

    const now = Date.now();

    // Ограничение частоты отправки сообщений.
    if (now - (socket.data.lastChatAt || 0) < 700) return;

    const message = raw
      .replace(/[\u0000-\u001f\u007f]/g, ' ')
      .trim()
      .slice(0, 240);

    if (!message) return;

    socket.data.lastChatAt = now;

    const entry = {
      id: crypto.randomBytes(6).toString('hex'),
      name: String(player.name || 'Игрок').slice(0, 20),
      text: message,
      time: now
    };

    room.messages = room.messages || [];
    room.messages.push(entry);

    // Храним последние 50 сообщений.
    if (room.messages.length > 50) {
      room.messages.shift();
    }

    io.to(roomId).emit('chat:message', entry);
  });

  socket.on('room:leave', () => leaveRoom(socket));

  socket.on('disconnect', () => {
    leaveRoom(socket);
    players.delete(socket.id);
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Terra Incognita network server listening on ${PORT}`);
});
