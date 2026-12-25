'use strict';

// Servidor multiplayer inicial do Bichos da Bagunça: salas privadas com
// código para amigos. Só biblioteca padrão do Node.
//
// Nesta etapa ele é autoritativo sobre a SALA (quem entra, host, pronto,
// modo/mapa, início, relógio da partida) e valida/retransmite os inputs
// dos jogadores em snapshots. A simulação física completa (posições,
// colisões, dano) ainda roda no cliente; ver README.md, seção "Limitações".

const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const { acceptKey, WsConnection } = require('./ws');

const PROTOCOL_VERSION = 1;
const CODE_ALPHABET = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789'; // sem I, L, O, 0, 1
const MODES = ['solo', 'teams', 'race', 'mission',
  'snake-normal', 'snake-futebol', 'snake-sobrevivencia', 'snake-rei', 'snake-corrida'];
const MAPS = ['ringue-festa', 'conves-pirata', 'lago-congelado', 'campo-futebol', 'pista-corrida'];
const BOT_NAMES = ['Bia', 'Teco', 'Luna', 'Pingo', 'Nina', 'Zeca', 'Mel', 'Ravi'];
const BOT_CHARACTERS = ['cachorro', 'gata', 'pato', 'coelha', 'tubarao', 'dino', 'panda', 'raposa'];

const ERRORS = {
  INVALID_JSON: 'Mensagem inválida (não é JSON).',
  UNKNOWN_TYPE: 'Tipo de mensagem desconhecido.',
  INVALID_NAME: 'Nome de exibição inválido (use de 2 a 20 caracteres).',
  INVALID_PROFILE: 'Personagem ou acessório inválido.',
  ROOM_NOT_FOUND: 'Sala não encontrada. Confira o código.',
  ROOM_FULL: 'A sala já está cheia (8 jogadores).',
  GAME_ALREADY_STARTED: 'A partida já começou nesta sala.',
  ALREADY_IN_ROOM: 'Você já está em uma sala. Saia antes de entrar em outra.',
  NOT_IN_ROOM: 'Você não está em uma sala.',
  NOT_HOST: 'Só o anfitrião pode fazer isso.',
  INVALID_CONFIG: 'Configuração de sala inválida.',
  NOT_ALL_READY: 'Nem todos estão prontos. Aguarde ou force o início.',
  INVALID_PHASE: 'Isso não é permitido agora.',
  INVALID_INPUT: 'Input inválido.',
  RECONNECT_DENIED: 'Não foi possível reconectar. Confira o código e tente entrar de novo.',
  RATE_LIMITED: 'Muitas mensagens. Aguarde um instante.',
};

function intFromEnv(name, fallback) {
  const v = Number.parseInt(process.env[name] || '', 10);
  return Number.isFinite(v) && v > 0 ? v : fallback;
}

function defaultOptions() {
  return {
    host: process.env.HOST || '127.0.0.1',
    port: intFromEnv('PORT', 8787),
    allowedOrigins: (process.env.ALLOWED_ORIGINS || '*')
      .split(',').map((s) => s.trim()).filter(Boolean),
    maxPlayers: 8,
    maxPayload: intFromEnv('MAX_PAYLOAD_BYTES', 4096),
    snapshotHz: Math.min(60, intFromEnv('SNAPSHOT_HZ', 20)),
    countdownMs: intFromEnv('COUNTDOWN_MS', 3000),
    reconnectGraceMs: intFromEnv('RECONNECT_GRACE_MS', 60000),
    emptyRoomTtlMs: intFromEnv('EMPTY_ROOM_TTL_MS', 5 * 60 * 1000),
    idleRoomTtlMs: intFromEnv('IDLE_ROOM_TTL_MS', 30 * 60 * 1000),
    heartbeatMs: intFromEnv('HEARTBEAT_MS', 15000),
    maxMessagesPerSecond: intFromEnv('MAX_MESSAGES_PER_SECOND', 90),
  };
}

function randomCode() {
  let code = '';
  for (let i = 0; i < 6; i++) code += CODE_ALPHABET[crypto.randomInt(CODE_ALPHABET.length)];
  return code;
}

function cleanName(raw) {
  if (typeof raw !== 'string') return null;
  const name = raw.replace(/[\u0000-\u001f\u007f]/g, '').trim().replace(/\s+/g, ' ');
  return name.length >= 2 && name.length <= 20 ? name : null;
}

function cleanSlug(raw, fallback) {
  if (raw === undefined || raw === null || raw === '') return fallback;
  if (typeof raw !== 'string') return null;
  const slug = raw.trim().toLowerCase();
  return /^[a-z0-9][a-z0-9_-]{0,31}$/.test(slug) ? slug : null;
}

function clamp(n, min, max) {
  return Math.min(max, Math.max(min, n));
}

function tokenEquals(a, b) {
  const ba = Buffer.from(String(a || ''));
  const bb = Buffer.from(String(b || ''));
  return ba.length === bb.length && ba.length > 0 && crypto.timingSafeEqual(ba, bb);
}

class GameServer {
  constructor(options = {}) {
    this.options = { ...defaultOptions(), ...options };
    this.rooms = new Map(); // code -> room
    this.clients = new Set();
    this.http = http.createServer((req, res) => this._onHttp(req, res));
    this.http.on('upgrade', (req, socket) => this._onUpgrade(req, socket));
    this.sweepTimer = null;
  }

  listen(port = this.options.port, host = this.options.host) {
    return new Promise((resolve) => {
      this.http.listen(port, host, () => {
        this.sweepTimer = setInterval(() => this._sweep(), 1000);
        this.sweepTimer.unref();
        resolve(this.http.address());
      });
    });
  }

  async close() {
    if (this.sweepTimer) clearInterval(this.sweepTimer);
    for (const room of this.rooms.values()) this._clearRoomTimers(room);
    for (const client of [...this.clients]) client.conn.close(1001);
    await new Promise((resolve) => this.http.close(() => resolve()));
  }

  // ---------- HTTP ----------
  _corsHeaders(req) {
    const origin = req.headers.origin;
    const allowed = this.options.allowedOrigins;
    const value = allowed.includes('*') ? '*' : (origin && allowed.includes(origin) ? origin : 'null');
    return {
      'Access-Control-Allow-Origin': value,
      'Access-Control-Allow-Methods': 'GET, OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type',
      Vary: 'Origin',
    };
  }

  _onHttp(req, res) {
    const headers = this._corsHeaders(req);
    if (req.method === 'OPTIONS') {
      res.writeHead(204, headers);
      return res.end();
    }
    const url = new URL(req.url, 'http://localhost');
    if (url.pathname === '/health') {
      res.writeHead(200, { ...headers, 'Content-Type': 'application/json; charset=utf-8' });
      return res.end(JSON.stringify({
        ok: true,
        service: 'bichos-da-bagunca-multiplayer',
        protocolVersion: PROTOCOL_VERSION,
        rooms: this.rooms.size,
        clients: this.clients.size,
        serverTime: Date.now(),
      }));
    }
    if (url.pathname === '/' || url.pathname === '/test-client.html') {
      const file = path.join(__dirname, '..', 'public', 'test-client.html');
      fs.readFile(file, (err, data) => {
        if (err) {
          res.writeHead(500, headers);
          return res.end('cliente de teste indisponível');
        }
        res.writeHead(200, { ...headers, 'Content-Type': 'text/html; charset=utf-8' });
        res.end(data);
      });
      return;
    }
    res.writeHead(404, { ...headers, 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: false, error: 'not_found' }));
  }

  _originAllowed(req) {
    const allowed = this.options.allowedOrigins;
    if (allowed.includes('*')) return true;
    const origin = req.headers.origin;
    // Apps Android/WebView podem mandar Origin "null" ou nenhum; nesses
    // casos a lista precisa incluir "null" explicitamente para liberar.
    if (!origin) return allowed.includes('null');
    return allowed.includes(origin);
  }

  _onUpgrade(req, socket) {
    const key = req.headers['sec-websocket-key'];
    const upgrade = String(req.headers.upgrade || '').toLowerCase();
    if (upgrade !== 'websocket' || !key || !this._originAllowed(req)) {
      socket.write('HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n');
      socket.destroy();
      return;
    }
    socket.write(
      'HTTP/1.1 101 Switching Protocols\r\n' +
      'Upgrade: websocket\r\n' +
      'Connection: Upgrade\r\n' +
      `Sec-WebSocket-Accept: ${acceptKey(key)}\r\n\r\n`
    );
    socket.setNoDelay(true);

    const client = {
      id: crypto.randomUUID(),
      conn: null,
      roomCode: null,
      playerId: null,
      msgWindowStart: Date.now(),
      msgCount: 0,
      lastPingAt: Date.now(),
    };
    client.conn = new WsConnection(socket, {
      maxPayload: this.options.maxPayload,
      onMessage: (_conn, text) => this._onMessage(client, text),
      onClose: () => this._onDisconnect(client),
      onPong: () => { client.lastPingAt = Date.now(); },
    });
    this.clients.add(client);
    this._send(client, {
      type: 'welcome',
      protocolVersion: PROTOCOL_VERSION,
      serverTime: Date.now(),
      maxPlayers: this.options.maxPlayers,
      modes: MODES,
      maps: MAPS,
    });
  }

  // ---------- utilidades de sala ----------
  _send(client, obj) {
    client.conn.sendJson(obj);
  }

  _error(client, code) {
    this._send(client, { type: 'error', code, message: ERRORS[code] || code });
  }

  _roomOf(client) {
    return client.roomCode ? this.rooms.get(client.roomCode) : null;
  }

  _publicPlayer(room, p) {
    return {
      playerId: p.id,
      name: p.name,
      character: p.character,
      accessory: p.accessory,
      team: p.team,
      ready: p.ready,
      connected: p.connected,
      isHost: room.hostId === p.id,
      isBot: false,
    };
  }

  _publicRoom(room) {
    return {
      code: room.code,
      phase: room.phase,
      hostId: room.hostId,
      mode: room.mode,
      map: room.map,
      fillBots: room.fillBots,
      targetTotal: room.targetTotal,
      durationSec: room.durationSec,
      maxPlayers: this.options.maxPlayers,
      players: [...room.players.values()].map((p) => this._publicPlayer(room, p)),
      bots: room.bots,
      createdAt: room.createdAt,
      matchStartedAt: room.matchStartedAt,
      serverTime: Date.now(),
    };
  }

  _broadcast(room, obj, exceptPlayerId = null) {
    for (const p of room.players.values()) {
      if (p.connected && p.client && p.id !== exceptPlayerId) this._send(p.client, obj);
    }
  }

  _broadcastState(room) {
    room.lastActivityAt = Date.now();
    this._broadcast(room, { type: 'room_state', room: this._publicRoom(room) });
  }

  _newPlayer(client, profile, team) {
    return {
      id: crypto.randomUUID(),
      token: crypto.randomBytes(24).toString('base64url'),
      name: profile.name,
      character: profile.character,
      accessory: profile.accessory,
      team,
      ready: false,
      connected: true,
      client,
      joinedAt: Date.now(),
      disconnectedAt: null,
      lastSeq: -1,
      lastInput: null,
    };
  }

  _profileFrom(msg) {
    const name = cleanName(msg.name);
    if (!name) return { error: 'INVALID_NAME' };
    const character = cleanSlug(msg.character, 'cachorro');
    const accessory = cleanSlug(msg.accessory, 'nenhum');
    if (!character || !accessory) return { error: 'INVALID_PROFILE' };
    return { name, character, accessory };
  }

  _attach(client, room, player) {
    client.roomCode = room.code;
    client.playerId = player.id;
    player.client = client;
    player.connected = true;
    player.disconnectedAt = null;
  }

  _detach(client) {
    client.roomCode = null;
    client.playerId = null;
  }

  _nextTeam(room) {
    const counts = [0, 0];
    for (const p of room.players.values()) counts[p.team === 1 ? 1 : 0]++;
    return counts[0] <= counts[1] ? 0 : 1;
  }

  _transferHostIfNeeded(room, reason) {
    const host = room.players.get(room.hostId);
    if (host && host.connected) return;
    const next = [...room.players.values()]
      .filter((p) => p.connected)
      .sort((a, b) => a.joinedAt - b.joinedAt)[0];
    if (next && room.hostId !== next.id) {
      room.hostId = next.id;
      this._broadcast(room, {
        type: 'host_changed',
        hostId: next.id,
        reason,
        room: this._publicRoom(room),
      });
    }
  }

  _removePlayer(room, player, reason) {
    room.players.delete(player.id);
    if (player.client) this._detach(player.client);
    this._broadcast(room, {
      type: 'player_left',
      playerId: player.id,
      reason,
      room: this._publicRoom(room),
    });
    this._transferHostIfNeeded(room, reason);
    if (room.players.size === 0) this._deleteRoom(room);
    else this._broadcastState(room);
  }

  _clearRoomTimers(room) {
    if (room.countdownTimer) clearTimeout(room.countdownTimer);
    if (room.matchTimer) clearTimeout(room.matchTimer);
    if (room.snapshotTimer) clearInterval(room.snapshotTimer);
    room.countdownTimer = room.matchTimer = room.snapshotTimer = null;
  }

  _deleteRoom(room) {
    this._clearRoomTimers(room);
    this.rooms.delete(room.code);
  }

  _sweep() {
    const now = Date.now();
    for (const client of [...this.clients]) {
      if (now - client.lastPingAt > this.options.heartbeatMs * 2.5) {
        client.conn.close(1001);
      } else if (now - client.lastPingAt > this.options.heartbeatMs) {
        client.conn.ping();
      }
    }
    for (const room of [...this.rooms.values()]) {
      for (const player of [...room.players.values()]) {
        if (!player.connected && player.disconnectedAt &&
            now - player.disconnectedAt > this.options.reconnectGraceMs) {
          this._removePlayer(room, player, 'reconnect_timeout');
        }
      }
      if (!this.rooms.has(room.code)) continue;
      const anyConnected = [...room.players.values()].some((p) => p.connected);
      if (!anyConnected && now - room.lastActivityAt > this.options.emptyRoomTtlMs) {
        this._deleteRoom(room);
      } else if (room.phase === 'lobby' && now - room.lastActivityAt > this.options.idleRoomTtlMs) {
        for (const p of room.players.values()) {
          if (p.client) {
            this._send(p.client, { type: 'room_closed', code: room.code, reason: 'idle_timeout' });
            this._detach(p.client);
          }
        }
        this._deleteRoom(room);
      }
    }
  }

  // ---------- mensagens ----------
  _onMessage(client, text) {
    const now = Date.now();
    if (now - client.msgWindowStart >= 1000) {
      client.msgWindowStart = now;
      client.msgCount = 0;
    }
    if (++client.msgCount > this.options.maxMessagesPerSecond) {
      return this._error(client, 'RATE_LIMITED');
    }
    let msg;
    try {
      msg = JSON.parse(text);
    } catch {
      return this._error(client, 'INVALID_JSON');
    }
    if (!msg || typeof msg.type !== 'string') return this._error(client, 'UNKNOWN_TYPE');

    switch (msg.type) {
      case 'ping':
        return this._send(client, {
          type: 'pong',
          t: typeof msg.t === 'number' ? msg.t : null,
          serverTime: Date.now(),
        });
      case 'create_room': return this._createRoom(client, msg);
      case 'join_room': return this._joinRoom(client, msg);
      case 'reconnect': return this._reconnect(client, msg);
      case 'leave_room': return this._leaveRoom(client);
      case 'set_ready': return this._setReady(client, msg);
      case 'update_profile': return this._updateProfile(client, msg);
      case 'configure_room': return this._configureRoom(client, msg);
      case 'start_game': return this._startGame(client, msg);
      case 'input': return this._input(client, msg);
      case 'state': return this._state(client, msg);
      case 'end_game': return this._endGame(client, msg);
      case 'back_to_lobby': return this._backToLobby(client);
      default: return this._error(client, 'UNKNOWN_TYPE');
    }
  }

  _createRoom(client, msg) {
    if (client.roomCode) return this._error(client, 'ALREADY_IN_ROOM');
    const profile = this._profileFrom(msg);
    if (profile.error) return this._error(client, profile.error);
    let code = typeof msg.code === 'string' ? msg.code.trim().toUpperCase() : '';
    if (!/^[A-Z0-9]{6}$/.test(code) || this.rooms.has(code)) {
      code = randomCode();
      while (this.rooms.has(code)) code = randomCode();
    }
    const room = {
      code,
      phase: 'lobby',
      hostId: null,
      mode: 'solo',
      map: 'ringue-festa',
      fillBots: false,
      targetTotal: 8,
      durationSec: 120,
      players: new Map(),
      bots: [],
      createdAt: Date.now(),
      lastActivityAt: Date.now(),
      matchStartedAt: null,
      tick: 0,
      countdownTimer: null,
      matchTimer: null,
      snapshotTimer: null,
    };
    const player = this._newPlayer(client, profile, 0);
    player.ready = true; // anfitrião já entra pronto; pode desmarcar
    room.hostId = player.id;
    room.players.set(player.id, player);
    this.rooms.set(code, room);
    this._attach(client, room, player);
    this._send(client, {
      type: 'room_created',
      code,
      playerId: player.id,
      reconnectToken: player.token,
      isHost: true,
      room: this._publicRoom(room),
    });
  }

  _joinRoom(client, msg) {
    if (client.roomCode) return this._error(client, 'ALREADY_IN_ROOM');
    const code = typeof msg.code === 'string' ? msg.code.trim().toUpperCase() : '';
    const room = this.rooms.get(code);
    if (!room) return this._error(client, 'ROOM_NOT_FOUND');
    // quem entra com a partida rolando aguarda a proxima
    // limpa fantasmas desconectados e destrava sala terminada
    for (const p of [...room.players.values()]) {
      if (!p.client) room.players.delete(p.id);
    }
    if (room.phase === 'finished') {
      room.phase = 'lobby';
      room.match = null;
      for (const p of room.players.values()) p.ready = false;
    }
    if (room.players.size >= this.options.maxPlayers) return this._error(client, 'ROOM_FULL');
    const profile = this._profileFrom(msg);
    if (profile.error) return this._error(client, profile.error);
    const player = this._newPlayer(client, profile, this._nextTeam(room));
    room.players.set(player.id, player);
    // host sumiu: quem entra assume a sala
    const host = room.players.get(room.hostId);
    if (!host || !host.client) room.hostId = player.id;
    this._attach(client, room, player);
    this._send(client, {
      type: 'room_joined',
      code,
      playerId: player.id,
      reconnectToken: player.token,
      isHost: room.hostId === player.id,
      room: this._publicRoom(room),
    });
    this._broadcast(room, {
      type: 'player_joined',
      player: this._publicPlayer(room, player),
      room: this._publicRoom(room),
    }, player.id);
    room.lastActivityAt = Date.now();
  }

  _reconnect(client, msg) {
    if (client.roomCode) return this._error(client, 'ALREADY_IN_ROOM');
    const code = typeof msg.code === 'string' ? msg.code.trim().toUpperCase() : '';
    const room = this.rooms.get(code);
    const player = room && typeof msg.playerId === 'string'
      ? room.players.get(msg.playerId) : null;
    if (!room || !player || !tokenEquals(msg.token, player.token)) {
      return this._error(client, 'RECONNECT_DENIED');
    }
    if (player.client && player.client !== client) player.client.conn.close(1000);
    this._attach(client, room, player);
    this._send(client, {
      type: 'room_joined',
      code,
      playerId: player.id,
      reconnectToken: player.token,
      isHost: room.hostId === player.id,
      reconnected: true,
      room: this._publicRoom(room),
    });
    this._broadcastState(room);
  }

  _leaveRoom(client) {
    const room = this._roomOf(client);
    if (!room || !client.playerId) return this._error(client, 'NOT_IN_ROOM');
    const player = room.players.get(client.playerId);
    this._send(client, { type: 'left_room', code: room.code });
    if (player) this._removePlayer(room, player, 'left');
  }

  _myPlayer(client) {
    const room = this._roomOf(client);
    const player = room && client.playerId ? room.players.get(client.playerId) : null;
    return { room, player };
  }

  _setReady(client, msg) {
    const { room, player } = this._myPlayer(client);
    if (!room || !player) return this._error(client, 'NOT_IN_ROOM');
    if (room.phase !== 'lobby') return this._error(client, 'INVALID_PHASE');
    player.ready = msg.ready === true;
    this._broadcastState(room);
  }

  _updateProfile(client, msg) {
    const { room, player } = this._myPlayer(client);
    if (!room || !player) return this._error(client, 'NOT_IN_ROOM');
    if (room.phase !== 'lobby') return this._error(client, 'INVALID_PHASE');
    if (msg.character !== undefined) {
      const character = cleanSlug(msg.character, null);
      if (!character) return this._error(client, 'INVALID_PROFILE');
      player.character = character;
    }
    if (msg.accessory !== undefined) {
      const accessory = cleanSlug(msg.accessory, null);
      if (!accessory) return this._error(client, 'INVALID_PROFILE');
      player.accessory = accessory;
    }
    if (msg.team !== undefined) {
      if (msg.team !== 0 && msg.team !== 1) return this._error(client, 'INVALID_PROFILE');
      player.team = msg.team;
    }
    this._broadcastState(room);
  }

  _configureRoom(client, msg) {
    const { room, player } = this._myPlayer(client);
    if (!room || !player) return this._error(client, 'NOT_IN_ROOM');
    if (room.hostId !== player.id) return this._error(client, 'NOT_HOST');
    if (room.phase !== 'lobby') return this._error(client, 'INVALID_PHASE');
    if (msg.mode !== undefined) {
      if (!MODES.includes(msg.mode)) return this._error(client, 'INVALID_CONFIG');
      room.mode = msg.mode;
    }
    if (msg.map !== undefined) {
      if (!MAPS.includes(msg.map)) return this._error(client, 'INVALID_CONFIG');
      room.map = msg.map;
    }
    if (msg.fillBots !== undefined) {
      if (typeof msg.fillBots !== 'boolean') return this._error(client, 'INVALID_CONFIG');
      room.fillBots = msg.fillBots;
    }
    if (msg.targetTotal !== undefined) {
      if (!Number.isInteger(msg.targetTotal) || msg.targetTotal < 2 ||
          msg.targetTotal > this.options.maxPlayers) {
        return this._error(client, 'INVALID_CONFIG');
      }
      room.targetTotal = msg.targetTotal;
    }
    if (msg.durationSec !== undefined) {
      if (!Number.isInteger(msg.durationSec) || msg.durationSec < 1 || msg.durationSec > 600) {
        return this._error(client, 'INVALID_CONFIG');
      }
      room.durationSec = msg.durationSec;
    }
    this._broadcastState(room);
  }

  _makeBots(room) {
    if (!room.fillBots) return [];
    const needed = Math.max(0, room.targetTotal - room.players.size);
    const bots = [];
    for (let i = 0; i < needed; i++) {
      bots.push({
        playerId: `bot-${i + 1}`,
        name: BOT_NAMES[i % BOT_NAMES.length],
        character: BOT_CHARACTERS[i % BOT_CHARACTERS.length],
        accessory: 'nenhum',
        team: i % 2,
        ready: true,
        connected: true,
        isHost: false,
        isBot: true,
      });
    }
    return bots;
  }

  _startGame(client, msg) {
    const { room, player } = this._myPlayer(client);
    if (!room || !player) return this._error(client, 'NOT_IN_ROOM');
    if (room.hostId !== player.id) return this._error(client, 'NOT_HOST');
    if (room.phase !== 'lobby') return this._error(client, 'INVALID_PHASE');
    const connected = [...room.players.values()].filter((p) => p.connected);
    if (connected.length < 1) return this._error(client, 'INVALID_PHASE');
    if (!connected.every((p) => p.ready) && msg.force !== true) {
      return this._error(client, 'NOT_ALL_READY');
    }
    room.phase = 'countdown';
    room.bots = this._makeBots(room);
    room.tick = 0;
    for (const p of room.players.values()) {
      p.lastSeq = -1;
      p.lastInput = null;
      p.lastState = null;
      p.lastStateSeq = -1;
    }
    const startsAt = Date.now() + this.options.countdownMs;
    this._broadcast(room, {
      type: 'game_starting',
      countdownMs: this.options.countdownMs,
      startsAt,
      serverTime: Date.now(),
      room: this._publicRoom(room),
    });
    room.countdownTimer = setTimeout(() => {
      if (!this.rooms.has(room.code) || room.phase !== 'countdown') return;
      room.phase = 'playing';
      room.matchStartedAt = Date.now();
      this._broadcast(room, {
        type: 'game_started',
        startedAt: room.matchStartedAt,
        durationSec: room.durationSec,
        room: this._publicRoom(room),
      });
      const intervalMs = Math.max(16, Math.round(1000 / this.options.snapshotHz));
      room.snapshotTimer = setInterval(() => this._snapshot(room), intervalMs);
      room.snapshotTimer.unref();
      room.matchTimer = setTimeout(() => this._finishGame(room, 'time_up'),
        room.durationSec * 1000);
      room.matchTimer.unref();
    }, this.options.countdownMs);
    room.countdownTimer.unref();
  }

  _snapshot(room) {
    if (room.phase !== 'playing') return;
    room.tick++;
    this._broadcast(room, {
      type: 'snapshot',
      tick: room.tick,
      serverTime: Date.now(),
      matchTimeMs: room.matchStartedAt ? Date.now() - room.matchStartedAt : 0,
      players: [...room.players.values()].map((p) => ({
        playerId: p.id,
        connected: p.connected,
        seq: p.lastSeq,
        input: p.lastInput,
        state: p.lastState || null,
      })),
    });
  }

  _input(client, msg) {
    const { room, player } = this._myPlayer(client);
    if (!room || !player) return this._error(client, 'NOT_IN_ROOM');
    if (room.phase !== 'playing') return this._error(client, 'INVALID_PHASE');
    const seq = msg.seq;
    const joy = msg.joy || {};
    const buttons = msg.buttons || {};
    if (!Number.isInteger(seq) || seq < 0 ||
        typeof joy.x !== 'number' || typeof joy.y !== 'number' ||
        !Number.isFinite(joy.x) || !Number.isFinite(joy.y)) {
      return this._error(client, 'INVALID_INPUT');
    }
    if (seq <= player.lastSeq) return; // duplicado/atrasado: ignora em silêncio
    let x = clamp(joy.x, -1, 1);
    let y = clamp(joy.y, -1, 1);
    const magnitude = Math.hypot(x, y);
    if (magnitude > 1) { x /= magnitude; y /= magnitude; }
    player.lastSeq = seq;
    player.lastInput = {
      seq,
      joy: { x: Math.round(x * 1000) / 1000, y: Math.round(y * 1000) / 1000 },
      buttons: {
        punch: buttons.punch === true,
        kick: buttons.kick === true,
        jump: buttons.jump === true,
        grab: buttons.grab === true,
      },
      t: typeof msg.t === 'number' && Number.isFinite(msg.t) ? msg.t : null,
      receivedAt: Date.now(),
    };
  }

  // Estado da cobra (Snake Rush): o cliente manda posicao/angulo/tamanho a
  // ~12x/s e o servidor valida limites e retransmite no snapshot. Sem
  // fisica no servidor nesta etapa; colisao continua no cliente.
  _state(client, msg) {
    const { room, player } = this._myPlayer(client);
    if (!room || !player) return this._error(client, 'NOT_IN_ROOM');
    if (room.phase !== 'playing') return this._error(client, 'INVALID_PHASE');
    const seq = msg.seq;
    const num = (v, lo, hi) => typeof v === 'number' && Number.isFinite(v) && v >= lo && v <= hi;
    if (!Number.isInteger(seq) || seq < 0 ||
        !num(msg.x, -100000, 100000) || !num(msg.y, -100000, 100000) ||
        !num(msg.angle, -Math.PI * 4, Math.PI * 4) ||
        !num(msg.len, 0, 100000) || !num(msg.score, 0, 100000000)) {
      return this._error(client, 'INVALID_INPUT');
    }
    if (seq <= (player.lastStateSeq ?? -1)) return;
    const slug = (v) => (typeof v === 'string' && /^[a-z0-9][a-z0-9_-]{0,31}$/.test(v) ? v : null);
    player.lastStateSeq = seq;
    player.lastState = {
      seq,
      x: Math.round(msg.x * 10) / 10,
      y: Math.round(msg.y * 10) / 10,
      angle: Math.round(msg.angle * 1000) / 1000,
      len: Math.round(msg.len),
      score: Math.round(msg.score),
      alive: msg.alive !== false,
      boosting: msg.boosting === true,
      skin: slug(msg.skin),
      head: slug(msg.head),
      hair: slug(msg.hair),
      receivedAt: Date.now(),
    };
  }

  _finishGame(room, reason, results = null) {
    if (room.phase !== 'playing' && room.phase !== 'countdown') return;
    this._clearRoomTimers(room);
    room.phase = 'finished';
    this._broadcast(room, {
      type: 'game_finished',
      reason,
      results,
      room: this._publicRoom(room),
    });
  }

  _endGame(client, msg) {
    const { room, player } = this._myPlayer(client);
    if (!room || !player) return this._error(client, 'NOT_IN_ROOM');
    if (room.hostId !== player.id) return this._error(client, 'NOT_HOST');
    if (room.phase !== 'playing' && room.phase !== 'countdown') {
      return this._error(client, 'INVALID_PHASE');
    }
    const results = Array.isArray(msg.results) ? msg.results.slice(0, 8) : null;
    this._finishGame(room, 'host_ended', results);
  }

  _backToLobby(client) {
    const { room, player } = this._myPlayer(client);
    if (!room || !player) return this._error(client, 'NOT_IN_ROOM');
    if (room.hostId !== player.id) return this._error(client, 'NOT_HOST');
    if (room.phase !== 'finished') return this._error(client, 'INVALID_PHASE');
    room.phase = 'lobby';
    room.bots = [];
    room.matchStartedAt = null;
    for (const p of room.players.values()) {
      p.ready = room.hostId === p.id;
      p.lastSeq = -1;
      p.lastInput = null;
      p.lastState = null;
      p.lastStateSeq = -1;
    }
    this._broadcastState(room);
  }

  _onDisconnect(client) {
    this.clients.delete(client);
    const room = this._roomOf(client);
    if (!room || !client.playerId) return;
    const player = room.players.get(client.playerId);
    this._detach(client);
    if (!player || player.client !== client) return;
    player.connected = false;
    player.client = null;
    player.disconnectedAt = Date.now();
    room.lastActivityAt = Date.now();
    this._broadcast(room, {
      type: 'player_disconnected',
      playerId: player.id,
      reconnectGraceMs: this.options.reconnectGraceMs,
      room: this._publicRoom(room),
    });
    this._transferHostIfNeeded(room, 'host_disconnected');
    this._broadcastState(room);
  }
}

function createServer(options) {
  return new GameServer(options);
}

if (require.main === module) {
  const server = createServer();
  server.listen().then((address) => {
    console.log(`Bichos da Bagunça multiplayer ouvindo em http://${address.address}:${address.port}`);
    console.log(`Cliente de teste: http://${address.address}:${address.port}/`);
    console.log('WebSocket: mesmo endereço, caminho / (ex.: ws://127.0.0.1:8787)');
  });
}

module.exports = { createServer, GameServer, PROTOCOL_VERSION, MODES, MAPS };
