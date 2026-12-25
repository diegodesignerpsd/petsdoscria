'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createServer } = require('../src/server');

async function startServer(t, options = {}) {
  const server = createServer({
    host: '127.0.0.1',
    port: 0,
    countdownMs: 40,
    snapshotHz: 50,
    reconnectGraceMs: 5000,
    heartbeatMs: 60000,
    ...options,
  });
  const address = await server.listen(0, '127.0.0.1');
  t.after(() => server.close());
  return { server, url: `ws://127.0.0.1:${address.port}`, http: `http://127.0.0.1:${address.port}` };
}

class Client {
  constructor(url) {
    this.ws = new WebSocket(url);
    this.messages = [];
    this.waiters = [];
    this.ws.addEventListener('message', (ev) => {
      const msg = JSON.parse(ev.data);
      this.messages.push(msg);
      this.waiters = this.waiters.filter(({ pred, resolve }) => {
        if (pred(msg)) { resolve(msg); return false; }
        return true;
      });
    });
  }

  static async connect(url) {
    const client = new Client(url);
    await new Promise((resolve, reject) => {
      client.ws.addEventListener('open', resolve, { once: true });
      client.ws.addEventListener('error', reject, { once: true });
    });
    await client.waitFor((m) => m.type === 'welcome');
    return client;
  }

  send(obj) { this.ws.send(JSON.stringify(obj)); }

  waitFor(pred, timeoutMs = 4000) {
    const found = this.messages.find(pred);
    if (found) return Promise.resolve(found);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(
        'timeout esperando mensagem; recebidas: ' +
        this.messages.map((m) => m.type).join(',')
      )), timeoutMs);
      this.waiters.push({ pred, resolve: (m) => { clearTimeout(timer); resolve(m); } });
    });
  }

  // Espera a PRÓXIMA mensagem que casa, ignorando as já recebidas.
  waitNext(pred, timeoutMs = 4000) {
    const seen = this.messages.length;
    return this.waitFor((m) => this.messages.indexOf(m) >= seen && pred(m), timeoutMs);
  }

  close() { try { this.ws.close(); } catch { /* já fechado */ } }
}

const profile = (name) => ({ name, character: 'cachorro', accessory: 'bone' });

test('health responde e cliente de teste é servido', async (t) => {
  const { http } = await startServer(t);
  const health = await (await fetch(`${http}/health`)).json();
  assert.equal(health.ok, true);
  assert.equal(health.protocolVersion, 1);
  const page = await (await fetch(`${http}/`)).text();
  assert.match(page, /Cliente de teste/);
});

test('dois jogadores: criar, entrar por código, pronto, configurar, iniciar e inputs no snapshot', async (t) => {
  const { url } = await startServer(t);
  const host = await Client.connect(url);
  const guest = await Client.connect(url);
  t.after(() => { host.close(); guest.close(); });

  host.send({ type: 'create_room', ...profile('Anfitrião') });
  const created = await host.waitFor((m) => m.type === 'room_created');
  assert.match(created.code, /^[ABCDEFGHJKMNPQRSTUVWXYZ23456789]{6}$/);
  assert.equal(created.isHost, true);
  assert.ok(created.reconnectToken.length >= 20);

  guest.send({ type: 'join_room', code: created.code.toLowerCase(), ...profile('Amiga') });
  const joined = await guest.waitFor((m) => m.type === 'room_joined');
  assert.equal(joined.room.players.length, 2);
  await host.waitFor((m) => m.type === 'player_joined');

  // Iniciar sem todos prontos deve falhar com código estável.
  host.send({ type: 'start_game' });
  const notReady = await host.waitFor((m) => m.type === 'error' && m.code === 'NOT_ALL_READY');
  assert.match(notReady.message, /prontos/);

  guest.send({ type: 'set_ready', ready: true });
  await host.waitFor((m) => m.type === 'room_state' &&
    m.room.players.every((p) => p.ready));

  host.send({ type: 'configure_room', mode: 'teams', map: 'conves-pirata',
              fillBots: true, targetTotal: 8, durationSec: 60 });
  const configured = await guest.waitFor((m) => m.type === 'room_state' &&
    m.room.mode === 'teams' && m.room.map === 'conves-pirata');
  assert.equal(configured.room.fillBots, true);

  host.send({ type: 'start_game' });
  const starting = await guest.waitFor((m) => m.type === 'game_starting');
  assert.equal(starting.room.bots.length, 6); // 2 reais + 6 bots = 8
  await host.waitFor((m) => m.type === 'game_started');
  await guest.waitFor((m) => m.type === 'game_started');

  host.send({ type: 'input', seq: 1, t: Date.now(), joy: { x: 2, y: 0 },
              buttons: { punch: true } });
  guest.send({ type: 'input', seq: 1, t: Date.now(), joy: { x: 0, y: -1 },
               buttons: { jump: true } });

  const snapshot = await guest.waitFor((m) => m.type === 'snapshot' &&
    m.players.every((p) => p.seq >= 1));
  const hostState = snapshot.players.find((p) => p.playerId === created.playerId);
  const guestState = snapshot.players.find((p) => p.playerId === joined.playerId);
  assert.equal(hostState.input.joy.x, 1); // joystick limitado a magnitude 1
  assert.equal(hostState.input.buttons.punch, true);
  assert.equal(guestState.input.joy.y, -1);
  assert.equal(guestState.input.buttons.jump, true);
  assert.ok(snapshot.matchTimeMs >= 0);

  host.send({ type: 'ping', t: 123 });
  const pong = await host.waitFor((m) => m.type === 'pong' && m.t === 123);
  assert.ok(pong.serverTime > 0);
});

test('código inválido e sala cheia retornam erros claros', async (t) => {
  const { url } = await startServer(t);
  const first = await Client.connect(url);
  t.after(() => first.close());

  first.send({ type: 'join_room', code: 'ZZZZZZ', ...profile('Perdido') });
  const notFound = await first.waitFor((m) => m.type === 'error');
  assert.equal(notFound.code, 'ROOM_NOT_FOUND');

  first.send({ type: 'create_room', ...profile('Anfitrião') });
  const created = await first.waitFor((m) => m.type === 'room_created');

  const others = [];
  for (let i = 0; i < 7; i++) {
    const c = await Client.connect(url);
    others.push(c);
    c.send({ type: 'join_room', code: created.code, ...profile(`Jogador ${i + 2}`) });
    await c.waitFor((m) => m.type === 'room_joined');
  }
  t.after(() => others.forEach((c) => c.close()));

  const ninth = await Client.connect(url);
  t.after(() => ninth.close());
  ninth.send({ type: 'join_room', code: created.code, ...profile('Nono') });
  const full = await ninth.waitFor((m) => m.type === 'error');
  assert.equal(full.code, 'ROOM_FULL');
});

test('reconexão com token mantém o jogador; token errado é negado', async (t) => {
  const { url } = await startServer(t);
  const host = await Client.connect(url);
  const guest = await Client.connect(url);
  t.after(() => host.close());

  host.send({ type: 'create_room', ...profile('Anfitrião') });
  const created = await host.waitFor((m) => m.type === 'room_created');
  guest.send({ type: 'join_room', code: created.code, ...profile('Amiga') });
  const joined = await guest.waitFor((m) => m.type === 'room_joined');

  guest.close();
  await host.waitFor((m) => m.type === 'player_disconnected' &&
    m.playerId === joined.playerId);

  const impostor = await Client.connect(url);
  t.after(() => impostor.close());
  impostor.send({ type: 'reconnect', code: created.code,
                  playerId: joined.playerId, token: 'token-errado' });
  const denied = await impostor.waitFor((m) => m.type === 'error');
  assert.equal(denied.code, 'RECONNECT_DENIED');

  const back = await Client.connect(url);
  t.after(() => back.close());
  back.send({ type: 'reconnect', code: created.code,
              playerId: joined.playerId, token: joined.reconnectToken });
  const rejoined = await back.waitFor((m) => m.type === 'room_joined');
  assert.equal(rejoined.playerId, joined.playerId);
  assert.equal(rejoined.reconnected, true);
  assert.equal(rejoined.room.players.length, 2);
});

test('anfitrião saindo transfere a sala para o próximo jogador', async (t) => {
  const { url } = await startServer(t);
  const host = await Client.connect(url);
  const guest = await Client.connect(url);
  t.after(() => { host.close(); guest.close(); });

  host.send({ type: 'create_room', ...profile('Anfitrião') });
  const created = await host.waitFor((m) => m.type === 'room_created');
  guest.send({ type: 'join_room', code: created.code, ...profile('Amiga') });
  const joined = await guest.waitFor((m) => m.type === 'room_joined');

  host.send({ type: 'leave_room' });
  await host.waitFor((m) => m.type === 'left_room');
  const changed = await guest.waitFor((m) => m.type === 'host_changed');
  assert.equal(changed.hostId, joined.playerId);

  // O novo anfitrião consegue configurar e iniciar sozinho com bots.
  guest.send({ type: 'set_ready', ready: true });
  guest.send({ type: 'configure_room', mode: 'solo', map: 'lago-congelado',
               fillBots: true, targetTotal: 4, durationSec: 30 });
  await guest.waitFor((m) => m.type === 'room_state' && m.room.map === 'lago-congelado');
  guest.send({ type: 'start_game' });
  const starting = await guest.waitFor((m) => m.type === 'game_starting');
  assert.equal(starting.room.bots.length, 3); // 1 real + 3 bots = 4
  await guest.waitFor((m) => m.type === 'game_started');
});

test('entrar em partida já iniciada aguarda a próxima', async (t) => {
  const { url } = await startServer(t);
  const host = await Client.connect(url);
  t.after(() => host.close());
  host.send({ type: 'create_room', ...profile('Anfitrião') });
  const created = await host.waitFor((m) => m.type === 'room_created');
  host.send({ type: 'start_game' }); // anfitrião entra pronto
  await host.waitFor((m) => m.type === 'game_started');

  const late = await Client.connect(url);
  t.after(() => late.close());
  late.send({ type: 'join_room', code: created.code, ...profile('Atrasado') });
  const joined = await late.waitFor((m) => m.type === 'room_joined');
  assert.equal(joined.room.phase, 'playing');
});

test('snake: dois jogadores na sala, estado da cobra chega no snapshot do outro', async (t) => {
  const { url } = await startServer(t);
  const a = await Client.connect(url);
  const b = await Client.connect(url);
  t.after(() => { a.close(); b.close(); });
  a.send({ type: 'create_room', ...profile('Dieguinho') });
  const created = await a.waitFor((m) => m.type === 'room_created');
  b.send({ type: 'join_room', code: created.room.code, ...profile('Amigo') });
  const joined = await b.waitFor((m) => m.type === 'room_joined');
  assert.equal(joined.room.players.length, 2);
  a.send({ type: 'configure_room', mode: 'snake-normal', map: 'campo-futebol', durationSec: 120 });
  await b.waitFor((m) => m.type === 'room_state' && m.room.mode === 'snake-normal');
  a.send({ type: 'set_ready', ready: true });
  b.send({ type: 'set_ready', ready: true });
  await new Promise((r) => setTimeout(r, 60));
  a.send({ type: 'start_game' });
  await a.waitFor((m) => m.type === 'game_started');
  await b.waitFor((m) => m.type === 'game_started');
  a.send({ type: 'state', seq: 1, x: 120.5, y: -40, angle: 1.57, len: 42, score: 300, alive: true, boosting: true, skin: 'azul', head: 'bravo', hair: 'moicano' });
  const snap = await b.waitFor((m) => m.type === 'snapshot' && m.players.some((p) => p.state && p.state.seq === 1));
  const st = snap.players.find((p) => p.state).state;
  assert.equal(st.x, 120.5);
  assert.equal(st.len, 42);
  assert.equal(st.skin, 'azul');
  assert.equal(st.boosting, true);
  // estado invalido e recusado, nao derruba a sala
  a.send({ type: 'state', seq: 2, x: 'hack', y: 0, angle: 0, len: 1, score: 0 });
  await a.waitFor((m) => m.type === 'error' && m.code === 'INVALID_INPUT');
});
