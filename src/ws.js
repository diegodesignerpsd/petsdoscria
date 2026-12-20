'use strict';

// Implementação mínima e cuidadosa de WebSocket (RFC 6455) só com a
// biblioteca padrão do Node: handshake, frames de texto binário/ping/pong/
// close, máscara obrigatória do cliente, fragmentação e limite de tamanho.

const crypto = require('node:crypto');

const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const OPCODES = { CONTINUATION: 0x0, TEXT: 0x1, BINARY: 0x2, CLOSE: 0x8, PING: 0x9, PONG: 0xa };

function acceptKey(key) {
  return crypto.createHash('sha1').update(key + GUID).digest('base64');
}

function encodeFrame(opcode, payload) {
  const data = Buffer.isBuffer(payload) ? payload : Buffer.from(String(payload), 'utf8');
  const len = data.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  header[0] = 0x80 | opcode; // FIN + opcode; servidor nunca mascara
  return Buffer.concat([header, data]);
}

// Parser incremental: recebe chunks TCP e emite frames completos.
// Retorna { frames, rest } ou lança erro de protocolo.
function parseFrames(buffer, maxPayload) {
  const frames = [];
  let offset = 0;
  while (true) {
    if (buffer.length - offset < 2) break;
    const b0 = buffer[offset];
    const b1 = buffer[offset + 1];
    const fin = (b0 & 0x80) !== 0;
    const rsv = b0 & 0x70;
    const opcode = b0 & 0x0f;
    const masked = (b1 & 0x80) !== 0;
    let len = b1 & 0x7f;
    let headerLen = 2;
    if (rsv !== 0) throw new Error('RSV_NOT_SUPPORTED');
    if (!masked) throw new Error('CLIENT_FRAME_NOT_MASKED');
    if (len === 126) {
      if (buffer.length - offset < 4) break;
      len = buffer.readUInt16BE(offset + 2);
      headerLen = 4;
    } else if (len === 127) {
      if (buffer.length - offset < 10) break;
      const big = buffer.readBigUInt64BE(offset + 2);
      if (big > BigInt(maxPayload)) throw new Error('PAYLOAD_TOO_LARGE');
      len = Number(big);
      headerLen = 10;
    }
    if (len > maxPayload) throw new Error('PAYLOAD_TOO_LARGE');
    if (opcode >= 0x8 && (!fin || len > 125)) throw new Error('INVALID_CONTROL_FRAME');
    const total = headerLen + 4 + len; // + chave de máscara
    if (buffer.length - offset < total) break;
    const mask = buffer.subarray(offset + headerLen, offset + headerLen + 4);
    const payload = Buffer.alloc(len);
    for (let i = 0; i < len; i++) {
      payload[i] = buffer[offset + headerLen + 4 + i] ^ mask[i % 4];
    }
    frames.push({ fin, opcode, payload });
    offset += total;
  }
  return { frames, rest: buffer.subarray(offset) };
}

class WsConnection {
  constructor(socket, { maxPayload = 4096, onMessage, onClose, onPong } = {}) {
    this.socket = socket;
    this.maxPayload = maxPayload;
    this.onMessage = onMessage || (() => {});
    this.onClose = onClose || (() => {});
    this.onPong = onPong || (() => {});
    this.buffer = Buffer.alloc(0);
    this.fragments = [];
    this.fragmentOpcode = null;
    this.fragmentBytes = 0;
    this.open = true;
    this.lastPongAt = Date.now();

    socket.on('data', (chunk) => this._onData(chunk));
    socket.on('close', () => this._emitClose());
    socket.on('error', () => this._emitClose());
    socket.on('end', () => this._emitClose());
  }

  _emitClose() {
    if (!this.open) return;
    this.open = false;
    try { this.onClose(this); } catch { /* nunca derrubar o servidor */ }
  }

  _fail(code = 1002) {
    try {
      const payload = Buffer.alloc(2);
      payload.writeUInt16BE(code, 0);
      this.socket.write(encodeFrame(OPCODES.CLOSE, payload));
    } catch { /* socket já morto */ }
    this.socket.destroy();
    this._emitClose();
  }

  _onData(chunk) {
    if (!this.open) return;
    this.buffer = Buffer.concat([this.buffer, chunk]);
    if (this.buffer.length > this.maxPayload * 4 + 1024) return this._fail(1009);
    let parsed;
    try {
      parsed = parseFrames(this.buffer, this.maxPayload);
    } catch {
      return this._fail(1002);
    }
    this.buffer = Buffer.from(parsed.rest);
    for (const frame of parsed.frames) {
      if (!this.open) break;
      this._onFrame(frame);
    }
  }

  _onFrame({ fin, opcode, payload }) {
    switch (opcode) {
      case OPCODES.PING:
        this._raw(encodeFrame(OPCODES.PONG, payload));
        break;
      case OPCODES.PONG:
        this.lastPongAt = Date.now();
        try { this.onPong(this); } catch { /* idem */ }
        break;
      case OPCODES.CLOSE: {
        this._raw(encodeFrame(OPCODES.CLOSE, payload.subarray(0, 2)));
        this.socket.end();
        this._emitClose();
        break;
      }
      case OPCODES.TEXT:
      case OPCODES.BINARY: {
        if (this.fragmentOpcode !== null) return this._fail(1002);
        if (fin) return this._deliver(opcode, payload);
        this.fragmentOpcode = opcode;
        this.fragments = [payload];
        this.fragmentBytes = payload.length;
        break;
      }
      case OPCODES.CONTINUATION: {
        if (this.fragmentOpcode === null) return this._fail(1002);
        this.fragments.push(payload);
        this.fragmentBytes += payload.length;
        if (this.fragmentBytes > this.maxPayload) return this._fail(1009);
        if (fin) {
          const full = Buffer.concat(this.fragments);
          const op = this.fragmentOpcode;
          this.fragments = [];
          this.fragmentOpcode = null;
          this.fragmentBytes = 0;
          this._deliver(op, full);
        }
        break;
      }
      default:
        this._fail(1002);
    }
  }

  _deliver(opcode, payload) {
    if (opcode !== OPCODES.TEXT) return this._fail(1003); // protocolo é JSON em texto
    try {
      this.onMessage(this, payload.toString('utf8'));
    } catch {
      this._fail(1011);
    }
  }

  _raw(buf) {
    if (!this.open || this.socket.destroyed) return false;
    try { return this.socket.write(buf); } catch { return false; }
  }

  sendJson(obj) {
    return this._raw(encodeFrame(OPCODES.TEXT, JSON.stringify(obj)));
  }

  ping() {
    return this._raw(encodeFrame(OPCODES.PING, Buffer.from(String(Date.now()))));
  }

  close(code = 1000) {
    if (!this.open) return;
    const payload = Buffer.alloc(2);
    payload.writeUInt16BE(code, 0);
    this._raw(encodeFrame(OPCODES.CLOSE, payload));
    this.socket.end();
    this._emitClose();
  }
}

module.exports = { acceptKey, encodeFrame, parseFrames, WsConnection, OPCODES };
