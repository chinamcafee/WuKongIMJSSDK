'use strict';
// Link-U fork contracts: exact uint64 sequences, WKProto v6 strictness,
// single-connection transport, bounded reconnect and durable SENDACK ordering.
const assert = require('node:assert/strict');
const test = require('node:test');
const BigNumber = require('bignumber.js');
const { Md5 } = require('md5-typescript');
const sdk = require('../lib/wukongimjssdk.cjs.js');

const DEVICE_ID = 'wk1_' + 'a'.repeat(40);

function fakeSdk(overrides = {}) {
  const config = {
    uid: 'alice',
    token: 'token',
    deviceID: DEVICE_ID,
    addr: 'ws://test.invalid',
    protoVersion: 6,
    deviceFlag: 1,
    provider: {},
    authorityGuard: () => undefined,
    ...overrides,
  };
  return {
    config,
    securityManager: new sdk.SecurityManager(),
    connectManager: { sendPacket() {} },
    taskManager: undefined,
  };
}

test('message sequences stay canonical uint64 strings', () => {
  const values = ['4294967296', '9007199254740992', '18446744073709551615'];
  for (const value of values) {
    assert.equal(sdk.normalizeMessageSeq(value), value);
  }
  assert.equal(sdk.compareMessageSeq(values[0], values[1]), -1);
  assert.equal(sdk.maxMessageSeq([values[1], values[0], values[2]]), values[2]);
  assert.equal(sdk.incrementMessageSeq('9007199254740992'), '9007199254740993');
  assert.throws(() => sdk.normalizeMessageSeq('01'), /canonical uint64/);
  assert.throws(() => sdk.normalizeMessageSeq('18446744073709551616'), /exceeds uint64/);
  assert.throws(() => sdk.incrementMessageSeq(values[2]), /beyond uint64/);
});

test('lossless JSON keeps uint64 sequences exact in both directions', () => {
  const parsed = sdk.parseLosslessJSON('{"message_seq":18446744073709551615,"nested":{"value":42}}');
  assert.equal(parsed.message_seq, '18446744073709551615');
  assert.equal(parsed.nested.value, 42);
  assert.equal(
    sdk.stringifyLosslessJSON({ start_message_seq: '9007199254740992', end_message_seq: '0' }),
    '{"start_message_seq":9007199254740992,"end_message_seq":0}',
  );
});

test('reconnect policy bounds attempts and reports exhaustion', () => {
  const policy = new sdk.ReconnectPolicy(2);
  assert.deepEqual(policy.snapshot(), { status: 'idle', attempt: 0, maxAttempts: 2 });
  assert.deepEqual(policy.beginAttempt(), { status: 'retrying', attempt: 1, maxAttempts: 2 });
  assert.deepEqual(policy.beginAttempt(), { status: 'retrying', attempt: 2, maxAttempts: 2 });
  assert.deepEqual(policy.beginAttempt(), { status: 'exhausted', attempt: 2, maxAttempts: 2 });
  assert.deepEqual(policy.reset(), { status: 'idle', attempt: 0, maxAttempts: 2 });
  assert.throws(() => new sdk.ReconnectPolicy(0));
});

test('WKProto v6 rejects a CONNACK that declares another version', () => {
  const body = new sdk.Encoder();
  body.writeByte(5);
  body.writeUint64(new BigNumber(0));
  body.writeByte(1);
  body.writeString('server-key');
  body.writeString('0123456789abcdef');
  body.writeUint64(new BigNumber(7));
  const bytes = Uint8Array.from([(sdk.PacketType.CONNACK << 4) | 1, body.toUint8Array().length, ...body.toUint8Array()]);
  const proto = new sdk.Proto(new sdk.SecurityManager());
  assert.throws(() => proto.decode(bytes), /expected 6, got 5/);
});

test('ConnectManager keeps one live socket and ignores stale resolutions', () => {
  const originalWebSocket = globalThis.WebSocket;
  class Socket {
    static all = [];
    binaryType = '';
    closed = false;
    constructor(url) {
      this.url = url;
      Socket.all.push(this);
    }
    close() {
      this.closed = true;
    }
  }
  globalThis.WebSocket = Socket;
  const managers = [];
  const create = (provider = {}) => {
    const manager = new sdk.ConnectManager(fakeSdk({ provider }));
    managers.push(manager);
    return manager;
  };
  try {
    const manager = create();
    manager.connect();
    manager.status = sdk.ConnectStatus.Connected;
    const existing = manager.ws;
    manager.connect();
    assert.equal(manager.ws, existing, 'repeat connect keeps the live socket');
    assert.equal(Socket.all.length, 1);
    manager.destroy();

    const callbacks = [];
    const pending = create({ connectAddrCallback: (callback) => callbacks.push(callback) });
    pending.connect();
    pending.connect();
    assert.equal(callbacks.length, 1, 'address resolution is part of connecting');
    callbacks[0]('ws://one.invalid');
    const resolved = pending.ws;
    callbacks[0]('ws://duplicate.invalid');
    assert.equal(pending.ws, resolved, 'each provider callback is consumed once');
    pending.disconnect();
    callbacks[0]('ws://late.invalid');
    assert.equal(pending.ws, undefined, 'late resolution cannot resurrect a socket');

    pending.connect();
    const stale = callbacks[1];
    pending.onlyDisconnect();
    pending.connect();
    stale('ws://old-attempt.invalid');
    assert.equal(pending.ws, undefined, 'a stale resolution cannot replace a newer attempt');
    callbacks[2]('ws://current.invalid');
    assert.equal(pending.ws.addr, 'ws://current.invalid');
    pending.destroy();
    callbacks[2]('ws://after-destroy.invalid');
    assert.equal(pending.ws, undefined);
  } finally {
    for (const manager of managers) manager.destroy();
    globalThis.WebSocket = originalWebSocket;
  }
});

test('durable SENDACK persists before queue removal and listener dispatch', async () => {
  const sdkInstance = fakeSdk();
  const chat = new sdk.ChatManager(sdkInstance);
  const seen = [];
  const delivered = [];
  sdkInstance.config.persistReceivedSendack = async (receipt) => {
    assert.ok(Object.isFrozen(receipt), 'receipt is immutable while persisting');
    seen.push(receipt);
  };
  chat.addMessageStatusListener((ack) => {
    assert.equal(chat.sendingQueues.has(ack.clientSeq), false, 'queue removal follows persistence');
    delivered.push(ack);
  });
  chat.sendingQueues.set(1, { clientMsgNo: 'client-1' });
  const packet = Object.assign(new sdk.SendackPacket(), {
    clientSeq: 1,
    messageID: new BigNumber('9007199254740993'),
    messageSeq: '9007199254740994',
    reasonCode: 1,
  });
  await chat.onPacket(packet);
  assert.equal(seen.length, 1);
  assert.equal(seen[0].clientMsgNo, 'client-1');
  assert.equal(seen[0].messageSeq, '9007199254740994');
  assert.equal(delivered.length, 1);
  assert.equal(delivered[0].messageID.toString(), '9007199254740993');
  assert.equal(delivered[0].messageSeq, '9007199254740994');
});

test('a failed durable SENDACK keeps the wire packet and emits nothing', async () => {
  const sdkInstance = fakeSdk();
  const chat = new sdk.ChatManager(sdkInstance);
  const delivered = [];
  let fail = true;
  sdkInstance.config.persistReceivedSendack = async () => {
    if (fail) throw new Error('COMMIT_FAILED');
  };
  chat.addMessageStatusListener((ack) => delivered.push(ack));
  chat.sendingQueues.set(2, { clientMsgNo: 'client-2' });
  const packet = Object.assign(new sdk.SendackPacket(), {
    clientSeq: 2,
    messageID: new BigNumber('2'),
    messageSeq: '3',
    reasonCode: 1,
  });
  await assert.rejects(chat.onPacket(packet), /COMMIT_FAILED/);
  assert.equal(chat.sendingQueues.has(2), true, 'a failed commit keeps the sending entry');
  assert.equal(delivered.length, 0);

  fail = false;
  await chat.onPacket(packet);
  assert.equal(chat.sendingQueues.has(2), false);
  assert.equal(delivered.length, 1);
});

test('realtime RECV requires a durable receipt before decoding or dispatch', async () => {
  const sdkInstance = fakeSdk();
  const chat = new sdk.ChatManager(sdkInstance);
  const listeners = [];
  chat.addMessageListener((message) => listeners.push(message));

  // Build a wire-faithful RECV: the payload is AES ciphertext and the msgKey
  // covers the ciphertext, exactly as the gateway frames it.
  const security = sdkInstance.securityManager;
  security.aesKey = '0123456789abcdef';
  security.aesIV = 'fedcba9876543210';
  const plain = JSON.stringify({ type: 1, content: 'hi' });
  const cipher = security.encryption2(new Uint8Array(new sdk.Encoder().stringToUint(plain)));
  const payload = new Uint8Array([...cipher].map((char) => char.charCodeAt(0)));

  const recv = new sdk.RecvPacket();
  recv.messageID = '9';
  recv.messageSeq = '10';
  recv.clientMsgNo = 'client-10';
  recv.fromUID = 'bob';
  recv.channelID = 'peer';
  recv.channelType = sdk.ChannelTypePerson;
  recv.timestamp = 1;
  recv.setting = new sdk.Setting();
  recv.payload = payload;
  recv.msgKey = Md5.init(security.encryption(recv.veritifyString));

  // Without a durable handler the receiver must fail closed.
  await assert.rejects(chat.onPacket(recv), /Durable receive handler is not configured/);
  assert.equal(listeners.length, 0);

  const persisted = [];
  sdkInstance.config.persistReceivedMessage = async (message) => {
    assert.equal(listeners.length, 0, 'dispatch must follow the durable receipt');
    persisted.push(message.messageID);
  };
  sdkInstance.connectManager.sendPacket = () => undefined;
  await chat.onPacket(recv);
  assert.deepEqual(persisted, ['9']);
  assert.equal(listeners.length, 1, 'the durable receipt unlocks exactly one dispatch');

  // A tampered frame never reaches persistence or listeners.
  persisted.length = 0;
  listeners.length = 0;
  const tampered = Object.assign(new sdk.RecvPacket(), recv, { clientMsgNo: 'client-11' });
  await chat.onPacket(tampered);
  assert.equal(persisted.length, 0, 'an integrity failure never reaches persistence');
  assert.equal(listeners.length, 0);
});
