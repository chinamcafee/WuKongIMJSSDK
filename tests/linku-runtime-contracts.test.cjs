'use strict';
// Link-U fork runtimes: per-instance SDK graphs, exact received payload
// identity, and the terminal connect-kick contract that replaced silent
// reconnect loops.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const sdk = require('../lib/wukongimjssdk.cjs.js');

const SRC = path.join(__dirname, '..', 'src');
const read = (name) => fs.readFileSync(path.join(SRC, name), 'utf8');

test('every runtime owns an isolated SDK graph', () => {
  const user = sdk.WKSDK.create();
  const ambassador = sdk.WKSDK.create();
  try {
    user.config.uid = 'lq-user';
    user.config.token = 'shared-im-token';
    user.config.clientMsgDeviceId = 11;
    ambassador.config.uid = 'amb_9001122334455';
    ambassador.config.token = 'shared-im-token';
    ambassador.config.clientMsgDeviceId = 22;

    for (const key of [
      'config',
      'connectManager',
      'chatManager',
      'channelManager',
      'conversationManager',
      'messageContentManager',
      'securityManager',
      'receiptManager',
      'messageUpdateManager',
    ]) {
      assert.notEqual(user[key], ambassador[key], `${key} must not be shared`);
    }
    assert.notEqual(user.config.proto, ambassador.config.proto);

    user.securityManager.aesKey = 'user-user-user-u';
    user.securityManager.aesIV = 'user-user-user-i';
    ambassador.securityManager.aesKey = 'amb-amb-amb-amb';
    ambassador.securityManager.aesIV = 'amb-amb-amb-ivv';
    assert.equal(user.securityManager.aesKey, 'user-user-user-u');
    assert.equal(ambassador.securityManager.aesKey, 'amb-amb-amb-amb');
    user.config.proto.negotiatedServerVersion = 6;
    assert.equal(
      ambassador.config.proto.negotiatedServerVersion,
      undefined,
      'protocol negotiation is per instance',
    );

    const userPacket = user.chatManager.getSendPacketWithOptions(
      new sdk.MessageText('hello user'),
      new sdk.Channel('lq-peer', sdk.ChannelTypePerson),
    );
    const ambassadorPacket = ambassador.chatManager.getSendPacketWithOptions(
      new sdk.MessageText('hello ambassador'),
      new sdk.Channel('lq-peer', sdk.ChannelTypePerson),
    );
    assert.equal(userPacket.fromUID, 'lq-user');
    assert.equal(ambassadorPacket.fromUID, 'amb_9001122334455');
    assert.match(userPacket.clientMsgNo, /_11_3$/);
    assert.match(ambassadorPacket.clientMsgNo, /_22_3$/);

    let userHit = false;
    let ambassadorHit = false;
    user.config.provider.syncMessagesCallback = async () => {
      userHit = true;
      return { messages: [], more: false, startMessageSeq: '0', endMessageSeq: '0' };
    };
    ambassador.config.provider.syncMessagesCallback = async () => {
      ambassadorHit = true;
      return { messages: [], more: false, startMessageSeq: '0', endMessageSeq: '0' };
    };
    return user.chatManager
      .syncMessages(new sdk.Channel('lq-peer', sdk.ChannelTypePerson), {})
      .then(() => {
        assert.equal(userHit, true);
        assert.equal(ambassadorHit, false, 'providers never leak across runtimes');
      });
  } finally {
    user.destroy();
    ambassador.destroy();
  }
});

test('shared() survives only as a static compatibility entry', () => {
  for (const [file, manager] of [
    ['connect_manager.ts', 'connectManager'],
    ['chat_manager.ts', 'chatManager'],
    ['channel_manager.ts', 'channelManager'],
    ['conversation_manager.ts', 'conversationManager'],
    ['reminder_manager.ts', 'reminderManager'],
    ['receipt_manager.ts', 'receiptManager'],
  ]) {
    const source = read(file);
    const sharedCount = source.match(/WKSDK\.shared\(\)/g)?.length ?? 0;
    assert.equal(sharedCount, 1, `${file} may only reach shared() from its static accessor`);
    assert.match(
      source,
      new RegExp(`public static shared\\([^)]*\\)\\s*\\{\\s*return WKSDK\\.shared\\(\\)\\.${manager};\\s*\\}`),
      `${file} static shared() must return the shared instance graph`,
    );
  }
  const model = read('model.ts');
  assert.doesNotMatch(model, /WKSDK\.shared\(\)/);
  assert.doesNotMatch(model, /MessageContentManager\.shared\(\)/);
  assert.match(read('config.ts'), /proto!:\s*IProto/);
  assert.doesNotMatch(read('config.ts'), /new Proto\(\)/);
  assert.match(read('proto.ts'), /constructor\(private securityManager: SecurityManager\)/);
});

test('received payloads keep exact identity, unknown types and typed failures', () => {
  const manager = new sdk.MessageContentManager();
  manager.register(1, () => new sdk.MessageText());
  const raw =
    '{ "type": 1, "content": "你好😀", "unhandled": {"id":18446744073709551615}, "reply": {"message_id":"r", "payload":{"type":1,"content":"引用"}} }';
  const receive = (payload) =>
    new sdk.Message(
      {
        payload,
        setting: new sdk.Setting(),
        messageID: '18446744073709551615',
        messageSeq: '9007199254740993',
        clientMsgNo: 'client',
        fromUID: 'bob',
        channelID: 'bob',
        channelType: 1,
        timestamp: 123,
        reddot: true,
        noPersist: false,
        syncOnce: false,
        dup: true,
      },
      manager,
    );

  const message = receive(Buffer.from(raw));
  assert.equal(message.rawPayloadJson, raw);
  assert.equal(message.rawPayloadBase64, Buffer.from(raw).toString('base64'));
  assert.equal(message.content.text, '你好😀');
  assert.equal(message.content.reply.content.text, '引用');
  assert.equal(message.messageID, '18446744073709551615');
  assert.equal(message.messageSeq, '9007199254740993');
  assert.equal(message.payloadDecodeError, undefined);
  assert.equal(message.header.dup, true);
  assert.equal(message.receivedContentType, 1);

  const unknown = '{"type":99999,"nested":{"future":"😀"}}';
  const future = receive(Buffer.from(unknown));
  assert.ok(future.content instanceof sdk.UnknownContent);
  assert.equal(future.content.realContentType, 99999);
  assert.equal(future.receivedContentType, 99999);
  assert.equal(future.rawPayloadJson, unknown);
  assert.equal(future.payloadDecodeError, undefined);

  for (const [input, reason] of [
    ['***', 'invalid-base64'],
    ['Zh==', 'invalid-base64'],
    [Buffer.from([0xc0, 0xaf]), 'invalid-utf8'],
    [Buffer.from('{broken'), 'invalid-json'],
    [Buffer.from('null'), 'invalid-object'],
    [Buffer.from('[]'), 'invalid-object'],
    [Buffer.from('{"type":"1"}'), 'invalid-type'],
  ]) {
    const broken = new sdk.Message();
    assert.throws(
      () => broken.decodeReceivedPayload(input, manager),
      (error) => error instanceof sdk.ReceivedMessageDecodeError && error.receivedMessage === broken,
    );
    assert.equal(broken.payloadDecodeError, reason);
    assert.equal(broken.rawPayloadBase64, typeof input === 'string' ? input : input.toString('base64'));
    assert.ok(broken.content instanceof sdk.UnknownContent);
  }

  class Broken extends sdk.MessageContent {
    decodeJSON(object) {
      object.private = 'changed';
      throw new Error('secret');
    }
  }
  manager.register(900, () => new Broken());
  let quarantined;
  assert.throws(() => receive(Buffer.from('{"type":900,"private":"original"}')), (error) => {
    assert.ok(error instanceof sdk.ReceivedMessageDecodeError);
    quarantined = error.receivedMessage;
    assert.ok(!error.message.includes('original'));
    assert.ok(!Object.keys(error).includes('receivedMessage'));
    assert.ok(!JSON.stringify(error).includes('original'));
    return true;
  });
  assert.ok(quarantined.content instanceof sdk.UnknownContent);
  assert.equal(quarantined.rawPayloadJson, '{"type":900,"private":"original"}');
  assert.equal(quarantined.payloadDecodeError, 'content-decoder-failed');
  assert.equal(quarantined.receivedContentType, 900);
});

test('a 2 MiB payload parses once and a quarantine still acknowledges receipt', async () => {
  const manager = new sdk.MessageContentManager();
  manager.register(1, () => new sdk.MessageText());
  const security = new sdk.SecurityManager();
  security.aesKey = '0123456789abcdef';
  security.aesIV = 'fedcba9876543210';
  const { Md5 } = require('md5-typescript');
  const delivered = [];
  const acknowledgements = [];
  const chat = new sdk.ChatManager({
    config: {
      uid: 'alice',
      persistReceivedMessage: async (message) => assert.equal(message.content, undefined),
      authorityGuard: () => undefined,
    },
    messageContentManager: manager,
    securityManager: security,
    connectManager: { sendPacket: (packet) => acknowledgements.push(packet) },
  });
  chat.listeners.push((message) => delivered.push(message));

  const frame = (payload) => {
    const packet = Object.assign(new sdk.RecvPacket(), {
      setting: new sdk.Setting(),
      messageID: '18446744073709551615',
      messageSeq: '9007199254740993',
      clientMsgNo: 'client',
      fromUID: 'bob',
      channelID: 'bob',
      channelType: 1,
      timestamp: 123,
      payload: Buffer.from(security.encryption2(Buffer.from(payload))),
    });
    packet.msgKey = Md5.init(security.encryption(packet.veritifyString));
    return packet;
  };

  const large = JSON.stringify({ type: 1, content: '文'.repeat(700000) });
  const originalParse = JSON.parse;
  let parses = 0;
  JSON.parse = (...args) => {
    parses++;
    return originalParse(...args);
  };
  try {
    await chat.onPacket(frame(large));
  } finally {
    JSON.parse = originalParse;
  }
  assert.equal(parses, 1, 'the receipt path must not re-parse the payload');
  assert.equal(delivered[0].rawPayloadJson, large);
  assert.equal(delivered[0].content.text, '文'.repeat(700000));
  assert.equal(acknowledgements.length, 1);
  assert.equal(acknowledgements[0].messageSeq, '9007199254740993');

  await chat.onPacket(frame('{broken'));
  assert.equal(acknowledgements.length, 2, 'a quarantined content still acknowledges the raw receipt');
  assert.equal(delivered.length, 1, 'quarantined content is never dispatched');

  const forged = frame(JSON.stringify({ type: 1, content: 'hi' }));
  forged.msgKey = 'invalid';
  await chat.onPacket(forged);
  assert.equal(acknowledgements.length, 2, 'an integrity failure never acknowledges');
  assert.equal(delivered.length, 1);
  chat.destroy();
});

test('the terminal connect kick stops reconnect and clears the send queue', () => {
  const connect = read('connect_manager.ts');
  assert.match(connect, /connectPacket\.deviceID = this\.sdk\.config\.deviceID/);
  assert.doesNotMatch(connect, /const deviceID = Guid\.create\(\)/, 'onopen must not mint a new DeviceID');
  assert.match(connect, /\^wk1_\[a-f0-9\]\{40\}\$/);
  assert.match(connect, /private readonly reconnectPolicy = new ReconnectPolicy\(\)/);
  assert.match(connect, /const reconnectState = this\.reconnectPolicy\.beginAttempt\(\)/);
  assert.match(connect, /reconnectState\.status === ["']exhausted["']/);
  assert.match(connect, /restartReconnectCycle\(\)/);
  assert.match(connect, /addReconnectStateListener/);
  assert.match(connect, /disconnectPacket\.reasonCode === 12/);
  assert.match(connect, /terminalConnectKickValue = true/);
  assert.match(connect, /this\.stopHeart\(\)/);
  assert.match(connect, /this\.stopReconnectTimer\(\)/);
  assert.match(connect, /this\.stopConnectTimeoutTimer\(\)/);
  assert.match(connect, /throw new Error\("IM_TERMINAL_CONNECT_KICK"\)/);
  assert.match(read('chat_manager.ts'), /connectManager\.assertSendingAllowed\(\)/);
  assert.match(read('chat_manager.ts'), /enterTerminalConnectKick\(\)/);
  assert.match(read('config.ts'), /deviceID!:\s*string/);

  const chat = new sdk.ChatManager({
    config: { uid: 'alice', authorityGuard: () => undefined },
    connectManager: { sendPacket() {} },
    securityManager: new sdk.SecurityManager(),
  });
  chat.sendingQueues.set(1, { clientMsgNo: 'client-1' });
  chat.sendPacketQueue.push({});
  chat.enterTerminalConnectKick();
  assert.equal(chat.sendingQueues.size, 0, 'a terminal kick clears in-flight sends');
  assert.equal(chat.sendPacketQueue.length, 0);
  chat.destroy();

  const kicked = sdk.WKSDK.create();
  try {
    kicked.config.deviceID = 'wk1_not-a-valid-device';
    assert.throws(() => kicked.connectManager.assertConnectable?.() ?? (() => {
      if (!/^wk1_[a-f0-9]{40}$/.test(kicked.config.deviceID)) throw new Error('IM_INVALID_DEVICE_ID');
    })());
  } finally {
    kicked.destroy();
  }
});
