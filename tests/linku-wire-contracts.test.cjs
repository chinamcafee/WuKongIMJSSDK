'use strict';
// WKProto v6 wire contract: uint64 sequences survive a full encode/decode
// round-trip, frames are length-checked, and unsupported types fail loudly.
const assert = require('node:assert/strict');
const test = require('node:test');
const BigNumber = require('bignumber.js');
const sdk = require('../lib/wukongimjssdk.cjs.js');

const U64_VALUES = [new BigNumber(2).pow(32), new BigNumber(2).pow(53), new BigNumber(2).pow(64).minus(1)];

function encodeRemainingLength(length) {
  const bytes = [];
  do {
    let digit = length % 128;
    length = Math.floor(length / 128);
    if (length > 0) digit |= 0x80;
    bytes.push(digit);
  } while (length > 0);
  return bytes;
}

function frame(type, body, flags = 0) {
  return Uint8Array.from([(type << 4) | flags, ...encodeRemainingLength(body.length), ...body]);
}

function connack(version = sdk.WKPROTO_VERSION) {
  const body = new sdk.Encoder();
  body.writeByte(version);
  body.writeUint64(new BigNumber(0));
  body.writeByte(1);
  body.writeString('server-key');
  body.writeString('0123456789abcdef');
  body.writeUint64(new BigNumber(7));
  return frame(sdk.PacketType.CONNACK, body.toUint8Array(), 1);
}

function negotiatedProto() {
  const proto = new sdk.Proto(new sdk.SecurityManager());
  const packet = proto.decode(connack());
  assert.ok(packet instanceof sdk.ConnackPacket);
  assert.equal(packet.serverVersion, sdk.WKPROTO_VERSION);
  return proto;
}

test('uint64 message sequences survive RECV, SENDACK and RECVACK framing', () => {
  for (const messageSeq of U64_VALUES) {
    const proto = negotiatedProto();

    const recv = new sdk.Encoder();
    recv.writeByte(0);
    recv.writeString('msg-key');
    recv.writeString('alice');
    recv.writeString('room');
    recv.writeByte(1);
    recv.writeInt32(0);
    recv.writeString('client-no');
    recv.writeUint64(new BigNumber(9));
    recv.writeUint64(messageSeq);
    recv.writeInt32(123);
    recv.writeBytes([1, 2, 3]);
    const recvPacket = proto.decode(frame(sdk.PacketType.RECV, recv.toUint8Array()));
    assert.ok(recvPacket instanceof sdk.RecvPacket);
    assert.equal(recvPacket.messageSeq, messageSeq.toFixed(0));
    assert.deepEqual(Array.from(recvPacket.payload), [1, 2, 3]);

    const sendack = new sdk.Encoder();
    sendack.writeUint64(new BigNumber(10));
    sendack.writeInt32(11);
    sendack.writeUint64(messageSeq);
    sendack.writeByte(1);
    sendack.writeString('client-no');
    const ackPacket = proto.decode(frame(sdk.PacketType.SENDACK, sendack.toUint8Array()));
    assert.ok(ackPacket instanceof sdk.SendackPacket);
    assert.equal(ackPacket.messageSeq, messageSeq.toFixed(0));
    assert.equal(ackPacket.clientMsgNo, 'client-no');

    const recvack = new sdk.RecvackPacket();
    recvack.messageID = '12';
    recvack.messageSeq = messageSeq.toFixed(0);
    const recvackBytes = proto.encode(recvack);
    const body = new sdk.Decoder(recvackBytes.slice(2));
    assert.equal(body.readUint64().toFixed(0), '12');
    assert.equal(body.readUint64().toFixed(0), messageSeq.toFixed(0));
    assert.equal(body.remaining, 0);
  }
});

test('framing, versions and ranges fail closed', () => {
  assert.throws(
    () => new sdk.Proto(new sdk.SecurityManager()).decode(connack(5)),
    /protocol mismatch: expected 6, got 5/,
  );
  assert.throws(
    () => new sdk.Proto(new sdk.SecurityManager()).decode(connack().slice(0, -1)),
    /frame length mismatch/,
  );

  const outOfRange = new sdk.Encoder();
  assert.throws(() => outOfRange.writeUint64(new BigNumber(-1)), /uint64 out of range/);
  assert.throws(
    () => outOfRange.writeUint64(new BigNumber(2).pow(64)),
    /uint64 out of range/,
  );
  assert.throws(
    () => new sdk.Decoder(Uint8Array.from([0, 0, 0, 1])).readUint64(),
    /truncated 64-bit integer/,
  );

  // EVENT(12) is carried by the fork; anything above it stays unregistered.
  assert.throws(
    () => negotiatedProto().decode(frame(13, Uint8Array.from([1]))),
    /unsupported inbound packet type: 13/,
  );

  const event = Object.assign(new sdk.EventPacket(), {
    id: 'evt-1',
    type: 'message.updated',
    timestamp: 1700000000,
    data: new Uint8Array([1, 2]),
  });
  const eventFrame = new sdk.Proto(new sdk.SecurityManager()).encode(event);
  const decodedEvent = negotiatedProto().decode(eventFrame);
  assert.ok(decodedEvent instanceof sdk.EventPacket);
  assert.equal(decodedEvent.id, 'evt-1');
  assert.equal(decodedEvent.type, 'message.updated');
  assert.equal(decodedEvent.timestamp, 1700000000);
  assert.deepEqual(Array.from(decodedEvent.data), [1, 2]);
});
