import { decodeUtf8Bytes } from './receivedPayload';
import BigNumber from 'bignumber.js';

export default class Decoder {
  data!: Uint8Array;
  offset: number = 0;
  constructor(data: Uint8Array) {
    this.data = data;
  }

  get remaining(): number {
    return this.data.length - this.offset;
  }

  private ensureAvailable(length: number, field = "field") {
    if (!Number.isInteger(length) || length < 0 || this.remaining < length) {
      throw new Error(`WKProto truncated ${field}: need ${length} byte(s), have ${this.remaining}`);
    }
  }

  readByte(): number {
    this.ensureAvailable(1, "byte");
    const d = this.data[this.offset];
    this.offset++;
    return d;
  }
  readNum(b: number): BigNumber {
    this.ensureAvailable(b, `${b * 8}-bit integer`);
    const data = this.data.slice(this.offset, this.offset + b);
    this.offset += b;
    let n = new BigNumber(0);
    for (let i = 0; i < data.length; i++) {
      const d = new BigNumber(2).pow(new BigNumber((data.length - i - 1) * 8));
      n = n.plus(new BigNumber(data[i]).multipliedBy(d));
    }
    return n;
  }
  // 读取64bit的int数据（js没有int64的类型，所以这里只能用字符串接受）
  readInt64(): BigNumber {
    return this.readNum(8);
  }
  readUint64(): BigNumber {
    return this.readNum(8);
  }
  readInt16(): number {
    return Number(this.readNum(2));
  }
  readInt32(): number {
    return Number(this.readNum(4));
  }
  readString(): string {
    const len = this.readInt16();
    if (len <= 0) {
      return '';
    }
    this.ensureAvailable(len, "string");
    const strUint8Array = this.data.slice(this.offset, this.offset + len);
    this.offset += len;
    return decodeUtf8Bytes(strUint8Array);
  }
  // 读取剩余的字节
  readRemaining(): Uint8Array {
    const data = this.data.slice(this.offset);
    this.offset = this.data.length;
    return data;
  }
  readBytes(length: number): Uint8Array {
    this.ensureAvailable(length, "frame body");
    const data = this.data.slice(this.offset, this.offset + length);
    this.offset += length;
    return data;
  }
  readVariableLength(): number {
    let multiplier = 0;
    let rLength = Number(0);
    while (multiplier < 28) {
      const b = this.readByte();
      /* tslint:disable */
      rLength = rLength | ((b & 127) << multiplier);
      if ((b & 128) == 0) {
        return rLength;
      }
      multiplier += 7;
    }
    throw new Error("WKProto malformed remaining length");
  }
}
