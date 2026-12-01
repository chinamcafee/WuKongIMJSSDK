import BigNumber from "bignumber.js";

export default class Encoder {
  w: number[] = new Array();
  private readonly d32 = new BigNumber(2).pow(32);
  private readonly maxUint64 = new BigNumber(2).pow(64).minus(1);

  writeByte(b: number) {
    this.w.push(b);
  }
  writeBytes(b: number[]) {
    this.w.push(...b);
  }
  /* tslint:disable */
  writeInt64(b: BigNumber) {
    this.writeUint64(b);
  }

  writeUint64(b: BigNumber) {
    if (!b.isFinite() || !b.isInteger() || b.isNegative() || b.isGreaterThan(this.maxUint64)) {
      throw new RangeError(`WKProto uint64 out of range: ${b.toString(10)}`);
    }
    const b1 = b.dividedToIntegerBy(this.d32).toNumber();
    const b2 = b.mod(this.d32).toNumber();
    this.w.push((b1 >> 24) & 0xff);
    this.w.push((b1 >> 16) & 0xff);
    this.w.push((b1 >> 8) & 0xff);
    this.w.push(b1 & 0xff);

    this.w.push((b2 >> 24) & 0xff);
    this.w.push((b2 >> 16) & 0xff);
    this.w.push((b2 >> 8) & 0xff);
    this.w.push(b2 & 0xff);
  }

  writeInt32(b: number) {
    if (!Number.isInteger(b) || b < 0 || b > 0xffffffff) {
      throw new RangeError(`WKProto uint32 out of range: ${b}`);
    }
    this.w.push(b >> 24);
    this.w.push(b >> 16);
    this.w.push(b >> 8);
    this.w.push(b & 0xff);
  }

  writeUint8(b: number) {
    if (!Number.isInteger(b) || b < 0 || b > 0xff) {
      throw new RangeError(`WKProto uint8 out of range: ${b}`);
    }
    this.w.push(b);
  }

  writeInt16(b: number) {
    if (!Number.isInteger(b) || b < 0 || b > 0xffff) {
      throw new RangeError(`WKProto uint16 out of range: ${b}`);
    }
    this.w.push(b >> 8);
    this.w.push(b & 0xff);
  }
  writeString(s: string) {
    if (s && s.length>0) {
      let strArray = this.stringToUint(s);
      if (strArray.length > 0xffff) {
        throw new RangeError(`WKProto string exceeds uint16 length: ${strArray.length}`);
      }
      this.writeInt16(strArray.length);
      this.w.push(...strArray);
    } else {
      this.writeInt16(0x00);
    }
  }

  stringToUint(str: string) {
    let string = unescape(encodeURIComponent(str));
    let charList = string.split('');
    let uintArray = new Array();
    for (let i = 0; i < charList.length; i++) {
      uintArray.push(charList[i].charCodeAt(0));
    }
    return uintArray;
  }

  toUint8Array() {
    return new Uint8Array(this.w);
  }
}
