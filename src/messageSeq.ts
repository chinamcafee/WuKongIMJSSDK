import BigNumber from "bignumber.js";

export type MessageSeq = string;

export const MESSAGE_SEQ_ZERO: MessageSeq = "0";
export const MESSAGE_SEQ_MAX: MessageSeq = "18446744073709551615";

const UINT64_PATTERN = /^(0|[1-9]\d*)$/;
const UINT64_MAX = new BigNumber(MESSAGE_SEQ_MAX);

export function normalizeMessageSeq(value: unknown, field = "message_seq"): MessageSeq {
  let raw: string;
  if (BigNumber.isBigNumber(value)) {
    raw = value.toFixed(0);
  } else if (typeof value === "bigint") {
    raw = value.toString(10);
  } else if (typeof value === "string") {
    raw = value;
  } else if (typeof value === "number" && Number.isSafeInteger(value)) {
    raw = String(value);
  } else {
    throw new TypeError(`${field} must be an exact uint64 decimal value`);
  }

  if (!UINT64_PATTERN.test(raw)) {
    throw new TypeError(`${field} is not a canonical uint64 decimal string: ${raw}`);
  }
  const parsed = new BigNumber(raw);
  if (parsed.isGreaterThan(UINT64_MAX)) {
    throw new RangeError(`${field} exceeds uint64: ${raw}`);
  }
  return raw;
}

export function messageSeqToBigNumber(value: MessageSeq): BigNumber {
  return new BigNumber(normalizeMessageSeq(value));
}

export function compareMessageSeq(left: MessageSeq, right: MessageSeq): number {
  const a = normalizeMessageSeq(left);
  const b = normalizeMessageSeq(right);
  if (a.length !== b.length) return a.length < b.length ? -1 : 1;
  return a === b ? 0 : a < b ? -1 : 1;
}

export function incrementMessageSeq(value: MessageSeq): MessageSeq {
  const next = messageSeqToBigNumber(value).plus(1);
  if (next.isGreaterThan(UINT64_MAX)) {
    throw new RangeError(`message_seq cannot advance beyond uint64: ${value}`);
  }
  return next.toFixed(0);
}

export function maxMessageSeq(values: readonly MessageSeq[]): MessageSeq {
  return values.reduce(
    (current, value) => compareMessageSeq(value, current) > 0 ? value : current,
    MESSAGE_SEQ_ZERO,
  );
}

export function isPositiveMessageSeq(value: MessageSeq): boolean {
  return compareMessageSeq(value, MESSAGE_SEQ_ZERO) > 0;
}

export function messageSeqDistanceAsSafeNumber(high: MessageSeq, low: MessageSeq): number {
  if (compareMessageSeq(high, low) <= 0) return 0;
  const distance = messageSeqToBigNumber(high).minus(messageSeqToBigNumber(low));
  return distance.isGreaterThan(Number.MAX_SAFE_INTEGER)
    ? Number.MAX_SAFE_INTEGER
    : distance.toNumber();
}

/**
 * JSON.parse 会在 reviver 运行前丢失大整数精度。本解析器只把 JSON 数字 token 中
 * 超出安全整数范围的整数预先转换为字符串，其他 JSON 语义保持不变。
 */
export function parseLosslessJSON<T>(text: string): T {
  let output = "";
  let index = 0;
  let inString = false;
  let escaped = false;

  while (index < text.length) {
    const char = text[index];
    if (inString) {
      output += char;
      if (escaped) escaped = false;
      else if (char === "\\") escaped = true;
      else if (char === '"') inString = false;
      index += 1;
      continue;
    }
    if (char === '"') {
      inString = true;
      output += char;
      index += 1;
      continue;
    }
    if (char === "-" || (char >= "0" && char <= "9")) {
      const match = text.slice(index).match(/^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/);
      if (!match) throw new SyntaxError(`Invalid JSON number at offset ${index}`);
      const token = match[0];
      if (!token.includes(".") && !/[eE]/.test(token)) {
        const numeric = new BigNumber(token);
        if (numeric.abs().isGreaterThan(Number.MAX_SAFE_INTEGER)) {
          output += JSON.stringify(token);
          index += token.length;
          continue;
        }
      }
      output += token;
      index += token.length;
      continue;
    }
    output += char;
    index += 1;
  }
  return JSON.parse(output) as T;
}

const RAW_UINT64_PREFIX = "__WKPROTO_UINT64__";

export function stringifyLosslessJSON(value: unknown): string {
  const json = JSON.stringify(value, (key, candidate) => {
    if (typeof candidate === "string" && /(?:^|_)(?:message_)?seq$/.test(key)) {
      return `${RAW_UINT64_PREFIX}${normalizeMessageSeq(candidate, key)}`;
    }
    return candidate;
  });
  return json.replace(
    new RegExp(`"${RAW_UINT64_PREFIX}(0|[1-9]\\d*)"`, "g"),
    "$1",
  );
}
