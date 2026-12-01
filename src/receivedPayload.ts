import { Buffer } from 'buffer';

export interface ReceivedPayload {
    /** Exact received bytes, including invalid UTF-8/JSON and unknown fields. */
    base64: string;
    /** Exact UTF-8 source, only when it is a valid JSON object. Never re-stringified. */
    json?: string;
    object?: Record<string, unknown>;
    error?: 'invalid-base64' | 'invalid-utf8' | 'invalid-json' | 'invalid-object';
}

export function decodeUtf8Bytes(input: Uint8Array): string {
    const bytes = Buffer.from(input);
    const source = bytes.toString('utf8');
    if (!Buffer.from(source, 'utf8').equals(bytes)) throw new TypeError('Invalid UTF-8 message bytes');
    return source;
}

/** Buffer decodes without expanding every byte into a JS function argument.
 * Round-trip validation rejects UTF-8 replacement; the original bytes survive.
 */
export function readReceivedPayload(input: Uint8Array | string): ReceivedPayload {
    if (typeof input === 'string' && (input.length % 4 !== 0
        || !/^[A-Za-z0-9+/]*={0,2}$/.test(input))) {
        return { base64: input, error: 'invalid-base64' };
    }
    const bytes = typeof input === 'string' ? Buffer.from(input, 'base64') : Buffer.from(input);
    const base64 = typeof input === 'string' ? input : bytes.toString('base64');
    if (typeof input === 'string' && bytes.toString('base64') !== input) return { base64, error: 'invalid-base64' };
    const source = bytes.toString('utf8');
    if (!Buffer.from(source, 'utf8').equals(bytes)) return { base64, error: 'invalid-utf8' };
    let object: unknown;
    try { object = JSON.parse(source); }
    catch { return { base64, error: 'invalid-json' }; }
    if (!object || typeof object !== 'object' || Array.isArray(object)) return { base64, error: 'invalid-object' };
    return { base64, json: source, object: object as Record<string, unknown> };
}
