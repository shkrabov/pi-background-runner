/**
 * Display/text helpers shared by previews and matched excerpts.
 *
 * Logs are untrusted data. Anything rendered to a terminal or a model message
 * goes through this filter: control sequences are removed, invalid UTF-8 is
 * replaced, and the result is bounded by the caller before it gets here.
 */
const OSC = /\u001b\][^\u0007]*(?:\u0007|\u001b\\)/g;
const CSI = /\u001b\[[0-?]*[ -/]*[@-~]/g;
const ESC_SINGLE = /\u001b[@-_]/g;
const C0 = /[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g;

export function sanitizeForDisplay(text: string): string {
  return text
    .replace(OSC, '')
    .replace(CSI, '')
    .replace(ESC_SINGLE, '')
    .replace(/\r\n/g, '\n')
    .replace(/\r/g, '\n')
    .replace(C0, '');
}

/** Decode raw log bytes for a bounded preview; never throws on bad UTF-8. */
export function decodePreview(buf: Uint8Array): string {
  return new TextDecoder('utf-8', { fatal: false }).decode(buf);
}

/**
 * Cut a byte buffer down to at most `maxBytes` from the end without starting in
 * the middle of a multi-byte UTF-8 sequence more than necessary. A leading
 * replacement character is cleaner than a silently broken codepoint.
 */
export function tailBytes(buf: Uint8Array, maxBytes: number): { bytes: Uint8Array; truncated: boolean } {
  if (buf.byteLength <= maxBytes) return { bytes: buf, truncated: false };
  let start = buf.byteLength - maxBytes;
  // Continue forward over UTF-8 continuation bytes (10xxxxxx).
  while (start < buf.byteLength && (buf[start]! & 0xc0) === 0x80) start += 1;
  return { bytes: buf.subarray(start), truncated: true };
}
