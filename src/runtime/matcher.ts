/**
 * Bounded streaming literal matcher.
 *
 * Matching rules:
 *  - case-sensitive literal substrings, never RegExp;
 *  - stdout and stderr are matched independently;
 *  - a streaming TextDecoder keeps multi-byte codepoints split across chunks;
 *  - one-shot by default (once per literal per stream);
 *  - repeat mode is cooldown-throttled and counts suppressed occurrences;
 *  - unrelated output can never re-report an old one-shot match;
 *  - memory is bounded (no line accumulation, no reads of the growing raw log
 *    and no per-call buffering of a whole chunk), so a 5 MiB single line cannot
 *    grow matcher memory;
 *  - excerpts are bounded and sanitized; the logs stay authoritative.
 *
 * Streaming rule: a match is reported in the feed() call that delivers its last
 * character. Every incoming chunk is scanned in bounded pieces and each literal
 * keeps its own cursors, so a short literal is never delayed by a longer one and
 * a marker is never dropped by the excerpt window sliding past it.
 *
 * Per stream we keep:
 *  - one rolling excerpt window (bounded characters) used only to build the
 *    matched excerpt, so a match is reported even when a huge chunk pushed its
 *    text out of a fixed-size scan buffer;
 *  - per literal, a tail of at most `len - 1` characters plus the global offset
 *    where the next non-overlapping match may start.
 *
 * A literal of length L can only hide an unreported match inside its last L-1
 * scanned characters, so keeping `len - 1` characters of overlap is exact,
 * independent of the size of the incoming chunk.
 */
import type { Stream } from './types.ts';
import { sanitizeForDisplay } from './text.ts';
import { MAX_LITERAL_BYTES, MAX_PATTERNS } from './files.ts';

/** Decoded characters scanned per inner step; bounds work per feed() call. */
const PIECE_CHARS = 4096;
/** Minimum retained decoded context used to build bounded excerpts. */
const CONTEXT_MIN_CHARS = 8192;
const EXCERPT_CHARS = 200;

export interface MatchReport {
  stream: Stream;
  pattern: string;
  excerpt: string;
  excerptTruncated: boolean;
  /** Character offset in the decoded stream (diagnostic only). */
  offset: number;
  /** Repeat-mode occurrences suppressed since the previous report. */
  suppressedCount: number;
}

interface PatternState {
  text: string;
  lastReportAt: number | null;
  suppressedSinceReport: number;
}

interface PatternStreamState {
  /** Trailing characters that may start a match completed by later output. */
  tail: string;
  /** Global offset where the next non-overlapping match may begin. */
  nextStart: number;
  /** One-shot literal already reported on this stream. */
  done: boolean;
}

interface StreamState {
  decoder: TextDecoder;
  /** Rolling excerpt context; `base` is the global offset of `window[0]`. */
  window: string;
  base: number;
  /** Decoded characters already scanned. */
  total: number;
  patterns: PatternStreamState[];
}

export class BoundedMatcher {
  private readonly patterns: PatternState[];
  private readonly repeat: boolean;
  private readonly cooldownMs: number;
  private readonly now: () => number;
  private readonly windowSize: number;
  private readonly state = new Map<Stream, StreamState>();

  constructor(options: {
    patterns: string[];
    repeat?: boolean;
    cooldownMs?: number;
    now?: () => number;
  }) {
    this.repeat = options.repeat ?? false;
    this.cooldownMs = options.cooldownMs ?? 10_000;
    this.now = options.now ?? (() => Date.now());
    this.patterns = options.patterns.map((text) => ({
      text,
      lastReportAt: null,
      suppressedSinceReport: 0,
    }));
    const maxLen = Math.max(1, ...this.patterns.map((p) => p.text.length));
    // Room for one full piece plus excerpt context before/after a match and the
    // longest literal, so a reported match is always inside the window.
    this.windowSize = Math.max(CONTEXT_MIN_CHARS, PIECE_CHARS + 2 * EXCERPT_CHARS + maxLen + 8);
  }

  static validate(
    patterns: unknown,
    options: { maxItems?: number; maxLiteralBytes?: number } = {},
  ): { ok: true } | { ok: false; reason: string } {
    const maxItems = options.maxItems ?? MAX_PATTERNS;
    const maxLiteralBytes = options.maxLiteralBytes ?? MAX_LITERAL_BYTES;
    if (!Array.isArray(patterns)) return { ok: false, reason: 'patterns must be an array' };
    if (patterns.length > maxItems) return { ok: false, reason: `at most ${maxItems} patterns` };
    for (const p of patterns) {
      if (typeof p !== 'string') return { ok: false, reason: 'pattern must be a string' };
      if (p.length === 0) return { ok: false, reason: 'empty pattern' };
      if (Buffer.byteLength(p, 'utf8') > maxLiteralBytes) {
        return { ok: false, reason: `pattern longer than ${maxLiteralBytes} UTF-8 bytes` };
      }
    }
    return { ok: true };
  }

  private stream(stream: Stream): StreamState {
    let s = this.state.get(stream);
    if (!s) {
      s = {
        decoder: new TextDecoder('utf-8', { fatal: false }),
        window: '',
        base: 0,
        total: 0,
        patterns: this.patterns.map(() => ({ tail: '', nextStart: 0, done: false })),
      };
      this.state.set(stream, s);
    }
    return s;
  }

  feed(stream: Stream, chunk: Uint8Array): MatchReport[] {
    const s = this.stream(stream);
    const text = s.decoder.decode(chunk, { stream: true });
    return this.absorb(stream, s, text);
  }

  /** Flush the decoder tail; every complete match was already reported. */
  end(stream: Stream): MatchReport[] {
    const s = this.stream(stream);
    const text = s.decoder.decode();
    return this.absorb(stream, s, text);
  }

  private absorb(stream: Stream, s: StreamState, text: string): MatchReport[] {
    const reports: MatchReport[] = [];
    let offset = 0;
    while (offset < text.length) {
      let end = Math.min(text.length, offset + PIECE_CHARS);
      if (end < text.length) {
        // Never split a surrogate pair; the decoder already kept UTF-8 whole.
        const code = text.charCodeAt(end - 1);
        if (code >= 0xd800 && code <= 0xdbff) end -= 1;
      }
      if (end <= offset) end = Math.min(text.length, offset + 1);
      const piece = text.slice(offset, end);
      const pieceStart = s.total;
      s.total = pieceStart + piece.length;
      this.appendWindow(s, piece);
      for (let i = 0; i < this.patterns.length; i += 1) {
        this.scanPattern(stream, s, i, piece, pieceStart, reports);
      }
      offset = end;
    }
    return reports;
  }

  /** Append to the bounded excerpt context, dropping only from the front. */
  private appendWindow(s: StreamState, piece: string): void {
    s.window += piece;
    const overflow = s.window.length - this.windowSize;
    if (overflow > 0) {
      s.window = s.window.slice(overflow);
      s.base += overflow;
    }
  }

  private scanPattern(
    stream: Stream,
    s: StreamState,
    index: number,
    piece: string,
    pieceStart: number,
    out: MatchReport[],
  ): void {
    const p = this.patterns[index]!;
    const ps = s.patterns[index]!;
    if (!this.repeat && ps.done) return;
    const len = p.text.length;
    // Defensive: an empty literal is rejected by validate()/start(); if one is
    // constructed directly it must still advance instead of looping forever.
    const step = Math.max(1, len);
    const buf = ps.tail.length > 0 ? ps.tail + piece : piece;
    const bufStart = pieceStart - ps.tail.length;
    let from = ps.nextStart - bufStart;
    if (from < 0) from = 0;
    while (from <= buf.length - len) {
      const idx = buf.indexOf(p.text, from);
      if (idx === -1) break;
      const startGlobal = bufStart + idx;
      const cooling =
        this.repeat && p.lastReportAt !== null && this.now() - p.lastReportAt < this.cooldownMs;
      if (cooling) {
        p.suppressedSinceReport += 1;
      } else {
        const report = this.report(stream, s, p, startGlobal);
        report.suppressedCount = p.suppressedSinceReport;
        p.suppressedSinceReport = 0;
        p.lastReportAt = this.now();
        out.push(report);
        if (!this.repeat) {
          // One-shot per literal per stream: no tail is needed any more.
          ps.done = true;
          break;
        }
      }
      // Non-overlapping scan: "aa" in "aaaa" yields two matches (documented).
      ps.nextStart = startGlobal + step;
      from = idx + step;
    }
    if (ps.done) return;
    const keep = Math.min(len > 0 ? len - 1 : 0, buf.length);
    ps.tail = keep > 0 ? buf.slice(buf.length - keep) : '';
  }

  private report(
    stream: Stream,
    s: StreamState,
    p: PatternState,
    startGlobal: number,
  ): MatchReport {
    const localIndex = Math.max(0, startGlobal - s.base);
    const newlineBefore = s.window.lastIndexOf('\n', localIndex - 1);
    const lineStartLocal = newlineBefore + 1;
    const newlineAfter = s.window.indexOf('\n', localIndex + p.text.length);
    const lineEndLocal = newlineAfter === -1 ? s.window.length : newlineAfter;
    const fromLocal = Math.max(lineStartLocal, localIndex - EXCERPT_CHARS);
    const toLocal = Math.min(lineEndLocal, localIndex + p.text.length + EXCERPT_CHARS);
    const lineStartKnown = newlineBefore !== -1 || s.base === 0;
    const lineEndKnown = newlineAfter !== -1;
    const raw = s.window.slice(fromLocal, toLocal);
    return {
      stream,
      pattern: p.text,
      excerpt: sanitizeForDisplay(raw),
      excerptTruncated: fromLocal > lineStartLocal || toLocal < lineEndLocal || !lineStartKnown || !lineEndKnown,
      offset: startGlobal,
      suppressedCount: 0,
    };
  }
}
