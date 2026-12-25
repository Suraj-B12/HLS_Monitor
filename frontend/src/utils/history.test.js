import test from 'node:test';
import assert from 'node:assert/strict';
import { addLive, addPage, emptyHistory, mergeSamples, olderSkip, summarize, timeTicks, toRows, toSample, valueTicks } from './history.js';

const T = new Date(2025, 5, 10, 12, 0, 0).getTime();
const raw = (t, videoBitrate = 4e6, audioBitrate = 128000) => ({ timestamp: t, videoBitrate, audioBitrate });
const row = (t, video) => toSample(raw(t, video));
const live = (t, video) => toSample(raw(t, video), true);
const times = (samples) => samples.map((s) => s.t - T);

test('toSample reads ISO dates and treats zero or missing bitrates as no reading', () => {
    assert.deepEqual(toSample({ timestamp: new Date(T).toISOString(), videoBitrate: 0 }), { t: T, video: null, audio: null, live: false });
});

test('a signal and the row of the same poll merge, whichever came first', () => {
    const signals = [live(T + 1500, 5e6), live(T + 7000 - 800, 6e6)];
    const rows = [row(T), row(T + 7000)];
    for (const merged of [mergeSamples(signals, rows), mergeSamples(rows, signals)]) {
        assert.deepEqual(times(merged), [1500, 6200]);
        assert.deepEqual(merged.map((s) => s.video), [5e6, 6e6]);
        assert.deepEqual(mergeSamples(merged, rows), merged);
    }
});

test('neighbouring polls stay separate even when a probe is slow', () => {
    assert.deepEqual(times(mergeSamples([live(T + 4900)], [row(T), row(T + 7000)])), [4900, 7000]);
    assert.equal(mergeSamples([live(T)], [live(T + 3000)]).length, 2);
    assert.equal(mergeSamples([row(T)], [row(T + 3000)]).length, 2);
});

test('overlapping pages are sorted and deduplicated', () => {
    const merged = mergeSamples([row(T + 14000), row(T + 21000)], [row(T), row(T + 7000), row(T + 14000)]);
    assert.deepEqual(times(merged), [0, 7000, 14000, 21000]);
});

test('the paging offset follows live samples and always advances', () => {
    let h = addLive(emptyHistory, raw(T + 71000), true);
    const page = { data: Array.from({ length: 10 }, (_, k) => raw(T + (k + 1) * 7000)), hasMore: true };
    h = addPage(h, page, 0);
    assert.deepEqual([h.samples.length, h.offset], [10, 10]);
    h = addLive(h, raw(T + 78000), true);
    assert.deepEqual([h.offset, olderSkip(h)], [11, 6]);
    // A page of rows that are all held already still moves on
    assert.equal(addPage(h, page, 6).offset, 16);
});

test('a refresh after a reconnect fills a short outage and restarts paging after a long one', () => {
    const polls = (from, to) => Array.from({ length: to - from }, (_, k) => raw(T + (from + k) * 7000));
    const held = addPage(emptyHistory, { data: polls(0, 300), hasMore: false }, 0);
    const short = addPage(held, { data: polls(50, 350), hasMore: true }, 0);
    assert.deepEqual([short.samples.length, short.hasMore], [350, false]);
    // The offset may undercount, which only repeats rows, but must never pass what is held
    assert.ok(short.offset <= 350);
    const older = addPage(short, { data: polls(-245, 55), hasMore: false }, olderSkip(short));
    assert.deepEqual(times(older.samples), times(polls(-245, 350).map((r) => toSample(r))));

    const long = addPage(held, { data: polls(500, 800), hasMore: true }, 0);
    assert.deepEqual([long.samples.length, long.offset, long.hasMore], [600, 300, true]);
    const filled = addPage(long, { data: polls(205, 505), hasMore: true }, olderSkip(long));
    assert.equal(filled.samples.length, 800);
});

test('live samples only push out old ones when asked to', () => {
    const data = Array.from({ length: 2000 }, (_, k) => raw(T + k * 7000));
    const h = addPage(emptyHistory, { data, hasMore: false }, 0);
    const next = raw(T + 2000 * 7000);
    assert.equal(addLive(h, next, false).samples.length, 2001);
    const trimmed = addLive(h, next, true);
    assert.deepEqual([trimmed.samples.length, trimmed.offset, trimmed.hasMore], [2000, 2000, true]);
    assert.equal(trimmed.samples[0].t, T + 7000);
});

test('the line breaks only after more than 5 minutes', () => {
    const rows = toRows([row(T), row(T + 300000), row(T + 600001)]);
    assert.deepEqual(rows.map((r) => Boolean(r.gap)), [false, false, true, false]);
    assert.deepEqual(rows.map((r) => r.i), [0, 1, 2, 3]);
    assert.equal(rows[2].video, null);
});

test('labels carry the date at the first tick and when the day changes', () => {
    const midnight = new Date(2025, 5, 11).getTime();
    const rows = toRows(Array.from({ length: 60 }, (_, k) => row(midnight + (k - 25) * 7000)));
    const ticks = timeTicks(rows, 10);
    assert.deepEqual(ticks.map((t) => t.i), [0, 10, 25, 35, 45]);
    assert.deepEqual(ticks.map((t) => t.dated), [true, false, true, false, false]);
});

test('a day change too close to another landmark dates the next label instead', () => {
    const day = 24 * 3600 * 1000;
    const rows = toRows([0, 1, 2].map((k) => row(T + k * 7000)).concat(Array.from({ length: 30 }, (_, k) => row(T + 365 * day + k * 7000))));
    const ticks = timeTicks(rows, 10);
    assert.deepEqual(ticks.map((t) => t.i), [0, 10, 20]);
    assert.deepEqual(ticks.map((t) => t.dated), [true, true, false]);
    assert.deepEqual(timeTicks(toRows([row(T)]), 10), [{ i: 0, t: T, dated: true }]);
});

test('value ticks are round and cover the maximum', () => {
    assert.deepEqual(valueTicks(4.3e6, 4), [0, 2e6, 4e6, 6e6]);
    assert.deepEqual(valueTicks(128000, 2), [0, 100000, 200000]);
    assert.deepEqual(valueTicks(null, 4), [0, 1]);
});

test('summarize skips missing readings', () => {
    assert.deepEqual(summarize([row(T, 3e6), row(T, 5e6), row(T, 4e6), row(T, 0)], 'video'), { latest: 4e6, min: 3e6, max: 5e6 });
    assert.equal(summarize([row(T, 0)], 'video'), null);
});

test('a refresh whose signals were too late to match their rows does not skip older rows', () => {
    const start = Date.UTC(2026, 0, 1);
    const at = (k) => start + k * 10_000;
    const row = (k) => ({ timestamp: at(k), videoBitrate: 1e6, audioBitrate: 1e5 });
    let history = addPage(emptyHistory, { data: Array.from({ length: 300 }, (_, k) => row(k)), hasMore: true }, 0);
    for (let k = 300; k < 400; k++) history = addLive(history, { timestamp: at(k) + 6000, videoBitrate: 1e6, audioBitrate: 1e5 }, false);
    history = addPage(history, { data: Array.from({ length: 300 }, (_, k) => row(k + 100)), hasMore: true }, 0);
    // 400 rows are stored so far and all are covered; a larger offset would jump past unseen ones
    assert.ok(olderSkip(history) <= 400, `skip ${olderSkip(history)}`);
});
