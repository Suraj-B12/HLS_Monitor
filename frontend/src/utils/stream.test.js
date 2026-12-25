import test from 'node:test';
import assert from 'node:assert/strict';
import { normalizeStream, healthScore, tone, isPending, lastGoodCheck } from './stream.js';

test('normalizeStream decodes the escaped name once and drops the error log', () => {
    const s = normalizeStream({ name: 'A &amp; B &lt;1&gt; &amp;lt;', streamErrors: [1] });
    assert.equal(s.name, 'A & B <1> &lt;');
    assert.ok(!('streamErrors' in s));
});

test('healthScore matches the previous scoring', () => {
    assert.equal(healthScore({ status: 'online' }), 100);
    assert.equal(healthScore({ status: 'error', health: { recentErrors: 9 } }), 60);
    assert.equal(healthScore({ status: 'stale', health: { isStale: true, recentErrors: 2 } }), 79);
    assert.equal(healthScore({ status: 'online', health: { recentErrors: 50 } }), 70);
});

test('a stream that was just added is pending, not a fault', () => {
    const fresh = { status: 'offline', health: { totalErrors: 0, mediaSequence: -1 }, lastChecked: new Date() };
    assert.ok(isPending(fresh));
    assert.equal(tone(fresh), 'idle');
    assert.equal(lastGoodCheck(fresh), null);
    assert.equal(tone({ status: 'offline', health: { totalErrors: 3 } }), 'fault');
    assert.equal(tone({ status: 'stale' }), 'warn');
});
