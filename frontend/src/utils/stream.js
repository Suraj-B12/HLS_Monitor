// The API HTML-escapes names on save (express-validator .escape()), React escapes again on render
const ENTITIES = { '&lt;': '<', '&gt;': '>', '&quot;': '"', '&#x27;': "'", '&#x2F;': '/', '&#x5C;': '\\', '&#96;': '`', '&amp;': '&' };
const decodeName = (name = '') => name.replace(/&(?:lt|gt|quot|amp|#x27|#x2F|#x5C|#96);/g, (m) => ENTITIES[m]);

// streamErrors can hold thousands of rows and the UI pages through /errors instead, so don't keep them in state
export function normalizeStream({ streamErrors, ...stream }) {
    return { ...stream, name: decodeName(stream.name) };
}

// The backend only leaves a stream "offline" until its first poll
export const isPending = (stream) => stream.status === 'offline' && !stream.health?.totalErrors;

export function healthScore(stream) {
    if (stream.status === 'error') return 60;
    if (stream.status === 'offline') return 50;
    const stalePenalty = stream.health?.isStale ? 15 : 0;
    const errorPenalty = Math.min((stream.health?.recentErrors || 0) * 3, 30);
    return 100 - stalePenalty - errorPenalty;
}

// 'idle' | 'fault' | 'warn' | 'ok'
export function tone(stream) {
    if (isPending(stream)) return 'idle';
    if (stream.status === 'error' || stream.status === 'offline') return 'fault';
    if (stream.status === 'stale' || healthScore(stream) < 80) return 'warn';
    return 'ok';
}

export function statusLabel(stream) {
    if (isPending(stream)) return 'Waiting';
    return { online: 'On air', stale: 'Stale', error: 'Fault', offline: 'Offline' }[stream.status] ?? stream.status;
}

// lastChecked only moves on a successful poll; -1 means there has never been one
export const lastGoodCheck = (stream) =>
    stream.lastChecked && (stream.health?.mediaSequence ?? -1) !== -1 ? new Date(stream.lastChecked) : null;

export const formatDateTime = (date) =>
    new Date(date).toLocaleString(undefined, { day: 'numeric', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit' });

export const formatMbps = (bps) => (bps ? (bps / 1e6).toFixed(2) : '–');
export const formatKbps = (bps) => (bps ? (bps / 1e3).toFixed(0) : '–');
export const formatCount = (n) => (n ?? 0).toLocaleString('en-US');

export const apiError = (err, fallback) => err.response?.data?.error || fallback;
