const BREAK_AFTER = 5 * 60 * 1000;
const MAX_SAMPLES = 2000;
// Re-requested on every older page, so a poll counted slightly early cannot leave a hole
const PAGE_OVERLAP = 5;

// A bitrate of 0 means the probe had no reading
export const toSample = ({ timestamp, videoBitrate, audioBitrate }, live = false) => ({
    t: new Date(timestamp).getTime(),
    video: videoBitrate || null,
    audio: audioBitrate || null,
    live,
});

// Each poll stores a row and, once its probe ends, emits a signal. Rows of one stream are at least 7s apart,
// so a signal up to 5s after a row or 2s before it belongs to that row and can never reach the next one.
const samePoll = (a, b) => {
    const apart = b.t - a.t;
    return apart === 0 || (a.live !== b.live && apart < (b.live ? 5000 : 2000));
};

export function mergeSamples(held, incoming) {
    const merged = [];
    for (const sample of [...held, ...incoming].sort((a, b) => a.t - b.t)) {
        const last = merged.at(-1);
        if (!last || !samePoll(last, sample)) merged.push(sample);
        // The row is written before the probe ends and repeats the previous reading, so the signal wins
        else if (sample.live) merged[merged.length - 1] = sample;
    }
    return merged;
}

// offset: how many of the newest stored rows are already covered. hasMore: null until the first page arrives.
export const emptyHistory = { samples: [], offset: 0, hasMore: null };

export const olderSkip = ({ offset }) => Math.max(0, offset - PAGE_OVERLAP);

export function addPage(history, { data, hasMore }, skip) {
    const samples = mergeSamples(history.samples, data.map((row) => toSample(row)));
    const added = samples.length - history.samples.length;
    const covered = skip + data.length;
    if (skip === 0) {
        // The newest page is requested again after a reconnect. If it does not reach what is held,
        // paging restarts from it so that the next pages fill the hole.
        const joins = history.hasMore !== null && added < data.length - PAGE_OVERLAP;
        if (!joins) return { samples, offset: covered, hasMore };
        // Not offset + added: a signal too late to match its row would count twice and skip older rows
        return { samples, offset: Math.max(history.offset, covered), hasMore: history.hasMore };
    }
    return { samples, offset: Math.max(history.offset + added, covered), hasMore };
}

export function addLive(history, signal, trim) {
    const samples = mergeSamples(history.samples, [toSample(signal, true)]);
    const dropped = trim ? Math.max(0, samples.length - MAX_SAMPLES) : 0;
    return {
        samples: samples.slice(dropped),
        offset: history.offset + samples.length - history.samples.length - dropped,
        hasMore: dropped > 0 || history.hasMore,
    };
}

// Chart rows: samples plus an empty row wherever the monitor was not recording
export function toRows(samples) {
    const rows = [];
    samples.forEach((sample, k) => {
        const previous = samples[k - 1];
        if (previous && sample.t - previous.t > BREAK_AFTER) {
            rows.push({ i: rows.length, t: previous.t + 1, video: null, audio: null, gap: true });
        }
        rows.push({ i: rows.length, ...sample });
    });
    return rows;
}

// Row indexes to label, at least `spacing` rows apart. Showing where recording resumes or the day changes
// takes priority over the regular cadence. `dated` marks the labels that need their date.
export function timeTicks(rows, spacing) {
    const ticks = [];
    let previousDay;
    for (const { i, t, gap } of rows) {
        if (gap) continue;
        const day = new Date(t).toDateString();
        const landmark = i === 0 || rows[i - 1].gap || day !== previousDay;
        previousDay = day;
        if (i > 0 && rows.length - 1 - i < spacing) break;

        const last = ticks.at(-1);
        const tick = { i, t, day, landmark };
        if (!last || i - last.i >= spacing) ticks.push(tick);
        else if (landmark && !last.landmark) ticks[ticks.length - 1] = tick;
    }
    return ticks.map(({ i, t, day }, k) => ({ i, t, dated: day !== ticks[k - 1]?.day }));
}

// Round values from 0 to just above max, in at most `count` steps
export function valueTicks(max, count) {
    if (!max) return [0, 1];
    const power = 10 ** Math.floor(Math.log10(max / count));
    const step = [1, 2, 2.5, 5, 10].find((m) => m * power * count >= max) * power;
    return Array.from({ length: Math.ceil(max / step) + 1 }, (_, k) => k * step);
}

// null when there are no readings
export function summarize(samples, key) {
    let summary = null;
    for (const { [key]: value } of samples) {
        if (value === null) continue;
        summary = {
            latest: value,
            min: Math.min(value, summary?.min ?? value),
            max: Math.max(value, summary?.max ?? value),
        };
    }
    return summary;
}
