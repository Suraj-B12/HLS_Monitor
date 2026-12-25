import React, { memo, useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import axios from 'axios';
import { Area, AreaChart, CartesianGrid, Tooltip, XAxis, YAxis } from 'recharts';
import { socket } from '../socket';
import { apiError, formatCount, formatDateTime, formatKbps, formatMbps } from '../utils/stream';
import { addLive, addPage, emptyHistory, olderSkip, summarize, timeTicks, toRows, valueTicks } from '../utils/history';

const PAGE = 300;
const SAMPLE_WIDTH = 6;
const LABEL_WIDTH = 96;
const VALUE_AXIS = 48;
const TIME_AXIS = 36;
const INSET = 8;
const TOOLTIP_WIDTH = 192;

const VIDEO = { key: 'video', title: 'Video', unit: 'Mbps', scale: 1e6, format: formatMbps, color: '#5fb4c6', height: 240, steps: 4 };
const AUDIO = { key: 'audio', title: 'Audio', unit: 'kbps', scale: 1e3, format: formatKbps, color: '#a1a1a6', height: 120, steps: 3 };

const TimeTick = ({ x, y, payload, labels }) => {
    const label = labels.find(({ i }) => i === payload.value);
    if (!label) return null;
    const date = new Date(label.t);
    return (
        <text x={x} y={y} className="fill-muted font-mono text-[11px]">
            <tspan x={x} dy={8}>{date.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' })}</tspan>
            {label.dated && (
                <tspan x={x} dy={16} className="fill-soft">
                    {date.toLocaleDateString(undefined, { day: 'numeric', month: 'short', year: 'numeric' })}
                </tspan>
            )}
        </text>
    );
};

const Readout = ({ active, payload, coordinate, scroller }) => {
    const row = payload?.[0]?.payload;
    if (!active || !coordinate || !row || row.gap) return null;
    // Recharts keeps the tooltip inside the full-width chart, not the part scrolled into view
    const { scrollLeft, clientWidth } = scroller.current;
    const fitsRight = coordinate.x + 12 + TOOLTIP_WIDTH <= scrollLeft + clientWidth - VALUE_AXIS;
    const left = fitsRight ? coordinate.x + 12 : Math.max(scrollLeft, coordinate.x - 12 - TOOLTIP_WIDTH);
    return (
        <div className="rounded-lg border border-line bg-card px-3 py-2 text-xs" style={{ width: TOOLTIP_WIDTH, transform: `translateX(${left}px)` }}>
            <p className="text-soft">{new Date(row.t).toLocaleString(undefined, { dateStyle: 'medium', timeStyle: 'medium' })}</p>
            {[VIDEO, AUDIO].map(({ key, title, unit, format, color }) => (
                <p key={key} className="mt-1 flex items-center gap-2">
                    <span className="h-0.5 w-3" style={{ backgroundColor: color }} />
                    <span className="font-mono tabular-nums text-ink">{row[key] === null ? 'No reading' : `${format(row[key])} ${unit}`}</span>
                    <span className="text-soft">{title}</span>
                </p>
            ))}
        </div>
    );
};

const Trace = memo(({ series, samples, rows, labels, plotWidth, viewWidth, scroller }) => {
    const { key, title, unit, scale, format, color, height, steps } = series;
    const summary = useMemo(() => summarize(samples, key), [samples, key]);
    const ticks = valueTicks(summary?.max, steps);
    const top = ticks.at(-1);
    // Only the lower chart is given labels, and it carries the shared time axis
    const footer = labels ? TIME_AXIS : INSET;

    return (
        <div>
            <div className="sticky left-0 flex flex-wrap items-baseline gap-x-4 gap-y-1 pb-2" style={{ width: viewWidth }}>
                <h3 className="font-medium">{title} <span className="text-xs font-normal text-muted">{unit}</span></h3>
                {summary ? (
                    <dl className="flex flex-wrap gap-x-4 text-xs text-soft">
                        {['latest', 'min', 'max'].map((name) => (
                            <div key={name} className="flex gap-1">
                                <dt className="capitalize">{name}</dt>
                                <dd className="font-mono tabular-nums text-ink">{format(summary[name])}</dd>
                            </div>
                        ))}
                    </dl>
                ) : <p className="text-xs text-soft">No readings</p>}
            </div>
            <div className="flex" aria-hidden="true">
                <AreaChart
                    width={plotWidth}
                    height={height + footer}
                    data={rows}
                    syncId="signal-history"
                    accessibilityLayer={false}
                    margin={{ top: INSET, right: INSET, bottom: labels ? 0 : INSET, left: INSET }}
                >
                    <CartesianGrid vertical={false} stroke="rgb(237 237 237 / 0.09)" />
                    <XAxis
                        dataKey="i"
                        type="number"
                        domain={[0, Math.max(1, rows.length - 1)]}
                        hide={!labels}
                        height={TIME_AXIS}
                        ticks={labels?.map(({ i }) => i)}
                        interval={0}
                        tick={labels && <TimeTick labels={labels} />}
                        tickLine={{ stroke: '#85858b' }}
                        axisLine={false}
                    />
                    <YAxis hide domain={[0, top]} ticks={ticks} interval={0} />
                    <Tooltip
                        content={labels ? () => null : <Readout scroller={scroller} />}
                        position={{ x: 0, y: INSET }}
                        filterNull={false}
                        isAnimationActive={false}
                        cursor={{ stroke: '#85858b', strokeWidth: 1 }}
                    />
                    {/* The round cap keeps a lone sample between two gaps visible */}
                    <Area
                        dataKey={key}
                        type="linear"
                        stroke={color}
                        strokeWidth={2}
                        strokeLinecap="round"
                        fill={color}
                        fillOpacity={0.1}
                        dot={false}
                        activeDot={{ r: 4, fill: color, stroke: '#19191b', strokeWidth: 2 }}
                        isAnimationActive={false}
                    />
                </AreaChart>
                <div className="sticky right-0 shrink-0 bg-card font-mono text-[11px] leading-4 tabular-nums text-muted" style={{ width: VALUE_AXIS }}>
                    {ticks.map((tick) => (
                        <span
                            key={tick}
                            className="absolute right-0 -translate-y-1/2"
                            style={{ top: INSET + (1 - tick / top) * (height - INSET) }}
                        >
                            {tick / scale}
                        </span>
                    ))}
                </div>
            </div>
        </div>
    );
});

const History = ({ streamId }) => {
    const [history, setHistory] = useState(emptyHistory);
    const [loading, setLoading] = useState(true);
    const [failure, setFailure] = useState(null);
    const [viewWidth, setViewWidth] = useState(0);
    const request = useRef(null);
    const body = useRef(null);
    const scroller = useRef(null);
    const following = useRef(true);
    const drawn = useRef(null);

    const load = useCallback(async (skip) => {
        if (request.current) return;
        const controller = new AbortController();
        request.current = controller;
        setLoading(true);
        setFailure(null);
        try {
            const res = await axios.get(`/api/streams/${streamId}/metrics`, { params: { limit: PAGE, skip }, signal: controller.signal });
            if (controller.signal.aborted) return;
            setHistory((prev) => addPage(prev, res.data, skip));
        } catch (err) {
            if (controller.signal.aborted) return;
            console.error(err);
            setFailure({ skip, message: apiError(err, 'The monitor server did not respond.') });
        }
        setLoading(false);
        request.current = null;
    }, [streamId]);

    useEffect(() => {
        const onSignal = (signal) => {
            if (signal.id !== streamId) return;
            const trim = following.current;
            setHistory((prev) => addLive(prev, signal, trim));
        };
        // Signals sent while disconnected are never replayed
        const refresh = () => {
            request.current?.abort();
            request.current = null;
            load(0);
        };

        load(0);
        socket.on('stream:signal', onSignal);
        socket.io.on('reconnect', refresh);
        return () => {
            request.current?.abort();
            request.current = null;
            socket.off('stream:signal', onSignal);
            socket.io.off('reconnect', refresh);
        };
    }, [streamId, load]);

    useLayoutEffect(() => {
        const observer = new ResizeObserver(([entry]) => setViewWidth(Math.floor(entry.contentRect.width)));
        observer.observe(body.current);
        return () => observer.disconnect();
    }, []);

    const { samples, hasMore } = history;
    const rows = useMemo(() => toRows(samples), [samples]);
    const plotWidth = Math.max(viewWidth - VALUE_AXIS, (rows.length - 1) * SAMPLE_WIDTH + 2 * INSET);
    const step = (plotWidth - 2 * INSET) / Math.max(1, rows.length - 1);
    const labels = useMemo(() => timeTicks(rows, Math.ceil(LABEL_WIDTH / step)), [rows, step]);

    // Stay on the live edge, or keep the sample at the left of the view where it was
    useLayoutEffect(() => {
        const el = scroller.current;
        const before = drawn.current;
        drawn.current = rows;
        if (!el) return;
        if (following.current) {
            el.scrollLeft = el.scrollWidth;
        } else if (before !== rows) {
            const index = Math.min(Math.round(el.scrollLeft / step), before.length - 1);
            const moved = rows.findIndex((row) => row.t >= before[index].t) - index;
            if (moved) el.scrollLeft += moved * step;
        }
    }, [rows, step, viewWidth]);

    const handleScroll = () => {
        const { scrollLeft, scrollWidth, clientWidth } = scroller.current;
        following.current = scrollWidth - clientWidth - scrollLeft < 40;
        if (scrollLeft < 120 && !following.current && hasMore && !failure) load(olderSkip(history));
    };

    // Leaves the live edge, where the loaded page would be off screen and trimmed by the next signal
    const loadOlder = () => {
        load(olderSkip(history));
        following.current = false;
        scroller.current.scrollLeft = 0;
    };

    const drawable = samples.length > 0 && viewWidth > 0;
    const chart = { samples, rows, plotWidth, viewWidth, scroller };

    return (
        <section className="panel" aria-labelledby="history-heading">
            <div className="flex min-h-[68px] flex-wrap items-center justify-between gap-x-4 gap-y-2 px-4 py-4 sm:px-6">
                <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
                    <h2 id="history-heading" className="text-base font-medium">Bitrate history</h2>
                    {samples.length > 0 && (
                        <p className="text-xs text-muted">
                            {formatCount(samples.length)} {samples.length === 1 ? 'sample' : 'samples'}, {formatDateTime(samples[0].t)} to {formatDateTime(samples.at(-1).t)}
                        </p>
                    )}
                </div>
                {samples.length > 0 && hasMore && !failure && (
                    <button type="button" onClick={loadOlder} className="btn btn-secondary">
                        {loading ? 'Loading' : 'Load older'}
                    </button>
                )}
            </div>

            <div className="px-4 pb-4 sm:px-6">
                <div ref={body}>
                    {drawable && (
                        <div
                            ref={scroller}
                            onScroll={handleScroll}
                            tabIndex={0}
                            role="region"
                            aria-label="Bitrate over time, scrolls sideways"
                            className="overflow-x-auto overflow-y-hidden"
                        >
                            <div className="space-y-4" style={{ width: plotWidth + VALUE_AXIS }}>
                                <Trace series={VIDEO} {...chart} />
                                <Trace series={AUDIO} labels={labels} {...chart} />
                            </div>
                        </div>
                    )}
                    {/* As tall as the charts, so the page does not jump when they arrive */}
                    {!samples.length && loading && <p role="status" className="min-h-[476px] text-soft">Loading history</p>}
                    {!samples.length && !loading && !failure && (
                        <p className="text-soft">No samples yet. The first appears after the next successful check.</p>
                    )}
                </div>
                {failure && (
                    <div className={`flex flex-wrap items-center gap-x-4 gap-y-3 text-soft ${samples.length ? 'pt-4' : ''}`}>
                        <p role="alert">Could not load history. {failure.message}</p>
                        <button type="button" onClick={() => load(failure.skip)} className="btn btn-secondary">Try again</button>
                    </div>
                )}
            </div>
        </section>
    );
};

const SignalHistory = ({ streamId }) => <History key={streamId} streamId={streamId} />;

export default SignalHistory;
