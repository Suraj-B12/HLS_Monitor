import React, { useLayoutEffect, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { ArrowLeft, BellOff, Download, ExternalLink } from 'lucide-react';
import ErrorLog from './ErrorLog';
import LogDialog from './LogDialog';
import { Picture, Tally } from './Monitor';
import SignalHistory from './SignalHistory';
import SignalMeters, { formatDb } from './SignalMeters';
import { formatCount, formatDateTime, formatKbps, formatMbps, healthScore, isPending, lastGoodCheck, statusLabel, tone } from '../utils/stream';

const NONE = '–';
const withUnit = (text, unit) => (text === NONE ? NONE : `${text} ${unit}`);
const formatFps = (fps) => (fps ? fps.toFixed(2) : NONE);

// ffprobe reports level 4.0 as 40 for H.264 and as 120 for HEVC
const LEVEL_SCALE = { h264: 10, hevc: 30 };
const formatLevel = ({ codec, level } = {}) => {
    if (!(level > 0)) return NONE;
    return LEVEL_SCALE[codec] ? (level / LEVEL_SCALE[codec]).toFixed(1) : level;
};

const SCORE_COLOR = { ok: 'text-ink', warn: 'text-warn', fault: 'text-fault', idle: 'text-muted' };

const BackLink = () => (
    <Link to="/" className="inline-flex items-center gap-2 text-soft transition-colors duration-150 hover:text-ink">
        <ArrowLeft size={16} strokeWidth={1.5} /> All streams
    </Link>
);

const Message = ({ title, children }) => (
    <div>
        <BackLink />
        <div className="panel mt-6 grid justify-items-start gap-4 p-6">
            <h1 className="text-lg font-medium">{title}</h1>
            {children}
        </div>
    </div>
);

const Readout = ({ label, value, unit }) => (
    <div className="flex items-baseline justify-between gap-4 bg-card px-4 py-3 sm:block sm:px-6 sm:py-5">
        <dt className="text-xs text-soft">{label}</dt>
        <dd className="font-mono text-xl tabular-nums sm:mt-2 sm:text-2xl">
            {value}
            {value !== NONE && <span className="ml-1 text-xs text-soft">{unit}</span>}
        </dd>
    </div>
);

const Spec = ({ title, rows, children }) => (
    <section className="bg-card p-4 sm:p-6">
        <h2 className="mb-3 text-base font-medium">{title}</h2>
        <dl className="grid gap-2">
            {rows.map(([label, value, className = '']) => (
                <div key={label} className="flex items-baseline justify-between gap-4">
                    <dt className="shrink-0 text-soft">{label}</dt>
                    <dd className={`min-w-0 text-right font-mono text-xs tabular-nums [overflow-wrap:anywhere] ${className}`}>{value || NONE}</dd>
                </div>
            ))}
        </dl>
        {children}
    </section>
);

const StreamDetail = ({ streams, loading, error, onRetry, alarms, onAcknowledge }) => {
    const { id } = useParams();
    const [choosingLog, setChoosingLog] = useState(false);
    const stream = streams.find((s) => s._id === id);

    // The router keeps the wall's scroll position
    useLayoutEffect(() => window.scrollTo(0, 0), [id]);

    if (!stream && loading) return <p role="status" className="text-soft">Loading stream</p>;
    if (!stream && error) {
        return (
            <Message title="Could not load this stream">
                <p role="alert" className="text-soft">{error}</p>
                <button type="button" onClick={onRetry} className="btn btn-secondary">Try again</button>
            </Message>
        );
    }
    if (!stream) {
        return (
            <Message title="Stream not found">
                <p className="text-soft">It may have been deleted.</p>
            </Message>
        );
    }

    const { health = {}, stats = {} } = stream;
    const { video = {}, audio = {}, container = {} } = stats;
    const state = tone(stream);
    const checked = lastGoodCheck(stream);

    return (
        <div className="grid grid-cols-1 gap-6">
            <div>
                <BackLink />
                <div className="mt-4 flex flex-col gap-4 lg:flex-row lg:items-start lg:justify-between lg:gap-8">
                    <div className="min-w-0">
                        <h1 className="text-[28px] font-medium leading-9 [overflow-wrap:anywhere]">{stream.name}</h1>
                        <p className="mt-1 break-all font-mono text-xs text-soft">{stream.url}</p>
                    </div>
                    <div className="flex shrink-0 flex-wrap gap-2">
                        {alarms.has(stream._id) && (
                            <button type="button" onClick={() => onAcknowledge(stream._id)} className="btn btn-primary">
                                <BellOff size={16} strokeWidth={1.5} /> Acknowledge alarm
                            </button>
                        )}
                        <button type="button" onClick={() => setChoosingLog(true)} className="btn btn-secondary">
                            <Download size={16} strokeWidth={1.5} /> Download log
                        </button>
                        {/^https?:\/\//i.test(stream.url) && (
                            <a href={stream.url} target="_blank" rel="noreferrer" className="btn btn-secondary">
                                <ExternalLink size={16} strokeWidth={1.5} /> Open stream
                            </a>
                        )}
                    </div>
                </div>
            </div>

            <div className="grid gap-6 lg:grid-cols-[9fr_10fr]">
                <div className="min-w-0 self-start overflow-hidden rounded-xl border border-line">
                    <Picture stream={stream} />
                    <div className="flex h-11 items-center justify-between gap-4 bg-deep px-4">
                        <span className="truncate">{stream.name}</span>
                        <Tally stream={stream} />
                    </div>
                </div>

                <section aria-label="Readings" className="panel flex min-w-0 flex-col overflow-hidden">
                    <dl className="grid gap-px border-b border-line bg-line sm:grid-cols-3">
                        <div className="bg-card px-4 py-4 sm:col-span-3 sm:px-6 sm:py-5">
                            <dt className="text-xs text-soft">Health score</dt>
                            <dd className={`mt-1 font-mono text-6xl tabular-nums ${SCORE_COLOR[state]}`}>
                                {isPending(stream) ? NONE : <>{healthScore(stream)}<span className="ml-2 text-base text-soft">/100</span></>}
                            </dd>
                        </div>
                        <Readout label="Video bitrate" value={formatMbps(video.bitRate)} unit="Mbps" />
                        <Readout label="Audio bitrate" value={formatKbps(audio.bitRate)} unit="kbps" />
                        <Readout label="Frame rate" value={formatFps(stats.fps)} unit="fps" />
                    </dl>
                    <div className="flex flex-1 flex-col justify-center gap-6 p-4 sm:p-6">
                        <SignalMeters stats={stats} />
                        {state === 'fault' && checked && (
                            <p className="text-xs text-soft">Bitrate, frame rate and levels are from the last good check.</p>
                        )}
                    </div>
                </section>
            </div>

            <SignalHistory streamId={stream._id} />

            <div className="panel overflow-hidden">
                <div className="grid gap-px bg-line sm:grid-cols-2 xl:grid-cols-4">
                    <Spec title="Playlist" rows={[
                        ['Status', statusLabel(stream)],
                        ['Stale', health.isStale ? 'Yes' : 'No', health.isStale ? 'text-warn' : ''],
                        ['Type', health.playlistType],
                        ['Media sequence', (health.mediaSequence ?? -1) === -1 ? NONE : String(health.mediaSequence)],
                        ['Segments', health.segmentCount],
                        ['Target duration', health.targetDuration && `${health.targetDuration} s`],
                        ['Sequence jumps', formatCount(health.sequenceJumps)],
                        ['Sequence resets', formatCount(health.sequenceResets)],
                        ['Discontinuities', formatCount(health.discontinuityCount)],
                        ['Total errors', formatCount(health.totalErrors)],
                    ]} />
                    <Spec title="Video" rows={[
                        ['Codec', video.codec],
                        ['Profile', video.profile],
                        ['Level', formatLevel(video)],
                        ['Resolution', stats.resolution],
                        ['Frame rate', withUnit(formatFps(stats.fps), 'fps')],
                        ['Pixel format', video.pixFmt],
                        ['Declared bandwidth', withUnit(formatMbps(stats.bandwidth), 'Mbps')],
                    ]} />
                    <Spec title="Audio" rows={[
                        ['Codec', audio.codec],
                        ['Channel layout', audio.channelLayout || audio.channels],
                        ['Sample rate', audio.sampleRate && `${formatCount(audio.sampleRate)} Hz`],
                        ['Peak level', formatDb(audio.peakDb), audio.isSilent ? 'text-warn' : ''],
                        ['Average level', formatDb(audio.avgDb)],
                    ]}>
                        {audio.isSilent && (
                            <p className="mt-4 text-warn">Possible silence, the peak is below −50 dBFS</p>
                        )}
                    </Spec>
                    <Spec title="Container" rows={[
                        ['Format', container.formatName],
                        ['Segment duration', container.duration && `${container.duration.toFixed(2)} s`],
                        ['Size', container.size && `${formatCount(Math.round(container.size / 1000))} kB`],
                        ['Bitrate', withUnit(formatMbps(container.bitRate), 'Mbps')],
                    ]} />
                </div>
            </div>

            <div className="grid gap-4">
                <ErrorLog streamId={stream._id} totalErrors={health.totalErrors} />
                <p className="text-xs text-muted">
                    Last good check: <span className="font-mono tabular-nums">{checked ? formatDateTime(checked) : 'never'}</span>
                </p>
            </div>

            {choosingLog && <LogDialog streamId={stream._id} onClose={() => setChoosingLog(false)} />}
        </div>
    );
};

export default StreamDetail;
