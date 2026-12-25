import React from 'react';

const SEGMENTS = 30;
const DB_FLOOR = -60;
// The backend scores video bitrate against this same scale
const VIDEO_FULL_SCALE = 5;

export const formatDb = (db) => (db == null ? '–' : `${db.toFixed(1).replace('-', '−')} dBFS`);

const clamp = (value, min, max) => Math.min(max, Math.max(min, value));

const Meter = ({ label, reading, min, max, value, valueText, peak, marks }) => {
    const position = (v) => (clamp(v, min, max) - min) / (max - min);
    return (
        <div>
            <div className="mb-2 flex flex-wrap items-baseline justify-between gap-x-4 gap-y-1 text-xs">
                <span className="text-soft">{label}</span>
                <span className="font-mono tabular-nums text-ink">{reading}</span>
            </div>
            <div
                role="meter"
                aria-label={label}
                aria-valuemin={min}
                aria-valuemax={max}
                aria-valuenow={clamp(value, min, max)}
                aria-valuetext={valueText}
                className="relative flex h-4 gap-0.5"
            >
                {Array.from({ length: SEGMENTS }, (_, i) => (
                    <span key={i} className={`flex-1 ${i < Math.round(position(value) * SEGMENTS) ? 'bg-accent' : 'bg-raised'}`} />
                ))}
                {peak != null && (
                    <span className="absolute -inset-y-0.5 w-0.5 -translate-x-1/2 bg-ink" style={{ left: `${position(peak) * 100}%` }} />
                )}
            </div>
            <div aria-hidden="true" className="relative mt-2 h-4 font-mono text-xs tabular-nums text-muted">
                {marks.map((mark) => (
                    <span
                        key={mark}
                        className={`absolute ${mark === min ? '' : mark === max ? '-translate-x-full' : '-translate-x-1/2'}`}
                        style={{ left: `${position(mark) * 100}%` }}
                    >
                        {String(mark).replace('-', '−')}
                    </span>
                ))}
            </div>
        </div>
    );
};

const SignalMeters = ({ stats }) => {
    const { avgDb, peakDb } = stats.audio ?? {};
    const mbps = (stats.video?.bitRate ?? 0) / 1e6;
    const audioReading = `Average ${formatDb(avgDb)}, peak ${formatDb(peakDb)}`;

    return (
        <div className="grid gap-6">
            {avgDb == null && peakDb == null ? (
                <div className="flex justify-between text-xs">
                    <span className="text-soft">Audio level</span>
                    <span className="text-muted">No reading yet</span>
                </div>
            ) : (
                <Meter
                    label="Audio level"
                    reading={audioReading}
                    min={DB_FLOOR}
                    max={0}
                    value={avgDb ?? DB_FLOOR}
                    valueText={audioReading}
                    peak={peakDb}
                    marks={[-60, -40, -20, -10, 0]}
                />
            )}
            {mbps ? (
                <Meter
                    label="Video bitrate"
                    reading={mbps > VIDEO_FULL_SCALE ? `Over ${VIDEO_FULL_SCALE} Mbps` : `Full scale ${VIDEO_FULL_SCALE} Mbps`}
                    min={0}
                    max={VIDEO_FULL_SCALE}
                    value={mbps}
                    valueText={`${mbps.toFixed(2)} Mbps`}
                    marks={[0, 1, 2, 3, 4, 5]}
                />
            ) : (
                <div className="flex justify-between text-xs">
                    <span className="text-soft">Video bitrate</span>
                    <span className="text-muted">No reading yet</span>
                </div>
            )}
        </div>
    );
};

export default SignalMeters;
