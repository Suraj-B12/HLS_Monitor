import React from 'react';
import { formatDateTime, lastGoodCheck, statusLabel, tone } from '../utils/stream';

const LAMP = { ok: 'bg-ok', warn: 'bg-warn', fault: 'bg-fault', idle: 'bg-muted' };
const TEXT = { ok: 'text-soft', warn: 'text-warn', fault: 'text-fault', idle: 'text-muted' };

export const Tally = ({ stream }) => {
    const state = tone(stream);
    return (
        <span className={`inline-flex items-center gap-2 whitespace-nowrap font-mono text-xs ${TEXT[state]}`}>
            <span className={`h-2 w-2 rounded-[2px] ${LAMP[state]}`} />
            {statusLabel(stream)}
        </span>
    );
};

// The latest frame. A faulted stream keeps its last frame, dimmed, so nobody reads it as live.
export const Picture = ({ stream }) => {
    const faulted = tone(stream) === 'fault';
    const checked = lastGoodCheck(stream);
    return (
        <div className="relative aspect-video overflow-hidden bg-black">
            {stream.thumbnail ? (
                <img src={stream.thumbnail} alt="" className={`h-full w-full object-cover ${faulted ? 'opacity-40 grayscale' : ''}`} />
            ) : (
                <div className="flex h-full items-center justify-center text-xs text-muted">No picture yet</div>
            )}
            {faulted && (
                <div className="absolute inset-x-0 bottom-0 bg-black/70 px-3 py-2 text-xs text-ink">
                    {checked ? `Last good check ${formatDateTime(checked)}` : 'Never reached'}
                </div>
            )}
        </div>
    );
};
