import React, { memo } from 'react';
import { Link } from 'react-router-dom';
import { Trash2 } from 'lucide-react';
import { Picture, Tally } from './Monitor';
import { formatCount, healthScore, isPending } from '../utils/stream';

const Figure = ({ label, value, className = '' }) => (
    <div className={className}>
        <dt className="text-muted">{label}</dt>
        <dd className="truncate font-mono tabular-nums" title={value}>{value}</dd>
    </div>
);

const StreamCard = ({ stream, alarming, onAcknowledge, onDelete }) => {
    const { mediaSequence = -1, segmentCount, totalErrors } = stream.health ?? {};
    const read = mediaSequence !== -1;

    return (
        <article className={`panel relative ${alarming ? 'border-fault ring-1 ring-fault' : ''}`}>
            <Link to={`/stream/${stream._id}`} title={stream.url} className="group block overflow-hidden rounded-t-[11px]">
                <Picture stream={stream} />
                <div className="flex h-10 items-center justify-between gap-3 bg-deep px-3">
                    <h2 className="truncate font-medium underline-offset-4 group-hover:underline">{stream.name}</h2>
                    <Tally stream={stream} />
                </div>
            </Link>

            {/* Sits over the picture so an alarm never changes the card's height */}
            {alarming && (
                <button
                    type="button"
                    onClick={() => onAcknowledge(stream._id)}
                    aria-label={`Acknowledge ${stream.name}`}
                    className="btn btn-secondary absolute right-3 top-3"
                >
                    Acknowledge
                </button>
            )}

            <div className="flex h-14 items-center gap-2 pl-3 pr-1">
                <dl className="flex min-w-0 flex-1 gap-3 text-xs">
                    <Figure label="Health" value={isPending(stream) ? '–' : healthScore(stream)} />
                    <Figure label="Sequence" value={read ? mediaSequence : '–'} className="min-w-0 flex-1" />
                    <Figure label="Segments" value={read ? segmentCount ?? '–' : '–'} />
                    <Figure label="Errors" value={formatCount(totalErrors)} />
                </dl>
                <button
                    type="button"
                    onClick={() => onDelete(stream._id)}
                    aria-label={`Delete ${stream.name}`}
                    className="icon-btn text-muted"
                >
                    <Trash2 size={16} strokeWidth={1.5} />
                </button>
            </div>
        </article>
    );
};

export default memo(StreamCard);
