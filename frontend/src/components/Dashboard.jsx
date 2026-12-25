import React, { useState } from 'react';
import StreamCard from './StreamCard';
import DeleteStreamDialog from './DeleteStreamDialog';
import { tone } from '../utils/stream';

const FILTERS = [
    { label: 'All', match: () => true },
    { label: 'On air', match: (s) => s.status === 'online', none: 'No streams are on air right now.' },
    { label: 'Stale', match: (s) => s.status === 'stale', none: 'No streams are stale right now.' },
    { label: 'Fault', match: (s) => tone(s) === 'fault', none: 'No streams are in fault right now.' },
];

const GRID = 'grid gap-4 md:grid-cols-2 lg:grid-cols-3 min-[1400px]:grid-cols-4';

const Dashboard = ({ streams, loading, error, onRetry, alarms, onAcknowledge, onDelete, onAdd }) => {
    const [filter, setFilter] = useState(FILTERS[0]);
    const [deletingId, setDeletingId] = useState(null);
    const [retrying, setRetrying] = useState(false);

    const visible = streams.filter(filter.match);
    const deleting = streams.find((s) => s._id === deletingId);

    const retry = async () => {
        setRetrying(true);
        await onRetry();
        setRetrying(false);
    };
    const retryButton = (
        <button type="button" onClick={retry} disabled={retrying} className="btn btn-secondary">
            {retrying ? 'Trying' : 'Try again'}
        </button>
    );

    let content;
    if (streams.length > 0) {
        content = visible.length > 0 ? (
            <div className={GRID}>
                {visible.map((stream) => (
                    <StreamCard
                        key={stream._id}
                        stream={stream}
                        alarming={alarms.has(stream._id)}
                        onAcknowledge={onAcknowledge}
                        onDelete={setDeletingId}
                    />
                ))}
            </div>
        ) : <p className="text-soft">{filter.none}</p>;
    } else if (loading) {
        content = (
            <div className={GRID}>
                <p role="status" className="sr-only">Loading streams</p>
                {[0, 1, 2, 3].map((i) => (
                    <div key={i} className="panel overflow-hidden">
                        <div className="aspect-video bg-black" />
                        <div className="h-10 bg-deep" />
                        <div className="h-14" />
                    </div>
                ))}
            </div>
        );
    } else if (error) {
        content = (
            <div role="alert">
                <p className="font-medium">The stream list could not be loaded</p>
                <p className="mb-4 mt-1 text-soft">{error}</p>
                {retryButton}
            </div>
        );
    } else {
        content = (
            <>
                <p className="mb-4 text-soft">Add a playlist URL and its picture and status will show up here.</p>
                <button type="button" onClick={onAdd} className="btn btn-secondary">Add stream</button>
            </>
        );
    }

    return (
        <>
            <div className="mb-6 flex flex-wrap items-center justify-between gap-x-6 gap-y-3">
                <h1 className="text-2xl font-medium">Streams</h1>
                {streams.length > 0 && (
                    <div role="group" aria-label="Filter by status" className="flex flex-wrap gap-1">
                        {FILTERS.map((f) => (
                            <button
                                key={f.label}
                                type="button"
                                aria-pressed={f === filter}
                                onClick={() => setFilter(f)}
                                className={`btn px-3 ${f === filter ? 'bg-raised text-ink' : 'text-soft hover:text-ink'}`}
                            >
                                {f.label}
                                <span className="font-mono text-xs tabular-nums text-soft">{streams.filter(f.match).length}</span>
                            </button>
                        ))}
                    </div>
                )}
            </div>

            {error && streams.length > 0 && (
                <div role="alert" className="mb-4 flex flex-wrap items-center justify-between gap-2 border-y border-line py-2 text-soft">
                    <p>The list could not be refreshed. {error}</p>
                    {retryButton}
                </div>
            )}

            {content}

            {deleting && (
                <DeleteStreamDialog stream={deleting} onDelete={onDelete} onClose={() => setDeletingId(null)} />
            )}
        </>
    );
};

export default Dashboard;
