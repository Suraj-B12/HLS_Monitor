import React, { useEffect, useState } from 'react';
import axios from 'axios';
import { Download } from 'lucide-react';
import Dialog from './Dialog';
import { apiError, formatCount } from '../utils/stream';

// 'YYYY-MM-DD' parses as UTC, so it has to be formatted as UTC too or the day shifts
const formatDay = (date) =>
    new Date(date).toLocaleDateString(undefined, { weekday: 'long', day: 'numeric', month: 'short', timeZone: 'UTC' });

const LogDialog = ({ streamId, onClose }) => {
    const [days, setDays] = useState(null);
    const [failure, setFailure] = useState(null);

    const load = async () => {
        setFailure(null);
        try {
            const res = await axios.get(`/api/streams/${streamId}/logs/dates`);
            setDays(res.data);
        } catch (err) {
            console.error(err);
            setFailure(apiError(err, 'The monitor server did not respond.'));
        }
    };

    useEffect(() => { load(); }, [streamId]);

    return (
        <Dialog title="Download log" onClose={onClose}>
            {failure ? (
                <div className="grid justify-items-start gap-4">
                    <p role="alert" className="text-soft">Could not load the list of logs. {failure}</p>
                    <button type="button" onClick={load} className="btn btn-secondary">Try again</button>
                </div>
            ) : !days ? (
                <p role="status" className="text-soft">Loading logs</p>
            ) : (
                <>
                    <p className="mb-3 text-xs text-muted">Days are in UTC</p>
                    <ul className="-mx-3">
                        {days.map(({ date, errorCount }, i) => (
                            <li key={date} className={i ? 'border-t border-line' : ''}>
                                <a
                                    href={`/api/streams/${streamId}/log?date=${date}`}
                                    download
                                    className="flex min-h-11 items-center gap-3 rounded-lg px-3 py-2 transition-colors duration-150 hover:bg-raised"
                                >
                                    <span className="mr-auto">
                                        {formatDay(date)}
                                        {i === 0 && <span className="ml-2 text-xs text-muted">Today</span>}
                                    </span>
                                    <span className={`text-xs tabular-nums ${errorCount ? 'text-ink' : 'text-muted'}`}>
                                        {errorCount ? `${formatCount(errorCount)} ${errorCount === 1 ? 'error' : 'errors'}` : 'No errors'}
                                    </span>
                                    <Download size={16} strokeWidth={1.5} className="shrink-0 text-soft" aria-hidden="true" />
                                </a>
                            </li>
                        ))}
                    </ul>
                </>
            )}
        </Dialog>
    );
};

export default LogDialog;
