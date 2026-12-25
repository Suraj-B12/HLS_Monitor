import React, { useEffect, useRef, useState } from 'react';
import axios from 'axios';
import { apiError, formatCount } from '../utils/stream';

const LIMIT = 20;

const formatTime = (date) =>
    new Date(date).toLocaleString(undefined, { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit', second: '2-digit' });

const ErrorLog = ({ streamId, totalErrors = 0 }) => {
    // { errors, total, page, hasMore, seen }, seen being totalErrors when page 1 was requested
    const [log, setLog] = useState(null);
    const [busy, setBusy] = useState(true);
    const [failure, setFailure] = useState(null);
    const request = useRef(null);
    const scroller = useRef(null);

    // Not refetched as errors arrive: the API allows 100 requests per 15 minutes
    const load = async (page) => {
        request.current?.abort();
        const controller = new AbortController();
        request.current = controller;
        setBusy(true);
        setFailure(null);
        try {
            const { data } = await axios.get(`/api/streams/${streamId}/errors?page=${page}&limit=${LIMIT}`, { signal: controller.signal });
            if (controller.signal.aborted) return;
            setLog((prev) => {
                if (page === 1) return { ...data, seen: totalErrors };
                // New errors push older ones onto later pages, so a page can repeat rows
                const known = new Set(prev.errors.map((e) => e._id));
                return { ...data, seen: prev.seen, errors: [...prev.errors, ...data.errors.filter((e) => !known.has(e._id))] };
            });
            if (page === 1) scroller.current?.scrollTo(0, 0);
        } catch (err) {
            if (controller.signal.aborted) return;
            console.error(err);
            setFailure({ page, message: apiError(err, 'The monitor server did not respond.') });
        }
        setBusy(false);
    };

    useEffect(() => {
        setLog(null);
        load(1);
        return () => request.current.abort();
    }, [streamId]);

    const fresh = log ? totalErrors - log.seen : 0;

    return (
        <section className="panel" aria-labelledby="errors-heading">
            <div className="flex min-h-[68px] flex-wrap items-center justify-between gap-x-4 gap-y-2 px-4 py-4 sm:px-6">
                <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
                    <h2 id="errors-heading" className="text-base font-medium">
                        Errors
                        {log && <span className="ml-2 font-mono text-sm font-normal tabular-nums text-soft">{formatCount(log.total)}</span>}
                    </h2>
                    <p className="text-xs text-muted">Kept for 7 days</p>
                </div>
                {fresh > 0 && (
                    <button type="button" onClick={() => load(1)} disabled={busy} className="btn btn-secondary">
                        Show {formatCount(fresh)} new {fresh === 1 ? 'error' : 'errors'}
                    </button>
                )}
            </div>

            {log?.errors.length > 0 && (
                <div
                    ref={scroller}
                    tabIndex={0}
                    role="region"
                    aria-labelledby="errors-heading"
                    className="max-h-96 overflow-y-auto border-t border-line focus-visible:outline-offset-[-2px]"
                >
                    <table className="w-full border-separate border-spacing-0 text-left">
                        <thead className="text-xs text-soft">
                            <tr className="[&>th]:sticky [&>th]:top-0 [&>th]:border-b [&>th]:border-line [&>th]:bg-card [&>th]:px-4 [&>th]:py-2 [&>th]:font-normal sm:[&>th]:px-6">
                                <th scope="col">Time</th>
                                <th scope="col" className="hidden sm:table-cell">Type</th>
                                <th scope="col">Detail</th>
                                <th scope="col" className="hidden text-right sm:table-cell">Code</th>
                            </tr>
                        </thead>
                        <tbody className="[&>tr:last-child>td]:border-b-0">
                            {log.errors.map((e) => (
                                <tr key={e._id} className="align-top [&>td]:border-b [&>td]:border-line [&>td]:px-4 [&>td]:py-3 sm:[&>td]:px-6">
                                    <td className="w-28 font-mono text-xs leading-5 tabular-nums text-soft sm:w-px sm:whitespace-nowrap">
                                        {e.date ? <time dateTime={e.date}>{formatTime(e.date)}</time> : '–'}
                                    </td>
                                    <td className="hidden whitespace-nowrap sm:table-cell">{e.errorType}</td>
                                    <td className="text-soft [overflow-wrap:anywhere]">
                                        <span className="block text-ink sm:hidden">{e.errorType}{e.code ? `, code ${e.code}` : ''}</span>
                                        {e.details}
                                    </td>
                                    <td className="hidden text-right font-mono text-xs leading-5 tabular-nums sm:table-cell">{e.code ?? '–'}</td>
                                </tr>
                            ))}
                        </tbody>
                    </table>
                </div>
            )}

            {(failure || !log?.errors.length || log.hasMore) && (
                <div className="flex flex-wrap items-center gap-x-4 gap-y-3 border-t border-line px-4 py-4 text-soft sm:px-6">
                    {failure ? (
                        <>
                            <p role="alert">Could not load errors. {failure.message}</p>
                            <button type="button" onClick={() => load(failure.page)} className="btn btn-secondary">Try again</button>
                        </>
                    ) : !log ? (
                        <p role="status">Loading errors</p>
                    ) : !log.errors.length ? (
                        <p>No errors in the last 7 days</p>
                    ) : (
                        <button type="button" onClick={() => load(log.page + 1)} disabled={busy} className="btn btn-secondary">
                            {busy ? 'Loading' : 'Load older'}
                        </button>
                    )}
                </div>
            )}
        </section>
    );
};

export default ErrorLog;
