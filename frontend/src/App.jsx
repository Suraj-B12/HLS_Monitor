import React, { Suspense, lazy, useEffect, useState } from 'react';
import { BrowserRouter, Link, Route, Routes } from 'react-router-dom';
import axios from 'axios';
import { Plus, Volume2, VolumeX } from 'lucide-react';
import Dashboard from './components/Dashboard';
import AddStreamDialog from './components/AddStreamDialog';
import { useStreams } from './hooks/useStreams';
import { useAlarms } from './hooks/useAlarms';

const LoadFailed = () => (
    <div role="alert">
        <p className="mb-4">This page could not be loaded.</p>
        <button type="button" onClick={() => window.location.reload()} className="btn btn-secondary">Reload</button>
    </div>
);

// Pulls in the chart library, which the wall does not need
const StreamDetail = lazy(() => import('./components/StreamDetail').catch((err) => {
    // A tab left open across a deploy asks for a chunk that no longer exists
    console.error(err);
    return { default: LoadFailed };
}));

function getVisitorId() {
    let visitorId = localStorage.getItem('hls_visitor_id');
    if (!visitorId) {
        // randomUUID is missing on plain-http origins
        visitorId = crypto.randomUUID?.() ?? 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
            const r = Math.random() * 16 | 0;
            return (c === 'x' ? r : (r & 0x3 | 0x8)).toString(16);
        });
        localStorage.setItem('hls_visitor_id', visitorId);
    }
    return visitorId;
}

function App() {
    const { streams, loading, error, connected, reload, addStream, deleteStream } = useStreams();
    const { alarms, acknowledge, muted, toggleMute } = useAlarms(streams);
    const [adding, setAdding] = useState(false);

    useEffect(() => {
        const trackVisitor = async () => {
            await axios.post('/api/visitors', {
                visitorId: getVisitorId(),
                screen: {
                    width: window.screen.width,
                    height: window.screen.height,
                    colorDepth: window.screen.colorDepth,
                    pixelRatio: window.devicePixelRatio,
                },
                metadata: {
                    referrer: document.referrer,
                    language: navigator.language,
                    userAgent: navigator.userAgent,
                },
            });
        };
        // Also covers localStorage throwing when the browser blocks site data
        trackVisitor().catch((err) => console.error('Visitor tracking failed', err));
    }, []);

    const MuteIcon = muted ? VolumeX : Volume2;

    return (
        <BrowserRouter>
            <header className="sticky top-0 z-20 border-b border-line bg-deep">
                <div className="mx-auto flex h-14 max-w-[1600px] items-center gap-2 px-4 sm:px-6">
                    <Link to="/" className="mr-auto text-base font-semibold">HLS Monitor</Link>
                    {!connected && !loading && (
                        <span role="status" className="mr-2 text-xs text-warn">Reconnecting</span>
                    )}
                    <button
                        type="button"
                        onClick={toggleMute}
                        aria-pressed={muted}
                        className={`btn ${muted ? 'text-warn' : 'text-soft hover:text-ink'} px-3 hover:bg-raised`}
                    >
                        <MuteIcon size={16} strokeWidth={1.5} />
                        <span className="hidden sm:inline">{muted ? 'Alarms muted' : 'Mute alarms'}</span>
                        <span className="sr-only sm:hidden">{muted ? 'Alarms muted' : 'Mute alarms'}</span>
                    </button>
                    <button type="button" onClick={() => setAdding(true)} className="btn btn-primary">
                        <Plus size={16} strokeWidth={1.5} /> Add stream
                    </button>
                </div>
            </header>

            <main className="mx-auto max-w-[1600px] px-4 py-6 sm:px-6">
                <Suspense fallback={null}>
                    <Routes>
                        <Route path="/" element={
                            <Dashboard
                                streams={streams}
                                loading={loading}
                                error={error}
                                onRetry={reload}
                                alarms={alarms}
                                onAcknowledge={acknowledge}
                                onDelete={deleteStream}
                                onAdd={() => setAdding(true)}
                            />
                        } />
                        <Route path="/stream/:id" element={
                            <StreamDetail
                                streams={streams}
                                loading={loading}
                                error={error}
                                onRetry={reload}
                                alarms={alarms}
                                onAcknowledge={acknowledge}
                            />
                        } />
                    </Routes>
                </Suspense>
            </main>

            {adding && <AddStreamDialog onAdd={addStream} onClose={() => setAdding(false)} />}
        </BrowserRouter>
    );
}

export default App;
