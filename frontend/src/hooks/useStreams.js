import { useCallback, useEffect, useRef, useState } from 'react';
import axios from 'axios';
import { socket } from '../socket';
import { apiError, normalizeStream } from '../utils/stream';

const withStream = (list, stream) =>
    list.some((s) => s._id === stream._id) ? list : [normalizeStream(stream), ...list];

export function useStreams() {
    const [streams, setStreams] = useState([]);
    const [loading, setLoading] = useState(true);
    const [error, setError] = useState(null);
    const [connected, setConnected] = useState(socket.connected);

    const inFlight = useRef(new Set());

    // Changes that arrive during a list request are replayed over its response, which may predate them
    const apply = useCallback((change) => {
        inFlight.current.forEach((changes) => changes.push(change));
        setStreams(change);
    }, []);

    const reload = useCallback(async () => {
        const changes = [];
        inFlight.current.add(changes);
        try {
            const res = await axios.get('/api/streams');
            setStreams(changes.reduce((list, change) => change(list), res.data.map(normalizeStream)));
            setError(null);
        } catch (err) {
            console.error(err);
            setError(apiError(err, 'The monitor server did not respond.'));
        }
        inFlight.current.delete(changes);
        setLoading(false);
    }, []);

    useEffect(() => {
        reload();

        const patch = (id, change) => apply((prev) => prev.map((s) => (s._id === id ? { ...s, ...change } : s)));
        const listeners = {
            connect: () => setConnected(true),
            disconnect: () => setConnected(false),
            'stream:update': (stream) => patch(stream._id, normalizeStream(stream)),
            'stream:sprite': ({ id, url }) => patch(id, { thumbnail: url }),
            'stream:added': (stream) => apply((prev) => withStream(prev, stream)),
            'stream:deleted': (id) => apply((prev) => prev.filter((s) => s._id !== id)),
        };
        Object.entries(listeners).forEach(([event, fn]) => socket.on(event, fn));
        // Adds and deletes made while disconnected are never replayed
        socket.io.on('reconnect', reload);

        return () => {
            Object.entries(listeners).forEach(([event, fn]) => socket.off(event, fn));
            socket.io.off('reconnect', reload);
        };
    }, [reload, apply]);

    const addStream = useCallback(async (stream) => {
        const res = await axios.post('/api/streams', stream);
        apply((prev) => withStream(prev, res.data));
    }, [apply]);

    const deleteStream = useCallback(async (id, confirmation) => {
        await axios.delete(`/api/streams/${id}`, { data: { confirmation } });
        apply((prev) => prev.filter((s) => s._id !== id));
    }, [apply]);

    return { streams, loading, error, connected, reload, addStream, deleteStream };
}
