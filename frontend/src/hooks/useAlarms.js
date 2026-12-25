import { useCallback, useEffect, useMemo, useState } from 'react';
import { audioSynth } from '../utils/AudioSynth';
import { tone } from '../utils/stream';

// Sounds until every faulted stream is acknowledged or recovers. A stream that recovers re-arms.
export function useAlarms(streams) {
    const [acknowledged, setAcknowledged] = useState(() => new Set());
    const [muted, setMuted] = useState(false);

    const faulted = useMemo(() => streams.filter((s) => tone(s) === 'fault'), [streams]);
    const alarms = useMemo(
        () => new Set(faulted.filter((s) => !acknowledged.has(s._id)).map((s) => s._id)),
        [faulted, acknowledged],
    );

    useEffect(() => {
        setAcknowledged((prev) => {
            const next = faulted.map((s) => s._id).filter((id) => prev.has(id));
            return next.length === prev.size ? prev : new Set(next);
        });
    }, [faulted]);

    const siren = faulted.some((s) => s.status === 'offline' && alarms.has(s._id));
    const ringing = alarms.size > 0;
    useEffect(() => {
        if (muted || !ringing) audioSynth.stopAll();
        else if (siren) audioSynth.startSiren();
        else audioSynth.startAlarm();
    }, [muted, ringing, siren]);

    // Browsers block audio until the first click
    useEffect(() => {
        const init = () => audioSynth.init();
        window.addEventListener('click', init, { once: true });
        return () => window.removeEventListener('click', init);
    }, []);

    const acknowledge = useCallback((id) => setAcknowledged((prev) => new Set(prev).add(id)), []);
    const toggleMute = useCallback(() => setMuted(audioSynth.toggleMute()), []);

    return { alarms, acknowledge, muted, toggleMute };
}
