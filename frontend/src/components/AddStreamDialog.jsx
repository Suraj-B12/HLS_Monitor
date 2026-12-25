import React, { useEffect, useRef, useState } from 'react';
import Dialog from './Dialog';
import { apiError } from '../utils/stream';

const AddStreamDialog = ({ onAdd, onClose }) => {
    const [pending, setPending] = useState(false);
    const [error, setError] = useState(null);
    const nameRef = useRef(null);

    // showModal() focuses the close button, and React's autoFocus runs too early to win
    useEffect(() => nameRef.current.focus(), []);

    const close = () => { if (!pending) onClose(); };

    const submit = async (e) => {
        e.preventDefault();
        const form = new FormData(e.currentTarget);
        setPending(true);
        setError(null);
        try {
            await onAdd({ name: form.get('name').trim(), url: form.get('url').trim() });
            onClose();
        } catch (err) {
            const message = apiError(err, 'The stream was not added because the monitor server did not respond.');
            setError(message.includes('E11000') ? 'This URL is already being monitored.' : message);
            setPending(false);
        }
    };

    return (
        <Dialog title="Add stream" onClose={close}>
            <form onSubmit={submit} className="space-y-4">
                <label className="block">
                    <span className="mb-2 block text-soft">Name</span>
                    <input ref={nameRef} name="name" required maxLength={100} autoComplete="off" className="field" />
                </label>
                <label className="block">
                    <span className="mb-2 block text-soft">Playlist URL</span>
                    <input
                        name="url"
                        type="url"
                        required
                        maxLength={500}
                        autoComplete="off"
                        placeholder="https://example.com/live/playlist.m3u8"
                        className="field"
                    />
                </label>
                {error && <p role="alert" className="break-words">{error}</p>}
                <div className="flex justify-end gap-2 pt-2">
                    <button type="button" onClick={close} disabled={pending} className="btn btn-secondary">Cancel</button>
                    <button type="submit" disabled={pending} className="btn btn-primary">
                        {pending ? 'Adding' : 'Add stream'}
                    </button>
                </div>
            </form>
        </Dialog>
    );
};

export default AddStreamDialog;
