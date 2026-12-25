import React, { useEffect, useRef, useState } from 'react';
import Dialog from './Dialog';
import { apiError } from '../utils/stream';

// The API rejects a delete without this exact phrase
const PHRASE = 'CONFIRM DELETE STREAM';

const DeleteStreamDialog = ({ stream, onDelete, onClose }) => {
    const [typed, setTyped] = useState('');
    const [pending, setPending] = useState(false);
    const [error, setError] = useState(null);
    const inputRef = useRef(null);

    // showModal() focuses the close button, and React's autoFocus runs too early to win
    useEffect(() => inputRef.current.focus(), []);

    const close = () => { if (!pending) onClose(); };

    const submit = async (e) => {
        e.preventDefault();
        setPending(true);
        setError(null);
        try {
            await onDelete(stream._id, typed);
            onClose();
        } catch (err) {
            setError(apiError(err, 'The stream was not deleted because the monitor server did not respond.'));
            setPending(false);
        }
    };

    return (
        <Dialog title="Delete stream" onClose={close}>
            <form onSubmit={submit} className="space-y-4">
                <p className="break-words text-soft">
                    <span className="font-medium text-ink">{stream.name}</span> will no longer be monitored, and its error log is deleted with it. This cannot be undone.
                </p>
                <label className="block">
                    <span className="mb-2 block text-soft">
                        Type <span className="font-mono text-ink">{PHRASE}</span> to confirm
                    </span>
                    <input
                        ref={inputRef}
                        value={typed}
                        onChange={(e) => setTyped(e.target.value)}
                        autoComplete="off"
                        spellCheck={false}
                        className="field font-mono"
                    />
                </label>
                {error && <p role="alert" className="break-words">{error}</p>}
                <div className="flex justify-end gap-2 pt-2">
                    <button type="button" onClick={close} disabled={pending} className="btn btn-secondary">Cancel</button>
                    <button type="submit" disabled={pending || typed !== PHRASE} className="btn btn-danger">
                        {pending ? 'Deleting' : 'Delete stream'}
                    </button>
                </div>
            </form>
        </Dialog>
    );
};

export default DeleteStreamDialog;
