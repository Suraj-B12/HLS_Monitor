import React, { useLayoutEffect, useRef } from 'react';
import { X } from 'lucide-react';

// Mount to open, unmount to close. Native <dialog> brings the focus trap, Escape and inert background.
const Dialog = ({ title, onClose, children }) => {
    const ref = useRef(null);

    // Layout effect: its cleanup runs while the dialog is still in the page, so focus returns to the opener
    useLayoutEffect(() => {
        const dialog = ref.current;
        dialog.showModal();
        return () => dialog.close();
    }, []);

    return (
        <dialog
            ref={ref}
            aria-label={title}
            onCancel={(e) => { e.preventDefault(); onClose(); }}
            // Chrome skips cancel on a repeated Escape
            onClose={() => { if (!ref.current.open) onClose(); }}
            onMouseDown={(e) => { if (e.target === ref.current) onClose(); }}
            className="m-auto w-[calc(100%-32px)] max-w-md rounded-2xl border border-line bg-card p-0 text-ink backdrop:bg-black/70"
        >
            <div className="p-6">
                <div className="mb-5 flex items-center justify-between">
                    <h2 className="text-lg font-medium">{title}</h2>
                    <button type="button" onClick={onClose} className="icon-btn -mr-2" aria-label="Close">
                        <X size={16} strokeWidth={1.5} />
                    </button>
                </div>
                {children}
            </div>
        </dialog>
    );
};

export default Dialog;
