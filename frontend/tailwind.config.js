/** @type {import('tailwindcss').Config} */
export default {
    content: [
        "./index.html",
        "./src/**/*.{js,ts,jsx,tsx}",
    ],
    theme: {
        extend: {
            colors: {
                // Surfaces, darkest to lightest
                deep: '#0f0f10',
                page: '#141415',
                card: '#19191b',
                raised: '#232325',
                line: 'rgb(237 237 237 / 0.09)',
                // Text roles
                ink: '#ededed',
                soft: '#a1a1a6',
                muted: '#85858b',
                // Selection, focus and the main chart trace
                accent: '#5fb4c6',
                // Tally colors, only ever used for stream state
                ok: '#4cc38a',
                warn: '#e2a336',
                fault: '#f0565b',
            },
            fontFamily: {
                sans: ['"IBM Plex Sans"', 'system-ui', 'sans-serif'],
                mono: ['"IBM Plex Mono"', 'ui-monospace', 'monospace'],
            },
            transitionTimingFunction: {
                DEFAULT: 'cubic-bezier(0.22, 1, 0.36, 1)',
            },
        },
    },
    plugins: [],
}
