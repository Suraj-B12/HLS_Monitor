# HLS Monitor

A real-time HLS stream monitoring solution with live analytics, signal visualization, and health tracking.

**Live Demo:** https://hls-monitor.onrender.com/

## Features

- Real-time HLS stream monitoring with 7-second polling intervals
- Audio level meter in dBFS and a video bitrate meter
- Bitrate history that scrolls back through stored samples
- Audible alarm on faults, with per-stream acknowledge
- Auto-updating thumbnails from stream frames
- Health scoring system (0-100) based on errors and stability
- Downloadable daily log files with date selection
- Detailed video, audio, and container analysis via FFprobe
- Audit logging for all user operations
- Sliding window metrics for accurate health calculation
- Multiviewer-style dark UI

## Tech Stack

- Backend: Node.js, Express, MongoDB, Socket.io
- Frontend: React, Vite, Tailwind CSS, Recharts
- Analysis: FFmpeg/FFprobe

## Running locally

Needs Node.js, FFmpeg on the PATH and a MongoDB database. Copy `backend/.env.example` to `backend/.env` and set `MONGO_URI`.

```
cd backend && npm install && npm run dev
cd frontend && npm install && npm run dev
```

`npm test` in `frontend` runs the unit tests.

## Screens

The dashboard displays all monitored streams with live thumbnails and health scores. Click any stream to view detailed analytics including:

- Live audio and video level meters
- Video and audio bitrate history
- Video/Audio codec information
- Error logs with date filtering

## License

MIT
