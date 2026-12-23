require('dotenv').config();
const mongoose = require('mongoose');

// The online database, kept separate from the MONGO_URI that server.js uses
const MONGO_URI = process.env.ATLAS_URI;
if (!MONGO_URI) {
    console.error('Set ATLAS_URI in backend/.env first (see .env.example)');
    process.exit(1);
}

const Stream = require('./models/Stream');

async function probe() {
    try {
        console.log('🔌 Connecting to Atlas...');
        await mongoose.connect(MONGO_URI);
        console.log('✅ Connected.');

        const streamCount = await Stream.countDocuments();
        console.log(`📊 Streams found in 'hls-monitor' DB: ${streamCount}`);

        if (streamCount === 0) {
            console.warn('⚠️ No streams found! Data might be missing or in a different DB.');
        } else {
            console.log('✅ Data is present.');
        }

    } catch (err) {
        console.error('❌ Connection Failed:', err.message);
    } finally {
        await mongoose.disconnect();
        process.exit();
    }
}

probe();
