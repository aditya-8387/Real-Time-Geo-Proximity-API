require('dotenv').config();
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const Redis = require('ioredis');

const app = express();
const server = http.createServer(app);

// Enable Socket.io with CORS allowed for local frontend testing
const io = new Server(server, {
  cors: { origin: '*' }
});

// Connect to Upstash Cloud Redis using the connection string from .env
const redis = new Redis(process.env.REDIS_URL);

redis.on('connect', () => console.log('⚡ Connected to Upstash Redis successfully!'));
redis.on('error', (err) => console.error('❌ Redis Error:', err));

app.use(express.json());
app.use(express.static(__dirname));

// ==========================================
// 1. WEBSOCKET: Real-Time Location Updates
// ==========================================
io.on('connection', (socket) => {
  console.log(`🔌 Client connected: ${socket.id}`);

  // Driver streams continuous location data
  socket.on('update_location', async (data) => {
    const { driverId, lat, lng } = data;

    if (!driverId || !lat || !lng) return;

    try {
      // Note: Redis GEOADD takes (Longitude, Latitude) order!
      await redis.geoadd('active_drivers', lng, lat, driverId);
      console.log(`📍 Updated ${driverId} -> Lat: ${lat}, Lng: ${lng}`);
    } catch (error) {
      console.error('Error saving driver location:', error);
    }
  });

  socket.on('disconnect', () => {
    console.log(`❌ Client disconnected: ${socket.id}`);
  });
});

// ==========================================
// 2. REST API: Query Nearby Drivers
// ==========================================
// Example URL: http://localhost:3000/api/nearby?lat=37.7749&lng=-122.4194&radius=5
app.get('/api/nearby', async (req, res) => {
  const { lat, lng, radius = 5 } = req.query;

  if (!lat || !lng) {
    return res.status(400).json({ error: 'Missing lat or lng query parameters.' });
  }

  try {
    // Redis GEOSEARCH finds drivers within the given radius (in km)
    const results = await redis.geosearch(
      'active_drivers',
      'FROMLONLAT', parseFloat(lng), parseFloat(lat),
      'BYRADIUS', parseFloat(radius), 'km',
      'WITHCOORD', // Include matched driver coordinates
      'WITHDIST'   // Include distance from user in km
    );

    // Format Redis response into clean JSON
    const drivers = results.map(([driverId, distance, coords]) => ({
      driverId,
      distanceKm: parseFloat(parseFloat(distance).toFixed(2)),
      location: {
        lng: parseFloat(coords[0]),
        lat: parseFloat(coords[1])
      }
    }));

    res.json({
      success: true,
      count: drivers.length,
      radiusKm: parseFloat(radius),
      drivers
    });
  } catch (error) {
    console.error('Error searching nearby drivers:', error);
    res.status(500).json({ error: 'Failed to search nearby drivers.' });
  }
});

const PORT = 3000;
server.listen(PORT, () => {
  console.log(`🚀 Server listening on http://localhost:${PORT}`);
});