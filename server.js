require('dotenv').config();
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const { createAdapter } = require('@socket.io/redis-adapter');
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

// Dedicated pub/sub connections for the Socket.io Redis adapter. A connection
// in subscriber mode can't run other commands, so these can't be the same
// client used above for GEO/hash operations. This lets io.emit() fan out to
// clients connected to *any* server instance, not just this process - the
// piece that's required to run this server horizontally scaled behind a
// load balancer.
const pubClient = redis.duplicate();
const subClient = redis.duplicate();
io.adapter(createAdapter(pubClient, subClient));

// Atomically claim a driver for matching only if they're still 'available' -
// avoids a race where two simultaneous ride requests both grab the same
// driver between the read and the write.
redis.defineCommand('claimDriver', {
  numberOfKeys: 1,
  lua: `
    local current = redis.call('HGET', KEYS[1], ARGV[1])
    if current == false or current == 'available' then
      redis.call('HSET', KEYS[1], ARGV[1], 'busy')
      return 1
    end
    return 0
  `
});

app.use(express.json());
app.use(express.static(__dirname));

// A driver who stops sending updates (closed tab, crashed, lost connection)
// must eventually disappear from the map instead of sitting there forever.
// Redis GEO sets don't support per-member TTLs, so we track a separate
// "last seen" timestamp per driver and sweep out anyone who's gone quiet.
const STALE_MS = 8000; // 4 missed heartbeats at the simulator's 2s interval
const CLEANUP_INTERVAL_MS = 5000;

async function removeStaleDrivers() {
  const cutoff = Date.now() - STALE_MS;

  try {
    const staleDriverIds = await redis.zrangebyscore('driver_heartbeats', 0, cutoff);
    if (staleDriverIds.length === 0) return;

    await redis.zrem('active_drivers', ...staleDriverIds);
    await redis.zrem('driver_heartbeats', ...staleDriverIds);
    await redis.hdel('driver_status', ...staleDriverIds);
    staleDriverIds.forEach((driverId) => io.emit('driver_removed', { driverId }));
    console.log(`🧹 Removed ${staleDriverIds.length} stale driver(s): ${staleDriverIds.join(', ')}`);
  } catch (error) {
    console.error('Error removing stale drivers:', error);
  }
}

setInterval(removeStaleDrivers, CLEANUP_INTERVAL_MS);

// ==========================================
// 1. WEBSOCKET: Real-Time Location Updates
// ==========================================
io.on('connection', (socket) => {
  console.log(`🔌 Client connected: ${socket.id}`);

  // Driver streams continuous location data
  socket.on('update_location', async (data) => {
    const { driverId, lat, lng } = data;

    if (!driverId || lat === undefined || lng === undefined) return;

    try {
      // Note: Redis GEOADD takes (Longitude, Latitude) order!
      await redis.geoadd('active_drivers', lng, lat, driverId);
      await redis.zadd('driver_heartbeats', Date.now(), driverId);
      // Only initializes status the first time we see this driver - won't
      // clobber a status of 'busy' set by a prior match.
      await redis.hsetnx('driver_status', driverId, 'available');
      const status = await redis.hget('driver_status', driverId);

      io.emit('driver_update', { driverId, lat, lng, status });
      console.log(`📍 Updated ${driverId} -> Lat: ${lat}, Lng: ${lng} [${status}]`);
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
  const { lat, lng, radius = 5, status } = req.query;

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

    const driverIds = results.map(([driverId]) => driverId);
    const statuses = driverIds.length ? await redis.hmget('driver_status', ...driverIds) : [];

    // Format Redis response into clean JSON
    let drivers = results.map(([driverId, distance, coords], i) => ({
      driverId,
      distanceKm: parseFloat(parseFloat(distance).toFixed(2)),
      status: statuses[i] || 'available',
      location: {
        lng: parseFloat(coords[0]),
        lat: parseFloat(coords[1])
      }
    }));

    if (status) {
      drivers = drivers.filter((driver) => driver.status === status);
    }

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

// ==========================================
// 3. REST API: Match Rider to Closest Available Driver
// ==========================================
// Example: POST /api/match { "lat": 37.7749, "lng": -122.4194, "radius": 10 }
app.post('/api/match', async (req, res) => {
  const { lat, lng, radius = 10 } = req.body;

  if (lat === undefined || lng === undefined) {
    return res.status(400).json({ error: 'Missing lat or lng in request body.' });
  }

  try {
    // Ask Redis for the closest candidates first (ASC) so we claim the
    // nearest one that's actually still available, not just the nearest one.
    const candidates = await redis.geosearch(
      'active_drivers',
      'FROMLONLAT', parseFloat(lng), parseFloat(lat),
      'BYRADIUS', parseFloat(radius), 'km',
      'ASC',
      'COUNT', 20,
      'WITHCOORD',
      'WITHDIST'
    );

    for (const [driverId, distance, coords] of candidates) {
      const claimed = await redis.claimDriver('driver_status', driverId);
      if (!claimed) continue;

      const driver = {
        driverId,
        distanceKm: parseFloat(parseFloat(distance).toFixed(2)),
        location: { lng: parseFloat(coords[0]), lat: parseFloat(coords[1]) }
      };

      io.emit('driver_matched', driver);
      console.log(`🤝 Matched ${driverId} (${driver.distanceKm} km away)`);
      return res.json({ success: true, driver });
    }

    res.status(404).json({ success: false, error: 'No available drivers nearby.' });
  } catch (error) {
    console.error('Error matching driver:', error);
    res.status(500).json({ error: 'Failed to match driver.' });
  }
});

// ==========================================
// 4. REST API: Release a Driver (Trip Complete)
// ==========================================
// Example: POST /api/release { "driverId": "driver_101" }
app.post('/api/release', async (req, res) => {
  const { driverId } = req.body;

  if (!driverId) {
    return res.status(400).json({ error: 'Missing driverId in request body.' });
  }

  try {
    await redis.hset('driver_status', driverId, 'available');
    io.emit('driver_released', { driverId });
    console.log(`✅ Released ${driverId} back to available`);
    res.json({ success: true });
  } catch (error) {
    console.error('Error releasing driver:', error);
    res.status(500).json({ error: 'Failed to release driver.' });
  }
});

// ==========================================
// 5. REST API: Share the Browser's Detected Location
// ==========================================
// The frontend already gets a precise location from navigator.geolocation.
// It reports that here so the simulator can spawn drivers at the exact
// same point instead of guessing independently via coarser IP geolocation.
app.post('/api/origin', async (req, res) => {
  const { lat, lng } = req.body;

  if (lat === undefined || lng === undefined) {
    return res.status(400).json({ error: 'Missing lat or lng in request body.' });
  }

  try {
    await redis.set('sim:origin', JSON.stringify({ lat, lng }));
    res.json({ success: true });
  } catch (error) {
    console.error('Error saving origin:', error);
    res.status(500).json({ error: 'Failed to save origin.' });
  }
});

app.get('/api/origin', async (req, res) => {
  try {
    const raw = await redis.get('sim:origin');
    if (!raw) {
      return res.status(404).json({ error: 'No origin reported yet.' });
    }
    res.json({ success: true, ...JSON.parse(raw) });
  } catch (error) {
    console.error('Error reading origin:', error);
    res.status(500).json({ error: 'Failed to read origin.' });
  }
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`🚀 Server listening on http://localhost:${PORT}`);
});