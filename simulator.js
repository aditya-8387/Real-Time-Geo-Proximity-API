require('dotenv').config();
const { io } = require('socket.io-client');

const NUM_DRIVERS = 10;
const FALLBACK_LAT = 37.7749;
const FALLBACK_LNG = -122.4194;
const SERVER_URL = 'http://localhost:3000';

// Figure out where to spawn the fake fleet, in priority order:
//   1. An explicit env override, if set.
//   2. The exact location the browser map already detected (reported to the
//      server via POST /api/origin) - most precise, since it comes from real
//      GPS/WiFi positioning rather than a guess. Requires having loaded the
//      map page at least once before starting the simulator.
//   3. IP geolocation - a fallback guess when no browser has reported in yet.
//      Only accurate to city-level (sometimes worse on mobile carriers), so
//      drivers may land a few km from where the map is actually centered.
//   4. San Francisco, if nothing else is available (e.g. fully offline).
async function resolveBaseLocation() {
  if (process.env.SIM_BASE_LAT && process.env.SIM_BASE_LNG) {
    return {
      lat: parseFloat(process.env.SIM_BASE_LAT),
      lng: parseFloat(process.env.SIM_BASE_LNG),
      label: 'env override'
    };
  }

  try {
    const response = await fetch(`${SERVER_URL}/api/origin`);
    if (response.ok) {
      const data = await response.json();
      return { lat: data.lat, lng: data.lng, label: 'matched to browser location' };
    }
  } catch (error) {
    // Server not reachable yet - fall through to IP geolocation.
  }

  try {
    const response = await fetch('http://ip-api.com/json/');
    const data = await response.json();

    if (data.status === 'success' && data.lat && data.lon) {
      return {
        lat: data.lat,
        lng: data.lon,
        label: `auto-detected via IP (${data.city}, ${data.country})`
      };
    }
  } catch (error) {
    console.warn('⚠️  IP geolocation failed, using San Francisco fallback:', error.message);
  }

  return { lat: FALLBACK_LAT, lng: FALLBACK_LNG, label: 'fallback (San Francisco)' };
}

async function start() {
  const { lat: BASE_LAT, lng: BASE_LNG, label } = await resolveBaseLocation();
  console.log(`📍 Spawning fleet near ${label}: ${BASE_LAT}, ${BASE_LNG}`);

  // Connect to your running Node.js backend
  const socket = io(SERVER_URL);

  // Generate 10 fake drivers near the base location
  const drivers = Array.from({ length: NUM_DRIVERS }, (_, i) => ({
    driverId: `driver_${100 + i}`,
    lat: BASE_LAT + (Math.random() - 0.5) * 0.02, // slightly randomized start location
    lng: BASE_LNG + (Math.random() - 0.5) * 0.02,
  }));

  socket.on('connect', () => {
    console.log('🤖 Driver Simulator connected to server!');

    // Every 2 seconds, move each driver slightly and send their new coordinates
    setInterval(() => {
      drivers.forEach((driver) => {
        // Simulate small movement (cars driving around)
        driver.lat += (Math.random() - 0.5) * 0.001;
        driver.lng += (Math.random() - 0.5) * 0.001;

        // Send updated location to backend over WebSocket
        socket.emit('update_location', {
          driverId: driver.driverId,
          lat: driver.lat,
          lng: driver.lng,
        });
      });

      console.log(`🚗 Streamed updates for ${drivers.length} active drivers...`);
    }, 2000);
  });

  socket.on('disconnect', () => {
    console.log('❌ Simulator disconnected.');
  });
}

start();