require('dotenv').config();
const { io } = require('socket.io-client');

const NUM_DRIVERS = 10;
const FALLBACK_LAT = 37.7749;
const FALLBACK_LNG = -122.4194;
const SERVER_URL = 'http://localhost:3000';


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

// Great-circle distance in km, used to tell "the browser reported a
// meaningfully different location" apart from GPS jitter/rounding noise.
function haversineKm(lat1, lng1, lat2, lng2) {
  const R = 6371;
  const dLat = (lat2 - lat1) * Math.PI / 180;
  const dLng = (lng2 - lng1) * Math.PI / 180;
  const a = Math.sin(dLat / 2) ** 2 +
    Math.cos(lat1 * Math.PI / 180) * Math.cos(lat2 * Math.PI / 180) * Math.sin(dLng / 2) ** 2;
  return R * 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
}

async function start() {
  let baseLat, baseLng, label;
  ({ lat: baseLat, lng: baseLng, label } = await resolveBaseLocation());
  console.log(`📍 Spawning fleet near ${label}: ${baseLat}, ${baseLng}`);

  // Connect to your running Node.js backend
  const socket = io(SERVER_URL);

  // Generate 10 fake drivers near the base location
  const drivers = Array.from({ length: NUM_DRIVERS }, (_, i) => ({
    driverId: `driver_${100 + i}`,
    lat: baseLat + (Math.random() - 0.5) * 0.02, // slightly randomized start location
    lng: baseLng + (Math.random() - 0.5) * 0.02,
  }));


  if (!(process.env.SIM_BASE_LAT && process.env.SIM_BASE_LNG)) {
    setInterval(async () => {
      try {
        const response = await fetch(`${SERVER_URL}/api/origin`);
        if (!response.ok) return;
        const data = await response.json();

        if (haversineKm(baseLat, baseLng, data.lat, data.lng) > 1) {
          baseLat = data.lat;
          baseLng = data.lng;
          drivers.forEach((driver) => {
            driver.lat = baseLat + (Math.random() - 0.5) * 0.02;
            driver.lng = baseLng + (Math.random() - 0.5) * 0.02;
          });
          console.log(`📍 Re-centered fleet to match browser location: ${baseLat}, ${baseLng}`);
        }
      } catch (error) {
        // Server unreachable this tick - just try again next time.
      }
    }, 10000);
  }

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