const { io } = require('socket.io-client');

// Connect to your running Node.js backend
const socket = io('http://localhost:3000');

// Base starting point (Downtown San Francisco)
const BASE_LAT = 37.7749;
const BASE_LNG = -122.4194;

// Generate 10 fake drivers near the base location
const NUM_DRIVERS = 10;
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