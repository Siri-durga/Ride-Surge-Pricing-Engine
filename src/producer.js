const { kafka, initKafka } = require('./kafka');
const { v4: uuidv4 } = require('uuid');
const fs = require('fs');

const cityZones = [
  'downtown',
  'airport',
  'suburbs-north',
  'suburbs-south',
  'business-district',
  'stadium-complex',
];

// Helper to simulate drivers and requests
function simulateZoneData(zone, timeOfDay) {
  // Base drivers and requests configuration per zone
  let baseDrivers = 20;
  let baseRequests = 15;
  let factor = 1.0;

  // Let's use a sine wave based on time of day to create dynamic load
  // timeOfDay goes from 0 to 24 (hours)
  // Rush hours around 8:00 and 18:00
  const morningPeak = Math.exp(-Math.pow(timeOfDay - 8, 2) / 2);
  const eveningPeak = Math.exp(-Math.pow(timeOfDay - 18, 2) / 2);
  const rushHourFactor = 1.0 + 3.0 * (morningPeak + eveningPeak);

  if (zone === 'downtown') {
    baseDrivers = 40;
    baseRequests = 35;
    factor = rushHourFactor;
  } else if (zone === 'airport') {
    baseDrivers = 50;
    baseRequests = 45;
    const airportPeak = Math.exp(-Math.pow((timeOfDay - 22 + 24) % 24 - 2, 2) / 4);
    factor = 1.0 + 2.0 * airportPeak;
  } else if (zone === 'business-district') {
    baseDrivers = 30;
    baseRequests = 25;
    factor = rushHourFactor;
  } else if (zone === 'stadium-complex') {
    baseDrivers = 15;
    baseRequests = 10;
    const stadiumSpike = Math.sin((timeOfDay * Math.PI) / 3) > 0.8 ? 5.0 : 0.8;
    factor = stadiumSpike;
  } else {
    // suburbs-north, suburbs-south
    baseDrivers = 15;
    baseRequests = 12;
    factor = 1.0 + 1.5 * morningPeak;
  }

  // Calculate active drivers and pending requests with some randomness
  const activeDrivers = Math.max(1, Math.round(baseDrivers * (0.8 + Math.random() * 0.4)));
  
  // Random request spikes to trigger surge alert (multiplier > 2.0)
  let pendingRequests;
  if (Math.random() < 0.15) {
    // Generate high demand to trigger surge alert (surge > 2.0)
    pendingRequests = Math.round(activeDrivers * (2.2 + Math.random() * 1.5));
  } else {
    pendingRequests = Math.round(baseRequests * factor * (0.8 + Math.random() * 0.4));
  }

  return {
    active_drivers: activeDrivers,
    pending_requests: pendingRequests,
  };
}

async function run() {
  console.log('Initializing Kafka topics from Producer...');
  await initKafka();

  const producer = kafka.producer();
  await producer.connect();
  console.log('Producer connected to Kafka');

  let tick = 0;
  setInterval(async () => {
    // Simulate current time of day: 24 hour cycle, advance 0.1 hours per tick
    const hour = (tick * 0.1) % 24;
    tick++;

    const messages = [];

    for (const zone of cityZones) {
      const { active_drivers, pending_requests } = simulateZoneData(zone, hour);
      const event = {
        event_id: uuidv4(),
        city_zone: zone,
        timestamp: new Date().toISOString(),
        active_drivers,
        pending_requests,
      };

      messages.push({
        key: zone,
        value: JSON.stringify(event),
      });
    }

    try {
      await producer.send({
        topic: 'ride-requests',
        messages,
      });
      console.log(`Produced batch of ${messages.length} messages to ride-requests`);
      
      // Update heartbeat file for healthcheck
      fs.writeFileSync('/tmp/producer-heartbeat', new Date().toISOString());
    } catch (err) {
      console.error('Error sending messages to Kafka:', err);
    }
  }, 1000);
}

run().catch(console.error);
