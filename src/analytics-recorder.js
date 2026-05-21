const { kafka, initKafka } = require('./kafka');
const { initDatabase, upsertZoneStats } = require('./db');
const fs = require('fs');

const zoneStates = new Map();

async function run() {
  console.log('Initializing Database from Analytics Recorder...');
  await initDatabase();

  console.log('Initializing Kafka topics from Analytics Recorder...');
  await initKafka();

  // Create consumer with group.id containing 'analytics-recorder'
  const consumer = kafka.consumer({ groupId: 'analytics-recorder-group' });

  await consumer.connect();
  console.log('Analytics Recorder consumer connected');

  await consumer.subscribe({ topic: 'ride-requests', fromBeginning: true });

  // Update heartbeat file periodically
  setInterval(() => {
    try {
      fs.writeFileSync('/tmp/analytics-recorder-heartbeat', new Date().toISOString());
    } catch (e) {}
  }, 5000);

  await consumer.run({
    autoCommit: true,
    eachMessage: async ({ message }) => {
      try {
        const event = JSON.parse(message.value.toString());
        const { city_zone, active_drivers, pending_requests, timestamp } = event;

        // Calculate surge
        const activeDriversSafe = Math.max(1, active_drivers);
        const surge = Math.max(1.0, pending_requests / activeDriversSafe);

        zoneStates.set(city_zone, {
          active_drivers,
          pending_requests,
          surge_multiplier: parseFloat(surge.toFixed(4)),
          last_updated: timestamp,
        });
      } catch (err) {
        console.error('Error parsing message in analytics recorder:', err);
      }
    },
  });

  // Periodically write the accumulated in-memory state to the database
  // Interval of 10 seconds is well within the 45 seconds requirement
  setInterval(async () => {
    if (zoneStates.size === 0) return;
    
    console.log(`[Analytics Recorder] Starting periodic DB write for ${zoneStates.size} zones...`);
    for (const [zone, stats] of zoneStates.entries()) {
      try {
        await upsertZoneStats(
          zone,
          stats.active_drivers,
          stats.pending_requests,
          stats.surge_multiplier,
          new Date(stats.last_updated)
        );
        console.log(`[Analytics Recorder] Updated DB stats for zone: ${zone} (Surge: ${stats.surge_multiplier})`);
      } catch (err) {
        console.error(`[Analytics Recorder] Failed to upsert stats for zone ${zone}:`, err);
      }
    }
  }, 10000);
}

run().catch(console.error);
