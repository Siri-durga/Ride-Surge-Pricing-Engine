const { kafka, initKafka } = require('./kafka');
const { initDatabase, insertSurgeAlert } = require('./db');
const { v4: uuidv4 } = require('uuid');
const fs = require('fs');

async function run() {
  console.log('Initializing Database from Pricing Engine...');
  await initDatabase();

  console.log('Initializing Kafka topics from Pricing Engine...');
  await initKafka();

  // Create consumer with group.id containing 'pricing-engine'
  const consumer = kafka.consumer({ groupId: 'pricing-engine-group' });
  const producer = kafka.producer();

  await consumer.connect();
  await producer.connect();
  console.log('Pricing Engine consumer and producer connected');

  await consumer.subscribe({ topic: 'ride-requests', fromBeginning: true });

  // Update heartbeat file periodically
  setInterval(() => {
    try {
      fs.writeFileSync('/tmp/pricing-engine-heartbeat', new Date().toISOString());
    } catch (e) {}
  }, 5000);

  await consumer.run({
    autoCommit: false, // Use manual commit strategy
    eachMessage: async ({ topic, partition, message }) => {
      try {
        const valueStr = message.value.toString();
        const event = JSON.parse(valueStr);

        const { city_zone, active_drivers, pending_requests } = event;

        // Calculate surge multiplier
        // surge = max(1.0, pending_requests / max(1, active_drivers))
        const activeDriversSafe = Math.max(1, active_drivers);
        const surge = Math.max(1.0, pending_requests / activeDriversSafe);

        console.log(`[Pricing Engine] Zone: ${city_zone}, Drivers: ${active_drivers}, Requests: ${pending_requests}, Surge: ${surge.toFixed(2)}`);

        if (surge > 2.0) {
          const alertId = uuidv4();
          const alertTimestamp = new Date().toISOString();
          
          const alertEvent = {
            alert_id: alertId,
            city_zone,
            surge_multiplier: parseFloat(surge.toFixed(4)),
            timestamp: alertTimestamp,
          };

          // 1. Publish to surge-alerts topic
          await producer.send({
            topic: 'surge-alerts',
            messages: [
              {
                key: city_zone,
                value: JSON.stringify(alertEvent),
              }
            ],
          });
          console.log(`[Pricing Engine] Surge alert published for ${city_zone}: ${surge.toFixed(4)}x`);

          // 2. Persist to PostgreSQL database
          await insertSurgeAlert(alertId, city_zone, parseFloat(surge.toFixed(4)), new Date(alertTimestamp));
          console.log(`[Pricing Engine] Surge alert persisted to DB for ${city_zone}`);
        }

        // 3. Manually commit offset after successful processing and persistence
        const commitOffset = (BigInt(message.offset) + 1n).toString();
        await consumer.commitOffsets([
          { topic, partition, offset: commitOffset }
        ]);
      } catch (err) {
        console.error('Error processing message in pricing engine:', err);
      }
    },
  });
}

run().catch(console.error);
