const { Kafka } = require('kafkajs');
require('dotenv').config();

const brokerUrl = process.env.KAFKA_BROKER_URL || 'kafka:9092';
const clientId = process.env.KAFKA_CLIENT_ID || 'ride-surge-engine';

const kafka = new Kafka({
  clientId,
  brokers: [brokerUrl],
});

async function initKafka() {
  const admin = kafka.admin();
  
  // Retry connecting to Kafka
  let connected = false;
  const retries = 15;
  const delay = 4000;
  for (let i = 0; i < retries; i++) {
    try {
      await admin.connect();
      connected = true;
      console.log('Connected to Kafka broker admin');
      break;
    } catch (err) {
      console.log(`Failed to connect to Kafka broker (attempt ${i + 1}/${retries}). Retrying in ${delay / 1000}s...`);
      await new Promise(resolve => setTimeout(resolve, delay));
    }
  }
  
  if (!connected) {
    throw new Error('Could not connect to Kafka AdminClient');
  }

  try {
    const topics = await admin.listTopics();
    console.log('Current topics in Kafka:', topics);

    const topicsToCreate = [];
    
    if (!topics.includes('ride-requests')) {
      topicsToCreate.push({
        topic: 'ride-requests',
        numPartitions: 6,
        replicationFactor: 1,
      });
    } else {
      const metadata = await admin.fetchTopicMetadata({ topics: ['ride-requests'] });
      const partitionCount = metadata.topics[0].partitions.length;
      console.log(`Topic ride-requests already exists with ${partitionCount} partitions`);
      if (partitionCount !== 6) {
        console.warn(`WARNING: Topic ride-requests exists but has ${partitionCount} partitions instead of 6! Attempting to expand...`);
        try {
          await admin.createPartitions({
            topicPartitions: [{ topic: 'ride-requests', count: 6 }]
          });
          console.log('Successfully expanded ride-requests topic partitions to 6');
        } catch (err) {
          console.error('Failed to increase partition count:', err);
        }
      }
    }

    if (!topics.includes('surge-alerts')) {
      topicsToCreate.push({
        topic: 'surge-alerts',
        numPartitions: 1,
        replicationFactor: 1,
      });
    }

    if (topicsToCreate.length > 0) {
      await admin.createTopics({
        topics: topicsToCreate,
        waitForLeaders: true,
      });
      console.log('Successfully created topics:', topicsToCreate.map(t => `${t.topic} (partitions: ${t.numPartitions})`));
    }
  } catch (err) {
    console.error('Error during Kafka topic initialization:', err);
    throw err;
  } finally {
    await admin.disconnect();
  }
}

module.exports = {
  kafka,
  initKafka,
};
