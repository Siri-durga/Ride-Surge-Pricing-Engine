const express = require('express');
const { initDatabase, getLiveZones, getRecentAlerts } = require('./db');
require('dotenv').config();

const app = express();
const port = process.env.PORT || 3000;

app.use(express.json());

// Endpoint to retrieve the latest statistics for all city zones
app.get('/api/zones/live', async (req, res) => {
  try {
    const dbZones = await getLiveZones();
    const zones = dbZones.map(z => ({
      city_zone: z.city_zone,
      active_drivers: parseInt(z.active_drivers),
      pending_requests: parseInt(z.pending_requests),
      surge_multiplier: parseFloat(parseFloat(z.surge_multiplier).toFixed(4)),
      last_updated: z.last_updated instanceof Date ? z.last_updated.toISOString() : new Date(z.last_updated).toISOString(),
    }));
    res.json({ zones });
  } catch (err) {
    console.error('Error fetching live zones:', err);
    res.status(500).json({ error: 'Failed to retrieve live zone statistics' });
  }
});

// Endpoint to retrieve a list of the most recent surge alerts
app.get('/api/alerts/recent', async (req, res) => {
  try {
    const dbAlerts = await getRecentAlerts(20);
    const alerts = dbAlerts.map(a => ({
      alert_id: a.alert_id,
      city_zone: a.city_zone,
      surge_multiplier: parseFloat(parseFloat(a.surge_multiplier).toFixed(4)),
      timestamp: a.timestamp instanceof Date ? a.timestamp.toISOString() : new Date(a.timestamp).toISOString(),
    }));
    res.json({ alerts });
  } catch (err) {
    console.error('Error fetching recent alerts:', err);
    res.status(500).json({ error: 'Failed to retrieve recent surge alerts' });
  }
});

async function run() {
  console.log('Initializing Database from API...');
  await initDatabase();

  app.listen(port, () => {
    console.log(`REST API Server listening on port ${port}`);
  });
}

run().catch(console.error);
