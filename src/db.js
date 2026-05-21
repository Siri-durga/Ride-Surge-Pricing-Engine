const { Pool } = require('pg');
require('dotenv').config();

const pool = process.env.DATABASE_URL
  ? new Pool({ connectionString: process.env.DATABASE_URL })
  : new Pool({
      host: process.env.DB_HOST || 'db',
      port: parseInt(process.env.DB_PORT || '5432'),
      user: process.env.DB_USER || 'postgres',
      password: process.env.DB_PASSWORD || 'postgres',
      database: process.env.DB_NAME || 'pricing_db',
    });

// Helper function to retry DB connection on startup
async function connectWithRetry(retries = 10, delay = 3000) {
  for (let i = 0; i < retries; i++) {
    try {
      const client = await pool.connect();
      console.log('Successfully connected to PostgreSQL');
      client.release();
      return;
    } catch (err) {
      console.log(`Failed to connect to PostgreSQL (attempt ${i + 1}/${retries}). Retrying in ${delay / 1000}s...`);
      await new Promise(resolve => setTimeout(resolve, delay));
    }
  }
  throw new Error('Could not connect to PostgreSQL after multiple attempts');
}

async function initDatabase() {
  await connectWithRetry();
  const client = await pool.connect();
  try {
    await client.query(`
      CREATE TABLE IF NOT EXISTS zone_stats (
        city_zone VARCHAR PRIMARY KEY NOT NULL,
        active_drivers INTEGER NOT NULL,
        pending_requests INTEGER NOT NULL,
        surge_multiplier FLOAT NOT NULL,
        last_updated TIMESTAMP NOT NULL
      );
    `);
    
    await client.query(`
      CREATE TABLE IF NOT EXISTS surge_alerts (
        alert_id VARCHAR PRIMARY KEY NOT NULL,
        city_zone VARCHAR NOT NULL,
        surge_multiplier FLOAT NOT NULL,
        timestamp TIMESTAMP NOT NULL
      );
    `);
    console.log('Database tables initialized successfully');
  } catch (err) {
    console.error('Failed to initialize database tables:', err);
    throw err;
  } finally {
    client.release();
  }
}

async function upsertZoneStats(city_zone, active_drivers, pending_requests, surge_multiplier, last_updated) {
  const query = `
    INSERT INTO zone_stats (city_zone, active_drivers, pending_requests, surge_multiplier, last_updated)
    VALUES ($1, $2, $3, $4, $5)
    ON CONFLICT (city_zone) DO UPDATE
    SET active_drivers = EXCLUDED.active_drivers,
        pending_requests = EXCLUDED.pending_requests,
        surge_multiplier = EXCLUDED.surge_multiplier,
        last_updated = EXCLUDED.last_updated;
  `;
  await pool.query(query, [city_zone, active_drivers, pending_requests, surge_multiplier, last_updated]);
}

async function insertSurgeAlert(alert_id, city_zone, surge_multiplier, timestamp) {
  const query = `
    INSERT INTO surge_alerts (alert_id, city_zone, surge_multiplier, timestamp)
    VALUES ($1, $2, $3, $4);
  `;
  await pool.query(query, [alert_id, city_zone, surge_multiplier, timestamp]);
}

async function getLiveZones() {
  const { rows } = await pool.query('SELECT * FROM zone_stats ORDER BY city_zone;');
  return rows;
}

async function getRecentAlerts(limit = 20) {
  const { rows } = await pool.query('SELECT * FROM surge_alerts ORDER BY timestamp DESC LIMIT $1;', [limit]);
  return rows;
}

module.exports = {
  pool,
  initDatabase,
  upsertZoneStats,
  insertSurgeAlert,
  getLiveZones,
  getRecentAlerts,
};
