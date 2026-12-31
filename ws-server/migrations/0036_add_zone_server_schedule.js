/**
 * @file migrations/0036_add_zone_server_schedule.js
 * @brief Adds zones.server_schedule_enabled: rooms that follow the server's schedule in external scheduler mode.
 */

'use strict';

async function columnExists(pool) {
    const [rows] = await pool.execute(
        `SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'zones' AND COLUMN_NAME = 'server_schedule_enabled'`
    );
    return rows.length > 0;
}

async function up(pool) {
    if (await columnExists(pool)) return;
    await pool.execute("ALTER TABLE `zones` ADD COLUMN `server_schedule_enabled` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'Follow the server schedule even when external_scheduler is on'");
    console.log('[Migration 0036] Added zones.server_schedule_enabled');
}

async function down(pool) {
    if (await columnExists(pool)) await pool.execute('ALTER TABLE `zones` DROP COLUMN `server_schedule_enabled`');
}

module.exports = { up, down };
