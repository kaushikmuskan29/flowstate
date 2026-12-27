import { pool, runMigrations } from "./db.js";
import { logger } from "./logger.js";

async function main() {
  await runMigrations();
  await pool.end();
}

main().catch((err) => {
  logger.error("migration failed", { err: (err as Error).message });
  process.exit(1);
});
