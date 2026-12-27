import fs from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { config } from "./config.js";
import { logger } from "./logger.js";

const { Pool } = pg;

export const pool = new Pool({
  connectionString: config.DATABASE_URL,
  max: 20,
  idleTimeoutMillis: 30_000,
  connectionTimeoutMillis: 5_000,
});

pool.on("error", (err) => {
  logger.error("postgres pool error", { err: err.message });
});

export async function runMigrations(): Promise<void> {
  const __dirname = path.dirname(fileURLToPath(import.meta.url));
  const candidates = [
    path.resolve(__dirname, "../../migrations/001_init.sql"),
    path.resolve(process.cwd(), "migrations/001_init.sql"),
    path.resolve(process.cwd(), "../migrations/001_init.sql"),
  ];

  let sql: string | null = null;
  for (const candidate of candidates) {
    try {
      sql = await fs.readFile(candidate, "utf8");
      break;
    } catch {
      // try next path
    }
  }

  if (!sql) {
    throw new Error("Could not locate migrations/001_init.sql");
  }

  await pool.query(sql);
  logger.info("database migrations applied");
}
