#!/usr/bin/env node

import { runBinary } from "../index.js";

try {
  process.exit(runBinary("rangefind-rs", process.argv.slice(2)));
} catch (error) {
  console.error(`rangefind-rs: ${error.message}`);
  process.exit(1);
}
