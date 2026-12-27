#!/usr/bin/env node

import { runBinary } from "../index.js";

try {
  process.exit(runBinary("rangefind-build", process.argv.slice(2)));
} catch (error) {
  console.error(`rangefind-build: ${error.message}`);
  process.exit(1);
}
