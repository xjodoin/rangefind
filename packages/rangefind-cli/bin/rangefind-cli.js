#!/usr/bin/env node

import { createRequire } from "node:module";
import { cliHelpText, routeCliArgs, runBinary } from "../index.js";

const { version } = createRequire(import.meta.url)("../package.json");
const route = routeCliArgs(process.argv.slice(2));

if (route.builtin === "help") {
  console.log(cliHelpText(version));
  process.exit(0);
}
if (route.builtin === "version") {
  console.log(version);
  process.exit(0);
}
if (route.builtin === "unknown") {
  console.error(`rangefind-cli: unknown command "${route.command}"\n`);
  console.error(cliHelpText(version));
  process.exit(2);
}

try {
  process.exit(runBinary(route.tool, route.args));
} catch (error) {
  console.error(`rangefind-cli: ${error.message}`);
  process.exit(1);
}
