#!/usr/bin/env node
/**
 * Executable entrypoint for the `kcw` CLI. Importing this module has no
 * side effects; running it directly dispatches to the CLI.
 *
 * Built by Retsumdk.
 */

import { pathToFileURL } from "node:url";
import { main } from "./cli.js";

const invoked = process.argv[1];
const isEntry = invoked !== undefined && import.meta.url === pathToFileURL(invoked).href;
if (isEntry) {
  main(process.argv.slice(2)).then((code) => {
    process.exitCode = code;
  });
}
