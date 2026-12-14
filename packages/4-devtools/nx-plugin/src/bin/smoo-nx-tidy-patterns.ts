#!/usr/bin/env node
import { readTidyHookPatterns } from '../tidy-sources.js';

/** The runtime input of an inferred tidy lint: stdout is the value Nx hashes (tidy-sources.ts says what it names). */
process.stdout.write(`${JSON.stringify(readTidyHookPatterns(process.cwd()))}\n`);
