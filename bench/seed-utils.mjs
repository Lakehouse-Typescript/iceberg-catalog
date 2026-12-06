import { readFile } from 'node:fs/promises';
import { resolve } from 'node:path';

export function positiveInteger(value, label, maximum) {
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < 1 || number > maximum) {
    throw new Error(`${label} must be an integer from 1 to ${maximum}`);
  }
  return number;
}

export function parseSeedOption(target, argument, value) {
  if (argument === '--count') {
    target.count = positiveInteger(value, argument, 1_000_000);
  } else if (argument === '--prefix') {
    target.prefix = value;
  } else if (argument === '--concurrency') {
    target.concurrency = positiveInteger(value, argument, 256);
  } else {
    return false;
  }
  return true;
}

export function reportSeedResult(result) {
  process.stdout.write(JSON.stringify(result) + '\n');
  return result.failed === 0;
}

export async function runSeedProfile(profilePath, options, seedService) {
  const profile = JSON.parse(await readFile(resolve(profilePath), 'utf8'));
  if (!profile.services || Object.keys(profile.services).length === 0) {
    throw new Error('Profile must define at least one service');
  }
  const results = await Promise.all(Object.entries(profile.services).map(
    async ([name, service]) => await seedService(name, service, options),
  ));
  if (results.some((succeeded) => !succeeded)) {
    process.exitCode = 1;
  }
}

export async function runSeedCli(args, help, parseArguments, seedService) {
  const options = parseArguments(args);
  if (options.help) {
    process.stdout.write(help + '\n');
    return;
  }
  if (!options.profile) {
    throw new Error('A profile JSON path is required');
  }
  await runSeedProfile(options.profile, options, seedService);
}

export function reportSeedError(error) {
  process.stderr.write(
    (error instanceof Error ? error.message : String(error)) + '\n',
  );
  process.exitCode = 1;
}
