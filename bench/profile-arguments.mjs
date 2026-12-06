export function parseProfileArguments(args, defaults, parseOption) {
  const options = { ...defaults };
  for (let index = 0; index < args.length; index += 1) {
    const argument = args[index];
    if (index === 0 && !argument.startsWith('--')) {
      options.profile = argument;
      continue;
    }
    if (argument === '--help') {
      options.help = true;
      continue;
    }
    const value = args[index + 1];
    if (!value || value.startsWith('--')) {
      throw new Error(`Expected a value after ${argument}`);
    }
    if (!parseOption(options, argument, value)) {
      throw new Error(`Unknown option: ${argument}`);
    }
    index += 1;
  }
  return options;
}
