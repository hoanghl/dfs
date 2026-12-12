import { COMMANDS } from "./commands/index.ts";
import type { Command, Io } from "./commands/command.ts";

export const VERSION = "0.0.0";

const EXIT_OK = 0;
const EXIT_FAILURE = 1;
const EXIT_USAGE = 2;

function helpText(commands: readonly Command[]): string {
  const lines = ["Usage: dfs <command> [options]", "", "Options:", "  -h, --help     show this help", "  -v, --version  print the version"];

  if (commands.length > 0) {
    const width = Math.max(...commands.map((command) => command.name.length));
    lines.push("", "Commands:");
    for (const command of commands) {
      lines.push(`  ${command.name.padEnd(width)}  ${command.summary}`);
    }
  }

  return lines.join("\n");
}

export async function run(argv: readonly string[], io: Io, commands: readonly Command[] = COMMANDS): Promise<number> {
  const [first, ...rest] = argv;

  if (first === undefined || first === "-h" || first === "--help") {
    io.out(helpText(commands));
    return first === undefined ? EXIT_USAGE : EXIT_OK;
  }

  if (first === "-v" || first === "--version") {
    io.out(VERSION);
    return EXIT_OK;
  }

  const command = commands.find((candidate) => candidate.name === first);
  if (command === undefined) {
    io.err(`dfs: unknown command '${first}'`);
    io.err("Run 'dfs --help' for usage.");
    return EXIT_USAGE;
  }

  try {
    return await command.run(rest, io);
  } catch (error) {
    io.err(`dfs ${command.name}: ${error instanceof Error ? error.message : String(error)}`);
    return EXIT_FAILURE;
  }
}
