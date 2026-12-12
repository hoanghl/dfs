import type { Command } from "./command.ts";
import { serve } from "./serve.ts";

export const COMMANDS: readonly Command[] = [serve];
