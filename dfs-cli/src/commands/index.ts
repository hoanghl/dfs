import type { Command } from "./command.ts";
import { put } from "./put.ts";
import { serve } from "./serve.ts";

export const COMMANDS: readonly Command[] = [serve, put];
