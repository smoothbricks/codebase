import type { BlockIndex } from '../block-index.js';
import type { FileDB } from '../filedb.js';

export type HookToolArgs =
  | {
      file_path: string;
      filePath?: string;
      path?: string;
      old_string?: string;
      new_string?: string;
      content?: string;
    }
  | {
      filePath: string;
      file_path?: string;
      path?: string;
      oldString?: string;
      newString?: string;
      content?: string;
    }
  | {
      path: string;
      file_path?: string;
      filePath?: string;
      content?: string;
    }
  | {
      command: string;
      file_path?: undefined;
      filePath?: undefined;
      path?: undefined;
    }
  | {
      file_path?: undefined;
      filePath?: undefined;
      path?: undefined;
      command?: undefined;
    };

export interface HookInput {
  tool: string;
  sessionID: string;
  callID: string;
  args: HookToolArgs;
}

export interface HookOutput {
  title?: string;
  output?: string;
}
export interface RunCommandResult {
  stdout: string;
  stderr: string;
  exitCode: number;
}

type RunCommand = (cmd: string, args: string[]) => Promise<RunCommandResult>;

// WHY: injected readFile + runCommand keeps this testable without real filesystem or CLI
export function createTangleStitchHook(
  index: BlockIndex,
  filedb: FileDB,
  runCommand: RunCommand,
  readFile: (path: string) => Promise<string>,
): (input: HookInput, output: HookOutput) => Promise<void> {
  return async (input, output) => {
    if (input.tool !== 'edit' && input.tool !== 'write') return;

    const filePath = extractFilePath(input.args);
    if (!filePath) return;

    if (filePath.endsWith('.md')) {
      await handleMarkdownEdit(filePath, index, filedb, runCommand, readFile, output);
    } else if (filedb.isManaged(filePath)) {
      await handleTangleTargetEdit(filePath, index, filedb, runCommand, readFile, output);
    }
  };
}

function extractFilePath(args: HookToolArgs): string | undefined {
  // WHY: OpenCode edit/write tools pass the file path as `file_path` or `filePath`
  const raw = args.file_path ?? args.filePath ?? args.path;
  return typeof raw === 'string' ? raw : undefined;
}

async function handleMarkdownEdit(
  mdPath: string,
  index: BlockIndex,
  filedb: FileDB,
  runCommand: RunCommand,
  readFile: (path: string) => Promise<string>,
  output: HookOutput,
): Promise<void> {
  const blocks = index.listBlocks(mdPath);
  // WHY: only run tangle if this .md file actually has code blocks we track
  if (blocks.length === 0) return;

  const result = await runCommand('entangled', ['tangle']);
  if (result.exitCode !== 0) {
    appendError(output, 'entangled tangle', result);
    return;
  }

  // WHY: rebuild index for this file so subsequent lookups reflect the edit
  try {
    const content = await readFile(mdPath);
    index.addFile(mdPath, content);
  } catch {
    // WHY: file read failure after successful tangle is non-fatal
  }

  // WHY: reload filedb so isManaged() reflects any new tangle targets
  try {
    await filedb.load(readFile);
  } catch {
    // non-fatal
  }
}

async function handleTangleTargetEdit(
  targetPath: string,
  index: BlockIndex,
  filedb: FileDB,
  runCommand: RunCommand,
  readFile: (path: string) => Promise<string>,
  output: HookOutput,
): Promise<void> {
  const result = await runCommand('entangled', ['stitch']);
  if (result.exitCode !== 0) {
    appendError(output, 'entangled stitch', result);
    return;
  }

  // WHY: find which .md files contribute blocks to this target, then rebuild their index entries
  const affectedBlocks = index.getByTarget(targetPath);
  const affectedMdFiles = new Set(affectedBlocks.map((b) => b.file));

  for (const mdPath of affectedMdFiles) {
    try {
      const content = await readFile(mdPath);
      index.addFile(mdPath, content);
    } catch {
      // WHY: file read failure after successful stitch is non-fatal
    }
  }

  // WHY: reload filedb so stat info reflects the stitch
  try {
    await filedb.load(readFile);
  } catch {
    // non-fatal
  }
}

function appendError(output: HookOutput, command: string, result: RunCommandResult): void {
  const errorInfo = `[${command}] failed (exit ${result.exitCode}):\n${result.stderr || result.stdout}`;
  // WHY: append to existing output so the LLM sees the error alongside the tool result.
  // The plugin's tool.execute.after output type has { title, output, metadata } — no error field.
  const existing = typeof output.output === 'string' ? `${output.output}\n` : '';
  output.output = existing + errorInfo;
}
