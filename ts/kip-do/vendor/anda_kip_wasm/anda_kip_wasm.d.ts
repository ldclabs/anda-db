/* tslint:disable */
/* eslint-disable */

/**
 * Dumps the complete KIP error taxonomy as JSON.
 */
export function error_catalog(): string;

/**
 * Parses a KIP command (KQL, KML or META) into its AST.
 *
 * Returns a JSON string of either `{"ok": <Command>}` or
 * `{"error": {code, name, message, hint}}`.
 */
export function parse(input: string): string;

/**
 * Parses a batch of commands in one call.
 */
export function parse_batch(inputs_json: string): string;

/**
 * Returns the parsed command's family, or a JSON error envelope on failure.
 */
export function parse_to_command_type(input: string): string;

/**
 * Returns the grammar version this module was built from.
 */
export function parser_version(): string;

export type InitInput = RequestInfo | URL | Response | BufferSource | WebAssembly.Module;

export interface InitOutput {
    readonly memory: WebAssembly.Memory;
    readonly error_catalog: (a: number) => void;
    readonly parse: (a: number, b: number, c: number) => void;
    readonly parse_batch: (a: number, b: number, c: number) => void;
    readonly parse_to_command_type: (a: number, b: number, c: number) => void;
    readonly parser_version: (a: number) => void;
    readonly __wbindgen_add_to_stack_pointer: (a: number) => number;
    readonly __wbindgen_export: (a: number, b: number, c: number) => void;
    readonly __wbindgen_export2: (a: number, b: number) => number;
    readonly __wbindgen_export3: (a: number, b: number, c: number, d: number) => number;
}

export type SyncInitInput = BufferSource | WebAssembly.Module;

/**
 * Instantiates the given `module`, which can either be bytes or
 * a precompiled `WebAssembly.Module`.
 *
 * @param {{ module: SyncInitInput }} module - Passing `SyncInitInput` directly is deprecated.
 *
 * @returns {InitOutput}
 */
export function initSync(module: { module: SyncInitInput } | SyncInitInput): InitOutput;

/**
 * If `module_or_path` is {RequestInfo} or {URL}, makes a request and
 * for everything else, calls `WebAssembly.instantiate` directly.
 *
 * @param {{ module_or_path: InitInput | Promise<InitInput> }} module_or_path - Passing `InitInput` directly is deprecated.
 *
 * @returns {Promise<InitOutput>}
 */
export default function __wbg_init (module_or_path?: { module_or_path: InitInput | Promise<InitInput> } | InitInput | Promise<InitInput>): Promise<InitOutput>;
