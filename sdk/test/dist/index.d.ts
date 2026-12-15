import type { ConnectOptions, NervClient } from './types.js';
export * from './errors.js';
export type * from './types.js';
/** Schema de mesh que este SDK fala (espelha MESH_SCHEMA_VERSION do hub). */
export declare const PROTOCOL_SCHEMA_VERSION = 1;
export declare const SDK_VERSION = "0.1.0";
export declare function connect(opts: ConnectOptions): Promise<NervClient>;
