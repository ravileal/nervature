import type { DeliveryResumo, ResourceRef } from './types.js';
/** Base de todos os erros do SDK: `code` estavel para o consumidor distinguir a classe. */
export declare class NervError extends Error {
    readonly code: string;
    constructor(code: string, message: string);
}
/** Conexao/schema do node: baseUrl invalida, token file ilegivel, node fora do ar. */
export declare class NervConnectError extends NervError {
    constructor(message: string);
}
/** O node respondeu, mas nao serve o protocolo esperado pelo SDK (saude/schema). */
export declare class NervProtocolError extends NervError {
    constructor(message: string);
}
/** Argumento invalido do chamador (topic vazio, trace id fora do formato, etc.). */
export declare class NervInvalidArgumentError extends NervError {
    constructor(message: string);
}
/** Operacao de escopo apos o teardown. */
export declare class ScopeClosedError extends NervError {
    constructor(message: string);
}
/** Resposta HTTP nao-2xx de um endpoint. Nunca carrega o token nem headers. */
export declare class NervHttpError extends NervError {
    readonly status: number;
    readonly responseBody: string;
    constructor(status: number, responseBody: string, context: string);
}
/** Deadline de polling atingido: carrega o recurso, o ultimo estado observado e o tempo esperado. */
export declare class NervTimeoutError extends NervError {
    readonly resource: ResourceRef;
    readonly lastObserved: unknown;
    readonly timeoutMs: number;
    readonly waitedMs: number;
    constructor(resource: ResourceRef, lastObserved: unknown, timeoutMs: number, waitedMs: number);
}
/** Entrega em permanent_failure antes do deadline: nao adianta esperar mais. */
export declare class NervDeliveryFailedError extends NervError {
    readonly resource: ResourceRef;
    readonly lastObserved: DeliveryResumo;
    constructor(resource: ResourceRef, lastObserved: DeliveryResumo);
}
