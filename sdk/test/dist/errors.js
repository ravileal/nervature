/** Base de todos os erros do SDK: `code` estavel para o consumidor distinguir a classe. */
export class NervError extends Error {
    code;
    constructor(code, message) {
        super(message);
        this.name = new.target.name;
        this.code = code;
    }
}
/** Conexao/schema do node: baseUrl invalida, token file ilegivel, node fora do ar. */
export class NervConnectError extends NervError {
    constructor(message) {
        super('NERV_CONNECT', message);
    }
}
/** O node respondeu, mas nao serve o protocolo esperado pelo SDK (saude/schema). */
export class NervProtocolError extends NervError {
    constructor(message) {
        super('NERV_PROTOCOL', message);
    }
}
/** Argumento invalido do chamador (topic vazio, trace id fora do formato, etc.). */
export class NervInvalidArgumentError extends NervError {
    constructor(message) {
        super('NERV_INVALID_ARGUMENT', message);
    }
}
/** Operacao de escopo apos o teardown. */
export class ScopeClosedError extends NervError {
    constructor(message) {
        super('NERV_SCOPE_CLOSED', message);
    }
}
/** Resposta HTTP nao-2xx de um endpoint. Nunca carrega o token nem headers. */
export class NervHttpError extends NervError {
    status;
    responseBody;
    constructor(status, responseBody, context) {
        super('NERV_HTTP', `${context} -> HTTP ${status}: ${responseBody.slice(0, 300)}`);
        this.status = status;
        this.responseBody = responseBody.slice(0, 300);
    }
}
/** Deadline de polling atingido: carrega o recurso, o ultimo estado observado e o tempo esperado. */
export class NervTimeoutError extends NervError {
    resource;
    lastObserved;
    timeoutMs;
    waitedMs;
    constructor(resource, lastObserved, timeoutMs, waitedMs) {
        super('NERV_TIMEOUT', `timeout de ${timeoutMs}ms aguardando ${resource.kind} ${resource.id}`
            + `${resource.subscriber ? ` (subscriber ${resource.subscriber})` : ''}; ultimo estado em ${resource.url}`);
        this.resource = resource;
        this.lastObserved = lastObserved;
        this.timeoutMs = timeoutMs;
        this.waitedMs = waitedMs;
    }
}
/** Entrega em permanent_failure antes do deadline: nao adianta esperar mais. */
export class NervDeliveryFailedError extends NervError {
    resource;
    lastObserved;
    constructor(resource, lastObserved) {
        super('NERV_DELIVERY_FAILED', `entrega ${lastObserved.id} do evento ${lastObserved.event_id} (subscriber ${lastObserved.subscriber}) `
            + `em permanent_failure: ${lastRowError(lastObserved)}; inspecione em ${resource.url}`);
        this.resource = resource;
        this.lastObserved = lastObserved;
    }
}
function lastRowError(d) {
    return d.last_error ? d.last_error : 'sem last_error';
}
