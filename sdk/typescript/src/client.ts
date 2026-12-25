import { resolveRetryPolicy, type RetryPolicy } from "./retry.js";
import { ActivationsService } from "./services/activations.js";
import { AliasesService } from "./services/aliases.js";
import { AuditService } from "./services/audit.js";
import { AuthService } from "./services/auth.js";
import { EgressService } from "./services/egress.js";
import { FunctionsService } from "./services/functions.js";
import { HealthService } from "./services/health.js";
import { InfoService } from "./services/info.js";
import { InvocationsService } from "./services/invocations.js";
import { LogsService } from "./services/logs.js";
import { NamespacesService } from "./services/namespaces.js";
import { SchedulesService } from "./services/schedules.js";
import type { ServiceContext } from "./services/service.js";
import { SigningKeysService } from "./services/signing-keys.js";
import { SubscriptionsService } from "./services/subscriptions.js";
import { VersionsService } from "./services/versions.js";
import { WorkersService } from "./services/workers.js";
import type { TokenSource } from "./tokens.js";
import { Transport } from "./transport.js";
import { trimBaseUrl } from "./urls.js";
import { VERSION } from "./version.js";

/** The options of a {@link SousClient}. */
export interface SousClientOptions {
  /** The control plane, such as `http://localhost:8080` (cs_control.http.addr). */
  baseUrl: string | URL;
  /** The HTTP gateway, for `invocations.http`. Default: baseUrl. */
  gatewayUrl?: string | URL | undefined;
  /**
   * The tenant of every call that names one. Without it, such a call fails
   * with a NoTenantError until withTenant gives the client a tenant; health,
   * info and auth need none.
   */
  tenant?: string | undefined;
  /** The namespace of the calls that have one. Default: `default`. */
  namespace?: string | undefined;
  /** Where the bearer token comes from. Without one, calls go without a token. */
  tokenSource?: TokenSource | undefined;
  /** The fetch of every call. Default: the global fetch, as it is when the client is made. */
  fetch?: typeof fetch | undefined;
  /** When calls are tried again. Default: 3 attempts in all. */
  retry?: RetryPolicy | undefined;
  /** A product name put before `sous-ts/<version>` in the User-Agent. */
  userAgent?: string | undefined;
}

/**
 * A client of the v1 API of Sous, for one tenant and one namespace. Each
 * service holds the calls of a part of the API. A client is immutable:
 * `withNamespace` and `withTenant` return copies that share its fetch, token
 * source and retry policy.
 */
export class SousClient {
  /** The tenant of every call that names one, or "" until withTenant gives one. */
  readonly tenant: string;
  /** The namespace of the calls that have one. */
  readonly namespace: string;

  readonly health: HealthService;
  readonly info: InfoService;
  readonly auth: AuthService;
  readonly namespaces: NamespacesService;
  readonly functions: FunctionsService;
  readonly versions: VersionsService;
  readonly aliases: AliasesService;
  readonly invocations: InvocationsService;
  readonly activations: ActivationsService;
  readonly logs: LogsService;
  readonly schedules: SchedulesService;
  readonly workers: WorkersService;
  readonly subscriptions: SubscriptionsService;
  readonly egress: EgressService;
  readonly audit: AuditService;
  readonly signingKeys: SigningKeysService;

  readonly #options: SousClientOptions;

  constructor(options: SousClientOptions) {
    const tenant = options.tenant ?? "";
    const namespace = options.namespace ?? "default";
    if (typeof tenant !== "string") {
      throw new TypeError("the tenant of a client is a string");
    }
    if (typeof namespace !== "string" || namespace === "") {
      throw new TypeError("the namespace of a client cannot be empty");
    }
    const baseUrl = trimBaseUrl(String(options.baseUrl), "baseUrl");
    const gatewayUrl = options.gatewayUrl === undefined ? baseUrl : trimBaseUrl(String(options.gatewayUrl), "gatewayUrl");
    // The copies of the client share this fetch, even if the global changes.
    const ownFetch = options.fetch ?? globalThis.fetch.bind(globalThis);
    this.#options = { ...options, fetch: ownFetch };
    this.tenant = tenant;
    this.namespace = namespace;

    const product = options.userAgent?.trim() ?? "";
    const transport = new Transport({
      baseUrl,
      gatewayUrl,
      fetch: ownFetch,
      tokenSource: options.tokenSource,
      retry: resolveRetryPolicy(options.retry),
      userAgent: product === "" ? `sous-ts/${VERSION}` : `${product} sous-ts/${VERSION}`,
    });
    const context: ServiceContext = { transport, tenant, namespace };
    this.health = new HealthService(context);
    this.info = new InfoService(context);
    this.auth = new AuthService(context);
    this.namespaces = new NamespacesService(context);
    this.functions = new FunctionsService(context);
    this.versions = new VersionsService(context);
    this.aliases = new AliasesService(context);
    this.invocations = new InvocationsService(context);
    this.activations = new ActivationsService(context);
    this.logs = new LogsService(context);
    this.schedules = new SchedulesService(context);
    this.workers = new WorkersService(context);
    this.subscriptions = new SubscriptionsService(context);
    this.egress = new EgressService(context);
    this.audit = new AuditService(context);
    this.signingKeys = new SigningKeysService(context);
  }

  /** A copy of the client whose calls go to another namespace. */
  withNamespace(namespace: string): SousClient {
    return new SousClient({ ...this.#options, namespace });
  }

  /**
   * A copy of the client whose calls go to another tenant. With "", it is a
   * copy without a tenant, as a client made without one: a call that names
   * the tenant fails with a NoTenantError, unsent.
   */
  withTenant(tenant: string): SousClient {
    if (typeof tenant !== "string") {
      throw new TypeError("the tenant of a client is a string");
    }
    return new SousClient({ ...this.#options, tenant });
  }
}
