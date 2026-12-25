//! The services of the API, one per group of operations.
//!
//! A [`Client`] hands them out: `client.functions()`, `client.signing_keys()`.
//! Each holds a copy of the client, so it can be kept, moved to another task,
//! and its streams live as long as they are read.

use futures::Stream;
use reqwest::Method;

use crate::client::{Call, Client};
use crate::error::Result;
use crate::types::{
    AppliedEgressPolicy, AuditEvent, AuditListOptions, HealthStatus, Info, List, ListOptions,
    LoginInfo, Namespace, ReadyStatus, RotatedSigningKey, SigningKey, Whoami,
};

mod activations;
mod functions;
mod invocations;
mod pagination;
mod triggers;
mod versions;

pub use activations::{Activations, Logs};
pub use functions::{DeployOptions, Deployment, DraftUpload, Functions, Signer};
pub use invocations::{Invocations, Wait, WebRequest, WebResponse};
pub use triggers::{Schedules, Subscriptions, Workers};
pub use versions::{Aliases, Versions};

pub(crate) use pagination::paginate;

impl<T> Call<List<T>> {
    /// Adds `limit` and `cursor`.
    pub(crate) fn page(self, options: &ListOptions) -> Self {
        self.query_opt("limit", options.limit).query_opt(
            "cursor",
            options.cursor.as_deref().filter(|c| !c.is_empty()),
        )
    }
}

impl Client {
    /// `/healthz` and `/readyz`.
    pub fn health(&self) -> Health {
        Health {
            client: self.clone(),
        }
    }

    /// `/v1/info`.
    pub fn info(&self) -> InfoService {
        InfoService {
            client: self.clone(),
        }
    }

    /// The identity provider and the caller's identity.
    pub fn auth(&self) -> Auth {
        Auth {
            client: self.clone(),
        }
    }

    /// The namespaces of the tenant.
    pub fn namespaces(&self) -> Namespaces {
        Namespaces {
            client: self.clone(),
        }
    }

    /// The functions of the namespace, their drafts and their deploys.
    pub fn functions(&self) -> Functions {
        Functions::new(self.clone())
    }

    /// The versions of the functions of the namespace.
    pub fn versions(&self) -> Versions {
        Versions::new(self.clone())
    }

    /// The aliases of the functions of the namespace.
    pub fn aliases(&self) -> Aliases {
        Aliases::new(self.clone())
    }

    /// Running functions: through the control plane, and through the gateway.
    pub fn invocations(&self) -> Invocations {
        Invocations::new(self.clone())
    }

    /// The activations of the tenant.
    pub fn activations(&self) -> Activations {
        Activations::new(self.clone())
    }

    /// The logs of activations.
    pub fn logs(&self) -> Logs {
        Logs::new(self.clone())
    }

    /// The schedules of the namespace.
    pub fn schedules(&self) -> Schedules {
        Schedules::new(self.clone())
    }

    /// The Cadence worker bindings of the namespace.
    pub fn workers(&self) -> Workers {
        Workers::new(self.clone())
    }

    /// The codeQ subscriptions of the namespace.
    pub fn subscriptions(&self) -> Subscriptions {
        Subscriptions::new(self.clone())
    }

    /// The egress policy of the tenant.
    pub fn egress(&self) -> Egress {
        Egress {
            client: self.clone(),
        }
    }

    /// The audit history of the tenant.
    pub fn audit(&self) -> Audit {
        Audit {
            client: self.clone(),
        }
    }

    /// The signing keys of the tenant.
    pub fn signing_keys(&self) -> SigningKeys {
        SigningKeys {
            client: self.clone(),
        }
    }
}

/// Liveness and readiness. These calls carry no token.
#[derive(Clone, Debug)]
pub struct Health {
    client: Client,
}

impl Health {
    /// `getHealth`: whether the process is alive.
    pub fn live(&self) -> Call<HealthStatus> {
        self.client
            .call("getHealth", Method::GET, self.client.path().lit("healthz"))
            .anonymous()
    }

    /// `getReadiness`: whether the process can serve requests. A process that
    /// cannot is an [`Error::Api`](crate::Error::Api) with status 503.
    pub fn ready(&self) -> Call<ReadyStatus> {
        self.client
            .call(
                "getReadiness",
                Method::GET,
                self.client.path().lit("readyz"),
            )
            .anonymous()
    }
}

/// What the server is and can do.
#[derive(Clone, Debug)]
pub struct InfoService {
    client: Client,
}

impl InfoService {
    /// `getInfo`: the release, API version, limits and features of the
    /// server. It carries no token.
    pub fn get(&self) -> Call<Info> {
        self.client
            .call("getInfo", Method::GET, self.client.path().lit("v1/info"))
            .anonymous()
    }
}

/// The identity provider and the caller's identity.
#[derive(Clone, Debug)]
pub struct Auth {
    client: Client,
}

impl Auth {
    /// `getLoginInfo`: where to get an access token. It carries no token.
    pub fn provider(&self) -> Call<LoginInfo> {
        self.client
            .call(
                "getLoginInfo",
                Method::GET,
                self.client.path().lit("v1/auth/provider"),
            )
            .anonymous()
    }

    /// `getWhoami`: how the installation reads the caller's token.
    pub fn whoami(&self) -> Call<Whoami> {
        self.client.call(
            "getWhoami",
            Method::GET,
            self.client.path().lit("v1/auth/whoami"),
        )
    }
}

/// The namespaces of the tenant that hold functions.
#[derive(Clone, Debug)]
pub struct Namespaces {
    client: Client,
}

impl Namespaces {
    /// `listNamespaces`: one page.
    pub fn list_page(&self, options: &ListOptions) -> Call<List<Namespace>> {
        self.client
            .call(
                "listNamespaces",
                Method::GET,
                self.client.tenant_path().lit("namespaces"),
            )
            .page(options)
    }

    /// `listNamespaces`: every namespace, page after page.
    pub fn list(
        &self,
        options: ListOptions,
    ) -> impl Stream<Item = Result<Namespace>> + Send + 'static + use<> {
        let this = self.clone();
        let limit = options.limit;
        paginate(options.cursor, move |cursor| {
            this.list_page(&ListOptions { limit, cursor }).into_future()
        })
    }
}

/// The egress policy of the tenant.
#[derive(Clone, Debug)]
pub struct Egress {
    client: Client,
}

impl Egress {
    /// `getEgressPolicy`: the policy that applies to the tenant's functions.
    pub fn get(&self) -> Call<AppliedEgressPolicy> {
        self.client.call(
            "getEgressPolicy",
            Method::GET,
            self.client.tenant_path().lit("egress-policy"),
        )
    }

    /// `putEgressPolicy`: replaces the policy. `updated_at_ms` and
    /// `configured` are ignored, so the answer of [`get`](Egress::get) can be
    /// put back.
    pub fn put(&self, policy: &AppliedEgressPolicy) -> Call<AppliedEgressPolicy> {
        self.client
            .call(
                "putEgressPolicy",
                Method::PUT,
                self.client.tenant_path().lit("egress-policy"),
            )
            .json(policy)
    }
}

/// The audit history of the tenant.
#[derive(Clone, Debug)]
pub struct Audit {
    client: Client,
}

impl Audit {
    /// `getAuditHistory`: one page of the events, newest first.
    pub fn list_page(&self, options: &AuditListOptions) -> Call<List<AuditEvent>> {
        self.client
            .call(
                "getAuditHistory",
                Method::GET,
                self.client.tenant_path().lit("audit"),
            )
            .query_opt("since", options.since)
            .query_opt("actor", options.actor.as_deref())
            .query_opt("action", options.action.as_deref())
            .page(&ListOptions {
                limit: options.limit,
                cursor: options.cursor.clone(),
            })
    }

    /// `getAuditHistory`: every event the query selects, page after page. A
    /// page may hold fewer events than the limit, or none, and still have a
    /// next one.
    pub fn list(
        &self,
        options: AuditListOptions,
    ) -> impl Stream<Item = Result<AuditEvent>> + Send + 'static + use<> {
        let this = self.clone();
        let first = options.cursor.clone();
        paginate(first, move |cursor| {
            this.list_page(&AuditListOptions {
                cursor,
                ..options.clone()
            })
            .into_future()
        })
    }
}

/// The signing keys of the tenant.
#[derive(Clone, Debug)]
pub struct SigningKeys {
    client: Client,
}

impl SigningKeys {
    /// `rotateSigningKey`: a new key pair replaces the active key. The private
    /// key is in this answer only.
    ///
    /// The server does not honour an `Idempotency-Key` here, since it never
    /// stores the answer, which holds the private key: the call sends none,
    /// even when [`idempotency_key`](Call::idempotency_key) gives one, and is
    /// never repeated.
    pub fn rotate(&self) -> Call<RotatedSigningKey> {
        self.client
            .call(
                "rotateSigningKey",
                Method::POST,
                self.client.tenant_path().lit("signing-keys/rotate"),
            )
            .ignores_idempotency_key()
    }

    /// `getActiveSigningKey`: the public half of the active key.
    pub fn active(&self) -> Call<SigningKey> {
        self.client.call(
            "getActiveSigningKey",
            Method::GET,
            self.client.tenant_path().lit("signing-keys/active"),
        )
    }

    /// `revokeSigningKey`: revokes a key for good.
    pub fn revoke(&self, kid: &str) -> Call<SigningKey> {
        self.client.call(
            "revokeSigningKey",
            Method::POST,
            self.client
                .tenant_path()
                .lit("signing-keys")
                .param_with("kid", kid, ":revoke"),
        )
    }
}
