use std::future::IntoFuture;

use bytes::Bytes;
use futures::Stream;
use reqwest::Method;

use super::paginate;
use crate::client::{Call, Client};
use crate::error::Result;
use crate::path::PathBuilder;
use crate::types::{
    Alias, List, ListOptions, PublishVersionRequest, SetAliasRequest, Version, VersionPublished,
};

/// The versions of the functions of the namespace.
#[derive(Clone, Debug)]
pub struct Versions {
    client: Client,
}

impl Call<VersionPublished> {
    /// Sends `X-CS-Signature`: `<kid>:<signature>`, the id of the tenant's
    /// active signing key and the Ed25519 signature of the bundle, in base64.
    /// Required when the installation requires signatures.
    pub fn signature(self, signature: impl AsRef<str>) -> Self {
        self.header("x-cs-signature", signature.as_ref())
    }
}

impl Versions {
    pub(crate) fn new(client: Client) -> Self {
        Versions { client }
    }

    fn versions_path(&self, name: &str) -> PathBuilder {
        self.client
            .namespace_path()
            .lit("functions")
            .param("name", name)
            .lit("versions")
    }

    /// `publishVersion`: publishes a draft as a new version. A draft published
    /// before is answered with the version its publish made.
    pub fn publish(&self, name: &str, request: &PublishVersionRequest) -> Call<VersionPublished> {
        self.client
            .call("publishVersion", Method::POST, self.versions_path(name))
            .json(request)
    }

    /// `listVersions`: one page.
    pub fn list_page(&self, name: &str, options: &ListOptions) -> Call<List<Version>> {
        self.client
            .call("listVersions", Method::GET, self.versions_path(name))
            .page(options)
    }

    /// `listVersions`: every version of the function, page after page.
    pub fn list(
        &self,
        name: &str,
        options: ListOptions,
    ) -> impl Stream<Item = Result<Version>> + Send + 'static + use<> {
        let this = self.clone();
        let name = name.to_owned();
        let limit = options.limit;
        paginate(options.cursor, move |cursor| {
            this.list_page(&name, &ListOptions { limit, cursor })
                .into_future()
        })
    }

    /// `getVersion`.
    pub fn get(&self, name: &str, version: i64) -> Call<Version> {
        self.client.call(
            "getVersion",
            Method::GET,
            self.versions_path(name)
                .param("version", &version.to_string()),
        )
    }

    /// `getVersionSBOM`: the CycloneDX 1.5 JSON document built when the
    /// version was published, as bytes.
    pub fn sbom(&self, name: &str, version: i64) -> Call<Bytes> {
        self.client
            .call_bytes(
                "getVersionSBOM",
                Method::GET,
                self.versions_path(name)
                    .param("version", &version.to_string())
                    .lit("sbom"),
            )
            .accept(Some("application/vnd.cyclonedx+json, application/json"))
    }
}

/// The aliases of the functions of the namespace.
#[derive(Clone, Debug)]
pub struct Aliases {
    client: Client,
}

impl Aliases {
    pub(crate) fn new(client: Client) -> Self {
        Aliases { client }
    }

    fn aliases_path(&self, name: &str) -> PathBuilder {
        self.client
            .namespace_path()
            .lit("functions")
            .param("name", name)
            .lit("aliases")
    }

    /// `setAlias`: points `alias` at `version`.
    pub fn set(&self, name: &str, alias: &str, version: i64) -> Call<Alias> {
        self.client
            .call(
                "setAlias",
                Method::PUT,
                self.aliases_path(name).param("alias", alias),
            )
            .json(&SetAliasRequest { version })
    }

    /// `getAlias`.
    pub fn get(&self, name: &str, alias: &str) -> Call<Alias> {
        self.client.call(
            "getAlias",
            Method::GET,
            self.aliases_path(name).param("alias", alias),
        )
    }

    /// `listAliases`: one page.
    pub fn list_page(&self, name: &str, options: &ListOptions) -> Call<List<Alias>> {
        self.client
            .call("listAliases", Method::GET, self.aliases_path(name))
            .page(options)
    }

    /// `listAliases`: every alias of the function, page after page.
    pub fn list(
        &self,
        name: &str,
        options: ListOptions,
    ) -> impl Stream<Item = Result<Alias>> + Send + 'static + use<> {
        let this = self.clone();
        let name = name.to_owned();
        let limit = options.limit;
        paginate(options.cursor, move |cursor| {
            this.list_page(&name, &ListOptions { limit, cursor })
                .into_future()
        })
    }

    /// `deleteAlias`. The version stays.
    pub fn delete(&self, name: &str, alias: &str) -> Call<()> {
        self.client.call_empty(
            "deleteAlias",
            Method::DELETE,
            self.aliases_path(name).param("alias", alias),
        )
    }
}
