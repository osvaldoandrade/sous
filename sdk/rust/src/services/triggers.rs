use std::future::IntoFuture;

use futures::Stream;
use reqwest::Method;

use super::paginate;
use crate::client::{Call, Client};
use crate::error::Result;
use crate::path::PathBuilder;
use crate::types::{
    CreateScheduleRequest, CreateSubscriptionRequest, CreateWorkerBindingRequest, List,
    ListOptions, Schedule, Subscription, UpdateScheduleRequest, UpdateSubscriptionRequest,
    WorkerBinding,
};

/// The schedules of the namespace.
#[derive(Clone, Debug)]
pub struct Schedules {
    client: Client,
}

impl Schedules {
    pub(crate) fn new(client: Client) -> Self {
        Schedules { client }
    }

    fn path(&self) -> PathBuilder {
        self.client.namespace_path().lit("schedules")
    }

    /// `createSchedule`. A name that is taken is 409 `CS_ALREADY_EXISTS`.
    pub fn create(&self, request: &CreateScheduleRequest) -> Call<Schedule> {
        self.client
            .call("createSchedule", Method::POST, self.path())
            .json(request)
    }

    /// `listSchedules`: one page.
    pub fn list_page(&self, options: &ListOptions) -> Call<List<Schedule>> {
        self.client
            .call("listSchedules", Method::GET, self.path())
            .page(options)
    }

    /// `listSchedules`: every schedule of the namespace, page after page.
    pub fn list(
        &self,
        options: ListOptions,
    ) -> impl Stream<Item = Result<Schedule>> + Send + 'static + use<> {
        let this = self.clone();
        let limit = options.limit;
        paginate(options.cursor, move |cursor| {
            this.list_page(&ListOptions { limit, cursor }).into_future()
        })
    }

    /// `getSchedule`.
    pub fn get(&self, name: &str) -> Call<Schedule> {
        self.client
            .call("getSchedule", Method::GET, self.path().param("name", name))
    }

    /// `updateSchedule`: replaces the rule, the overlap policy, the function
    /// and the payload of a schedule. One that does not exist is 404
    /// `CS_NOT_FOUND`.
    pub fn update(&self, name: &str, request: &UpdateScheduleRequest) -> Call<Schedule> {
        self.client
            .call(
                "updateSchedule",
                Method::PUT,
                self.path().param("name", name),
            )
            .json(request)
    }

    /// `deleteSchedule`.
    pub fn delete(&self, name: &str) -> Call<()> {
        self.client.call_empty(
            "deleteSchedule",
            Method::DELETE,
            self.path().param("name", name),
        )
    }
}

/// The Cadence worker bindings of the namespace.
#[derive(Clone, Debug)]
pub struct Workers {
    client: Client,
}

impl Workers {
    pub(crate) fn new(client: Client) -> Self {
        Workers { client }
    }

    fn path(&self) -> PathBuilder {
        self.client.namespace_path().lit("cadence/workers")
    }

    /// `createWorkerBinding`. A name that is taken is 409 `CS_ALREADY_EXISTS`.
    pub fn create(&self, request: &CreateWorkerBindingRequest) -> Call<WorkerBinding> {
        self.client
            .call("createWorkerBinding", Method::POST, self.path())
            .json(request)
    }

    /// `listWorkerBindings`: one page.
    pub fn list_page(&self, options: &ListOptions) -> Call<List<WorkerBinding>> {
        self.client
            .call("listWorkerBindings", Method::GET, self.path())
            .page(options)
    }

    /// `listWorkerBindings`: every binding of the namespace, page after page.
    pub fn list(
        &self,
        options: ListOptions,
    ) -> impl Stream<Item = Result<WorkerBinding>> + Send + 'static + use<> {
        let this = self.clone();
        let limit = options.limit;
        paginate(options.cursor, move |cursor| {
            this.list_page(&ListOptions { limit, cursor }).into_future()
        })
    }

    /// `getWorkerBinding`.
    pub fn get(&self, name: &str) -> Call<WorkerBinding> {
        self.client.call(
            "getWorkerBinding",
            Method::GET,
            self.path().param("name", name),
        )
    }

    /// `updateWorkerBinding`: replaces the settings of a binding, under the
    /// name `name` (the name of the body is ignored).
    pub fn update(&self, name: &str, request: &CreateWorkerBindingRequest) -> Call<WorkerBinding> {
        self.client
            .call(
                "updateWorkerBinding",
                Method::PUT,
                self.path().param("name", name),
            )
            .json(request)
    }

    /// `deleteWorkerBinding`.
    pub fn delete(&self, name: &str) -> Call<()> {
        self.client.call_empty(
            "deleteWorkerBinding",
            Method::DELETE,
            self.path().param("name", name),
        )
    }
}

/// The codeQ subscriptions of the namespace.
#[derive(Clone, Debug)]
pub struct Subscriptions {
    client: Client,
}

impl Subscriptions {
    pub(crate) fn new(client: Client) -> Self {
        Subscriptions { client }
    }

    fn path(&self) -> PathBuilder {
        self.client.namespace_path().lit("subscriptions")
    }

    /// `createSubscription`.
    pub fn create(&self, request: &CreateSubscriptionRequest) -> Call<Subscription> {
        self.client
            .call("createSubscription", Method::POST, self.path())
            .json(request)
    }

    /// `listSubscriptions`: one page.
    pub fn list_page(&self, options: &ListOptions) -> Call<List<Subscription>> {
        self.client
            .call("listSubscriptions", Method::GET, self.path())
            .page(options)
    }

    /// `listSubscriptions`: every subscription of the namespace, page after
    /// page.
    pub fn list(
        &self,
        options: ListOptions,
    ) -> impl Stream<Item = Result<Subscription>> + Send + 'static + use<> {
        let this = self.clone();
        let limit = options.limit;
        paginate(options.cursor, move |cursor| {
            this.list_page(&ListOptions { limit, cursor }).into_future()
        })
    }

    /// `getSubscription`.
    pub fn get(&self, name: &str) -> Call<Subscription> {
        self.client.call(
            "getSubscription",
            Method::GET,
            self.path().param("name", name),
        )
    }

    /// `updateSubscription`: replaces the topic, filter, mode, function and
    /// concurrency of a subscription.
    pub fn update(&self, name: &str, request: &UpdateSubscriptionRequest) -> Call<Subscription> {
        self.client
            .call(
                "updateSubscription",
                Method::PUT,
                self.path().param("name", name),
            )
            .json(request)
    }

    /// `deleteSubscription`.
    pub fn delete(&self, name: &str) -> Call<()> {
        self.client.call_empty(
            "deleteSubscription",
            Method::DELETE,
            self.path().param("name", name),
        )
    }

    /// `enableSubscription`.
    pub fn enable(&self, name: &str) -> Call<Subscription> {
        self.client.call(
            "enableSubscription",
            Method::POST,
            self.path().param_with("name", name, ":enable"),
        )
    }

    /// `disableSubscription`.
    pub fn disable(&self, name: &str) -> Call<Subscription> {
        self.client.call(
            "disableSubscription",
            Method::POST,
            self.path().param_with("name", name, ":disable"),
        )
    }
}
