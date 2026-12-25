/** The options every call takes. */
export interface RequestOptions {
  /** Ends the call, its retries and its waits. */
  signal?: AbortSignal | undefined;
  /**
   * The X-Request-Id of the call, which the server writes in its log and in
   * the request id of an error, as `client.RequestID` of the Go SDK and
   * `.request_id` of the Rust SDK send it. Every request of the call carries
   * it: each attempt, and each page that a list or a log reads. Without it,
   * or with an empty one, the server makes one. One that a header cannot
   * hold, anything but visible ASCII, spaces and tabs, is a TypeError,
   * before anything is sent.
   */
  requestId?: string | undefined;
}

/** The options of a call that changes something. */
export interface WriteOptions extends RequestOptions {
  /**
   * The Idempotency-Key of the call (`[A-Za-z0-9_-]{8,128}`): the same
   * request again with the key gets the stored answer instead of running
   * again. A POST is retried only when it carries one. An empty key counts as
   * none. `newIdempotencyKey` makes one: once for each operation, before its
   * first attempt.
   */
  idempotencyKey?: string | undefined;
}

/** The options of a call that reads a page of a list. */
export interface PageOptions extends RequestOptions {
  /** The most items of a page, 1 to 500. The server's default is 100. */
  limit?: number | undefined;
  /** Where the page starts: the `next_cursor` of the page before. */
  cursor?: string | undefined;
}
