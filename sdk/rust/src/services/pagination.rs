//! Every item of a list, page after page.

use std::future::Future;

use futures::stream::{self, Stream, StreamExt, TryStreamExt};

use crate::error::Result;
use crate::types::List;

/// The items of the pages that `fetch` reads, from `cursor` on, until a page
/// has no `next_cursor`. A page that names its own cursor as the next one
/// also ends the list, so that a server that repeats itself does not keep the
/// stream going for ever.
pub(crate) fn paginate<T, F, Fut>(
    cursor: Option<String>,
    fetch: F,
) -> impl Stream<Item = Result<T>> + Send + 'static
where
    T: Send + 'static,
    F: Fn(Option<String>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<List<T>>> + Send + 'static,
{
    struct State<F> {
        fetch: F,
        cursor: Option<String>,
        done: bool,
    }

    let state = State {
        fetch,
        cursor,
        done: false,
    };
    stream::try_unfold(state, |mut state| async move {
        if state.done {
            return Ok::<_, crate::Error>(None);
        }
        let page = (state.fetch)(state.cursor.clone()).await?;
        let next = page.next_cursor;
        state.done = next.is_empty() || state.cursor.as_deref() == Some(next.as_str());
        state.cursor = Some(next);
        Ok(Some((stream::iter(page.items.into_iter().map(Ok)), state)))
    })
    .try_flatten()
    .boxed()
}
