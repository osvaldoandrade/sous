//! The paths of the API, with every parameter escaped as one segment.

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use url::Url;

use crate::error::{Error, Result};

/// The bytes a path parameter keeps as they are: the unreserved characters of
/// RFC 3986. Everything else is escaped, `/`, `?`, `#`, `%` and `:` included.
const SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// Escapes one path parameter, so that it reaches the server as one segment.
///
/// An empty parameter, `.` or `..` is refused: no escape survives the parsing
/// of a URL for them (`%2E%2E` is read as `..`), so they would reach another
/// route.
pub(crate) fn segment(name: &str, value: &str) -> Result<String> {
    match value {
        "" => Err(Error::InvalidArgument(format!("{name} is empty"))),
        "." | ".." => Err(Error::InvalidArgument(format!(
            "{name} {value:?} cannot be sent as a path segment"
        ))),
        _ => Ok(utf8_percent_encode(value, SEGMENT).to_string()),
    }
}

/// Builds the path of a call below a base URL.
#[derive(Debug)]
pub(crate) struct PathBuilder {
    path: Result<String>,
}

impl PathBuilder {
    pub(crate) fn new() -> Self {
        PathBuilder {
            path: Ok(String::new()),
        }
    }

    /// A path that fails with `err` when it is built.
    pub(crate) fn failed(err: Error) -> Self {
        PathBuilder { path: Err(err) }
    }

    /// Appends segments written as they are, such as `v1/tenants`.
    pub(crate) fn lit(mut self, segments: &str) -> Self {
        if let Ok(path) = &mut self.path {
            path.push('/');
            path.push_str(segments);
        }
        self
    }

    /// Appends one escaped parameter as a segment.
    pub(crate) fn param(self, name: &str, value: &str) -> Self {
        self.param_with(name, value, "")
    }

    /// Appends one escaped parameter followed by a literal suffix in the same
    /// segment, as in `{name}:invoke`.
    pub(crate) fn param_with(mut self, name: &str, value: &str, suffix: &str) -> Self {
        if let Ok(path) = &mut self.path {
            match segment(name, value) {
                Ok(escaped) => {
                    path.push('/');
                    path.push_str(&escaped);
                    path.push_str(suffix);
                }
                Err(err) => self.path = Err(err),
            }
        }
        self
    }

    /// Appends a path of several segments, as the gateway passes to a function:
    /// each segment is escaped and the slashes between them stay. A leading
    /// slash is dropped. A segment `.` or `..` is refused, since it would
    /// climb out of the function's route.
    pub(crate) fn subpath(mut self, value: &str) -> Self {
        let value = value.strip_prefix('/').unwrap_or(value);
        if value.is_empty() {
            return self;
        }
        if let Ok(path) = &mut self.path {
            for part in value.split('/') {
                if part == "." || part == ".." {
                    self.path = Err(Error::InvalidArgument(format!(
                        "the path {value:?} holds a segment {part:?}, which would leave the function's route"
                    )));
                    return self;
                }
                path.push('/');
                path.push_str(&utf8_percent_encode(part, SEGMENT).to_string());
            }
        }
        self
    }

    /// The URL of the path below `base`, whose own path is kept as a prefix.
    pub(crate) fn build(self, base: &Url) -> Result<Url> {
        let path = self.path?;
        let mut url = base.clone();
        let prefix = base.path().trim_end_matches('/');
        url.set_path(&format!("{prefix}{path}"));
        url.set_query(None);
        url.set_fragment(None);
        Ok(url)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base() -> Url {
        Url::parse("http://sous.test:8080").expect("base URL")
    }

    #[test]
    fn a_parameter_is_one_segment() {
        let url = PathBuilder::new()
            .lit("v1/tenants")
            .param("tenant", "acme")
            .lit("namespaces")
            .param("namespace", "a/b?c#d")
            .lit("functions")
            .param_with("name", "x/../y", ":invoke")
            .build(&base())
            .expect("url");
        assert_eq!(
            url.as_str(),
            "http://sous.test:8080/v1/tenants/acme/namespaces/a%2Fb%3Fc%23d/functions/x%2F..%2Fy:invoke"
        );
        assert_eq!(url.path_segments().map(Iterator::count), Some(7));
    }

    #[test]
    fn percent_and_spaces_are_escaped() {
        let url = PathBuilder::new()
            .param("name", "50% off é")
            .build(&base())
            .expect("url");
        assert_eq!(url.path(), "/50%25%20off%20%C3%A9");
    }

    #[test]
    fn dot_segments_and_empty_names_are_refused() {
        for bad in ["", ".", ".."] {
            let err = PathBuilder::new()
                .lit("v1")
                .param("name", bad)
                .build(&base())
                .expect_err("refused");
            assert!(matches!(err, Error::InvalidArgument(_)), "{bad:?}: {err:?}");
        }
        assert!(
            PathBuilder::new()
                .param("name", "...")
                .build(&base())
                .is_ok()
        );
    }

    #[test]
    fn the_base_path_is_a_prefix() {
        let base = Url::parse("https://example.test/sous/").expect("base URL");
        let url = PathBuilder::new().lit("v1/info").build(&base).expect("url");
        assert_eq!(url.as_str(), "https://example.test/sous/v1/info");
    }

    #[test]
    fn a_subpath_keeps_its_slashes() {
        let url = PathBuilder::new()
            .lit("v1/web")
            .subpath("/a b/c?d/")
            .build(&base())
            .expect("url");
        assert_eq!(url.path(), "/v1/web/a%20b/c%3Fd/");
        assert!(PathBuilder::new().subpath("a/../b").build(&base()).is_err());
    }
}
