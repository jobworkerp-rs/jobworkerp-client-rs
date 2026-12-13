use tonic::{
    metadata::{Ascii, MetadataValue},
    service::{Interceptor, interceptor::InterceptedService},
    transport::Channel,
};

/// Request metadata key carrying the token of a server that sets `AUTH_TOKEN`.
pub const AUTH_METADATA_KEY: &str = "jobworkerp-auth";

/// Channel of every service client of [`super::JobworkerpClient`]: requests
/// carry the connection's auth token, if it has one.
pub type JobworkerpChannel = InterceptedService<Channel, AuthInterceptor>;

/// Adds the auth token to every request, so that no call path has to pass it
/// in its own metadata.
#[derive(Clone, Default)]
pub struct AuthInterceptor {
    token: Option<MetadataValue<Ascii>>,
}

// The token is a credential: keep it out of debug output and logs.
impl std::fmt::Debug for AuthInterceptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthInterceptor")
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

impl AuthInterceptor {
    /// An empty token is kept: a server started with `AUTH_TOKEN=` expects an
    /// empty header.
    pub fn with_token(token: &str) -> anyhow::Result<Self> {
        let mut token = MetadataValue::try_from(token)
            .map_err(|e| anyhow::anyhow!("the auth token is not a valid header value: {e}"))?;
        // Keeps the token out of HPACK tables and request debug output.
        token.set_sensitive(true);
        Ok(Self { token: Some(token) })
    }
}

impl Interceptor for AuthInterceptor {
    fn call(
        &mut self,
        mut request: tonic::Request<()>,
    ) -> Result<tonic::Request<()>, tonic::Status> {
        if let Some(token) = &self.token {
            request
                .metadata_mut()
                .insert(AUTH_METADATA_KEY, token.clone());
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(interceptor: &mut AuthInterceptor) -> Option<String> {
        interceptor
            .call(tonic::Request::new(()))
            .expect("intercept")
            .metadata()
            .get(AUTH_METADATA_KEY)
            .map(|v| v.to_str().expect("ascii").to_string())
    }

    #[test]
    fn a_token_is_added_to_every_request() {
        let mut interceptor = AuthInterceptor::with_token("secret").unwrap();
        assert_eq!(header(&mut interceptor).as_deref(), Some("secret"));
        assert_eq!(header(&mut interceptor).as_deref(), Some("secret"));
    }

    #[test]
    fn the_token_header_is_marked_sensitive() {
        let request = AuthInterceptor::with_token("secret")
            .unwrap()
            .call(tonic::Request::new(()))
            .unwrap();
        assert!(
            request
                .metadata()
                .get(AUTH_METADATA_KEY)
                .expect("header")
                .is_sensitive()
        );
    }

    #[test]
    fn an_empty_token_is_sent_as_an_empty_header() {
        let mut interceptor = AuthInterceptor::with_token("").unwrap();
        assert_eq!(header(&mut interceptor).as_deref(), Some(""));
    }

    #[test]
    fn without_a_token_no_header_is_added() {
        assert_eq!(header(&mut AuthInterceptor::default()), None);
    }

    #[test]
    fn the_connection_token_replaces_one_in_the_request_metadata() {
        let mut interceptor = AuthInterceptor::with_token("connection").unwrap();
        let mut request = tonic::Request::new(());
        request
            .metadata_mut()
            .insert(AUTH_METADATA_KEY, MetadataValue::from_static("request"));
        let request = interceptor.call(request).unwrap();
        let values: Vec<_> = request
            .metadata()
            .get_all(AUTH_METADATA_KEY)
            .iter()
            .collect();
        assert_eq!(values, vec![MetadataValue::from_static("connection")]);
    }

    #[test]
    fn debug_output_does_not_show_the_token() {
        let shown = format!("{:?}", AuthInterceptor::with_token("secret").unwrap());
        assert!(!shown.contains("secret"), "{shown}");
        assert!(shown.contains("<redacted>"), "{shown}");
    }

    #[test]
    fn a_token_that_is_not_a_valid_header_value_is_refused() {
        assert!(AuthInterceptor::with_token("line\nbreak").is_err());
    }
}
