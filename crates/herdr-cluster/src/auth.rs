//! Who an agent is.
//!
//! In `k8s` mode a worker's agent presents its projected ServiceAccount token
//! (audience `herdr-cluster`) in the handshake. The cluster checks it with a
//! `TokenReview` and takes the pod name from the token: that pod, and only
//! that pod, is who the connection speaks for. In `shared` mode (`--no-k8s`,
//! tests) the old shared token is accepted and the agent names its own pod.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::k8s::BoxFut;

/// The audience worker tokens for this service carry.
pub const AUDIENCE: &str = "herdr-cluster";

/// The `user.extra` key holding the pod a bound token belongs to.
pub const POD_NAME_EXTRA: &str = "authentication.kubernetes.io/pod-name";

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum AuthMode {
    /// Projected ServiceAccount tokens checked with TokenReview.
    K8s,
    /// The shared `HERDR_CLUSTER_TOKEN` (development and tests only).
    Shared,
}

/// What the API server said about a token.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Review {
    pub authenticated: bool,
    pub username: String,
    pub audiences: Vec<String>,
    /// `user.extra["authentication.kubernetes.io/pod-name"][0]`.
    pub pod_name: Option<String>,
    pub error: Option<String>,
}

/// Asks the API server about a token (a `TokenReview`); a trait so tests can
/// stand in for the API server.
pub trait TokenReviewer: Send + Sync {
    fn review<'a>(&'a self, token: &'a str, audience: &'a str) -> BoxFut<'a, Review>;
}

/// A verdict and when it expires.
type Cached = (Instant, Result<String, String>);

const CACHE_MAX: usize = 1024;
const CACHE_OK: Duration = Duration::from_secs(60);
const CACHE_DENIED: Duration = Duration::from_secs(10);

/// Checks worker tokens: the API server's verdict, the audience, the
/// ServiceAccount, and the pod they name. Verdicts are cached for a minute by
/// the token's SHA-256 (never the token itself).
pub struct Authenticator {
    reviewer: Box<dyn TokenReviewer>,
    service_account: String,
    cache: Mutex<HashMap<[u8; 32], Cached>>,
}

impl Authenticator {
    /// `service_account` is the full username
    /// (`system:serviceaccount:herdr:herdr-worker`) or a bare ServiceAccount
    /// name in `namespace`.
    pub fn new(reviewer: Box<dyn TokenReviewer>, service_account: &str, namespace: &str) -> Self {
        Authenticator {
            reviewer,
            service_account: service_account_username(service_account, namespace),
            cache: Mutex::new(HashMap::new()),
        }
    }

    /// The pod the token belongs to, or why it is refused.
    pub async fn pod_for(&self, token: &str) -> Result<String, String> {
        if token.is_empty() {
            return Err("no token".into());
        }
        let key = sha256(token.as_bytes());
        let now = Instant::now();
        if let Some((until, verdict)) = self.cache.lock().expect("cache").get(&key) {
            if *until > now {
                return verdict.clone();
            }
        }
        let verdict = match self.reviewer.review(token, AUDIENCE).await {
            Ok(r) => self.judge(&r),
            // The API server could not be asked: refuse, but do not remember it.
            Err(e) => return Err(format!("token review failed: {e:#}")),
        };
        let ttl = if verdict.is_ok() {
            CACHE_OK
        } else {
            CACHE_DENIED
        };
        let mut cache = self.cache.lock().expect("cache");
        if cache.len() >= CACHE_MAX {
            cache.retain(|_, (until, _)| *until > now);
            if cache.len() >= CACHE_MAX {
                cache.clear();
            }
        }
        cache.insert(key, (now + ttl, verdict.clone()));
        verdict
    }

    fn judge(&self, r: &Review) -> Result<String, String> {
        if !r.authenticated {
            return Err(format!(
                "token not authenticated{}",
                r.error
                    .as_deref()
                    .map(|e| format!(": {e}"))
                    .unwrap_or_default()
            ));
        }
        if !r.audiences.iter().any(|a| a == AUDIENCE) {
            return Err(format!("token is not for audience {AUDIENCE}"));
        }
        if r.username != self.service_account {
            return Err(format!("{} is not the worker ServiceAccount", r.username));
        }
        match r.pod_name.as_deref() {
            Some(p) if valid_pod_name(p) => Ok(p.to_string()),
            _ => Err("token is not bound to a pod".into()),
        }
    }
}

pub fn service_account_username(sa: &str, namespace: &str) -> String {
    if sa.contains(':') {
        sa.to_string()
    } else {
        format!("system:serviceaccount:{namespace}:{sa}")
    }
}

/// A DNS-1123 pod name: what a pod name in an address may be.
pub fn valid_pod_name(p: &str) -> bool {
    !p.is_empty()
        && p.len() <= 253
        && p.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
}

fn sha256(b: &[u8]) -> [u8; 32] {
    let d = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, b);
    let mut out = [0u8; 32];
    out.copy_from_slice(d.as_ref());
    out
}

/// `TokenReview` against the API server the cluster runs in.
#[cfg(feature = "k8s")]
pub struct KubeTokenReviewer {
    api: kube::Api<k8s_openapi::api::authentication::v1::TokenReview>,
}

#[cfg(feature = "k8s")]
impl KubeTokenReviewer {
    pub async fn new() -> anyhow::Result<Self> {
        let client = kube::Client::try_default().await?;
        Ok(KubeTokenReviewer {
            api: kube::Api::all(client),
        })
    }
}

#[cfg(feature = "k8s")]
impl TokenReviewer for KubeTokenReviewer {
    fn review<'a>(&'a self, token: &'a str, audience: &'a str) -> BoxFut<'a, Review> {
        use k8s_openapi::api::authentication::v1::{TokenReview, TokenReviewSpec};
        Box::pin(async move {
            let req = TokenReview {
                spec: TokenReviewSpec {
                    token: Some(token.to_string()),
                    audiences: Some(vec![audience.to_string()]),
                },
                ..Default::default()
            };
            let r = self
                .api
                .create(&kube::api::PostParams::default(), &req)
                .await?;
            let st = r.status.unwrap_or_default();
            let user = st.user.unwrap_or_default();
            Ok(Review {
                authenticated: st.authenticated.unwrap_or(false),
                username: user.username.unwrap_or_default(),
                audiences: st.audiences.unwrap_or_default(),
                pod_name: user
                    .extra
                    .and_then(|mut e| e.remove(POD_NAME_EXTRA))
                    .and_then(|v| v.into_iter().next()),
                error: st.error,
            })
        })
    }
}

/// A fixed table of tokens (tests, and anyone wiring the cluster up without
/// an API server).
#[derive(Default)]
pub struct StaticReviewer {
    pub tokens: Mutex<HashMap<String, Review>>,
    pub calls: std::sync::atomic::AtomicUsize,
}

impl StaticReviewer {
    /// A token for `pod` as the API server would review it.
    pub fn worker_review(pod: &str) -> Review {
        Review {
            authenticated: true,
            username: "system:serviceaccount:herdr:herdr-worker".into(),
            audiences: vec![AUDIENCE.into()],
            pod_name: Some(pod.into()),
            error: None,
        }
    }
}

impl TokenReviewer for StaticReviewer {
    fn review<'a>(&'a self, token: &'a str, _audience: &'a str) -> BoxFut<'a, Review> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let r = self
            .tokens
            .lock()
            .expect("tokens")
            .get(token)
            .cloned()
            .unwrap_or_default();
        Box::pin(async move { Ok(r) })
    }
}

impl<T: TokenReviewer + ?Sized> TokenReviewer for std::sync::Arc<T> {
    fn review<'a>(&'a self, token: &'a str, audience: &'a str) -> BoxFut<'a, Review> {
        (**self).review(token, audience)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    fn auth(reviews: &[(&str, Review)]) -> (Authenticator, Arc<StaticReviewer>) {
        let r = Arc::new(StaticReviewer::default());
        for (t, rev) in reviews {
            r.tokens.lock().unwrap().insert(t.to_string(), rev.clone());
        }
        (
            Authenticator::new(Box::new(r.clone()), "herdr-worker", "herdr"),
            r,
        )
    }

    #[tokio::test]
    async fn takes_the_pod_from_a_good_token_and_caches_it() {
        let (a, r) = auth(&[("tok", StaticReviewer::worker_review("herdr-worker-1"))]);
        assert_eq!(a.pod_for("tok").await.unwrap(), "herdr-worker-1");
        assert_eq!(a.pod_for("tok").await.unwrap(), "herdr-worker-1");
        assert_eq!(r.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn refuses_bad_tokens() {
        let mut other_sa = StaticReviewer::worker_review("herdr-worker-1");
        other_sa.username = "system:serviceaccount:herdr:herdr-cluster".into();
        let mut other_aud = StaticReviewer::worker_review("herdr-worker-1");
        other_aud.audiences = vec!["cluster-swap".into()];
        let mut no_pod = StaticReviewer::worker_review("x");
        no_pod.pod_name = None;
        let mut bad_name = StaticReviewer::worker_review("x");
        bad_name.pod_name = Some("w/0".into());
        let (a, _) = auth(&[
            ("sa", other_sa),
            ("aud", other_aud),
            ("nopod", no_pod),
            ("badname", bad_name),
        ]);
        for t in ["sa", "aud", "nopod", "badname", "unknown", ""] {
            assert!(a.pod_for(t).await.is_err(), "{t}");
        }
    }

    #[test]
    fn service_account_names() {
        assert_eq!(
            service_account_username("herdr-worker", "herdr"),
            "system:serviceaccount:herdr:herdr-worker"
        );
        assert_eq!(
            service_account_username("system:serviceaccount:x:y", "herdr"),
            "system:serviceaccount:x:y"
        );
    }
}
