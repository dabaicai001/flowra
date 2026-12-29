//! Password and OIDC authentication for Studio. Management credentials never
//! leave the server. Session loss after restart requires a fresh sign-in.
use super::{Connection, Request, Studio, json_response};
use openidconnect::{
    AuthorizationCode, ClientId, ClientSecret, CsrfToken, IssuerUrl, Nonce, PkceCodeChallenge,
    PkceCodeVerifier, RedirectUrl, TokenResponse,
    core::{CoreAuthenticationFlow, CoreClient, CoreProviderMetadata},
    reqwest,
};
use ring::pbkdf2::{self, PBKDF2_HMAC_SHA256};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Read},
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant},
};

const ROUNDS: NonZeroU32 = NonZeroU32::new(600_000).unwrap();
const TTL: u64 = 28_800;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Password {
    salt: [u8; 16],
    verifier: [u8; 32],
}
impl Password {
    fn new(value: &[u8]) -> io::Result<Self> {
        if !(12..=256).contains(&value.len()) {
            return Err(io::Error::other("password must be 12..256 bytes"));
        }
        let mut result = Self {
            salt: [0; 16],
            verifier: [0; 32],
        };
        getrandom::fill(&mut result.salt).map_err(|_| io::Error::other("entropy unavailable"))?;
        pbkdf2::derive(
            PBKDF2_HMAC_SHA256,
            ROUNDS,
            &result.salt,
            value,
            &mut result.verifier,
        );
        Ok(result)
    }
    fn matches(&self, value: &[u8]) -> bool {
        pbkdf2::verify(
            PBKDF2_HMAC_SHA256,
            ROUNDS,
            &self.salt,
            value,
            &self.verifier,
        )
        .is_ok()
    }
}
pub(super) fn hash_password() -> Result<(), String> {
    let mut value = String::new();
    std::io::stdin()
        .take(260)
        .read_to_string(&mut value)
        .map_err(|_| "cannot read password")?;
    let hash = Password::new(value.trim_end_matches(['\r', '\n']).as_bytes())
        .map_err(|e| e.to_string())?;
    println!(
        "{}",
        serde_json::to_string(&hash).map_err(|_| "encoding failed")?
    );
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Account {
    password: Option<Password>,
    subject: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Provider {
    issuer: String,
    client_id: String,
    redirect_uri: String,
    client_secret_file: Option<PathBuf>,
    /// Extra PEM root CA bundle used only for the OIDC HTTPS client. This
    /// supports enterprise providers signed by a private CA; it is never
    /// combined with a way to skip certificate verification.
    ca_file: Option<PathBuf>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    accounts: BTreeMap<String, Account>,
    oidc: Option<Provider>,
}
struct Pending {
    created: Instant,
    identity: String,
    state: String,
    nonce: Nonce,
    pkce: PkceCodeVerifier,
}
struct Session {
    created: Instant,
    identity: String,
}
#[derive(Default)]
struct State {
    sessions: BTreeMap<String, Session>,
    pending: BTreeMap<String, Pending>,
    attempts: BTreeMap<String, (Instant, u8)>,
}
pub(super) struct Auth {
    policy: Policy,
    oidc_roots: Vec<reqwest::Certificate>,
    state: Mutex<State>,
    dummy: Password,
}
fn random() -> io::Result<String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|_| io::Error::other("entropy unavailable"))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}
fn cookie<'a>(req: &'a Request, name: &str) -> Option<&'a str> {
    req.headers
        .get("cookie")?
        .split(';')
        .filter_map(|v| v.trim().split_once('='))
        .find(|(k, _)| *k == name)
        .map(|(_, v)| v)
}
fn deny(out: &mut dyn Connection) -> io::Result<()> {
    eprintln!("{}", json!({"event":"studio_login_denied"}));
    json_response(
        out,
        401,
        &json!({"ok":false,"error":{"code":"login_required"}}),
    )
}
fn deliver(out: &mut dyn Connection, cookie: &str, redirect: Option<&str>) -> io::Result<()> {
    let (status, location, body) = match redirect {
        Some(target) => ("303 See Other", format!("Location: {target}\r\n"), ""),
        None => ("200 OK", String::new(), r#"{"ok":true}"#),
    };
    write!(
        out,
        "HTTP/1.1 {status}\r\n{location}Set-Cookie: {cookie}\r\nContent-Type: application/json\r\nCache-Control: no-store\r\nReferrer-Policy: no-referrer\r\nX-Frame-Options: DENY\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )?;
    out.flush()
}
fn session_cookie(token: &str, production: bool) -> String {
    let secure = if production { "; Secure" } else { "" };
    let ttl = if token.is_empty() { 0 } else { TTL };
    format!("flowra_session={token}; HttpOnly; Path=/; SameSite=Strict; Max-Age={ttl}{secure}")
}
impl Auth {
    pub(super) fn load(path: &Path, production: bool) -> Result<Self, String> {
        let bytes =
            crate::transport::load_file(path).map_err(|_| "cannot read Studio account policy")?;
        let policy: Policy =
            serde_json::from_slice(&bytes).map_err(|_| "invalid Studio account policy")?;
        let mut subjects = BTreeSet::new();
        if !(1..=256).contains(&policy.accounts.len())
            || policy.accounts.iter().any(|(id, a)| {
                !crate::config::valid_id(id)
                    || (a.password.is_none() && a.subject.is_none())
                    || a.subject.as_ref().is_some_and(|s| {
                        s.is_empty() || !subjects.insert(s) || policy.oidc.is_none()
                    })
            })
        {
            return Err("invalid or ambiguous Studio accounts".into());
        }
        let mut oidc_roots = Vec::new();
        if let Some(p) = &policy.oidc {
            let url =
                RedirectUrl::new(p.redirect_uri.clone()).map_err(|_| "invalid redirectUri")?;
            let issuer = IssuerUrl::new(p.issuer.clone()).map_err(|_| "invalid issuer")?;
            let origin = issuer.url();
            let u = url.url();
            if !production
                || origin.scheme() != "https"
                || origin.query().is_some()
                || origin.fragment().is_some()
                || !origin.username().is_empty()
                || origin.password().is_some()
                || p.client_id.is_empty()
                || u.scheme() != "https"
                || u.path() != "/api/v1/auth/callback"
                || u.query().is_some()
                || u.fragment().is_some()
                || !u.username().is_empty()
                || u.password().is_some()
                || subjects.is_empty()
            {
                return Err(
                    "OIDC requires production TLS, issuer, clientId, callback and subject bindings"
                        .into(),
                );
            }
            if let Some(path) = &p.ca_file {
                let bytes =
                    crate::transport::load_file(path).map_err(|_| "cannot read OIDC CA file")?;
                oidc_roots = reqwest::Certificate::from_pem_bundle(&bytes)
                    .map_err(|_| "invalid OIDC CA file")?;
                if oidc_roots.is_empty() {
                    return Err("invalid OIDC CA file".into());
                }
            }
        }
        Ok(Self {
            policy,
            oidc_roots,
            state: Mutex::default(),
            dummy: Password {
                salt: [0; 16],
                verifier: [0; 32],
            },
        })
    }
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        let mut s = self.state.lock().unwrap();
        s.sessions
            .retain(|_, v| v.created.elapsed().as_secs() < TTL);
        s.pending.retain(|_, v| v.created.elapsed().as_secs() < 300);
        s.attempts.retain(|_, v| v.0.elapsed().as_secs() < 60);
        s
    }
    fn allow(&self, id: &str) -> bool {
        let key = if self.policy.accounts.contains_key(id) {
            id
        } else {
            "!"
        };
        let mut s = self.state();
        let entry = s
            .attempts
            .entry(key.to_owned())
            .or_insert((Instant::now(), 0));
        if entry.1 >= 6 {
            return false;
        }
        entry.1 += 1;
        true
    }
    fn issue(
        &self,
        out: &mut dyn Connection,
        studio: &Studio,
        id: &str,
        sso: bool,
        req: &Request,
    ) -> io::Result<()> {
        if (studio.production && id != studio.identity) || !self.policy.accounts.contains_key(id) {
            return deny(out);
        }
        let token = random()?;
        {
            let mut state = self.state();
            if let Some(old) = cookie(req, "flowra_session") {
                state.sessions.remove(old);
            }
            if state.sessions.len() >= 1024 {
                return deny(out);
            }
            state.sessions.insert(
                token.clone(),
                Session {
                    created: Instant::now(),
                    identity: id.to_owned(),
                },
            );
            state.attempts.remove(id);
        }
        eprintln!(
            "{}",
            json!({"event":"studio_login","identity":id,"sso":sso})
        );
        deliver(
            out,
            &session_cookie(&token, studio.production),
            sso.then_some("/"),
        )
    }
    pub(super) fn route(
        &self,
        out: &mut dyn Connection,
        studio: &mut Studio,
        req: &Request,
    ) -> io::Result<()> {
        let auth = req.segments.len() == 4 && req.segments[2] == "auth";
        let action = if auth { req.segments[3].as_str() } else { "" };
        match (req.method.as_str(), action) {
            ("GET", "options") => json_response(
                out,
                200,
                &json!({"ok":true,"sso":self.policy.oidc.is_some(),
                "password":self.policy.accounts.values().any(|a|a.password.is_some())}),
            ),
            ("POST", "login") => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Credentials {
                    username: String,
                    password: String,
                }
                if req.body.len() > 2048 {
                    return deny(out);
                }
                let Ok(c) = serde_json::from_slice::<Credentials>(&req.body) else {
                    return deny(out);
                };
                if (studio.production && c.username != studio.identity)
                    || !self.allow(&c.username)
                    || c.password.len() > 256
                {
                    return deny(out);
                }
                let hash = self
                    .policy
                    .accounts
                    .get(&c.username)
                    .and_then(|u| u.password.as_ref());
                if !hash.unwrap_or(&self.dummy).matches(c.password.as_bytes()) || hash.is_none() {
                    return deny(out);
                }
                self.issue(out, studio, &c.username, false, req)
            }
            ("POST", "logout") => {
                if let Some(key) = cookie(req, "flowra_session")
                    && let Some(old) = self.state().sessions.remove(key)
                {
                    eprintln!(
                        "{}",
                        json!({"event":"studio_logout","identity":old.identity})
                    );
                }
                deliver(out, &session_cookie("", studio.production), None)
            }
            ("GET", "sso" | "callback") if studio.production => {
                if self.oidc(out, studio, req, action).is_err() {
                    eprintln!("{}", json!({"event":"studio_oidc_denied"}));
                    return deliver(
                        out,
                        "flowra_oidc=; Path=/; Max-Age=0; HttpOnly; Secure; SameSite=Lax",
                        Some("/?login=failed"),
                    );
                }
                Ok(())
            }
            _ => {
                let Some(identity) = cookie(req, "flowra_session")
                    .and_then(|k| self.state().sessions.get(k).map(|s| s.identity.clone()))
                    .filter(|id| !studio.production || id == &studio.identity)
                else {
                    return deny(out);
                };
                studio.identity = identity;
                super::serve_api(out, studio, req)
            }
        }
    }
    fn oidc(
        &self,
        out: &mut dyn Connection,
        studio: &Studio,
        req: &Request,
        action: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let p = self.policy.oidc.as_ref().ok_or("no provider")?;
        let pending = if action == "callback" {
            let key = cookie(req, "flowra_oidc").ok_or("missing browser binding")?;
            let item = self.state().pending.remove(key).ok_or("expired")?;
            if req.query.get("state") != Some(&item.state)
                || studio.identity != item.identity
                || !req.query.contains_key("code")
            {
                return Err("invalid callback".into());
            }
            Some(item)
        } else {
            if self
                .policy
                .accounts
                .get(&studio.identity)
                .and_then(|a| a.subject.as_ref())
                .is_none()
                || !self.allow(&studio.identity)
                || self.state().pending.len() >= 128
            {
                return Err("busy".into());
            }
            None
        };
        let mut builder = reqwest::blocking::ClientBuilder::new()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(8));
        for root in &self.oidc_roots {
            builder = builder.add_root_certificate(root.clone());
        }
        let http = builder.build()?;
        let metadata = CoreProviderMetadata::discover(&IssuerUrl::new(p.issuer.clone())?, &http)?;
        if metadata.authorization_endpoint().url().scheme() != "https" {
            return Err("insecure authorization".into());
        }
        let secret = p
            .client_secret_file
            .as_ref()
            .map(|path| {
                crate::transport::load_file(path)
                    .map_err(|_| "secret unavailable")
                    .and_then(|s| String::from_utf8(s).map_err(|_| "invalid secret"))
            })
            .transpose()?
            .map(|s| ClientSecret::new(s.trim().into()));
        let client = CoreClient::from_provider_metadata(
            metadata,
            ClientId::new(p.client_id.clone()),
            secret,
        )
        .set_redirect_uri(RedirectUrl::new(p.redirect_uri.clone())?);
        if let Some(item) = pending {
            let response = client
                .exchange_code(AuthorizationCode::new(req.query["code"].clone()))?
                .set_pkce_verifier(item.pkce)
                .request(&http)?;
            let verifier = client.id_token_verifier();
            let claims = response
                .id_token()
                .ok_or("missing id token")?
                .claims(&verifier, &item.nonce)?;
            if self
                .policy
                .accounts
                .get(&studio.identity)
                .and_then(|a| a.subject.as_deref())
                != Some(claims.subject().as_str())
            {
                return Err("subject mismatch".into());
            }
            self.issue(out, studio, &studio.identity, true, req)?;
        } else {
            let (challenge, pkce) = PkceCodeChallenge::new_random_sha256();
            let (url, state, nonce) = client
                .authorize_url(
                    CoreAuthenticationFlow::AuthorizationCode,
                    CsrfToken::new_random,
                    Nonce::new_random,
                )
                .set_pkce_challenge(challenge)
                .url();
            let key = random()?;
            let mut pending = self.state();
            if pending.pending.len() >= 128 {
                return Err("busy".into());
            }
            pending.pending.insert(
                key.clone(),
                Pending {
                    created: Instant::now(),
                    identity: studio.identity.clone(),
                    state: state.secret().clone(),
                    nonce,
                    pkce,
                },
            );
            drop(pending);
            deliver(
                out,
                &format!("flowra_oidc={key}; HttpOnly; Path=/; SameSite=Lax; Secure; Max-Age=300"),
                Some(url.as_str()),
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn passwords_are_salted_and_verified() {
        assert!(Password::new(b"tiny").is_err());
        let a = Password::new(b"test-only-long-example").unwrap();
        assert!(a.matches(b"test-only-long-example"));
        assert!(!a.matches(b"not-the-same"));
        assert_ne!(
            a.salt,
            Password::new(b"test-only-long-example").unwrap().salt
        );
    }
    #[test]
    fn production_identity_session_expiry_and_logout_are_enforced() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("policy.json");
        let password = Password::new(b"temporary-test-input").unwrap();
        std::fs::write(
            &path,
            json!({"accounts":{"alice":{"password":password}}}).to_string(),
        )
        .unwrap();
        let auth = Auth::load(&path, true).unwrap();
        let mut studio = Studio {
            config: dir.path().join("unused"),
            identity: "bob".into(),
            production: true,
            auth: None,
            timeout_ms: 100,
        };
        let mut req = Request {
            method: "POST".into(),
            segments: vec!["api".into(), "v1".into(), "auth".into(), "login".into()],
            query: BTreeMap::new(),
            headers: BTreeMap::new(),
            body: json!({"username":"alice","password":"temporary-test-input"})
                .to_string()
                .into_bytes(),
        };
        let send = |studio: &mut Studio, req: &Request| {
            let mut buffer = std::io::Cursor::new(Vec::new());
            auth.route(&mut buffer, studio, req).unwrap();
            String::from_utf8(buffer.into_inner()).unwrap()
        };
        assert!(send(&mut studio, &req).starts_with("HTTP/1.1 401"));
        studio.identity = "alice".into();
        let response = send(&mut studio, &req);
        assert!(
            response.contains("HttpOnly")
                && response.contains("SameSite=Strict")
                && response.contains("; Secure")
        );
        let cookie = response
            .split("Set-Cookie: ")
            .nth(1)
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_owned();
        req.headers.insert("cookie".into(), cookie);
        req.segments = vec!["api".into(), "v1".into(), "studio".into()];
        req.method = "GET".into();
        studio.identity = "bob".into();
        assert!(send(&mut studio, &req).starts_with("HTTP/1.1 401"));
        studio.identity = "alice".into();
        auth.state().sessions.values_mut().next().unwrap().created -= Duration::from_secs(TTL + 1);
        assert!(send(&mut studio, &req).starts_with("HTTP/1.1 401"));
        assert!(auth.state().sessions.is_empty());
        req.segments = vec!["api".into(), "v1".into(), "auth".into(), "logout".into()];
        req.method = "POST".into();
        assert!(send(&mut studio, &req).contains("Max-Age=0"));
    }

    #[test]
    fn rejects_ambiguous_enterprise_subjects_and_plaintext() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("policy.json");
        let mut policy = json!({"accounts":{"a":{"subject":"one"},"b":{"subject":"one"}},
            "oidc":{"issuer":"https://id.example","clientId":"test","redirectUri":"https://studio.example/api/v1/auth/callback"}});
        std::fs::write(&path, policy.to_string()).unwrap();
        assert!(Auth::load(&path, true).is_err());
        policy["accounts"]["b"]["subject"] = json!("two");
        std::fs::write(&path, policy.to_string()).unwrap();
        assert!(Auth::load(&path, false).is_err());
        let auth = Auth::load(&path, true).unwrap();
        for _ in 0..6 {
            assert!(auth.allow("a"));
        }
        assert!(!auth.allow("a"));
        assert!(auth.allow("b"));
    }

    #[test]
    fn oidc_ca_file_is_validated_and_loaded_at_startup() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("policy.json");
        let ca = dir.path().join("idp-ca.pem");
        let policy = json!({
            "accounts": {"alice": {"subject": "subject-1"}},
            "oidc": {
                "issuer": "https://idp.example",
                "clientId": "flowra-studio",
                "redirectUri": "https://studio.example/api/v1/auth/callback",
                "caFile": ca,
            }
        });
        std::fs::write(&path, policy.to_string()).unwrap();
        // Missing file is rejected instead of silently falling back to public roots.
        assert!(Auth::load(&path, true).is_err());
        // Empty, malformed and non-certificate files are rejected.
        std::fs::write(&ca, b"").unwrap();
        assert!(Auth::load(&path, true).is_err());
        std::fs::write(
            &ca,
            b"-----BEGIN CERTIFICATE-----\nnot-a-certificate\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        assert!(Auth::load(&path, true).is_err());
        std::fs::write(
            &ca,
            b"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n",
        )
        .unwrap();
        assert!(Auth::load(&path, true).is_err());
        // A PEM bundle with two roots is loaded for the isolated OIDC client.
        let first = rcgen::generate_simple_self_signed(vec!["idp.example".to_owned()]).unwrap();
        let second = rcgen::generate_simple_self_signed(vec!["idp2.example".to_owned()]).unwrap();
        fn pem(der: &[u8]) -> String {
            const TABLE: &[u8; 64] =
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
            let mut output = String::from("-----BEGIN CERTIFICATE-----\n");
            for chunk in der.chunks(3) {
                let bytes = [
                    chunk[0],
                    chunk.get(1).copied().unwrap_or(0),
                    chunk.get(2).copied().unwrap_or(0),
                ];
                let value = ((bytes[0] as u32) << 16) | ((bytes[1] as u32) << 8) | bytes[2] as u32;
                output.push(TABLE[(value >> 18) as usize & 63] as char);
                output.push(TABLE[(value >> 12) as usize & 63] as char);
                output.push(if chunk.len() > 1 {
                    TABLE[(value >> 6) as usize & 63] as char
                } else {
                    '='
                });
                output.push(if chunk.len() > 2 {
                    TABLE[value as usize & 63] as char
                } else {
                    '='
                });
            }
            output.push_str("\n-----END CERTIFICATE-----\n");
            output
        }
        std::fs::write(
            &ca,
            format!(
                "{}{}",
                pem(first.cert.der().as_ref()),
                pem(second.cert.der().as_ref())
            ),
        )
        .unwrap();
        let auth = Auth::load(&path, true).unwrap();
        assert_eq!(auth.oidc_roots.len(), 2);
        // Development mode still rejects OIDC policy even when a CA file is present.
        assert!(Auth::load(&path, false).is_err());
    }
}
