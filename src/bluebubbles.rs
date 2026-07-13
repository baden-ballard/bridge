//! HTTP client for a locally-running BlueBubbles Server.
//!
//! BlueBubbles v1.9.9 exposes a REST API on e.g. `http://127.0.0.1:1234`.
//! Bridge uses it for the three outbound features AppleScript can't cover
//! cleanly: group chat creation, tapbacks (`/react`), and typing indicators
//! (`/typing`). All endpoints verified against
//! `BlueBubblesApp/bluebubbles-server` tag v1.9.9.
//!
//! Auth: v1.9.9 accepts `?password=<pw>` as a query param on every request.
//! Header auth and bearer tokens are NOT supported. The same query param
//! also accepts `guid=` and `token=` but we standardize on `password`.
//!
//! All methods return `BlueBubblesError` so the caller can distinguish
//! transport errors (client can't reach the server) from API errors
//! (server returned a non-2xx).

use crate::config::BlueBubblesConfig;
use reqwest::multipart::{Form, Part};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tracing::debug;

/// Default request timeout for every BB REST call. BB runs on localhost
/// so a low timeout is fine; keeps Bridge's `/react` and `/typing`
/// endpoints from hanging if the BB server is wedged.
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);

/// Timeout specifically for attachment uploads. Intentionally short:
/// BB's actual AppleScript send completes in ~1s even for large files,
/// but BB v1.9.9 has a known bug where the server never closes the HTTP
/// response on `/api/v1/message/attachment` after a successful send
/// (observed during live testing — attachment lands on the recipient
/// while Bridge's POST sits open until it times out). 15s is the wall:
/// anything past that is either a real BB failure or the hang bug, and
/// the endpoint layer verifies success via chat.db when it fires.
const ATTACHMENT_TIMEOUT: Duration = Duration::from_secs(15);

/// Timeout for outbound text sends that go through BB's `/api/v1/message/text`
/// path — used for inline-reply and send-with-effect dispatches. Kept at 15s
/// to match the attachment path: BB's own send completes in ~1s but v1.9.9's
/// `/message/attachment` demonstrably hangs the HTTP response, and the
/// `/message/text` handler uses enough of the same private-API plumbing that
/// the same bug could surface there. Callers that see a timeout verify the
/// row via chat.db before failing the request.
const TEXT_SEND_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, thiserror::Error)]
pub enum BlueBubblesError {
    #[error("bluebubbles HTTP transport: {0}")]
    Transport(#[from] reqwest::Error),

    #[error("bluebubbles API error (status {status}): {body}")]
    Api { status: u16, body: String },

    #[error("bluebubbles response shape unexpected: {0}")]
    Parse(String),
}

impl BlueBubblesError {
    /// True when the underlying transport failure was a request timeout.
    /// Used by the `/send` endpoint to detect the BB v1.9.9 attachment-hang
    /// bug and attempt chat.db verification before failing the caller.
    pub fn is_timeout(&self) -> bool {
        matches!(self, BlueBubblesError::Transport(e) if e.is_timeout())
    }
}

/// Friendly tapback labels used in Bridge's public API + chat.db
/// enrichment. Mapped to BB's wire-format reaction strings below.
/// Accepted on `POST /react` — anything else → 400.
pub const VALID_REACTIONS: &[&str] = &[
    "loved",
    "liked",
    "disliked",
    "laughed",
    "emphasized",
    "questioned",
];

/// Map the friendly reaction label to BB's exact wire string. For "add"
/// the BB value is e.g. `love`; for "remove" it's `-love`. Verified against
/// `bluebubbles-server/.../messageInterface.ts:27-40` (tag v1.9.9).
pub fn reaction_to_bb_wire(reaction: &str, remove: bool) -> Option<String> {
    let base = match reaction {
        "loved" => "love",
        "liked" => "like",
        "disliked" => "dislike",
        "laughed" => "laugh",
        "emphasized" => "emphasize",
        "questioned" => "question",
        _ => return None,
    };
    Some(if remove {
        format!("-{}", base)
    } else {
        base.to_string()
    })
}

/// Data returned from `POST /api/v1/chat/new`. BB's response envelope is
/// `{ status, message, data: { guid, ... } }`; we only need `data.guid`.
#[derive(Debug, Clone)]
pub struct ChatInfo {
    pub guid: String,
}

#[derive(Clone)]
pub struct BlueBubblesClient {
    base_url: String,
    password: String,
    http: Client,
    /// Dedicated client for attachment uploads — same config as `http`
    /// but with a longer timeout for large files.
    http_upload: Client,
    /// Dedicated client for outbound text sends via `/api/v1/message/text`.
    /// Same 15s wall as `http_upload`; separate instance so a future tweak
    /// to one doesn't affect the other.
    http_text_send: Client,
    /// Max bytes Bridge will forward per attachment (enforced in
    /// `/send`'s attachment bytes-assembly step — this is cached here so
    /// the server handler can consult it without plumbing the config
    /// through every call site).
    max_attachment_bytes: u64,
}

impl BlueBubblesClient {
    /// Build a client from the `[bluebubbles]` config block. Trims the
    /// trailing `/` off `server_url` so callers can write either form.
    pub fn from_config(cfg: &BlueBubblesConfig) -> Self {
        let base_url = cfg.server_url.trim_end_matches('/').to_string();
        let http = Client::builder()
            .timeout(HTTP_TIMEOUT)
            .build()
            .unwrap_or_else(|_| Client::new());
        let http_upload = Client::builder()
            .timeout(ATTACHMENT_TIMEOUT)
            .build()
            .unwrap_or_else(|_| Client::new());
        let http_text_send = Client::builder()
            .timeout(TEXT_SEND_TIMEOUT)
            .build()
            .unwrap_or_else(|_| Client::new());
        Self {
            base_url,
            password: cfg.password.clone(),
            http,
            http_upload,
            http_text_send,
            max_attachment_bytes: cfg.max_attachment_bytes,
        }
    }

    /// Alternate constructor for tests — lets them aim at a wiremock URL
    /// without touching `BlueBubblesConfig`.
    #[cfg(test)]
    pub fn new_for_test(base_url: impl Into<String>, password: impl Into<String>) -> Self {
        Self::new_for_test_with_cap(base_url, password, 104_857_600)
    }

    /// Test constructor with a caller-chosen attachment cap — used by
    /// the 413 unit test to exercise the cap without allocating 100 MB.
    #[cfg(test)]
    pub fn new_for_test_with_cap(
        base_url: impl Into<String>,
        password: impl Into<String>,
        max_attachment_bytes: u64,
    ) -> Self {
        let base_url = base_url.into().trim_end_matches('/').to_string();
        Self {
            base_url,
            password: password.into(),
            http: Client::builder()
                .timeout(HTTP_TIMEOUT)
                .build()
                .unwrap_or_else(|_| Client::new()),
            http_upload: Client::builder()
                .timeout(ATTACHMENT_TIMEOUT)
                .build()
                .unwrap_or_else(|_| Client::new()),
            http_text_send: Client::builder()
                .timeout(TEXT_SEND_TIMEOUT)
                .build()
                .unwrap_or_else(|_| Client::new()),
            max_attachment_bytes,
        }
    }

    /// Test constructor that lets the caller pick the attachment upload
    /// timeout. Used by tests for the BB v1.9.9 hang workaround so they
    /// can provoke a reqwest timeout in sub-second wall time instead of
    /// waiting the production 15s.
    #[cfg(test)]
    pub fn new_for_test_with_attachment_timeout(
        base_url: impl Into<String>,
        password: impl Into<String>,
        attachment_timeout: Duration,
    ) -> Self {
        let base_url = base_url.into().trim_end_matches('/').to_string();
        Self {
            base_url,
            password: password.into(),
            http: Client::builder()
                .timeout(HTTP_TIMEOUT)
                .build()
                .unwrap_or_else(|_| Client::new()),
            http_upload: Client::builder()
                .timeout(attachment_timeout)
                .build()
                .unwrap_or_else(|_| Client::new()),
            http_text_send: Client::builder()
                .timeout(TEXT_SEND_TIMEOUT)
                .build()
                .unwrap_or_else(|_| Client::new()),
            max_attachment_bytes: 104_857_600,
        }
    }

    /// Test constructor that lets the caller pick the text-send timeout.
    /// Used by the reply/effect hang-workaround tests so they can provoke
    /// a sub-second timeout instead of waiting 15s.
    #[cfg(test)]
    pub fn new_for_test_with_text_timeout(
        base_url: impl Into<String>,
        password: impl Into<String>,
        text_timeout: Duration,
    ) -> Self {
        let base_url = base_url.into().trim_end_matches('/').to_string();
        Self {
            base_url,
            password: password.into(),
            http: Client::builder()
                .timeout(HTTP_TIMEOUT)
                .build()
                .unwrap_or_else(|_| Client::new()),
            http_upload: Client::builder()
                .timeout(ATTACHMENT_TIMEOUT)
                .build()
                .unwrap_or_else(|_| Client::new()),
            http_text_send: Client::builder()
                .timeout(text_timeout)
                .build()
                .unwrap_or_else(|_| Client::new()),
            max_attachment_bytes: 104_857_600,
        }
    }

    /// The cap this client will enforce on outbound attachment bytes.
    pub fn max_attachment_bytes(&self) -> u64 {
        self.max_attachment_bytes
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base_url, path)
    }

    /// Create a new chat with `addresses`. Passes the addresses through
    /// unchanged — caller is expected to hand us normalized E.164.
    ///
    /// BB v1.9.9 `POST /api/v1/chat/new` accepts:
    ///   addresses: required array
    ///   message:   required for `method: "private-api"` — BB returns
    ///              500 "A message is required when creating chats with
    ///              the Private API!" if omitted. Create-and-first-send
    ///              is therefore atomic from BB's side.
    ///   method:    "apple-script" | "private-api"
    ///   service:   "iMessage" | "SMS"
    ///
    /// Returns the new chat's GUID on success.
    pub async fn create_chat(
        &self,
        addresses: &[String],
        message: &str,
    ) -> Result<ChatInfo, BlueBubblesError> {
        #[derive(Serialize)]
        struct CreateChatReq<'a> {
            addresses: &'a [String],
            service: &'a str,
            method: &'a str,
            message: &'a str,
        }

        let body = CreateChatReq {
            addresses,
            service: "iMessage",
            method: "private-api",
            message,
        };

        let resp = self
            .http
            .post(self.url("/api/v1/chat/new"))
            .query(&[("password", self.password.as_str())])
            .json(&body)
            .send()
            .await?;

        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(BlueBubblesError::Api {
                status: status.as_u16(),
                body: text,
            });
        }

        #[derive(Deserialize)]
        struct ChatEnvelope {
            data: ChatData,
        }
        #[derive(Deserialize)]
        struct ChatData {
            guid: String,
        }

        let env: ChatEnvelope = serde_json::from_str(&text).map_err(|e| {
            BlueBubblesError::Parse(format!(
                "create_chat: cannot parse BB envelope: {e}; body={text}"
            ))
        })?;
        debug!(guid = %env.data.guid, "BlueBubbles: chat created");
        Ok(ChatInfo { guid: env.data.guid })
    }

    /// Send a tapback. `reaction` is the friendly label
    /// (`loved` / `liked` / etc.); `remove=true` clears an existing tapback.
    /// The `chat_guid` is e.g. `iMessage;-;+15551234567` (BB's canonical
    /// form for a 1:1) or the group chat's multi-participant GUID.
    pub async fn send_reaction(
        &self,
        chat_guid: &str,
        target_message_guid: &str,
        reaction: &str,
        remove: bool,
    ) -> Result<(), BlueBubblesError> {
        let wire = reaction_to_bb_wire(reaction, remove).ok_or_else(|| {
            BlueBubblesError::Parse(format!("unknown reaction label: {reaction}"))
        })?;

        #[derive(Serialize)]
        struct ReactReq<'a> {
            #[serde(rename = "chatGuid")]
            chat_guid: &'a str,
            #[serde(rename = "selectedMessageGuid")]
            selected_message_guid: &'a str,
            reaction: &'a str,
        }

        let resp = self
            .http
            .post(self.url("/api/v1/message/react"))
            .query(&[("password", self.password.as_str())])
            .json(&ReactReq {
                chat_guid,
                selected_message_guid: target_message_guid,
                reaction: &wire,
            })
            .send()
            .await?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(BlueBubblesError::Api {
                status: status.as_u16(),
                body,
            });
        }
        debug!(chat_guid, target_message_guid, reaction, "BlueBubbles: reaction sent");
        Ok(())
    }

    /// Upload an attachment to a chat.
    ///
    /// BB v1.9.9 `POST /api/v1/message/attachment` takes multipart/form-data:
    ///   chatGuid:  required — Bridge passes 1:1 or group GUID
    ///   tempGuid:  required when method=apple-script (default) — Bridge
    ///              always sends a fresh uuid so BB can dedupe re-sends
    ///   name:      required — the filename BB should save/display
    ///   attachment: the file bytes (multipart file part)
    ///   method:    optional; BB defaults to "apple-script"
    ///
    /// The server endpoint has NO `message` field for accompanying text;
    /// callers that need text-plus-attachment should issue a separate
    /// send. Verified against BB's `messageRouter.sendAttachment` +
    /// `messageValidator.sendAttachmentRules` (tag v1.9.9).
    pub async fn send_attachment(
        &self,
        chat_guid: &str,
        attachment_bytes: Vec<u8>,
        filename: &str,
        mime_type: &str,
    ) -> Result<(), BlueBubblesError> {
        // BB requires a tempGuid when method=apple-script (the default).
        // Always generate one Bridge-side so callers don't have to.
        let temp_guid = uuid::Uuid::new_v4().to_string();

        let file_part = Part::bytes(attachment_bytes)
            .file_name(filename.to_string())
            .mime_str(mime_type)
            .map_err(|e| {
                BlueBubblesError::Parse(format!("invalid mime type {mime_type}: {e}"))
            })?;

        let form = Form::new()
            .text("chatGuid", chat_guid.to_string())
            .text("tempGuid", temp_guid.clone())
            .text("name", filename.to_string())
            .part("attachment", file_part);

        let resp = self
            .http_upload
            .post(self.url("/api/v1/message/attachment"))
            .query(&[("password", self.password.as_str())])
            .multipart(form)
            .send()
            .await?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(BlueBubblesError::Api {
                status: status.as_u16(),
                body,
            });
        }
        debug!(
            chat_guid,
            filename,
            mime_type,
            temp_guid = %temp_guid,
            "BlueBubbles: attachment sent"
        );
        Ok(())
    }

    /// Start or stop the typing indicator for a chat.
    ///
    /// BB v1.9.9 splits this across two HTTP methods on the same path:
    ///   POST   /api/v1/chat/{guid}/typing   → start
    ///   DELETE /api/v1/chat/{guid}/typing   → stop
    ///
    /// NOTE: v1.9.9 has a known upstream bug where the DELETE route also
    /// calls `startTyping` on the server side. The HTTP contract is still
    /// the right one to call — when BB ships the fix, Bridge needs no
    /// changes. Documented at time of writing in `chatRouter.ts:332`.
    pub async fn set_typing(
        &self,
        chat_guid: &str,
        active: bool,
    ) -> Result<(), BlueBubblesError> {
        // `chat_guid` goes into the path; BB's routes don't percent-encode
        // the `;` separators, so we pass it as-is. reqwest's URL builder
        // does not double-encode the result.
        let path = format!("/api/v1/chat/{}/typing", chat_guid);
        let req = if active {
            self.http.post(self.url(&path))
        } else {
            self.http.delete(self.url(&path))
        };

        let resp = req
            .query(&[("password", self.password.as_str())])
            .send()
            .await?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(BlueBubblesError::Api {
                status: status.as_u16(),
                body,
            });
        }
        debug!(chat_guid, active, "BlueBubbles: typing updated");
        Ok(())
    }

    /// Mark every message in `chat_guid` as read from the Mac's side —
    /// sends the send-receipt upstream so the remote party sees "Read".
    ///
    /// BB v1.9.9: `POST /api/v1/chat/{chat_guid}/read` (Private API
    /// middleware; requires Library Validation disabled on the host).
    /// Verified against `httpRoutes.ts:322` tag v1.9.9.
    pub async fn mark_read(&self, chat_guid: &str) -> Result<(), BlueBubblesError> {
        // chat_guid goes into the path unencoded — BB's koa-router does not
        // double-encode the `;` separators. Matches `set_typing` behavior.
        let path = format!("/api/v1/chat/{}/read", chat_guid);
        let resp = self
            .http
            .post(self.url(&path))
            .query(&[("password", self.password.as_str())])
            .send()
            .await?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(BlueBubblesError::Api {
                status: status.as_u16(),
                body,
            });
        }
        debug!(chat_guid, "BlueBubbles: chat marked read");
        Ok(())
    }

    /// Send a 1:1 text message via BB's `/api/v1/message/text` (no reply,
    /// no effect). Convenience wrapper around `send_text_with_options` that
    /// derives the canonical chat GUID from `phone` — the routing layer in
    /// `sender::send_message` calls this when BB is configured, falling
    /// back to AppleScript only if BB returns an error.
    pub async fn send_text(&self, phone: &str, text: &str) -> Result<(), BlueBubblesError> {
        let chat_guid = one_to_one_chat_guid(phone);
        self.send_text_with_options(&chat_guid, text, None, None, None)
            .await
    }

    /// Send a text message with optional reply-target and/or send-effect.
    ///
    /// BB v1.9.9 `POST /api/v1/message/text` (private-api method when
    /// `effectId` or `selectedMessageGuid` is set — BB auto-promotes the
    /// method server-side, but we set it explicitly so BB's validator
    /// doesn't fall back to AppleScript). Verified against BB's
    /// `messageValidator.sendTextRules` (tag v1.9.9): accepts
    /// `chatGuid`, `tempGuid`, `message`, `method`, `effectId`,
    /// `selectedMessageGuid`, and `partIndex`.
    ///
    /// - `reply_to_guid`: when `Some`, forwarded as `selectedMessageGuid`.
    ///   `reply_part_index` drives the sibling `partIndex` (defaults to 0
    ///   caller-side).
    /// - `effect_id`: when `Some`, forwarded as `effectId` (raw Apple ID
    ///   like `com.apple.messages.effect.CKConfettiEffect`).
    ///
    /// NOTE: BB v1.9.9's `/message/attachment` handler has a known bug
    /// where the HTTP response never closes after a successful send. The
    /// `/message/text` handler uses adjacent private-api plumbing that
    /// could exhibit the same hang; the endpoint layer pairs a call here
    /// with `outbound_text_exists_in_chat_since` verification on timeout
    /// so we don't fail a request that actually landed.
    pub async fn send_text_with_options(
        &self,
        chat_guid: &str,
        text: &str,
        reply_to_guid: Option<&str>,
        reply_part_index: Option<u32>,
        effect_id: Option<&str>,
    ) -> Result<(), BlueBubblesError> {
        #[derive(Serialize)]
        struct SendTextReq<'a> {
            #[serde(rename = "chatGuid")]
            chat_guid: &'a str,
            #[serde(rename = "tempGuid")]
            temp_guid: String,
            message: &'a str,
            /// BB auto-upgrades to private-api when effectId or
            /// selectedMessageGuid is set — we pick explicitly up front so
            /// callers that pass neither still run through private-api
            /// (keeps behavior predictable regardless of BB's heuristics).
            method: &'static str,
            #[serde(rename = "selectedMessageGuid", skip_serializing_if = "Option::is_none")]
            selected_message_guid: Option<&'a str>,
            #[serde(rename = "partIndex", skip_serializing_if = "Option::is_none")]
            part_index: Option<u32>,
            #[serde(rename = "effectId", skip_serializing_if = "Option::is_none")]
            effect_id: Option<&'a str>,
        }

        // BB wants a tempGuid for every send (used for deduping). Match
        // the attachment path — a fresh UUID per request.
        let temp_guid = uuid::Uuid::new_v4().to_string();
        let part_index = if reply_to_guid.is_some() {
            Some(reply_part_index.unwrap_or(0))
        } else {
            None
        };

        let resp = self
            .http_text_send
            .post(self.url("/api/v1/message/text"))
            .query(&[("password", self.password.as_str())])
            .json(&SendTextReq {
                chat_guid,
                temp_guid,
                message: text,
                method: "private-api",
                selected_message_guid: reply_to_guid,
                part_index,
                effect_id,
            })
            .send()
            .await?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(BlueBubblesError::Api {
                status: status.as_u16(),
                body,
            });
        }
        debug!(
            chat_guid,
            reply_to = reply_to_guid.unwrap_or(""),
            effect = effect_id.unwrap_or(""),
            "BlueBubbles: text sent (reply/effect)"
        );
        Ok(())
    }
}

/// Canonical 1:1 chat GUID for an iMessage conversation with `phone`.
/// BlueBubbles uses `iMessage;-;<address>` for non-group chats; the
/// leading `-` indicates "not a group". Matches BB's `chat.guid` format
/// stored in chat.db for callers that haven't captured the GUID yet.
pub fn one_to_one_chat_guid(phone: &str) -> String {
    format!("iMessage;-;{}", phone)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use wiremock::matchers::{body_json, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn client_for(server: &MockServer) -> BlueBubblesClient {
        BlueBubblesClient::new_for_test(server.uri(), "test-pw")
    }

    #[test]
    fn reaction_map_handles_all_known_labels() {
        for label in VALID_REACTIONS {
            assert!(reaction_to_bb_wire(label, false).is_some(), "add {label}");
            assert!(reaction_to_bb_wire(label, true).is_some(), "remove {label}");
        }
        assert_eq!(reaction_to_bb_wire("loved", false).unwrap(), "love");
        assert_eq!(reaction_to_bb_wire("loved", true).unwrap(), "-love");
        assert_eq!(reaction_to_bb_wire("emphasized", false).unwrap(), "emphasize");
        assert_eq!(reaction_to_bb_wire("questioned", true).unwrap(), "-question");
    }

    #[test]
    fn reaction_map_rejects_unknown() {
        assert!(reaction_to_bb_wire("thumbsup", false).is_none());
        assert!(reaction_to_bb_wire("", false).is_none());
    }

    #[test]
    fn one_to_one_chat_guid_format() {
        assert_eq!(
            one_to_one_chat_guid("+15551234567"),
            "iMessage;-;+15551234567"
        );
    }

    #[tokio::test]
    async fn create_chat_posts_addresses_and_auth_query() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/chat/new"))
            .and(query_param("password", "test-pw"))
            .and(body_json(json!({
                "addresses": ["+15551234567", "+15555550100"],
                "service": "iMessage",
                "method": "private-api",
                "message": "hello group",
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "status": 200,
                "message": "Successfully created chat!",
                "data": {
                    "guid": "iMessage;+;chat12345",
                    "participants": []
                }
            })))
            .expect(1)
            .mount(&server)
            .await;

        let c = client_for(&server);
        let info = c
            .create_chat(
                &["+15551234567".into(), "+15555550100".into()],
                "hello group",
            )
            .await
            .unwrap();
        assert_eq!(info.guid, "iMessage;+;chat12345");
    }

    #[tokio::test]
    async fn create_chat_surfaces_api_error() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/chat/new"))
            .respond_with(
                ResponseTemplate::new(400).set_body_string(r#"{"error":"bad addresses"}"#),
            )
            .mount(&server)
            .await;

        let c = client_for(&server);
        let err = c.create_chat(&["bad".into()], "msg").await.unwrap_err();
        match err {
            BlueBubblesError::Api { status, body } => {
                assert_eq!(status, 400);
                assert!(body.contains("bad addresses"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[tokio::test]
    async fn send_reaction_posts_wire_format() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/react"))
            .and(query_param("password", "test-pw"))
            .and(body_json(json!({
                "chatGuid": "iMessage;-;+15551234567",
                "selectedMessageGuid": "ABC-123",
                "reaction": "love",
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "status": 200,
                "message": "Reaction sent!",
                "data": {"guid": "tap-1"}
            })))
            .expect(1)
            .mount(&server)
            .await;

        let c = client_for(&server);
        c.send_reaction("iMessage;-;+15551234567", "ABC-123", "loved", false)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn send_reaction_remove_uses_minus_prefix() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/react"))
            .and(body_json(json!({
                "chatGuid": "iMessage;-;+1",
                "selectedMessageGuid": "X",
                "reaction": "-laugh",
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":{"guid":"x"}})))
            .expect(1)
            .mount(&server)
            .await;

        let c = client_for(&server);
        c.send_reaction("iMessage;-;+1", "X", "laughed", true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn send_reaction_rejects_unknown_label() {
        let server = MockServer::start().await;
        // Server must NOT be hit for an unknown label.
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;

        let c = client_for(&server);
        let err = c
            .send_reaction("iMessage;-;+1", "X", "thumbs-up", false)
            .await
            .unwrap_err();
        match err {
            BlueBubblesError::Parse(msg) => assert!(msg.contains("thumbs-up")),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[tokio::test]
    async fn set_typing_true_is_post() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/chat/iMessage;-;+15551234567/typing"))
            .and(query_param("password", "test-pw"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string(r#"{"message":"Successfully started typing!"}"#),
            )
            .expect(1)
            .mount(&server)
            .await;

        let c = client_for(&server);
        c.set_typing("iMessage;-;+15551234567", true).await.unwrap();
    }

    #[tokio::test]
    async fn set_typing_false_is_delete() {
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path("/api/v1/chat/iMessage;-;+15551234567/typing"))
            .and(query_param("password", "test-pw"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string(r#"{"message":"Successfully stopped typing!"}"#),
            )
            .expect(1)
            .mount(&server)
            .await;

        let c = client_for(&server);
        c.set_typing("iMessage;-;+15551234567", false)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn set_typing_surfaces_4xx() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/chat/abc/typing"))
            .respond_with(
                ResponseTemplate::new(400).set_body_string(r#"{"error":"private api unavailable"}"#),
            )
            .expect(1)
            .mount(&server)
            .await;

        let c = client_for(&server);
        let err = c.set_typing("abc", true).await.unwrap_err();
        match err {
            BlueBubblesError::Api { status, body } => {
                assert_eq!(status, 400);
                assert!(body.contains("private api"));
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[tokio::test]
    async fn trailing_slash_in_server_url_is_trimmed() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/chat/new"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"data": {"guid": "g"}})),
            )
            .expect(1)
            .mount(&server)
            .await;

        // Construct with an explicit trailing slash.
        let url = format!("{}/", server.uri());
        let c = BlueBubblesClient::new_for_test(url, "test-pw");
        c.create_chat(&["+1".into()], "test").await.unwrap();
    }

    // -----------------------------------------------------------------
    // send_attachment — multipart upload
    // -----------------------------------------------------------------

    /// Extract a multipart field value from the wiremock-captured body.
    /// Good enough for our tests: finds the text/plain part named `name`
    /// and returns its inner bytes, stripping the trailing CRLF.
    fn extract_multipart_text_field(body: &[u8], name: &str) -> Option<String> {
        let needle = format!("name=\"{}\"", name);
        let body_str = String::from_utf8_lossy(body);
        let idx = body_str.find(&needle)?;
        let after = &body_str[idx..];
        // Value sits two \r\n past the name= marker.
        let start = after.find("\r\n\r\n")? + 4;
        let rest = &after[start..];
        let end = rest.find("\r\n")?;
        Some(rest[..end].to_string())
    }

    /// Extract the raw file bytes of the `attachment` multipart part.
    fn extract_attachment_file_bytes(body: &[u8]) -> Option<Vec<u8>> {
        let marker = b"name=\"attachment\"";
        let pos = body.windows(marker.len()).position(|w| w == marker)?;
        // Walk forward to the end of the headers (two CRLF).
        let after = &body[pos..];
        let header_end = after
            .windows(4)
            .position(|w| w == b"\r\n\r\n")?
            + 4;
        let file_start = pos + header_end;
        // The part ends at the next `\r\n--` (multipart boundary).
        let tail = &body[file_start..];
        let file_end_rel = tail
            .windows(4)
            .position(|w| w == b"\r\n--")?;
        Some(body[file_start..file_start + file_end_rel].to_vec())
    }

    #[tokio::test]
    async fn send_attachment_posts_multipart_to_correct_path() {
        use wiremock::matchers::{method, path, query_param};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/attachment"))
            .and(query_param("password", "test-pw"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({
                    "status": 200,
                    "message": "Attachment sent!",
                    "data": {"guid": "att-1"}
                })),
            )
            .expect(1)
            .mount(&server)
            .await;

        let c = client_for(&server);
        c.send_attachment(
            "iMessage;-;+15551234567",
            b"GIF89a\x01\x00\x01\x00\x00\xff\x00,\x00\x00\x00\x00\x01\x00\x01\x00\x00\x02\x01D\x00;".to_vec(),
            "hello.gif",
            "image/gif",
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn send_attachment_sends_expected_multipart_fields() {
        use wiremock::matchers::{method, path};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/attachment"))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"data":{"guid":"a"}}"#))
            .expect(1)
            .mount(&server)
            .await;

        let c = client_for(&server);
        let raw = vec![0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]; // PNG header
        c.send_attachment("iMessage;-;+1", raw.clone(), "photo.png", "image/png")
            .await
            .unwrap();

        let received = &server.received_requests().await.unwrap()[0];
        let body = &received.body;

        // chatGuid, tempGuid, name fields
        assert_eq!(
            extract_multipart_text_field(body, "chatGuid").as_deref(),
            Some("iMessage;-;+1"),
        );
        assert_eq!(
            extract_multipart_text_field(body, "name").as_deref(),
            Some("photo.png"),
        );
        let tg = extract_multipart_text_field(body, "tempGuid").expect("tempGuid present");
        assert!(!tg.is_empty(), "tempGuid must be a non-empty UUID");
        // uuid v4 is 36 chars.
        assert_eq!(tg.len(), 36, "tempGuid looks like a UUID");

        // Exact file bytes preserved.
        let file_bytes = extract_attachment_file_bytes(body).expect("attachment part");
        assert_eq!(file_bytes, raw);
    }

    #[tokio::test]
    async fn send_attachment_surfaces_5xx_as_api_error() {
        use wiremock::matchers::{method, path};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/attachment"))
            .respond_with(
                ResponseTemplate::new(500).set_body_string(r#"{"error":"boom"}"#),
            )
            .expect(1)
            .mount(&server)
            .await;

        let c = client_for(&server);
        let err = c
            .send_attachment("iMessage;-;+1", b"x".to_vec(), "a.bin", "application/octet-stream")
            .await
            .unwrap_err();
        match err {
            BlueBubblesError::Api { status, body } => {
                assert_eq!(status, 500);
                assert!(body.contains("boom"));
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[tokio::test]
    async fn send_attachment_timeout_surfaces_as_timeout_transport_error() {
        // Simulates BB v1.9.9's attachment-hang bug: BB accepts the
        // multipart request but never closes the HTTP response. The
        // client should time out and expose that specifically via
        // `BlueBubblesError::is_timeout()` so the endpoint layer can
        // trigger the chat.db verification fallback.
        use wiremock::matchers::{method, path};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/attachment"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_secs(30))
                    .set_body_string(r#"{"data":{"guid":"never-arrives"}}"#),
            )
            .mount(&server)
            .await;

        let c = BlueBubblesClient::new_for_test_with_attachment_timeout(
            server.uri(),
            "pw",
            Duration::from_millis(250),
        );
        let err = c
            .send_attachment("iMessage;-;+1", b"xx".to_vec(), "a.txt", "text/plain")
            .await
            .unwrap_err();
        assert!(
            err.is_timeout(),
            "expected timeout variant, got: {err:?}"
        );
    }

    #[tokio::test]
    async fn send_attachment_rejects_invalid_mime() {
        // No wiremock hit expected — reqwest's Part::mime_str rejects
        // before we build the request.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;

        let c = client_for(&server);
        let err = c
            .send_attachment("iMessage;-;+1", b"x".to_vec(), "a.bin", "\0not a mime")
            .await
            .unwrap_err();
        match err {
            BlueBubblesError::Parse(msg) => assert!(msg.contains("mime")),
            other => panic!("unexpected: {other:?}"),
        }
    }

    // -----------------------------------------------------------------
    // mark_read — Task H /mark-read
    // -----------------------------------------------------------------

    #[tokio::test]
    async fn mark_read_posts_to_chat_read_path() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/chat/iMessage;-;+15551234567/read"))
            .and(query_param("password", "test-pw"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string(r#"{"message":"Successfully marked chat as read!"}"#),
            )
            .expect(1)
            .mount(&server)
            .await;

        let c = client_for(&server);
        c.mark_read("iMessage;-;+15551234567").await.unwrap();
    }

    #[tokio::test]
    async fn mark_read_surfaces_5xx_as_api_error() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/chat/abc/read"))
            .respond_with(
                ResponseTemplate::new(500).set_body_string(r#"{"error":"private api unavailable"}"#),
            )
            .expect(1)
            .mount(&server)
            .await;

        let c = client_for(&server);
        let err = c.mark_read("abc").await.unwrap_err();
        match err {
            BlueBubblesError::Api { status, body } => {
                assert_eq!(status, 500);
                assert!(body.contains("private api"));
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    // -----------------------------------------------------------------
    // send_text_with_options — Task H inline reply + send-with-effect
    // -----------------------------------------------------------------

    #[tokio::test]
    async fn send_text_with_options_reply_posts_selected_message_guid() {
        use wiremock::matchers::body_partial_json;
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/text"))
            .and(query_param("password", "test-pw"))
            .and(body_partial_json(json!({
                "chatGuid": "iMessage;-;+15551234567",
                "message": "yeah agreed",
                "method": "private-api",
                "selectedMessageGuid": "orig-123",
                "partIndex": 0,
            })))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"data":{"guid":"m"}}"#))
            .expect(1)
            .mount(&server)
            .await;

        let c = client_for(&server);
        c.send_text_with_options(
            "iMessage;-;+15551234567",
            "yeah agreed",
            Some("orig-123"),
            None,
            None,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn send_text_with_options_effect_posts_effect_id() {
        use wiremock::matchers::body_partial_json;
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/text"))
            .and(body_partial_json(json!({
                "chatGuid": "iMessage;-;+1",
                "message": "happy birthday!!",
                "method": "private-api",
                "effectId": "com.apple.messages.effect.CKFireworksEffect",
            })))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"data":{"guid":"m"}}"#))
            .expect(1)
            .mount(&server)
            .await;

        let c = client_for(&server);
        c.send_text_with_options(
            "iMessage;-;+1",
            "happy birthday!!",
            None,
            None,
            Some("com.apple.messages.effect.CKFireworksEffect"),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn send_text_with_options_reply_and_effect_posts_both_fields() {
        use wiremock::matchers::body_partial_json;
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/text"))
            .and(body_partial_json(json!({
                "chatGuid": "iMessage;-;+1",
                "message": "yes :fireworks:",
                "method": "private-api",
                "selectedMessageGuid": "orig-123",
                "partIndex": 2,
                "effectId": "com.apple.messages.effect.CKFireworksEffect",
            })))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"data":{"guid":"m"}}"#))
            .expect(1)
            .mount(&server)
            .await;

        let c = client_for(&server);
        c.send_text_with_options(
            "iMessage;-;+1",
            "yes :fireworks:",
            Some("orig-123"),
            Some(2),
            Some("com.apple.messages.effect.CKFireworksEffect"),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn send_text_with_options_omits_reply_fields_when_none() {
        // `selectedMessageGuid`, `partIndex`, and `effectId` are all
        // skipped with `skip_serializing_if = "Option::is_none"` so BB
        // sees only the fields the caller set.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/text"))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"data":{"guid":"m"}}"#))
            .expect(1)
            .mount(&server)
            .await;

        let c = client_for(&server);
        c.send_text_with_options("iMessage;-;+1", "hi", None, None, None)
            .await
            .unwrap();

        let captured = &server.received_requests().await.unwrap()[0];
        let body_str = std::str::from_utf8(&captured.body).unwrap();
        assert!(
            !body_str.contains("selectedMessageGuid"),
            "body leaked reply fields: {body_str}"
        );
        assert!(!body_str.contains("partIndex"), "body leaked partIndex: {body_str}");
        assert!(!body_str.contains("effectId"), "body leaked effectId: {body_str}");
    }

    #[tokio::test]
    async fn send_text_with_options_surfaces_5xx_as_api_error() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/text"))
            .respond_with(
                ResponseTemplate::new(500).set_body_string(r#"{"error":"boom"}"#),
            )
            .expect(1)
            .mount(&server)
            .await;

        let c = client_for(&server);
        let err = c
            .send_text_with_options("iMessage;-;+1", "hi", None, None, None)
            .await
            .unwrap_err();
        match err {
            BlueBubblesError::Api { status, body } => {
                assert_eq!(status, 500);
                assert!(body.contains("boom"));
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[tokio::test]
    async fn send_text_with_options_timeout_is_is_timeout_variant() {
        // BB hangs the HTTP response past the configured timeout —
        // mirrors v1.9.9's `/message/attachment` bug in case it's also
        // present on `/message/text`. The endpoint layer verifies via
        // chat.db when `is_timeout()` is true.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/text"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_secs(30))
                    .set_body_string(r#"{"data":{"guid":"never"}}"#),
            )
            .mount(&server)
            .await;

        let c = BlueBubblesClient::new_for_test_with_text_timeout(
            server.uri(),
            "pw",
            Duration::from_millis(250),
        );
        let err = c
            .send_text_with_options("iMessage;-;+1", "hi", None, None, None)
            .await
            .unwrap_err();
        assert!(err.is_timeout(), "expected timeout variant, got: {err:?}");
    }
}
