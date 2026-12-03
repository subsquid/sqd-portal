//! The record one measured segment of one response produces (DC-9).
//!
//! Every field is either what was served, who it was served to, or when — and
//! nothing here is ever read back by the portal. The wire shape is the contract
//! with the control plane's ingest, so it is pinned by a test rather than
//! left to the derive.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::http::{header, response::Parts, HeaderMap};
use serde::Serialize;

use crate::{endpoints::stream::DataSource, types::ErrorCode};

/// How the bytes on the wire were encoded. Kept as a label rather than
/// normalized away because logical size is estimated at read time from
/// (dataset family, encoding), and a gzip ratio applied to zstd traffic is off
/// by about half (ADR-016).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Encoding {
    Gzip,
    Zstd,
    /// No `Content-Encoding`, or an explicit `identity`.
    Identity,
    /// An encoding this build does not name. Unreachable through the portal's
    /// own negotiation, which offers exactly the three above — but recording it
    /// as `identity` would silently claim a ratio of 1 for compressed bytes,
    /// and minting a label per unknown value would be unbounded (HZ-15).
    Other,
}

impl Encoding {
    /// Read off the response, not off the request: what was negotiated and what
    /// was sent can differ, and only the second describes the bytes counted.
    pub fn of(headers: &HeaderMap) -> Self {
        let Some(value) = headers.get(header::CONTENT_ENCODING) else {
            return Self::Identity;
        };
        match value.to_str().map(str::trim) {
            Ok(value) if value.eq_ignore_ascii_case("gzip") => Self::Gzip,
            Ok(value) if value.eq_ignore_ascii_case("zstd") => Self::Zstd,
            Ok(value) if value.eq_ignore_ascii_case("identity") => Self::Identity,
            _ => Self::Other,
        }
    }
}

/// What the segment's end was. Deltas do not overlap and carry no stream id, so
/// this is the only thing that says whether more of the same response follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// An interim delta: the response was still being written when the record
    /// was cut.
    Open,
    /// The body ended.
    Completed,
    /// The body was dropped before it ended — a client that went away, a
    /// truncation, a shutdown. The bytes measured up to that point still
    /// happened, which is why the record exists at all.
    Disconnected,
}

/// One delta: the bytes yielded to the transport since the last record for this
/// response, and the window they were yielded in.
///
/// **Deltas, never totals** (ADR-016). A completion total plus interim records
/// would double count, and a completion total alone would miss every stream
/// still running — which on this product is most of the bytes. The sum over a
/// (key, endpoint, encoding) group *is* the total for that group.
///
/// The work counts and waits are deltas on the same terms, so their sums over
/// a group are that group's totals too. They are counted, never billed.
///
/// Deliberately absent: any stream or request identifier (nothing needs to
/// re-assemble one response, and one would be a join key nobody asked for),
/// `blocks` (only some routes know it, and a zero would conflate "none" with
/// "unmeasured"), and the portal's own identity — the control plane stamps that
/// from the request signature it already verified, where it cannot be forged.
#[derive(Debug, Clone, Serialize)]
pub struct UsageEvent {
    /// Idempotency key for the ingest: the sink retries whole batches, so a
    /// delivery that timed out after the control plane stored it must not count
    /// twice.
    pub event_id: String,
    pub key_id: String,
    /// Absent against a control plane that predates the claim; the read side
    /// joins on the key id instead (REQ-60).
    pub organization_id: Option<String>,
    /// The canonical dataset name, where the route names one.
    pub dataset: Option<String>,
    /// The route label, not the request path — a client-supplied path would
    /// mint a dimension per spelling (HZ-15).
    pub endpoint: String,
    pub encoding: Encoding,
    /// The layer that served the response (DEF-6). One per response, since none
    /// mixes sources (INV-13), so every record of it carries the same one. Absent
    /// on a response refused before routing chose a layer.
    pub data_source: Option<DataSource>,
    /// The response's HTTP status, on every record of it. Never zero, so a
    /// stored zero marks a portal that predates the field.
    pub http_status: u16,
    /// The wire error code of an error response (ADR-011), on every record of
    /// it; absent on a success.
    pub error_code: Option<&'static str>,
    /// Why the portal turned the stream away for capacity, under the reason
    /// `streams_refused` counts it with: `task_limit`, `bandwidth`,
    /// `workers_paused`, `workers_rate_limited`, or one a later build adds.
    /// Only on the record that ends the response, so each refused request is
    /// counted once. A refusal before the first byte is a 529; one mid-stream
    /// ends a response that had already started.
    pub refusal: Option<&'static str>,
    /// Encoded body bytes, as yielded to the transport. Excludes headers and
    /// HTTP framing (see [`super::tap`] for what that means for accuracy).
    pub wire_bytes: u64,
    /// Unix seconds, fractional, of the moment this window opened — the
    /// response's start for the first record, the previous record's cut for
    /// every one after it.
    pub started_at: f64,
    /// The window's length, so `(wire_bytes, started_at, duration_ms)` is a
    /// self-contained rate observation.
    pub duration_ms: u64,
    pub status: Status,
    #[serde(flatten)]
    pub work: WorkDelta,
}

/// The work behind one record, and where its time went. Every field is a delta
/// over the record's window, like `wire_bytes`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct WorkDelta {
    /// Chunk queries sent to workers: first attempts, retries and hedges alike.
    /// Each chunk served took one query that succeeded, so `queries_sent -
    /// chunks_downloaded` is roughly the attempts spent on retries, hedges and
    /// failures.
    pub queries_sent: u64,
    /// Chunk results handed to the response, as the "Stream finished" line
    /// counts them.
    pub chunks_downloaded: u64,
    /// Time the stream paused because every worker holding a chunk asked it to
    /// back off, as the "Stream finished" line counts it (`throttled_for`):
    /// each poll that finds a slot paused adds the pause's remaining time, so a
    /// pause polled more than once is counted more than once.
    pub throttled_ms: u64,
    /// From the request reaching the tap to the response head: for a stream,
    /// admission and its first chunk. Only on a response's first record, and
    /// zero on every later one, so it sums per response like the rest.
    pub first_byte_ms: u64,
    /// Time the body was polled and had nothing ready: waiting on workers or
    /// the real-time source, encoding included, and on a paced response the
    /// time the pacer held bytes it already had.
    pub waited_for_source_ms: u64,
    /// Time a frame the body had yielded waited for the transport to ask for
    /// the next one: the client, or the network to it, not reading.
    pub waited_for_client_ms: u64,
}

/// What a response's head fixes for every record of it.
#[derive(Debug, Clone, Copy)]
pub struct Head {
    pub encoding: Encoding,
    /// Read once, like the encoding: a response is served by one source
    /// (INV-13), chosen before its first byte.
    pub data_source: Option<DataSource>,
    pub http_status: u16,
    pub error_code: Option<&'static str>,
}

impl Head {
    pub fn of(parts: &Parts) -> Self {
        Self {
            encoding: Encoding::of(&parts.headers),
            data_source: DataSource::of(&parts.extensions, &parts.headers),
            http_status: parts.status.as_u16(),
            // Only errors carry the taxonomy, as on the HTTP metrics: a
            // success is not one whatever a handler tagged it with.
            error_code: (parts.status.is_client_error() || parts.status.is_server_error())
                .then(|| parts.extensions.get::<ErrorCode>())
                .flatten()
                .map(|code| code.as_str()),
        }
    }
}

/// What one record measured, beyond what the head fixed.
#[derive(Debug, Clone, Copy)]
pub struct Measured {
    pub wire_bytes: u64,
    pub window: Window,
    pub status: Status,
    pub refusal: Option<&'static str>,
    pub work: WorkDelta,
}

/// Cap on the two claims that travel as free text. Both are system-controlled —
/// `dataset` is the canonical catalog name the gate resolved, `organization_id`
/// a uuid the control plane minted — so this is armor against an upstream that
/// changes its mind, not a live bound either is expected to approach. Bytes
/// rather than characters, on a char boundary, because the ingest's column is
/// bytes and slicing one in half would panic.
const MAX_CLAIM_BYTES: usize = 256;

pub(super) fn capped(value: &str) -> String {
    let mut end = MAX_CLAIM_BYTES.min(value.len());
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    value[..end].to_owned()
}

impl UsageEvent {
    pub fn new(attribution: &super::Attribution, head: Head, measured: Measured) -> Self {
        Self {
            event_id: uuid::Uuid::new_v4().to_string(),
            key_id: attribution.key_id().to_owned(),
            organization_id: attribution.organization_id().map(capped),
            dataset: attribution.dataset().map(capped),
            endpoint: attribution.endpoint().to_owned(),
            encoding: head.encoding,
            data_source: head.data_source,
            http_status: head.http_status,
            error_code: head.error_code,
            refusal: measured.refusal,
            wire_bytes: measured.wire_bytes,
            started_at: measured.window.started_at,
            duration_ms: measured.window.duration.as_millis() as u64,
            status: measured.status,
            work: measured.work,
        }
    }
}

/// The measured interval, resolved to wall clock once per record.
#[derive(Debug, Clone, Copy)]
pub struct Window {
    pub started_at: f64,
    pub duration: Duration,
}

/// Fractional unix seconds. A record's `started_at` is derived from one wall
/// read per response plus a monotone offset, so a clock step mid-stream cannot
/// make two of its records overlap or run backwards.
pub fn unix_seconds(at: SystemTime) -> f64 {
    at.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn headers(encoding: Option<&str>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        if let Some(encoding) = encoding {
            headers.insert(
                header::CONTENT_ENCODING,
                HeaderValue::from_str(encoding).unwrap(),
            );
        }
        headers
    }

    #[test]
    fn the_encoding_is_read_off_the_response_header() {
        assert_eq!(Encoding::of(&headers(Some("gzip"))), Encoding::Gzip);
        assert_eq!(Encoding::of(&headers(Some("zstd"))), Encoding::Zstd);
        assert_eq!(Encoding::of(&headers(Some("identity"))), Encoding::Identity);
        // No header at all is what an uncompressed response looks like.
        assert_eq!(Encoding::of(&headers(None)), Encoding::Identity);
    }

    /// Header values are case-insensitive tokens, and a portal behind a proxy
    /// that rewrote the case would otherwise have its whole gzip stream land in
    /// the bucket the ratio table has no row for.
    #[test]
    fn encoding_matching_is_case_insensitive_and_trimmed() {
        assert_eq!(Encoding::of(&headers(Some("GZIP"))), Encoding::Gzip);
        assert_eq!(Encoding::of(&headers(Some(" zstd "))), Encoding::Zstd);
    }

    /// Recording an unknown encoding as `identity` would claim a compression
    /// ratio of 1 for bytes that are compressed — the one error the read-time
    /// estimate cannot detect.
    #[test]
    fn an_encoding_this_build_does_not_name_is_not_called_identity() {
        for value in ["br", "deflate", "gzip, br"] {
            assert_eq!(
                Encoding::of(&headers(Some(value))),
                Encoding::Other,
                "{value}"
            );
        }
    }

    /// The wire shape is the ingest contract. A renamed or dropped field is a
    /// silent data loss on the far side, so the JSON is pinned here rather than
    /// left to whatever the derive happens to produce.
    #[test]
    fn the_json_shape_is_pinned() {
        let event = UsageEvent {
            event_id: "e1".to_owned(),
            key_id: "k1".to_owned(),
            organization_id: Some("org-7".to_owned()),
            dataset: Some("ethereum-mainnet".to_owned()),
            endpoint: "/stream".to_owned(),
            encoding: Encoding::Zstd,
            data_source: Some(DataSource::Network),
            http_status: 529,
            error_code: Some("overloaded"),
            refusal: Some("bandwidth"),
            wire_bytes: 4096,
            started_at: 1_800_000_000.5,
            duration_ms: 30_000,
            status: Status::Completed,
            work: WorkDelta {
                queries_sent: 17,
                chunks_downloaded: 12,
                throttled_ms: 250,
                first_byte_ms: 1_500,
                waited_for_source_ms: 9_000,
                waited_for_client_ms: 300,
            },
        };

        assert_eq!(
            serde_json::to_value(&event).unwrap(),
            serde_json::json!({
                "event_id": "e1",
                "key_id": "k1",
                "organization_id": "org-7",
                "dataset": "ethereum-mainnet",
                "endpoint": "/stream",
                "encoding": "zstd",
                "data_source": "network",
                "http_status": 529,
                "error_code": "overloaded",
                "refusal": "bandwidth",
                "wire_bytes": 4096,
                "started_at": 1_800_000_000.5,
                "duration_ms": 30_000,
                "status": "completed",
                "queries_sent": 17,
                "chunks_downloaded": 12,
                "throttled_ms": 250,
                "first_byte_ms": 1_500,
                "waited_for_source_ms": 9_000,
                "waited_for_client_ms": 300,
            })
        );
    }

    /// The optional fields are absent, not empty strings: the ingest
    /// distinguishes "no organization was claimed" from one named "".
    #[test]
    fn unclaimed_attribution_serializes_as_null_rather_than_empty() {
        let event = UsageEvent {
            event_id: "e2".to_owned(),
            key_id: "k1".to_owned(),
            organization_id: None,
            dataset: None,
            endpoint: "/sql/query".to_owned(),
            encoding: Encoding::Identity,
            data_source: None,
            http_status: 200,
            error_code: None,
            refusal: None,
            wire_bytes: 0,
            started_at: 0.0,
            duration_ms: 0,
            status: Status::Completed,
            work: WorkDelta::default(),
        };

        let json = serde_json::to_value(&event).unwrap();
        assert!(json["organization_id"].is_null());
        assert!(json["dataset"].is_null());
        assert!(json["data_source"].is_null());
        assert!(json["error_code"].is_null());
        assert!(json["refusal"].is_null());
    }

    /// Armor rather than a live bound: neither claim is client-supplied, so this
    /// only ever fires if an upstream starts sending something the ingest's
    /// column cannot hold. Multi-byte on purpose — a cap that split a character
    /// would panic on the serving path, which is the one thing measurement may
    /// never do (INV-32).
    #[test]
    fn the_free_text_claims_are_capped_on_a_character_boundary() {
        // Three bytes a character, so the cap does not land on a boundary and
        // the walk back is exercised rather than skipped.
        let long = "€".repeat(400);
        let attribution = super::super::Attribution::new(
            std::sync::Arc::new(crate::auth::cache::CachedGrant {
                key_id: "k1".to_owned(),
                datasets: None,
                organization_id: Some(long.clone()),
                refresh_after: 1,
                expires_at: 2,
                usage: None,
            }),
            Some(long),
            std::sync::Arc::from("/stream"),
        );

        // The response may stay open for hours. Apply the bound before it
        // retains these strings, not only when an event is finally emitted.
        assert_eq!(attribution.organization_id().unwrap().len(), 255);
        assert_eq!(attribution.dataset().unwrap().len(), 255);

        let event = UsageEvent::new(
            &attribution,
            Head {
                encoding: Encoding::Identity,
                data_source: None,
                http_status: 200,
                error_code: None,
            },
            Measured {
                wire_bytes: 0,
                window: Window {
                    started_at: 0.0,
                    duration: Duration::default(),
                },
                status: Status::Completed,
                refusal: None,
                work: WorkDelta::default(),
            },
        );

        for claim in [&event.organization_id, &event.dataset] {
            let claim = claim.as_deref().expect("both claims were set");
            assert_eq!(claim.len(), 255, "the last whole character inside 256B");
            assert!(claim.chars().all(|c| c == '€'), "no character was split");
        }
    }

    #[test]
    fn every_status_has_a_distinct_wire_spelling() {
        let spellings: Vec<_> = [Status::Open, Status::Completed, Status::Disconnected]
            .iter()
            .map(|status| serde_json::to_value(status).unwrap())
            .collect();

        assert_eq!(spellings, ["open", "completed", "disconnected"]);
    }
}
