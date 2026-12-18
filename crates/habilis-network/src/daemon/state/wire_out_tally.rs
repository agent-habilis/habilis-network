//! Wire bytes by kind of frame, for the `mesh census` line: what a node receives, split into first
//! sightings and repeats, and what it hands to the transport. The body bytes of each frame are
//! counted beside the wire bytes, so the difference is the cost of the envelope: the JSON keys,
//! the ids, the hex of the key and of the signature.
//!
//! The counts read the bytes of a frame, not its parsed form: the send side holds bytes only, and
//! one reader then serves both sides. It relies on the field order of the wire form that
//! `habilis-network-protocol` pins with golden tests; a frame it cannot read counts as `other`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::{mem, str};

use memchr::memmem;

/// The most distinct app tags kept per interval and direction. A peer can name any tag, so the
/// rest are added to [`OTHER_TAGS`].
const MAX_TAGS: usize = 32;
const OTHER_TAGS: &str = "~other";
/// The tags that the census line names, largest first.
const TOP_TAGS: usize = 6;
/// How far from the start of a frame the kind, the tag and the start of the body lie.
const HEAD_SCAN: usize = 600;

/// The kinds of frame that the census tells apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FrameClass {
    /// An application payload: chat, tasks, status, artifacts. The tag tells them apart.
    App,
    Presence,
    PeerInfo,
    /// A change of the `state` channel.
    State,
    /// A change of the `meta` channel.
    Meta,
    LinkState,
    PingPong,
    /// One slice of a body that is too large for one frame.
    Shard,
    /// A digest or a pull of the slice repair: the four kinds of the digest round.
    Repair,
    /// A frame that this reader cannot place.
    Other,
}

pub(crate) const CLASS_COUNT: usize = 10;

impl FrameClass {
    const ALL: [Self; CLASS_COUNT] = [
        Self::App,
        Self::Presence,
        Self::PeerInfo,
        Self::State,
        Self::Meta,
        Self::LinkState,
        Self::PingPong,
        Self::Shard,
        Self::Repair,
        Self::Other,
    ];

    /// The name of the class in the census line.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::App => "app",
            Self::Presence => "presence",
            Self::PeerInfo => "peerinfo",
            Self::State => "state",
            Self::Meta => "meta",
            Self::LinkState => "linkstate",
            Self::PingPong => "pingpong",
            Self::Shard => "shard",
            Self::Repair => "repair",
            Self::Other => "other",
        }
    }

    pub(crate) fn index(self) -> usize {
        self as usize
    }

    /// The class of the `type` of a frame, as the wire spells it.
    fn of_wire_type(wire_type: &[u8]) -> Self {
        match wire_type {
            b"app" => Self::App,
            b"presence" => Self::Presence,
            b"peerinfo" => Self::PeerInfo,
            b"state" => Self::State,
            b"meta" => Self::Meta,
            b"linkstate" => Self::LinkState,
            b"ping" | b"pong" => Self::PingPong,
            b"sliceroot" | b"slicepull" | b"slicepagerequest" | b"slicepage" => Self::Repair,
            _ => Self::Other,
        }
    }
}

/// What the census reads from the bytes of one frame.
#[derive(Clone, Copy, Debug)]
pub(crate) struct FrameShape<'frame> {
    pub(crate) class: FrameClass,
    /// The bytes on the wire: the signed frame.
    pub(crate) wire: usize,
    /// The bytes of the body, as written in the JSON. Zero when the frame has no signature block
    /// to end it.
    pub(crate) body: usize,
    /// The tag of an app frame.
    pub(crate) tag: Option<&'frame str>,
}

// The reader of a frame takes the search that it needs as a parameter: `Fn(haystack, needle)` that gives
// the index of the first `needle` in `haystack`. A proof passes a plain loop for it, and what it proves
// is the logic of the reader for any finder that returns the first match.

/// A plain search that returns the first match, for a proof and for the test that checks that the
/// `memchr` search says the same.
#[cfg(any(test, kani))]
fn find_windows(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

/// The finder that a node runs: the `memchr` search.
fn find_memmem(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    memmem::find(haystack, needle)
}

/// The key that ends the body and starts the signature block, as the wire writes it.
const PUBKEY_KEY: &[u8] = b"\",\"pubkey\":\"";
const SIG_KEY: &[u8] = b",\"sig\":\"";
const SHARD_KEY: &[u8] = b",\"shard\":{";

/// The index of the first unescaped quote at or after `from`: the end of a JSON string that starts there.
/// A backslash escapes the byte after it, so a quote in the body never ends it.
fn body_end(frame: &[u8], from: usize) -> Option<usize> {
    let mut at = from;
    while let Some(&byte) = frame.get(at) {
        match byte {
            b'"' => return Some(at),
            b'\\' => at += 2,
            _ => at += 1,
        }
    }
    None
}

/// Where the signature block starts: the body that starts at `body_start` ends at its first unescaped quote,
/// and the block counts only if `","pubkey":"` starts exactly there. A frame with no block (the `ext` of an
/// unsigned frame can hold the same bytes) has no signature to read, so it is not searched for one.
fn signature_at(frame: &[u8], body_start: usize) -> Option<usize> {
    let end = body_end(frame, body_start)?;
    frame[end..].starts_with(PUBKEY_KEY).then_some(end)
}

/// The index of the closing quote of the string that starts at `from`, if there is one.
fn quote_end(frame: &[u8], from: usize) -> Option<usize> {
    let rest = frame.get(from..)?;
    rest.iter()
        .position(|&byte| byte == b'"')
        .map(|at| from + at)
}

/// Whether the shard header follows the signature block that starts at `signed_at`: the wire writes
/// `"pubkey":"..","sig":"..","shard":{`, in that order, so only a header right after the signature counts,
/// and the same bytes in the `ext` that comes after it do not.
fn shard_follows(frame: &[u8], signed_at: usize) -> bool {
    let after_key = signed_at + PUBKEY_KEY.len();
    let Some(key_end) = quote_end(frame, after_key) else {
        return false;
    };
    let Some(after_quote) = frame.get(key_end + 1..) else {
        return false;
    };
    if !after_quote.starts_with(SIG_KEY) {
        return false;
    }
    let sig_from = key_end + 1 + SIG_KEY.len();
    quote_end(frame, sig_from)
        .and_then(|sig_end| frame.get(sig_end + 1..))
        .is_some_and(|rest| rest.starts_with(SHARD_KEY))
}

/// The bytes after `key` up to the next quote, and where they start.
fn value_after<'frame>(
    frame: &'frame [u8],
    key: &[u8],
    from: usize,
    find: impl Fn(&[u8], &[u8]) -> Option<usize>,
) -> Option<(&'frame [u8], usize)> {
    let head = frame.get(from..frame.len().min(from + HEAD_SCAN))?;
    let start = from + find(head, key)? + key.len();
    let rest = frame.get(start..)?;
    let end = rest.iter().position(|&byte| byte == b'"')?;
    Some((rest.get(..end)?, start))
}

impl<'frame> FrameShape<'frame> {
    /// Read the shape of `frame`. A frame that does not look like ours is `other`, with its wire
    /// bytes and no body.
    pub(crate) fn of(frame: &'frame [u8]) -> Self {
        Self::of_with(frame, find_memmem)
    }

    /// [`of`](Self::of) with the search for a key as a parameter.
    fn of_with(frame: &'frame [u8], find: impl Fn(&[u8], &[u8]) -> Option<usize>) -> Self {
        let other = Self {
            class: FrameClass::Other,
            wire: frame.len(),
            body: 0,
            tag: None,
        };
        let Some((wire_type, type_at)) = value_after(frame, b"\"type\":\"", 0, &find) else {
            return other;
        };
        let mut class = FrameClass::of_wire_type(wire_type);
        let tag = if class == FrameClass::App {
            value_after(frame, b"\"tag\":\"", type_at, &find)
                .and_then(|(tag, _)| str::from_utf8(tag).ok())
        } else {
            None
        };
        let body_start = value_after(frame, b"\"body\":\"", type_at, &find).map(|(_, start)| start);
        // The body ends at its first unescaped quote, and the signature block starts there or the frame
        // has none: the `ext` is the sender's text and can hold the same bytes anywhere after the body.
        let signed_at = body_start.and_then(|from| signature_at(frame, from));
        let body = match (body_start, signed_at) {
            (Some(start), Some(end)) => end - start,
            _ => 0,
        };
        if signed_at.is_some_and(|at| shard_follows(frame, at)) {
            class = FrameClass::Shard;
        }
        Self {
            class,
            wire: frame.len(),
            body,
            tag,
        }
    }
}

/// Bytes by app tag. Bounded, because a peer can name any tag.
#[derive(Clone, Default, Debug)]
pub(crate) struct TagBytes(HashMap<String, u64>);

impl TagBytes {
    fn add(&mut self, tag: &str, bytes: usize) {
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        if let Some(total) = self.0.get_mut(tag) {
            *total += bytes;
            return;
        }
        let key = if self.0.len() >= MAX_TAGS {
            OTHER_TAGS
        } else {
            tag
        };
        *self.0.entry(key.to_owned()).or_default() += bytes;
    }

    /// The `TOP_TAGS` tags with the most bytes as `tag:bytes` joined by `,`, or `-`. Ties go by
    /// tag, so the line is stable.
    pub(crate) fn top(&self) -> String {
        let mut rows: Vec<(&String, u64)> =
            self.0.iter().map(|(tag, bytes)| (tag, *bytes)).collect();
        rows.sort_unstable_by(|(left_tag, left), (right_tag, right)| {
            right.cmp(left).then_with(|| left_tag.cmp(right_tag))
        });
        let named: Vec<String> = rows
            .iter()
            .take(TOP_TAGS)
            .map(|(tag, bytes)| format!("{tag}:{bytes}"))
            .collect();
        if named.is_empty() {
            "-".to_owned()
        } else {
            named.join(",")
        }
    }
}

/// `class:bytes` for each class with bytes, joined by `,`, or `-`.
pub(crate) fn by_class(bytes: &[u64; CLASS_COUNT]) -> String {
    let held = FrameClass::ALL
        .iter()
        .filter(|class| bytes[class.index()] > 0);
    let named: Vec<String> = held
        .map(|class| format!("{}:{}", class.name(), bytes[class.index()]))
        .collect();
    if named.is_empty() {
        "-".to_owned()
    } else {
        named.join(",")
    }
}

/// How a frame reached `ingest`: on which plane. The overlay keeps each gossip message id it has
/// seen for 90 s (`message_id_retention` of the pinned fork), per subscription, and drops a repeat in
/// that time. So on the gossip plane a plain repeat gets here only after the 90 s, or after a
/// resubscribe, when `drain_dead_receiver` and `drain_queued` replay frames. A frame on the unicast
/// plane gets here at any time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Arrival {
    Gossip,
    Unicast,
}

pub(crate) const ARRIVAL_COUNT: usize = 2;

impl Arrival {
    const ALL: [Self; ARRIVAL_COUNT] = [Self::Gossip, Self::Unicast];

    /// The text that `scripts/perf/summarize.ts` reads from the census line: a rename breaks it.
    fn name(self) -> &'static str {
        match self {
            Self::Gossip => "gossip",
            Self::Unicast => "unicast",
        }
    }

    pub(crate) fn index(self) -> usize {
        self as usize
    }
}

/// `arrival.class:bytes` for each arrival and class with bytes, joined by `,`, or `-`.
pub(crate) fn by_arrival(bytes: &[[u64; CLASS_COUNT]; ARRIVAL_COUNT]) -> String {
    let mut named: Vec<String> = Vec::new();
    for arrival in Arrival::ALL {
        for class in FrameClass::ALL {
            let held = bytes[arrival.index()][class.index()];
            if held > 0 {
                named.push(format!("{}.{}:{held}", arrival.name(), class.name()));
            }
        }
    }
    if named.is_empty() {
        "-".to_owned()
    } else {
        named.join(",")
    }
}

fn add_bytes(slot: &mut u64, bytes: usize) {
    *slot += u64::try_from(bytes).unwrap_or(u64::MAX);
}

/// The frames that the node received in one census interval.
#[derive(Clone, Default, Debug)]
pub(crate) struct WireIn {
    /// Wire bytes of the frames that were new to the node, by class.
    pub(crate) fresh: [u64; CLASS_COUNT],
    /// Wire bytes of the frames that the dedup dropped as repeats, by class.
    pub(crate) dup: [u64; CLASS_COUNT],
    /// The same repeats as `dup`, by how they arrived and then by class.
    pub(crate) dup_by_arrival: [[u64; CLASS_COUNT]; ARRIVAL_COUNT],
    /// Every frame that reached `ingest`, fresh, repeat or dropped by a later check.
    pub(crate) wire: u64,
    pub(crate) body: u64,
    pub(crate) frames: u64,
    /// Wire bytes of the app frames, fresh and repeat, by tag.
    pub(crate) tags: TagBytes,
    /// Wire bytes, by class, of frames that were new by id and whose content the node already held:
    /// a change that the document had applied. They are part of `fresh`, so a reader adds them to
    /// `dup` to get every byte of content that came again.
    pub(crate) cdup: [u64; CLASS_COUNT],
    /// The class and the wire bytes of the last frame that was new by id, until the next frame.
    last_fresh: Option<(FrameClass, usize)>,
}

impl WireIn {
    pub(crate) fn note_received(&mut self, shape: &FrameShape<'_>) {
        self.last_fresh = None;
        add_bytes(&mut self.wire, shape.wire);
        add_bytes(&mut self.body, shape.body);
        self.frames += 1;
    }

    pub(crate) fn note_fresh(&mut self, shape: &FrameShape<'_>) {
        self.last_fresh = Some((shape.class, shape.wire));
        add_bytes(&mut self.fresh[shape.class.index()], shape.wire);
        self.note_tag(shape);
    }

    /// The frame is a repeat that the dedup dropped. Its bytes count in its class, on the plane that
    /// it arrived on.
    pub(crate) fn note_dup(&mut self, shape: &FrameShape<'_>, arrival: Arrival) {
        add_bytes(&mut self.dup[shape.class.index()], shape.wire);
        add_bytes(
            &mut self.dup_by_arrival[arrival.index()][shape.class.index()],
            shape.wire,
        );
        self.note_tag(shape);
    }

    /// The last frame that was new by id carried content that the store already held. Its bytes
    /// count in `cdup`, and they stay in `fresh`. A frame that is not fresh, or whose content was
    /// counted already, changes nothing.
    pub(crate) fn note_content_again(&mut self) {
        if let Some((class, wire)) = self.last_fresh.take() {
            add_bytes(&mut self.cdup[class.index()], wire);
        }
    }

    fn note_tag(&mut self, shape: &FrameShape<'_>) {
        if let Some(tag) = shape.tag {
            self.tags.add(tag, shape.wire);
        }
    }
}

/// The frames that the node handed to the transport in one census interval. A broadcast counts
/// once, whatever the number of neighbors that gossip forwards it to.
#[derive(Clone, Default, Debug)]
pub(crate) struct WireOut {
    pub(crate) bytes: [u64; CLASS_COUNT],
    pub(crate) wire: u64,
    pub(crate) body: u64,
    pub(crate) frames: u64,
    pub(crate) tags: TagBytes,
}

impl WireOut {
    pub(crate) fn note(&mut self, frame: &[u8]) {
        let shape = FrameShape::of(frame);
        add_bytes(&mut self.bytes[shape.class.index()], shape.wire);
        add_bytes(&mut self.wire, shape.wire);
        add_bytes(&mut self.body, shape.body);
        self.frames += 1;
        if let Some(tag) = shape.tag {
            self.tags.add(tag, shape.wire);
        }
    }
}

/// The frames that the senders of one event loop handed to the transport. The send paths hold no
/// `&mut` state, so each loop hands a clone of this handle to its senders and reads the tally with
/// `take`. Two loops in one process do not share a tally.
#[derive(Clone, Default, Debug)]
// Shared: the loop and each of its senders hold a clone of one tally.
pub(crate) struct WireOutTally(Arc<Mutex<WireOut>>);

impl WireOutTally {
    /// Count a frame that went to the transport, on gossip or point to point.
    pub(crate) fn note(&self, frame: &[u8]) {
        if let Ok(mut out) = self.0.lock() {
            out.note(frame);
        }
    }

    /// Read the sent frames of the interval and start the next one.
    pub(super) fn take(&self) -> WireOut {
        self.0
            .lock()
            .map(|mut out| mem::take(&mut *out))
            .unwrap_or_default()
    }

    /// The bytes sent so far under `tag`, read without ending the interval.
    #[cfg(test)]
    pub(crate) fn tag_bytes(&self, tag: &str) -> u64 {
        let Ok(out) = self.0.lock() else {
            return 0;
        };
        out.tags.0.get(tag).copied().unwrap_or(0)
    }
}

/// A frame of the app kind with the given `tag`, as the serializer writes it.
#[cfg(test)]
pub(crate) fn app_frame_with_tag(tag: &str) -> Vec<u8> {
    format!(
        r#"{{"v":"18.0","id":"i","type":"app","tag":"{tag}","mesh":"m","author":"a","ts":1,"body":"b","pubkey":"ab","sig":"cd","ext":{{}}}}"#
    )
    .into_bytes()
}

#[cfg(kani)]
mod proofs;

/// The census reader of a frame as a fuzz target: it reads the bytes of a frame before any signature is checked, so it reads whatever a peer sends.
#[cfg(test)]
mod fuzz {
    use std::fs;
    use std::path::Path;

    use super::{FrameClass, FrameShape, find_windows};
    use crate::protocol::{AppTag, Message, MessageKind};

    /// The property of the reader, for any bytes: it never panics; the wire size is the length of the frame; the body is within the frame; a frame that
    /// names a tag is an app frame; and the reader that runs (a `memchr` search) and the plain one that the proofs run read the same shape.
    fn check_census(bytes: &[u8]) {
        let shape = FrameShape::of(bytes);
        assert_eq!(shape.wire, bytes.len(), "the wire size is the whole frame");
        assert!(shape.body <= bytes.len(), "the body lies within the frame");
        if shape.tag.is_some() {
            assert!(
                matches!(shape.class, FrameClass::App | FrameClass::Shard),
                "only an app frame, or a shard of one, has a tag"
            );
        }
        let plain = FrameShape::of_with(bytes, find_windows);
        assert_eq!(
            (shape.class, shape.body, shape.tag),
            (plain.class, plain.body, plain.tag),
            "the two searches read the same shape"
        );
        check_against_the_parser(bytes, shape);
    }

    /// The differential: a frame that the real parser accepts is read by the census as the same kind, with the same tag, and as a shard only
    /// when it carries a shard header. The census may place a frame it cannot read in `other` (the scan relies on the key order of the writer), so
    /// only a frame that it did place is compared.
    fn check_against_the_parser(bytes: &[u8], shape: FrameShape<'_>) {
        let Ok(message) = Message::parse(bytes) else {
            return;
        };
        if shape.class == FrameClass::Other {
            return;
        }
        if shape.class == FrameClass::Shard {
            assert!(
                message.shard.is_some(),
                "a shard of the census has a shard header"
            );
            return;
        }
        let kind = serde_json::to_value(&message.kind).expect("a kind serializes");
        let wire_type = kind["type"].as_str().expect("a kind names its type");
        assert_eq!(
            shape.class,
            FrameClass::of_wire_type(wire_type.as_bytes()),
            "the census and the parser read different kinds: {wire_type}"
        );
        if let MessageKind::App { tag, .. } = &message.kind {
            assert_eq!(
                shape.tag,
                Some(tag.as_str()),
                "the census and the parser read different tags"
            );
        }
    }

    /// Any bytes, under the engine. Under `cargo test` this replays the checked-in corpus and crashes and runs no random input.
    #[test]
    fn census_reads_any_bytes_without_a_panic() {
        bolero::check!()
            .with_iterations(0)
            .for_each(|bytes: &[u8]| check_census(bytes));
    }

    /// The golden message vectors are the seeds: every frame of them goes through the property, read from the crate that writes them.
    #[test]
    fn census_reads_the_golden_frames() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../habilis-network-protocol/wire-vectors");
        let mut seen = 0;
        for entry in fs::read_dir(dir).expect("the fixtures are there") {
            let path = entry.expect("an entry").path();
            let name: &str = path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("");
            if !name.starts_with("message-v18-") || path.extension().is_none_or(|ext| ext != "json")
            {
                continue;
            }
            let bytes = fs::read(&path).expect("a fixture reads");
            check_census(bytes.strip_suffix(b"\n").unwrap_or(&bytes));
            seen += 1;
        }
        assert!(seen >= 10, "the message fixtures were found: {seen}");
    }

    /// The wire types of the frames that the census tells apart, and the class that each is read as.
    const KINDS: [(&str, FrameClass); 12] = [
        ("app", FrameClass::App),
        ("presence", FrameClass::Presence),
        ("peerinfo", FrameClass::PeerInfo),
        ("state", FrameClass::State),
        ("meta", FrameClass::Meta),
        ("linkstate", FrameClass::LinkState),
        ("ping", FrameClass::PingPong),
        ("pong", FrameClass::PingPong),
        ("sliceroot", FrameClass::Repair),
        ("slicepull", FrameClass::Repair),
        ("slicepagerequest", FrameClass::Repair),
        ("slicepage", FrameClass::Repair),
    ];

    /// The property of the reader on a frame as the serializer writes it, from arbitrary parts: a kind, a tag, a body (which can hold quotes,
    /// backslashes and the keys of the envelope), whether a shard header follows the signature, and an `ext` text. The class is the one of the kind, or a shard; the
    /// body is the length of the body as written; the tag of an app frame is its tag when the tag is a legal one; and an `ext` that imitates the envelope changes nothing.
    fn check_frame(kind: u8, tag: &str, body: &str, shard: bool, ext: &str) {
        let (wire_type, class) = KINDS[usize::from(kind) % KINDS.len()];
        let tag_json = if class == FrameClass::App && AppTag::try_new(tag).is_ok() {
            format!(r#""tag":"{tag}","#)
        } else {
            String::new()
        };
        let body_json = serde_json::to_string(body).expect("a string serializes");
        let ext_json = serde_json::to_string(ext).expect("a string serializes");
        let shard_json = if shard {
            r#","shard":{"group":"g","index":0,"total":2}"#
        } else {
            ""
        };
        let frame = format!(
            r#"{{"v":"18.0","id":"i","type":"{wire_type}",{tag_json}"mesh":"m","author":"a","ts":1,"body":{body_json},"pubkey":"ab","sig":"cd"{shard_json},"ext":{{"x":{ext_json}}}}}"#
        );

        let shape = FrameShape::of(frame.as_bytes());

        assert_eq!(shape.wire, frame.len(), "the whole frame: {frame}");
        assert_eq!(
            shape.body,
            body_json.len() - 2,
            "the body as written: {frame}"
        );
        assert_eq!(
            shape.class,
            if shard { FrameClass::Shard } else { class },
            "the class of the kind, or a shard: {frame}"
        );
        if class == FrameClass::App && !tag_json.is_empty() {
            assert_eq!(shape.tag, Some(tag), "the tag of the app frame: {frame}");
        }
    }

    /// Frames from parts, under the engine.
    #[test]
    fn census_reads_a_frame_from_its_parts() {
        bolero::check!().with_iterations(0).with_type().for_each(
            |parts: &(u8, String, String, bool, String)| {
                let (kind, tag, body, shard, ext) = parts;
                check_frame(*kind, tag, body, *shard, ext);
            },
        );
    }

    /// The cases that the structure is for: a body that holds the keys of the envelope, and an `ext` that does.
    #[test]
    fn census_reads_a_body_and_an_ext_that_imitate_the_envelope() {
        let _guard = ::habilis_network_test_tracing::init();
        let imitation = r#"","pubkey":"x","sig":"y","shard":{"#;
        for kind in 0..12u8 {
            check_frame(kind, "app_msg", imitation, false, imitation);
            check_frame(kind, "app_msg", "plain body", true, imitation);
            check_frame(kind, "a", "q\"uote\\", false, "");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{CLASS_COUNT, FrameClass, FrameShape, TagBytes, WireOut, by_class};

    const APP: &[u8] = br#"{"v":"18.0","id":"00000000-0000-0000-0000-000000000001","type":"app","tag":"app_msg","mesh":"H5G8","author":"alice-bot","ts":1700000000,"body":"hello, golden","pubkey":"ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c","sig":"eeea2aca","ext":{}}"#;

    /// A frame can carry an `ext` of any size, and the `pubkey` that ends the body then lies more than
    /// 2048 bytes from the end. The body still counts: it is not the envelope.
    #[test]
    fn a_body_counts_when_a_large_ext_puts_its_end_beyond_the_tail_window() {
        let ext = "x".repeat(3000);
        let frame = format!(
            r#"{{"v":"13.0","id":"00000000-0000-0000-0000-000000000001","type":"app","tag":"app_msg","mesh":"H5G8","author":"alice-bot","ts":1700000000,"body":"hello, golden","pubkey":"ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c","sig":"eeea2aca","ext":{{"big":"{ext}"}}}}"#
        );

        let shape = FrameShape::of(frame.as_bytes());

        assert_eq!(
            shape.body,
            "hello, golden".len(),
            "the body is 13 bytes of the frame"
        );
        assert_eq!(shape.wire, frame.len(), "the wire size is the whole frame");
    }

    /// The `ext` of a frame is the sender's text. A key of it that reads like the end of the body, past a
    /// window of a large `ext`, must not move the end of the body, and a key of it that reads like a shard
    /// header must not make an app frame a shard.
    #[test]
    fn an_ext_that_imitates_the_envelope_changes_neither_the_body_nor_the_class() {
        let pad = "x".repeat(3000);
        let big = format!(
            r#"{{"v":"18.0","id":"i","type":"app","tag":"t","mesh":"m","author":"a","ts":1,"body":"hello","pubkey":"ab","sig":"cd","ext":{{"pad":"{pad}","pubkey":"z"}}}}"#
        );
        let big_shape = FrameShape::of(big.as_bytes());
        assert_eq!(
            big_shape.body, 5,
            "a pubkey key inside a large ext moved the end of the body"
        );

        let imitating = br#"{"v":"18.0","id":"i","type":"app","tag":"t","mesh":"m","author":"a","ts":1,"body":"hello","pubkey":"ab","sig":"cd","ext":{"x":1,"shard":{"idx":0}}}"#;
        let imitating_shape = FrameShape::of(imitating);
        assert_eq!(
            imitating_shape.class,
            FrameClass::App,
            "a shard key inside ext made an app frame a shard"
        );
    }

    /// The proofs read the frame with a plain search in place of the `memchr` one. They hold for any
    /// finder that returns the first match, so the two must agree: on needles of the frame, at the start,
    /// in the middle, at the end, twice, and absent.
    #[test]
    fn the_memchr_search_and_the_plain_search_return_the_same_first_match() {
        let cases: [(&[u8], &[u8]); 8] = [
            (b"", b"ab"),
            (b"ab", b"ab"),
            (b"xxab", b"ab"),
            (b"abxx", b"ab"),
            (b"xabxabx", b"ab"),
            (b"xaxb", b"ab"),
            (br#"x","pubkey":"y","pubkey":"z"#, br#"","pubkey":""#),
            (b"aab", b"ab"),
        ];
        for (haystack, needle) in cases {
            assert_eq!(
                super::find_memmem(haystack, needle),
                super::find_windows(haystack, needle),
                "the searches disagree on {haystack:?} for {needle:?}"
            );
        }
    }

    #[test]
    fn an_app_frame_has_its_tag_its_body_and_its_wire_size() {
        let shape = FrameShape::of(APP);
        assert_eq!(
            shape.class,
            FrameClass::App,
            "the golden frame is an app frame"
        );
        assert_eq!(
            shape.tag,
            Some("app_msg"),
            "the tag of the golden frame is read"
        );
        assert_eq!(
            shape.body,
            "hello, golden".len(),
            "the body of the golden frame is its text"
        );
        assert_eq!(shape.wire, APP.len(), "the wire size is the whole frame");
    }

    #[test]
    fn a_quoted_body_does_not_end_the_body_early() {
        let frame = br#"{"v":"18.0","id":"i","type":"state","mesh":"m","author":"a","ts":1,"body":"say \",\"pubkey\":\" now","pubkey":"ab","sig":"cd","ext":{}}"#;
        let shape = FrameShape::of(frame);
        assert_eq!(
            shape.class,
            FrameClass::State,
            "a body that holds quotes and key names is still a state frame"
        );
        assert_eq!(
            shape.body,
            r#"say \",\"pubkey\":\" now"#.len(),
            "the escaped body is read to its real end"
        );
    }

    #[test]
    fn the_wire_types_are_told_apart() {
        for (wire_type, class) in [
            ("presence", FrameClass::Presence),
            ("peerinfo", FrameClass::PeerInfo),
            ("digest", FrameClass::Other),
            ("meta", FrameClass::Meta),
            ("linkstate", FrameClass::LinkState),
            ("ping", FrameClass::PingPong),
            ("pong", FrameClass::PingPong),
            ("nonsense", FrameClass::Other),
        ] {
            let frame = format!(
                r#"{{"v":"18.0","id":"i","type":"{wire_type}","mesh":"m","author":"a","ts":1,"body":"b","pubkey":"ab","sig":"cd","ext":{{}}}}"#
            );
            assert_eq!(FrameShape::of(frame.as_bytes()).class, class, "{wire_type}");
        }
    }

    #[test]
    fn the_slice_kinds_are_repair_frames() {
        for wire_type in ["sliceroot", "slicepull", "slicepagerequest", "slicepage"] {
            let frame = format!(
                r#"{{"v":"18.0","id":"i","type":"{wire_type}","mesh":"m","author":"a","ts":1,"body":"b","pubkey":"ab","sig":"cd","ext":{{}}}}"#
            );
            assert_eq!(
                FrameShape::of(frame.as_bytes()).class.name(),
                "repair",
                "{wire_type}"
            );
        }
    }

    #[test]
    fn a_shard_header_counts_only_right_after_the_signature() {
        let right = br#"","pubkey":"a","sig":"b","shard":{"#;
        let in_ext = br#"","pubkey":"a","sig":"b","ext":{"x":1,"shard":{"#;

        assert!(
            super::shard_follows(right, 0),
            "a header right after counts"
        );
        assert!(
            !super::shard_follows(in_ext, 0),
            "a header in the ext does not"
        );
        assert!(
            !super::shard_follows(&right[..right.len() - 3], 0),
            "a cut block is no shard"
        );
    }

    #[test]
    fn a_frame_with_no_signature_block_reads_no_body_and_no_shard() {
        let frame = br#"{"type":"app","tag":"t","body":"hello","ext":{"a":"","pubkey":"k","sig":"s","shard":{"idx":0}}}"#;

        let shape = FrameShape::of(frame);

        assert_eq!(
            shape.class,
            FrameClass::App,
            "the text of the ext makes no shard"
        );
        assert_eq!(shape.body, 0, "a frame with no block has no body to end");
    }

    #[test]
    fn a_quote_in_the_body_is_escaped_and_does_not_end_it() {
        let frame = br#"{"type":"app","tag":"t","body":"a\"b\\","pubkey":"k","sig":"s","ext":{}}"#;

        let shape = FrameShape::of(frame);

        assert_eq!(
            shape.body, 6,
            "the body is a, an escaped quote, b and an escaped backslash"
        );
    }

    #[test]
    fn a_frame_with_a_shard_header_is_a_shard() {
        let frame = br#"{"v":"18.0","id":"i","type":"app","tag":"t","mesh":"m","author":"a","ts":1,"body":"b","pubkey":"ab","sig":"cd","shard":{"group":"g","idx":0,"total":2},"ext":{}}"#;
        assert_eq!(
            FrameShape::of(frame).class,
            FrameClass::Shard,
            "a shard header makes the frame a shard"
        );
    }

    #[test]
    fn bytes_that_are_no_frame_are_other_with_their_wire_size() {
        let junk: &[u8] = b"\xff not a frame";
        let shape = FrameShape::of(junk);
        assert_eq!(
            shape.class,
            FrameClass::Other,
            "bytes that are no frame are other"
        );
        assert_eq!(
            shape.wire,
            junk.len(),
            "the wire size of junk is its length"
        );
        assert_eq!(shape.body, 0, "junk has no body");
    }

    #[test]
    fn the_sent_bytes_are_counted_by_class_and_tag() {
        let mut sent = WireOut::default();
        sent.note(APP);
        sent.note(b"junk");
        assert_eq!(sent.frames, 2, "2 frames were sent");
        assert_eq!(
            sent.wire,
            APP.len() as u64 + 4,
            "the wire bytes are the app frame and 4 bytes of junk"
        );
        assert_eq!(
            by_class(&sent.bytes),
            format!("app:{},other:4", APP.len()),
            "the bytes are split by class"
        );
    }

    #[test]
    fn a_tag_that_is_kept_still_counts_when_the_tags_are_full() {
        let mut tags = TagBytes::default();
        for index in 0..super::MAX_TAGS {
            tags.add(&format!("tag-{index}"), 1);
        }

        tags.add("tag-0", 10);
        tags.add("a-new-tag", 5);

        assert_eq!(tags.0["tag-0"], 11, "a kept tag adds up");
        assert_eq!(tags.0[super::OTHER_TAGS], 5, "a new tag goes to the rest");
        assert!(
            !tags.0.contains_key("a-new-tag"),
            "a tag past the cap is not kept"
        );
    }

    #[test]
    fn an_empty_tally_prints_a_dash_and_the_tags_stay_bounded() {
        assert_eq!(by_class(&[0; CLASS_COUNT]), "-", "no bytes, no text");
        assert_eq!(TagBytes::default().top(), "-", "no tags, no text");
        let mut tags = TagBytes::default();
        for index in 0..100 {
            tags.add(&format!("tag-{index}"), 1);
        }
        assert!(tags.0.len() <= super::MAX_TAGS + 1, "{} tags", tags.0.len());
        let total: u64 = tags.0.values().sum();
        assert_eq!(total, 100, "no byte is lost");
    }
}
