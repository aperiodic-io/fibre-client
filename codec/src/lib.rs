//! The extents encoder (`precog_extents::Encoder`) behind a C ABI, so that one codec serves
//! every SDK (results/sdk-codec.md): built for `wasm32-unknown-unknown` it is the TypeScript
//! SDK's (`clients/typescript/codec.wasm`), built as a shared library the Python SDK's, through
//! `ctypes` (`clients/python/libprecog_codec.so`). No allocator is shared with the host: it
//! asks for room (`precog_alloc`), writes the event there, and reads the encoded event from
//! the encoder's own buffer (`precog_out`) until the next call.
// (a C ABI is unsafe code throughout: every export takes the host's pointers)
#![allow(unsafe_code)]
use precog_extents::{Encoder, Extents};

/// An encoder and the last event it encoded.
pub struct Codec {
    enc: Encoder,
    out: Vec<u8>,
}

/// Room for `len` bytes of the host's, given back with `precog_free`.
#[unsafe(no_mangle)]
pub extern "C" fn precog_alloc(len: usize) -> *mut u8 {
    let mut v = std::mem::ManuallyDrop::new(Vec::<u8>::with_capacity(len));
    v.as_mut_ptr()
}

/// # Safety
/// `ptr` and `len` are a `precog_alloc`'s, given back once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn precog_free(ptr: *mut u8, len: usize) {
    drop(unsafe { Vec::from_raw_parts(ptr, 0, len) });
}

/// A writer log's encoder with these limits (0: the SDK's default).
#[unsafe(no_mangle)]
pub extern "C" fn precog_encoder(reset_events: u32, arena_bytes: usize) -> *mut Codec {
    let d = Extents::default();
    let cfg = Extents {
        reset_events: if reset_events == 0 {
            d.reset_events
        } else {
            reset_events
        },
        arena_bytes: if arena_bytes == 0 {
            d.arena_bytes
        } else {
            arena_bytes
        },
    };
    let enc = Encoder::new(cfg);
    Box::into_raw(Box::new(Codec { enc, out: vec![] }))
}

/// # Safety
/// `c` is a `precog_encoder`'s, given back once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn precog_encoder_free(c: *mut Codec) {
    drop(unsafe { Box::from_raw(c) });
}

/// Encodes the event at `ptr` (`len` bytes) as its log's event at sequence `seq`
/// (`Encoder::encode`): the encoded length, at `precog_out`; -1: refused (over
/// `MAX_EVENT_BYTES`), and the encoder starts a new arena. A sequence that goes back is a
/// reset, as `Encoder::encode`'s.
///
/// # Safety
/// `c` is a live `precog_encoder`'s; `ptr` holds `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn precog_encode(
    c: *mut Codec,
    seq: u64,
    ptr: *const u8,
    len: usize,
) -> isize {
    let c = unsafe { &mut *c };
    if len > precog_extents::MAX_EVENT_BYTES {
        c.enc.park();
        return -1;
    }
    let ev = if len == 0 {
        &[][..]
    } else {
        unsafe { std::slice::from_raw_parts(ptr, len) }
    };
    // (a refusal changes nothing in the encoder: `Encoder::encode` checks first)
    c.enc.encode(seq, ev).map_or(-1, |out| {
        c.out = out;
        c.out.len() as isize
    })
}

/// The last event `precog_encode` encoded.
///
/// # Safety
/// `c` is a live `precog_encoder`'s.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn precog_out(c: *const Codec) -> *const u8 {
    unsafe { (*c).out.as_ptr() }
}

/// Forgets the arena: the next event starts a new one (`Encoder::park`), for a writer log
/// that went idle or whose append failed.
///
/// # Safety
/// `c` is a live `precog_encoder`'s.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn precog_park(c: *mut Codec) {
    unsafe { (*c).enc.park() }
}

/// The C ABI against the encoder it wraps: the same bytes for any session.
#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: the SDKs reach the codec only through these calls. Whatever the events, the
        /// bytes at `precog_out` must be what the encoder itself makes, and a park or a
        /// refusal must leave both in step.
        #[test]
        fn the_c_abi_encodes_what_the_encoder_does(
            events in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..300), 1..12),
            park in prop::collection::vec(any::<bool>(), 12),
        ) {
            // (an arena larger than the session: the resets are `reset_events`'s)
            let mut want = Encoder::new(Extents { reset_events: 4, arena_bytes: 1 << 20 });
            let c = precog_encoder(4, 1 << 20);
            for (seq, e) in events.iter().enumerate() {
                if park[seq] {
                    want.park();
                    unsafe { precog_park(c) };
                }
                let room = precog_alloc(e.len());
                unsafe { std::ptr::copy_nonoverlapping(e.as_ptr(), room, e.len()) };
                let n = unsafe { precog_encode(c, seq as u64, room, e.len()) };
                unsafe { precog_free(room, e.len()) };
                let got = unsafe { std::slice::from_raw_parts(precog_out(c), n as usize) };
                prop_assert_eq!(got, &want.encode(seq as u64, e).unwrap()[..]);
            }
            // a sequence that goes back is a reset, as the encoder's
            let n = unsafe { precog_encode(c, 0, [7u8].as_ptr(), 1) };
            prop_assert_eq!(unsafe { std::slice::from_raw_parts(precog_out(c), n as usize) }, &want.encode(0, &[7]).unwrap()[..]);
            unsafe { precog_encoder_free(c) };
        }
    }

    /// A session's requests: a conversation that grows, edited near its top once.
    fn session() -> Vec<Vec<u8>> {
        let mut context = b"{\"system\":\"an agent\",\"messages\":[".to_vec();
        (0..10)
            .map(|i: usize| {
                let words: String = (0..200 + 37 * i)
                    .map(|j| (b'a' + ((i * 7 + j * 3) % 26) as u8) as char)
                    .collect();
                context.extend(format!("{{\"turn\":{i},\"content\":\"{words}\"}},").as_bytes());
                if i == 6 {
                    context[3] = b'S';
                }
                [&context[..], b"]}"].concat()
            })
            .collect()
    }

    #[test]
    fn the_sdks_fixture_is_what_the_encoder_makes_and_it_decodes_back() {
        // Why: the TypeScript and Python SDKs run this codec through the ABI, and their tests
        // check their bytes against this fixture. It must be what the Rust encoder makes of
        // the session (a format change shows here first), and decode back to the session.
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/fixture.json");
        let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
        let events = session();
        let mut enc = Encoder::new(Extents::default());
        let encoded: Vec<Vec<u8>> = (events.iter().enumerate())
            .map(|(i, e)| enc.encode(i as u64, e).unwrap())
            .collect();
        let mut dec = precog_extents::Decoder::default();
        for (e, stored) in events.iter().zip(&encoded) {
            let (_, body) = precog_extents::header(stored).unwrap();
            assert_eq!(&dec.decode(body).unwrap(), e);
        }
        let want = serde_json::json!({
            "events": events.iter().map(|e| hex(e)).collect::<Vec<_>>(),
            "encoded": encoded.iter().map(|e| hex(e)).collect::<Vec<_>>(),
        });
        // (this encoder's, for a format change to copy over the fixture)
        let made = std::env::temp_dir().join("precog-codec-fixture.json");
        std::fs::write(&made, format!("{want:#}\n")).unwrap();
        let have: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        assert!(have == want, "{path} is not this encoder's, {made:?} is");
        let total: usize = encoded.iter().map(Vec::len).sum::<usize>();
        assert!(
            total * 3 < events.iter().map(Vec::len).sum::<usize>(),
            "re-sent context is sent once"
        );
    }

    #[test]
    fn defaults_are_the_sdk_s_and_an_event_too_large_is_refused() {
        // Why: 0 must mean the Rust SDK's limits, so that every SDK stores the same; and an
        // event the format cannot hold is refused, not a panic across the ABI.
        let c = precog_encoder(0, 0);
        let mut want = Encoder::new(Extents::default());
        let e = vec![9u8; 5000];
        let n = unsafe { precog_encode(c, 0, e.as_ptr(), e.len()) };
        assert_eq!(
            unsafe { std::slice::from_raw_parts(precog_out(c), n as usize) },
            &want.encode(0, &e).unwrap()[..]
        );
        // (the next event is of the same arena: not a reset every event)
        let n = unsafe { precog_encode(c, 1, e.as_ptr(), e.len()) };
        assert_eq!(
            unsafe { std::slice::from_raw_parts(precog_out(c), n as usize) },
            &want.encode(1, &e).unwrap()[..]
        );
        assert!(n < 40, "{n} bytes for an event the last one was");
        let huge = precog_extents::MAX_EVENT_BYTES + 1;
        assert_eq!(unsafe { precog_encode(c, 1, std::ptr::null(), huge) }, -1);
        unsafe { precog_encoder_free(c) };
    }
}
