//! The preamble and the frame codec. Pure functions on byte slices: no I/O, no runtime.

use serde::Serialize;
use serde::de::DeserializeOwned;

/// The first six bytes of the preamble: `SIMMR` and a zero byte.
pub const PREAMBLE_MAGIC: [u8; 6] = *b"SIMMR\0";

/// Length of the preamble: the magic and the major as a big-endian `u16`.
pub const PREAMBLE_LEN: usize = 8;

/// How many bytes of noise a reader skips before the preamble on a stream that may carry
/// some, such as SSH, where shell start-up files sometimes print.
pub const MAX_PREAMBLE_NOISE: usize = 64 * 1024;

/// Length of a frame header: the payload length as a big-endian `u32`.
pub const FRAME_HEADER_LEN: usize = 4;

/// Largest payload one frame may carry. Larger data goes through blob reads.
pub const MAX_FRAME_LEN: usize = 8 * 1024 * 1024;

/// Builds the preamble each side writes first.
#[must_use]
pub const fn preamble(major: u16) -> [u8; PREAMBLE_LEN] {
    let m = PREAMBLE_MAGIC;
    let [hi, lo] = major.to_be_bytes();
    [m[0], m[1], m[2], m[3], m[4], m[5], hi, lo]
}

/// Whether the bytes before the preamble may be skipped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Noise {
    /// The preamble must come first, as on the local socket.
    Forbidden,
    /// Up to [`MAX_PREAMBLE_NOISE`] bytes may come first, as over SSH.
    Allowed,
}

/// Result of [`scan_preamble`] when nothing is wrong.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PreambleScan {
    /// The preamble was found.
    Found {
        /// The other side's protocol major.
        major: u16,
        /// Bytes to drop from the front of the buffer: any noise and the preamble.
        consumed: usize,
    },
    /// Read more bytes and scan the whole buffer again.
    NeedMore,
}

/// The preamble is missing or names a different major.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PreambleError {
    /// The stream does not start with the preamble.
    #[error("the other side does not speak the Simmr protocol")]
    NotSimmr,
    /// No preamble within the allowed noise.
    #[error("no Simmr preamble within the first {MAX_PREAMBLE_NOISE} bytes")]
    NotFound,
    /// The other side speaks a different major.
    #[error("the other side speaks protocol major {theirs}, this side speaks {ours}")]
    MajorMismatch {
        /// This side's major.
        ours: u16,
        /// The other side's major.
        theirs: u16,
    },
}

/// Looks for the preamble at the front of `buf`.
///
/// # Errors
///
/// [`PreambleError::NotSimmr`] when noise is forbidden and the buffer starts with something
/// else; [`PreambleError::NotFound`] when noise is allowed and more than
/// [`MAX_PREAMBLE_NOISE`] bytes came without a preamble.
pub fn scan_preamble(buf: &[u8], noise: Noise) -> Result<PreambleScan, PreambleError> {
    let start = match noise {
        Noise::Forbidden => {
            let head = buf.len().min(PREAMBLE_MAGIC.len());
            if buf[..head] != PREAMBLE_MAGIC[..head] {
                return Err(PreambleError::NotSimmr);
            }
            0
        }
        Noise::Allowed => match buf
            .windows(PREAMBLE_MAGIC.len())
            .position(|w| w == PREAMBLE_MAGIC)
        {
            Some(start) if start <= MAX_PREAMBLE_NOISE => start,
            Some(_) => return Err(PreambleError::NotFound),
            // The tail may hold the start of the magic, so keep that much beyond the limit.
            None if buf.len() >= MAX_PREAMBLE_NOISE + PREAMBLE_MAGIC.len() => {
                return Err(PreambleError::NotFound);
            }
            None => return Ok(PreambleScan::NeedMore),
        },
    };
    match buf.get(start + PREAMBLE_MAGIC.len()..start + PREAMBLE_LEN) {
        Some(&[hi, lo]) => Ok(PreambleScan::Found {
            major: u16::from_be_bytes([hi, lo]),
            consumed: start + PREAMBLE_LEN,
        }),
        _ => Ok(PreambleScan::NeedMore),
    }
}

/// Checks the other side's major against ours. On a mismatch the connection ends before
/// any frame is decoded, with this error shown to the user.
///
/// # Errors
///
/// [`PreambleError::MajorMismatch`] when the majors differ.
pub const fn check_major(ours: u16, theirs: u16) -> Result<(), PreambleError> {
    if ours == theirs {
        Ok(())
    } else {
        Err(PreambleError::MajorMismatch { ours, theirs })
    }
}

/// A frame could not be encoded or decoded.
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    /// The payload is larger than [`MAX_FRAME_LEN`].
    #[error("frame of {len} bytes is larger than the limit of {MAX_FRAME_LEN}")]
    FrameTooLarge {
        /// The payload length.
        len: usize,
    },
    /// The message could not be encoded.
    #[error("could not encode a frame")]
    Encode(#[source] rmp_serde::encode::Error),
    /// The payload is not a valid message of the expected type, for example because it holds
    /// a variant this version does not know. Ends the connection: senders never send what
    /// the negotiated version does not include.
    #[error("could not decode a frame")]
    Decode(#[source] rmp_serde::decode::Error),
    /// The payload held more bytes than the message.
    #[error("frame has {extra} bytes after the message")]
    TrailingBytes {
        /// How many.
        extra: usize,
    },
}

/// Appends one frame holding `msg` to `out`.
///
/// # Errors
///
/// [`CodecError::Encode`] when serialization fails, [`CodecError::FrameTooLarge`] when the
/// payload exceeds [`MAX_FRAME_LEN`]. `out` is left as it was on error.
pub fn encode_frame<T: Serialize>(msg: &T, out: &mut Vec<u8>) -> Result<(), CodecError> {
    let start = out.len();
    out.extend_from_slice(&[0; FRAME_HEADER_LEN]);
    if let Err(err) = rmp_serde::encode::write_named(out, msg) {
        out.truncate(start);
        return Err(CodecError::Encode(err));
    }
    let len = out.len() - start - FRAME_HEADER_LEN;
    let header = match u32::try_from(len) {
        Ok(header) if len <= MAX_FRAME_LEN => header,
        _ => {
            out.truncate(start);
            return Err(CodecError::FrameTooLarge { len });
        }
    };
    out[start..start + FRAME_HEADER_LEN].copy_from_slice(&header.to_be_bytes());
    Ok(())
}

/// A decoded frame and how many bytes it took.
#[derive(Debug, PartialEq)]
pub struct Decoded<T> {
    /// The message.
    pub msg: T,
    /// Bytes to drop from the front of the buffer.
    pub consumed: usize,
}

/// Decodes one frame from the front of `buf`, or returns `None` when the buffer does not hold
/// a whole frame yet.
///
/// Decoding copies strings out of `buf`, a password included. A reader that accepts frames
/// from a role that can send a secret should keep its buffer in a `Zeroizing<Vec<u8>>`, or
/// zero the consumed bytes, so no copy outlives the frame.
///
/// # Errors
///
/// [`CodecError::FrameTooLarge`] as soon as the header announces an oversized payload, so a
/// reader never buffers one; [`CodecError::Decode`] or [`CodecError::TrailingBytes`] when
/// the payload is not exactly one `T`.
pub fn decode_frame<T: DeserializeOwned>(buf: &[u8]) -> Result<Option<Decoded<T>>, CodecError> {
    let Some(&[a, b, c, d]) = buf.get(..FRAME_HEADER_LEN) else {
        return Ok(None);
    };
    // A u32 always fits in usize on the 32- and 64-bit targets Simmr builds for; saturate
    // anyway so the size check below rejects it if not.
    let len = usize::try_from(u32::from_be_bytes([a, b, c, d])).unwrap_or(usize::MAX);
    if len > MAX_FRAME_LEN {
        return Err(CodecError::FrameTooLarge { len });
    }
    let Some(payload) = buf.get(FRAME_HEADER_LEN..FRAME_HEADER_LEN + len) else {
        return Ok(None);
    };
    let mut de = rmp_serde::Deserializer::new(payload);
    let msg = T::deserialize(&mut de).map_err(CodecError::Decode)?;
    let extra = de.into_inner().len();
    if extra != 0 {
        return Err(CodecError::TrailingBytes { extra });
    }
    Ok(Some(Decoded {
        msg,
        consumed: FRAME_HEADER_LEN + len,
    }))
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;
    use crate::wire::ClientMsg;

    #[test]
    fn preamble_layout() {
        assert_eq!(preamble(0x0102), *b"SIMMR\0\x01\x02");
    }

    #[test]
    fn preamble_on_a_clean_stream() {
        let bytes = preamble(3);
        assert_eq!(
            scan_preamble(&bytes, Noise::Forbidden),
            Ok(PreambleScan::Found {
                major: 3,
                consumed: 8
            })
        );
        assert_eq!(
            scan_preamble(&bytes[..5], Noise::Forbidden),
            Ok(PreambleScan::NeedMore)
        );
        assert_eq!(
            scan_preamble(&bytes[..7], Noise::Forbidden),
            Ok(PreambleScan::NeedMore)
        );
        assert_eq!(
            scan_preamble(b"", Noise::Forbidden),
            Ok(PreambleScan::NeedMore)
        );
        assert_eq!(
            scan_preamble(b"HTTP/1.1", Noise::Forbidden),
            Err(PreambleError::NotSimmr)
        );
        assert_eq!(
            scan_preamble(b"SIMX", Noise::Forbidden),
            Err(PreambleError::NotSimmr)
        );
    }

    #[test]
    fn preamble_after_shell_noise() {
        let mut stream = b"Welcome to devbox!\nLast login: yesterday\n".to_vec();
        let noise = stream.len();
        stream.extend_from_slice(&preamble(1));
        stream.extend_from_slice(b"frames follow");
        assert_eq!(
            scan_preamble(&stream, Noise::Allowed),
            Ok(PreambleScan::Found {
                major: 1,
                consumed: noise + PREAMBLE_LEN
            })
        );
        // Split inside the magic: wait for more.
        assert_eq!(
            scan_preamble(&stream[..noise + 3], Noise::Allowed),
            Ok(PreambleScan::NeedMore)
        );
    }

    #[test]
    fn noise_is_limited() {
        let mut stream = vec![b'x'; MAX_PREAMBLE_NOISE];
        stream.extend_from_slice(&preamble(0));
        assert!(matches!(
            scan_preamble(&stream, Noise::Allowed),
            Ok(PreambleScan::Found { major: 0, .. })
        ));

        let mut stream = vec![b'x'; MAX_PREAMBLE_NOISE + 1];
        stream.extend_from_slice(&preamble(0));
        assert_eq!(
            scan_preamble(&stream, Noise::Allowed),
            Err(PreambleError::NotFound)
        );

        let stream = vec![b'x'; MAX_PREAMBLE_NOISE + PREAMBLE_MAGIC.len()];
        assert_eq!(
            scan_preamble(&stream, Noise::Allowed),
            Err(PreambleError::NotFound)
        );
    }

    #[test]
    fn a_wrong_major_is_a_readable_error() {
        assert_eq!(check_major(0, 0), Ok(()));
        let err = check_major(1, 2).unwrap_err();
        assert_eq!(err, PreambleError::MajorMismatch { ours: 1, theirs: 2 });
        assert_eq!(
            err.to_string(),
            "the other side speaks protocol major 2, this side speaks 1"
        );
    }

    #[test]
    fn frames_round_trip_and_wait_for_whole_frames() {
        let mut buf = Vec::new();
        encode_frame(&ClientMsg::Ping { nonce: 7 }, &mut buf).unwrap();
        encode_frame(&ClientMsg::Ping { nonce: 8 }, &mut buf).unwrap();

        let first = decode_frame::<ClientMsg>(&buf).unwrap().unwrap();
        assert_eq!(first.msg, ClientMsg::Ping { nonce: 7 });
        let second = decode_frame::<ClientMsg>(&buf[first.consumed..])
            .unwrap()
            .unwrap();
        assert_eq!(second.msg, ClientMsg::Ping { nonce: 8 });
        assert_eq!(first.consumed + second.consumed, buf.len());

        for cut in 0..first.consumed {
            assert!(
                decode_frame::<ClientMsg>(&buf[..cut]).unwrap().is_none(),
                "cut at {cut}"
            );
        }
    }

    #[test]
    fn oversized_frames_are_refused_from_the_header() {
        let header = u32::try_from(MAX_FRAME_LEN + 1).unwrap().to_be_bytes();
        assert!(matches!(
            decode_frame::<ClientMsg>(&header),
            Err(CodecError::FrameTooLarge { len }) if len == MAX_FRAME_LEN + 1
        ));

        #[derive(Serialize)]
        struct Big(#[serde(with = "serde_bytes")] Vec<u8>);
        let mut out = b"kept".to_vec();
        let err = encode_frame(&Big(vec![0; MAX_FRAME_LEN]), &mut out).unwrap_err();
        assert!(matches!(err, CodecError::FrameTooLarge { .. }));
        assert_eq!(out, b"kept");
    }

    #[test]
    fn trailing_bytes_are_an_error() {
        let mut buf = Vec::new();
        encode_frame(&ClientMsg::Ping { nonce: 1 }, &mut buf).unwrap();
        buf.push(0xc0);
        let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) + 1;
        buf[..4].copy_from_slice(&len.to_be_bytes());
        assert!(matches!(
            decode_frame::<ClientMsg>(&buf),
            Err(CodecError::TrailingBytes { extra: 1 })
        ));
    }

    /// A message from a later version of the protocol, with a new field and a new variant.
    #[derive(Serialize, Deserialize)]
    enum NewerClientMsg {
        Ping { nonce: u64, sent_at: i64 },
        Teleport { to: String },
    }

    #[test]
    fn unknown_fields_are_ignored() {
        let mut buf = Vec::new();
        encode_frame(
            &NewerClientMsg::Ping {
                nonce: 5,
                sent_at: 99,
            },
            &mut buf,
        )
        .unwrap();
        let decoded = decode_frame::<ClientMsg>(&buf).unwrap().unwrap();
        assert_eq!(decoded.msg, ClientMsg::Ping { nonce: 5 });
    }

    #[test]
    fn unknown_variants_are_a_decode_error() {
        let mut buf = Vec::new();
        encode_frame(
            &NewerClientMsg::Teleport {
                to: "moon".to_owned(),
            },
            &mut buf,
        )
        .unwrap();
        let err = decode_frame::<ClientMsg>(&buf).unwrap_err();
        assert!(matches!(err, CodecError::Decode(_)), "{err:?}");
    }

    #[test]
    fn a_zero_length_frame_is_a_decode_error() {
        assert!(matches!(
            decode_frame::<ClientMsg>(&[0, 0, 0, 0]),
            Err(CodecError::Decode(_))
        ));
    }

    #[test]
    fn the_largest_header_is_refused_without_waiting() {
        assert!(matches!(
            decode_frame::<ClientMsg>(&u32::MAX.to_be_bytes()),
            Err(CodecError::FrameTooLarge { .. })
        ));
    }

    #[test]
    fn a_truncated_payload_waits_for_more() {
        let mut buf = Vec::new();
        encode_frame(&ClientMsg::Ping { nonce: 1 }, &mut buf).unwrap();
        buf.pop();
        assert!(decode_frame::<ClientMsg>(&buf).unwrap().is_none());
    }

    #[test]
    fn a_major_split_across_reads_after_noise() {
        let mut stream = b"motd\n".to_vec();
        stream.extend_from_slice(&preamble(0x0203));
        let whole = stream.len();
        // Everything up to the first byte of the major, then the rest.
        assert_eq!(
            scan_preamble(&stream[..whole - 2], Noise::Allowed),
            Ok(PreambleScan::NeedMore)
        );
        assert_eq!(
            scan_preamble(&stream[..whole - 1], Noise::Allowed),
            Ok(PreambleScan::NeedMore)
        );
        assert_eq!(
            scan_preamble(&stream, Noise::Allowed),
            Ok(PreambleScan::Found {
                major: 0x0203,
                consumed: whole
            })
        );
    }

    mod never_panics {
        use proptest::prelude::*;

        use super::*;
        use crate::wire::ServerMsg;

        proptest! {
            #[test]
            fn decode_frame_on_arbitrary_bytes(bytes in proptest::collection::vec(any::<u8>(), 0..512)) {
                let _ = decode_frame::<ClientMsg>(&bytes);
                let _ = decode_frame::<ServerMsg>(&bytes);
            }

            #[test]
            fn decode_frame_on_arbitrary_payloads(payload in proptest::collection::vec(any::<u8>(), 0..512)) {
                let mut frame = u32::try_from(payload.len()).unwrap().to_be_bytes().to_vec();
                frame.extend_from_slice(&payload);
                let _ = decode_frame::<ClientMsg>(&frame);
                let _ = decode_frame::<ServerMsg>(&frame);
            }

            #[test]
            fn scan_preamble_on_arbitrary_bytes(bytes in proptest::collection::vec(any::<u8>(), 0..64)) {
                let _ = scan_preamble(&bytes, Noise::Forbidden);
                let _ = scan_preamble(&bytes, Noise::Allowed);
            }

            #[test]
            fn scan_preamble_finds_it_after_any_noise(
                noise in proptest::collection::vec(any::<u8>(), 0..256),
                major in any::<u16>(),
            ) {
                let mut stream = noise;
                stream.extend_from_slice(&preamble(major));
                let found = scan_preamble(&stream, Noise::Allowed);
                prop_assert!(matches!(found, Ok(PreambleScan::Found { .. })), "{found:?}");
            }
        }
    }
}
