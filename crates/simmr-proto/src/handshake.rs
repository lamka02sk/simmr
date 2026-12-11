//! The first frame of each side: [`Hello`] from the client, [`Welcome`] or [`Rejected`]
//! from the daemon.

use std::fmt;

use serde::de::{self, Deserializer, SeqAccess, Visitor};
use serde::{Deserialize, Serialize, Serializer};

use crate::error::{ErrorCode, ErrorDetail};
use crate::ids::{DaemonId, Sha256Digest, Timestamp};
use crate::lenient::Variants;
use crate::secret::SecretString;
use crate::version::{ProtoVersion, VersionMismatch, VersionRange};

/// First frame a client sends after the preamble.
///
/// `Hello` is decoded before a version is agreed, so it must stay readable by every daemon
/// of the same major: new fields are added with a default, and unknown [`Feature`] names are
/// dropped rather than failing the frame.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hello {
    /// Highest version the client speaks.
    pub proto: ProtoVersion,
    /// Lowest version the client speaks.
    pub min_proto: ProtoVersion,
    /// What the client is. The daemon checks it against the peer process (see [`ClientRole`]).
    pub role: ClientRole,
    /// Semantic version of the client binary.
    pub app_version: String,
    /// Exact build of the client binary.
    pub build: BuildId,
    /// Credentials the role needs, if any. A kind of credential this build does not know is
    /// read as [`ClientAuth::None`], which the daemon then refuses for roles that need one.
    #[serde(default, deserialize_with = "crate::lenient::variant_or_default")]
    pub auth: ClientAuth,
    /// Optional capabilities of the client.
    #[serde(default, deserialize_with = "known_features")]
    pub features: Vec<Feature>,
}

impl Hello {
    /// The versions the client speaks, as a range.
    #[must_use]
    pub const fn versions(&self) -> VersionRange {
        VersionRange {
            min: self.min_proto,
            max: self.proto,
        }
    }
}

/// The daemon's answer to an accepted [`Hello`]. Normal traffic follows.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Welcome {
    /// The version the connection uses. Both sides gate what they send by it.
    pub proto: ProtoVersion,
    /// Identity of the daemon install.
    pub daemon: DaemonId,
    /// Name of the machine the daemon runs on.
    pub host_name: String,
    /// Semantic version of the daemon binary.
    pub app_version: String,
    /// Exact build of the daemon binary.
    pub build: BuildId,
    /// The role the daemon accepted.
    pub role: ClientRole,
    /// Grants of a phone. Empty for every other role, and for a phone with none.
    #[serde(default)]
    pub grants: Vec<Grant>,
    /// The daemon's clock, so the client can estimate its offset.
    pub now: Timestamp,
    /// Whether the daemon is ready for work.
    pub state: DaemonState,
    /// Optional capabilities of the daemon that the client may use.
    #[serde(default)]
    pub features: Vec<Feature>,
}

/// The daemon's answer to a [`Hello`] it refuses. The daemon closes the connection after it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rejected {
    /// Why, as a code: usually [`ErrorCode::VersionMismatch`] or [`ErrorCode::Unauthorized`].
    pub code: ErrorCode,
    /// Explanation that is safe to show to the user.
    pub message: String,
    /// Typed extras, such as the versions the daemon supports. A kind of detail this build
    /// does not know is read as `None`.
    #[serde(default, deserialize_with = "crate::lenient::variant_or_none")]
    pub detail: Option<ErrorDetail>,
}

impl From<VersionMismatch> for Rejected {
    fn from(err: VersionMismatch) -> Self {
        Self {
            code: ErrorCode::VersionMismatch,
            message: err.to_string(),
            detail: Some(ErrorDetail::Versions {
                supported: err.ours,
            }),
        }
    }
}

/// What a connecting process is.
///
/// The daemon checks the claim against the peer process at accept: agent descendants may
/// only be [`Mcp`](Self::Mcp) or [`Askpass`](Self::Askpass), and phones only arrive over the
/// phone link.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ClientRole {
    /// The desktop app.
    Desktop,
    /// A paired phone, limited by its grants.
    Phone,
    /// The `simmrd ctl` debugging command.
    Ctl,
    /// Home connecting to one of its hosts.
    Peer,
    /// The MCP helper an agent starts.
    Mcp,
    /// The askpass helper `sudo` starts.
    Askpass,
    /// A role this build does not know, sent by a newer client. The daemon refuses it with
    /// [`ErrorCode::Unauthorized`]; nobody sends it.
    #[serde(other)]
    Unknown,
}

/// Credentials that come with a [`Hello`].
///
/// `Debug` never shows a token, and a token is only written to binary frames: serializing a
/// `Hello` that holds one to JSON fails.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClientAuth {
    /// No credentials beyond what the transport proves.
    #[default]
    None,
    /// Home binding to a host: the home daemon's identity.
    Peer {
        /// The home daemon.
        home: DaemonId,
    },
    /// The MCP helper of an agent session: the token the daemon issued for that session.
    McpToken {
        /// The token.
        #[serde(with = "crate::secret::wire")]
        token: SecretString,
    },
}

impl Variants for ClientAuth {
    const NAMES: &'static [&'static str] = &["None", "Peer", "McpToken"];
}

/// Exact identity of a binary.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BuildId {
    /// Git commit the binary was built from.
    pub git_sha: String,
    /// SHA-256 of the binary file.
    pub sha256: Sha256Digest,
}

/// Optional capability advertised in [`Hello`] or [`Welcome`].
///
/// Encoded as its name. A reader drops names it does not know, so adding a feature never
/// breaks the handshake.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Feature {
    /// The desktop app can run browser tools for the daemon.
    Browser,
}

impl Feature {
    /// Every feature this build knows.
    pub const ALL: &'static [Self] = &[Self::Browser];

    /// The name the feature has on the wire.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Browser => "Browser",
        }
    }

    /// Looks a feature up by its wire name.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.iter().copied().find(|f| f.name() == name)
    }
}

impl Serialize for Feature {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.name())
    }
}

impl<'de> Deserialize<'de> for Feature {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let name = String::deserialize(d)?;
        Self::from_name(&name).ok_or_else(|| de::Error::unknown_variant(&name, &["Browser"]))
    }
}

/// Reads a list of feature names, keeping the known ones.
fn known_features<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<Feature>, D::Error> {
    struct Names;

    impl<'de> Visitor<'de> for Names {
        type Value = Vec<Feature>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a list of feature names")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut out = Vec::new();
            while let Some(name) = seq.next_element::<String>()? {
                out.extend(Feature::from_name(&name));
            }
            Ok(out)
        }
    }

    d.deserialize_seq(Names)
}

/// A phone's permission for a class of requests. Checked by the daemon on every request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Grant {
    /// Answer permission prompts, questions and plan approvals.
    AnswerPrompts,
    /// Type sudo passwords. Separate from answering prompts, and off by default.
    TypePasswords,
    /// Open terminals and files.
    TerminalAndFiles,
    /// Merge pull requests.
    MergePullRequests,
    /// Connect from outside the local network.
    AwayFromNetwork,
}

/// Whether a daemon is ready for work.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DaemonState {
    /// Serving normally.
    Ready,
    /// Rebuilding projections after an upgrade; topics answer when it is done.
    Rebuilding {
        /// Projections rebuilt so far.
        done: u64,
        /// Projections to rebuild.
        total: u64,
    },
    /// Shutting down or restarting; no new work is accepted.
    Draining,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hello() -> Hello {
        Hello {
            proto: ProtoVersion::CURRENT,
            min_proto: ProtoVersion::CURRENT,
            role: ClientRole::Desktop,
            app_version: "0.1.0".to_owned(),
            build: BuildId {
                git_sha: "0000000".to_owned(),
                sha256: Sha256Digest::from_bytes([0; 32]),
            },
            auth: ClientAuth::None,
            features: vec![Feature::Browser],
        }
    }

    #[derive(Serialize)]
    struct NewerHello {
        proto: ProtoVersion,
        min_proto: ProtoVersion,
        role: ClientRole,
        app_version: String,
        build: BuildId,
        features: Vec<&'static str>,
        accent_colour: &'static str,
    }

    #[test]
    fn a_newer_hello_still_decodes() {
        let base = hello();
        let newer = NewerHello {
            proto: base.proto,
            min_proto: base.min_proto,
            role: base.role,
            app_version: base.app_version.clone(),
            build: base.build.clone(),
            features: vec!["Teleport", "Browser"],
            accent_colour: "teal",
        };
        let bytes = rmp_serde::to_vec_named(&newer).unwrap();
        let decoded: Hello = rmp_serde::from_slice(&bytes).unwrap();
        assert_eq!(
            decoded, base,
            "unknown field and feature ignored, auth defaulted"
        );

        let json = serde_json::to_string(&newer).unwrap();
        assert_eq!(serde_json::from_str::<Hello>(&json).unwrap(), base);
    }

    #[test]
    fn feature_names_match_the_list() {
        for feature in Feature::ALL {
            assert_eq!(Feature::from_name(feature.name()), Some(*feature));
            let json = serde_json::to_string(feature).unwrap();
            assert_eq!(json, format!("\"{}\"", feature.name()));
        }
        assert!(serde_json::from_str::<Feature>("\"Teleport\"").is_err());
    }

    #[test]
    fn a_version_mismatch_becomes_a_rejection_naming_the_supported_versions() {
        let ours = VersionRange::exactly(ProtoVersion::new(0, 1));
        let theirs = VersionRange::exactly(ProtoVersion::new(0, 2));
        let rejected = Rejected::from(VersionMismatch { ours, theirs });
        assert_eq!(rejected.code, ErrorCode::VersionMismatch);
        assert_eq!(
            rejected.detail,
            Some(ErrorDetail::Versions { supported: ours })
        );
        assert!(rejected.message.contains("0.2"));
    }

    #[derive(Serialize)]
    struct HelloFromTheFuture {
        proto: ProtoVersion,
        min_proto: ProtoVersion,
        role: &'static str,
        app_version: &'static str,
        build: BuildId,
        auth:
            std::collections::BTreeMap<&'static str, std::collections::BTreeMap<&'static str, u32>>,
    }

    #[test]
    fn a_hello_with_an_unknown_role_and_credential_still_decodes() {
        let base = hello();
        let newer = HelloFromTheFuture {
            proto: base.proto,
            min_proto: base.min_proto,
            role: "Toaster",
            app_version: "9.0.0",
            build: base.build.clone(),
            auth: [("Biometric", [("finger", 3)].into())].into(),
        };
        for decoded in [
            rmp_serde::from_slice::<Hello>(&rmp_serde::to_vec_named(&newer).unwrap()).unwrap(),
            serde_json::from_str::<Hello>(&serde_json::to_string(&newer).unwrap()).unwrap(),
        ] {
            assert_eq!(decoded.role, ClientRole::Unknown);
            assert_eq!(decoded.auth, ClientAuth::None);
            assert!(decoded.features.is_empty());
        }
    }

    #[derive(Serialize)]
    struct RejectedFromTheFuture {
        code: &'static str,
        message: &'static str,
        detail:
            std::collections::BTreeMap<&'static str, std::collections::BTreeMap<&'static str, u32>>,
    }

    #[test]
    fn a_rejection_with_an_unknown_code_and_detail_still_decodes() {
        let newer = RejectedFromTheFuture {
            code: "Teapot",
            message: "short and stout",
            detail: [("Quota", [("left", 3)].into())].into(),
        };
        for decoded in [
            rmp_serde::from_slice::<Rejected>(&rmp_serde::to_vec_named(&newer).unwrap()).unwrap(),
            serde_json::from_str::<Rejected>(&serde_json::to_string(&newer).unwrap()).unwrap(),
        ] {
            assert_eq!(decoded.code, ErrorCode::Unknown);
            assert_eq!(decoded.message, "short and stout");
            assert_eq!(decoded.detail, None);
        }
    }

    #[test]
    fn known_credentials_and_details_decode_through_the_lenient_path() {
        let peer = Hello {
            auth: ClientAuth::Peer {
                home: DaemonId::from_uuid(uuid::Uuid::from_u128(5)),
            },
            ..hello()
        };
        let json = serde_json::to_string(&peer).unwrap();
        assert_eq!(serde_json::from_str::<Hello>(&json).unwrap(), peer);
        let packed = rmp_serde::to_vec_named(&peer).unwrap();
        assert_eq!(rmp_serde::from_slice::<Hello>(&packed).unwrap(), peer);

        let rejected = Rejected::from(VersionMismatch {
            ours: VersionRange::exactly(ProtoVersion::new(0, 1)),
            theirs: VersionRange::exactly(ProtoVersion::new(0, 2)),
        });
        let packed = rmp_serde::to_vec_named(&rejected).unwrap();
        assert_eq!(
            rmp_serde::from_slice::<Rejected>(&packed).unwrap(),
            rejected
        );
    }

    #[test]
    fn an_mcp_token_travels_in_frames_but_never_in_json_or_debug() {
        let with_token = Hello {
            role: ClientRole::Mcp,
            auth: ClientAuth::McpToken {
                token: SecretString::new("tok-canary-91".to_owned()),
            },
            ..hello()
        };
        let packed = rmp_serde::to_vec_named(&with_token).unwrap();
        assert_eq!(rmp_serde::from_slice::<Hello>(&packed).unwrap(), with_token);
        assert!(serde_json::to_string(&with_token).is_err());
        assert!(!format!("{with_token:?}").contains("tok-canary-91"));
    }

    #[test]
    fn credential_names_match_the_variants() {
        let auths = [
            ClientAuth::None,
            ClientAuth::Peer {
                home: DaemonId::from_uuid(uuid::Uuid::nil()),
            },
            ClientAuth::McpToken {
                token: SecretString::new(String::new()),
            },
        ];
        assert_eq!(auths.len(), ClientAuth::NAMES.len());
        for (auth, name) in auths.iter().zip(ClientAuth::NAMES) {
            let packed = rmp_serde::to_vec_named(auth).unwrap();
            assert!(
                packed.windows(name.len()).any(|w| w == name.as_bytes()),
                "{name}"
            );
        }
    }
}
