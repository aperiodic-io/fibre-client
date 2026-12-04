//! Wire types of the control plane (`Command`, `Class`, `Scope`), shared by `precog-cluster`
//! and `precog-client`.

use crate::proto::{Member, Rules};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Command {
    CreateTenant {
        id: String,
    },
    /// Its keys stop at once, and its id is no tenant's again. Its streams stay as they are:
    /// they are deleted by whoever sent this, as any stream is (`Control::Delete`).
    DeleteTenant {
        id: String,
    },
    IssueKey {
        tenant: String,
        key: String,
        /// The digest of the key's secret.
        digest: [u8; 32],
        read: bool,
        write: bool,
        /// The key is not taken from this time on (ms since the epoch).
        expires_ms: Option<u64>,
    },
    RevokeKey {
        tenant: String,
        key: String,
    },
    /// What the tenant's streams are kept by, and its rate.
    SetClass {
        tenant: String,
        class: Class,
    },
    /// Where the tenant's streams are archived: a destination of the nodes' config by its
    /// name (`ArchiveConfig::destinations`); None: the cluster's default. A name, never a
    /// url or a credential: this state is replicated and logged.
    SetArchive {
        tenant: String,
        archive: Option<String>,
    },
    /// `command`, recorded in its tenant's audit stream once it applies (`Pending`). A node
    /// with `audit` on sends this for what it is asked; a client sends none (`from_clients`).
    Logged {
        at_ms: u64,
        command: Box<Command>,
    },
    /// The tenant's audit record `seq` is in its stream: it is no longer pending.
    Drained {
        tenant: String,
        seq: u64,
    },
    /// A stream of a tenant was asked to be deleted: nothing changes, it is there to be
    /// recorded (`Logged`).
    StreamDeleted {
        stream: String,
    },
    /// The list of nodes, without a node that stayed unreachable, decided by the leader from
    /// the list of version `from` (`Node::replace`; Replace, Commit). It is the list of
    /// version `from + 1`, and every node goes by it once it is applied. Refused if one was
    /// decided from a list newer than `from`: that leader looked at an old list.
    Replace {
        from: u64,
        nodes: Vec<Member>,
        rules: Rules,
    },
    /// One part of the state restored (`State::restore_commands`): a tenant's commands, or
    /// the deleted ids' (each created and deleted), applied as one, all or none. A pass of the
    /// archive then sees the part whole or not at all.
    Restore {
        commands: Vec<Command>,
    },
}

impl Command {
    /// Whether a client may send this (an operator's command): not one of the audit log's own,
    /// which a node sends (`Logged`, `Drained`, `StreamDeleted`).
    pub fn from_clients(&self) -> bool {
        !matches!(
            self,
            Command::Logged { .. } | Command::Drained { .. } | Command::StreamDeleted { .. }
        )
    }

    /// The tenant a command recorded in an audit stream is about.
    pub fn tenant(&self) -> Option<&str> {
        match self {
            Command::CreateTenant { id } | Command::DeleteTenant { id } => Some(id),
            Command::IssueKey { tenant, .. }
            | Command::RevokeKey { tenant, .. }
            | Command::SetClass { tenant, .. }
            | Command::SetArchive { tenant, .. } => Some(tenant),
            Command::StreamDeleted { stream } => stream.split_once('/').map(|s| s.0),
            // (the deleted ids' is no tenant's)
            Command::Restore { commands } => {
                let tenant = commands.first().and_then(Command::tenant);
                commands
                    .iter()
                    .all(|c| c.tenant() == tenant)
                    .then_some(tenant)
                    .flatten()
            }
            Command::Logged { .. } | Command::Drained { .. } | Command::Replace { .. } => None,
        }
    }
}

impl std::fmt::Display for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Class {
    pub retention_ms: Option<u64>,
    pub extents: bool,
    pub append_bytes_per_s: Option<u64>,
    /// What the tenant may store, in bytes on the nodes' disks, every copy counted: a
    /// gateway takes no append from a tenant that stores this much (`gateway::Keys::over`).
    #[serde(default)]
    pub stored_bytes: Option<u64>,
    /// The streams the tenant may hold: a gateway takes no append that would start one more
    /// (`gateway::Keys::streams_over`). Left out of the bytes when None, so a state that
    /// sets none is the format before it (`control::VERSION`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub streams: Option<u64>,
    /// The tenant's sessions leave the nodes' disks for the object store past their age
    /// limit (`StreamConfig::pack`).
    #[serde(default)]
    pub pack: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scope {
    /// The tenant's streams: every name that starts with this.
    pub prefix: String,
    pub read: bool,
    pub write: bool,
    pub class: Class,
}
