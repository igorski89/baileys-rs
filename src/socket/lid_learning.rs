//! Upstream master #3284/#3274's `learnLIDMappings`: the LID-PN pairs a reply
//! or notification carries are saved, each new contact's session moved to
//! its LID first.
use super::{Error, Socket};
use crate::{jid::Jid, signal::mapping::Mapping};

/// Adds the pair when one of the two is a LID and the other a phone number
/// (hosted kinds included), as upstream's `addLIDMapping`.
pub(crate) fn add_pair(pairs: &mut Vec<Mapping>, a: Option<&str>, b: Option<&str>) {
    let (Some(a), Some(b)) = (a, b) else { return };
    let kind = |jid: &str| {
        Jid::parse(jid).map(|j| {
            (
                j.is_lid_user() || j.is_hosted_lid_user(),
                j.is_pn_user() || j.is_hosted_pn_user(),
            )
        })
    };
    match (kind(a), kind(b)) {
        (Some((true, _)), Some((_, true))) => pairs.push(Mapping {
            lid: a.into(),
            pn: b.into(),
        }),
        (Some((_, true)), Some((true, _))) => pairs.push(Mapping {
            lid: b.into(),
            pn: a.into(),
        }),
        _ => {}
    }
}

/// The pairs group metadata carries (upstream's
/// `collectGroupMetadataLidMappings`).
pub(crate) fn group_metadata_pairs(metadata: &crate::groups::Metadata) -> Vec<Mapping> {
    let mut pairs = vec![];
    add_pair(
        &mut pairs,
        metadata.owner.as_deref(),
        metadata.owner_pn.as_deref(),
    );
    add_pair(
        &mut pairs,
        metadata.subject_owner.as_deref(),
        metadata.subject_owner_pn.as_deref(),
    );
    add_pair(
        &mut pairs,
        metadata.desc_owner.as_deref(),
        metadata.desc_owner_pn.as_deref(),
    );
    for participant in &metadata.participants {
        add_pair(
            &mut pairs,
            participant.id.as_deref(),
            participant.phone_number.as_deref(),
        );
        add_pair(
            &mut pairs,
            participant.id.as_deref(),
            participant.lid.as_deref(),
        );
    }
    pairs
}

/// Last pair wins per PN and per LID, as the mapping store resolves a batch,
/// so no session moves for a pair the batch itself displaces (#3546's case).
fn resolve(pairs: Vec<Mapping>) -> Vec<Mapping> {
    let user = |jid: &str| Jid::parse(jid).map(|j| j.user).unwrap_or_default();
    let mut kept: Vec<Mapping> = Vec::new();
    for pair in pairs {
        let (pn, lid) = (user(&pair.pn), user(&pair.lid));
        kept.retain(|other| user(&other.pn) != pn && user(&other.lid) != lid);
        kept.push(pair);
    }
    kept
}

impl Socket {
    /// Save the pairs, first moving the session of each contact whose pair is
    /// new and who may have one, each move saved with its pair at once (the
    /// moved session is found only through it). Calls run one at a time and
    /// never inside a store transaction. Upstream's member-pair batching and
    /// its watch for sessions saved during the check are not ported.
    pub(crate) async fn learn_lid_mappings(&self, pairs: Vec<Mapping>) -> Result<(), Error> {
        if pairs.is_empty() {
            return Ok(());
        }
        let _serial = self.inner.lid_learning_lock.lock().await;
        let direct = self.inner.decryptor.direct.clone();
        tokio::task::spawn_blocking(move || {
            let mapping = direct.lid_mapping();
            let resolved = resolve(pairs.clone());
            let user = |jid: &str| Jid::parse(jid).map(|j| j.user).unwrap_or_default();
            let pn_users: Vec<String> = resolved.iter().map(|p| user(&p.pn)).collect();
            let known = mapping.stored_lid_users(&pn_users)?;
            let new: Vec<&Mapping> = resolved
                .iter()
                .filter(|p| known.get(&user(&p.pn)) != Some(&user(&p.lid)))
                .collect();
            let new_pns: Vec<String> = new.iter().map(|p| p.pn.clone()).collect();
            // A group can have thousands of members, few of them with a session.
            let with_session = if new_pns.is_empty() {
                vec![]
            } else {
                direct.pns_with_session(&new_pns, pairs.len() > 2)?
            };
            for pair in new.into_iter().filter(|p| with_session.contains(&p.pn)) {
                let moved = direct.migrate_session(&pair.pn, &pair.lid)?;
                if moved.migrated > 0
                    && let Err(error) = mapping.store_mappings(std::slice::from_ref(pair))
                {
                    // The save of all pairs below tries it again.
                    tracing::warn!(?error, lid = %pair.lid, pn = %pair.pn, "failed to store the LID mapping of a migrated session");
                }
            }
            mapping.store_mappings(&pairs)
        })
        .await
        .map_err(|_| Error::Task)??;
        Ok(())
    }
    /// [`Self::learn_lid_mappings`] for callers whose own work succeeded: a
    /// failure is only logged.
    pub(crate) async fn learn_lid_mappings_or_warn(&self, pairs: Vec<Mapping>, source: &str) {
        if let Err(error) = self.learn_lid_mappings(pairs).await {
            tracing::warn!(?error, source, "failed to store LID-PN mappings");
        }
    }
}
