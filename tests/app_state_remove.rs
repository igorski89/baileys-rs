//! A REMOVE record keeps its operation through a page (upstream 7.3.0,
//! 6d854213), so the action it retracts is not applied as a SET.
use baileys_rs::{
    app_state::{
        BlobDownloader, CollectionResponse, KeyProvider, PatchCreate, Verification, apply_page,
        encode_patch, new_lthash_state,
    },
    proto,
};

#[tokio::test]
async fn a_removed_mutation_reaches_the_actions_as_a_remove() {
    let provider = KeyProvider::new(|_| async {
        Ok(Some(proto::message::AppStateSyncKeyData {
            key_data: Some(vec![7; 32]),
            ..Default::default()
        }))
    });
    let request = |operation: proto::syncd_mutation::SyncdOperation| PatchCreate {
        name: "regular_low".into(),
        index: vec!["pin_v1".into(), "1@s.whatsapp.net".into()],
        sync_action: proto::SyncActionValue {
            pin_action: Some(proto::sync_action_value::PinAction { pinned: Some(true) }),
            ..Default::default()
        },
        api_version: 5,
        operation: operation as i32,
    };
    let mut set = encode_patch(
        &request(proto::syncd_mutation::SyncdOperation::Set),
        "AQID",
        &new_lthash_state(),
        &provider,
    )
    .await
    .unwrap();
    let mut remove = encode_patch(
        &request(proto::syncd_mutation::SyncdOperation::Remove),
        "AQID",
        &set.state,
        &provider,
    )
    .await
    .unwrap();
    // The server numbers the patches it hands out.
    for (patch, version) in [(&mut set.patch, 1), (&mut remove.patch, 2)] {
        patch.version = Some(proto::SyncdVersion {
            version: Some(version),
        });
    }
    let downloader = BlobDownloader::new(|_| async { unreachable!() });
    let operations = |patches: Vec<proto::SyncdPatch>| {
        let (provider, downloader) = (&provider, &downloader);
        async move {
            apply_page(
                "regular_low",
                CollectionResponse {
                    patches,
                    has_more_patches: false,
                    snapshot: None,
                },
                &new_lthash_state(),
                provider,
                downloader,
                Verification {
                    snapshot: true,
                    patch: true,
                },
                0,
            )
            .await
            .unwrap()
            .mutations
            .values()
            .map(|m| m.operation)
            .collect::<Vec<_>>()
        }
    };
    let (set_op, remove_op) = (
        proto::syncd_mutation::SyncdOperation::Set as i32,
        proto::syncd_mutation::SyncdOperation::Remove as i32,
    );
    assert_eq!(operations(vec![set.patch.clone()]).await, [set_op]);
    // The later REMOVE for the index is the one that counts.
    assert_eq!(operations(vec![set.patch, remove.patch]).await, [remove_op]);
}
