//! Who shares a group's history (roadmap track 12, upstream 7.3.1): the
//! `group_history_toggle` app state preference (d61f02f1, 3db51c79) and the
//! group's share mode writes (8146c17d), after upstream's own tests
//! (`group-history-toggle.test.ts`, `groups-share-history.test.ts`).
use baileys_rs::{
    app_state::*,
    auth::Contact,
    binary::NodeContent,
    groups::{self, CreateOptions, MemberShareHistoryMode},
    messages::own::ChatUpdate,
    proto::{self, sync_action_value as action},
};
use prost::Message as _;
use serde_json::{Value, json};

const GROUP: &str = "120363000000000000@g.us";

fn mutation(value: proto::SyncActionValue, index: Value) -> ChatMutation {
    ChatMutation {
        sync_action: proto::SyncActionData {
            value: Some(value),
            ..Default::default()
        },
        index,
        operation: proto::syncd_mutation::SyncdOperation::Set as i32,
    }
}
fn toggle(mode: Option<i32>) -> proto::SyncActionValue {
    proto::SyncActionValue {
        group_history_toggle_action: Some(Box::new(action::GroupHistoryToggleAction {
            group_history_toggle_mode: mode,
        })),
        ..Default::default()
    }
}
fn process(mutation: &ChatMutation, initial_sync: bool) -> Vec<ActionEvent> {
    let me = Contact {
        id: "1@s.whatsapp.net".into(),
        ..Default::default()
    };
    process_action(
        mutation,
        &mut ActionContext {
            me: Some(&me),
            initial_sync,
            account_settings: None,
        },
    )
    .unwrap()
}
fn chat(events: &[ActionEvent]) -> Vec<ChatUpdate> {
    events
        .iter()
        .map(|e| match e {
            ActionEvent::Chat(update) => (**update).clone(),
            other => panic!("{other:?}"),
        })
        .collect()
}

#[test]
fn the_toggle_is_wa_webs_mutation() {
    let patch =
        chat_modification_patch(ChatModification::GroupHistoryToggle(true), GROUP, 5_000).unwrap();
    assert_eq!(patch.index, ["group_history_toggle", GROUP]);
    assert_eq!(patch.name, "regular_low");
    assert_eq!(patch.api_version, 1);
    assert_eq!(
        patch.operation,
        proto::syncd_mutation::SyncdOperation::Set as i32
    );
    assert_eq!(
        patch.sync_action.group_history_toggle_action.as_deref(),
        Some(&action::GroupHistoryToggleAction {
            group_history_toggle_mode: Some(1)
        })
    );
    let off =
        chat_modification_patch(ChatModification::GroupHistoryToggle(false), GROUP, 5_000).unwrap();
    assert_eq!(
        off.sync_action
            .group_history_toggle_action
            .unwrap()
            .group_history_toggle_mode,
        Some(2)
    );
}

#[test]
fn the_toggle_is_sync_action_value_field_97() {
    let data = proto::SyncActionData {
        index: Some(
            json!(["group_history_toggle", GROUP])
                .to_string()
                .into_bytes(),
        ),
        value: Some(proto::SyncActionValue {
            timestamp: Some(123),
            ..toggle(Some(2))
        }),
        padding: Some(vec![]),
        version: Some(1),
    };
    let bytes = data.encode_to_vec();
    // SyncActionValue field 97 (length-delimited key 0x8a 0x06) holding mode 2.
    assert!(
        bytes
            .windows(5)
            .any(|w| w == [0x8a, 0x06, 0x02, 0x08, 0x02])
    );
    let decoded = proto::SyncActionData::decode(bytes.as_slice()).unwrap();
    assert_eq!(decoded, data);
    // Upstream's "keeps a negative version".
    let negative = proto::SyncActionData {
        version: Some(-1),
        ..toggle_data(1)
    };
    assert_eq!(
        proto::SyncActionData::decode(negative.encode_to_vec().as_slice())
            .unwrap()
            .version,
        Some(-1)
    );
}
fn toggle_data(mode: i32) -> proto::SyncActionData {
    proto::SyncActionData {
        value: Some(toggle(Some(mode))),
        ..Default::default()
    }
}

#[tokio::test]
async fn the_toggle_survives_an_encrypted_patch_and_is_a_chat_update() {
    for (on, mode) in [(true, 1), (false, 2)] {
        let patch = chat_modification_patch(ChatModification::GroupHistoryToggle(on), GROUP, 5_000)
            .unwrap();
        assert_eq!(
            patch
                .sync_action
                .group_history_toggle_action
                .as_ref()
                .unwrap()
                .group_history_toggle_mode,
            Some(mode)
        );
        let provider = KeyProvider::new(|_| async {
            Ok(Some(proto::message::AppStateSyncKeyData {
                key_data: Some(vec![7; 32]),
                ..Default::default()
            }))
        });
        let mut encoded = encode_patch(&patch, "Zml4dHVyZS1rZXk=", &new_lthash_state(), &provider)
            .await
            .unwrap();
        // The server numbers the patches it hands out.
        encoded.patch.version = Some(proto::SyncdVersion { version: Some(1) });
        let mut mutations = vec![];
        decode_patch(
            &encoded.patch,
            "regular_low",
            &new_lthash_state(),
            &provider,
            &mut |m| {
                mutations.push(m);
                Ok(())
            },
            true,
        )
        .await
        .unwrap();
        assert_eq!(mutations.len(), 1);
        assert_eq!(mutations[0].index, json!(["group_history_toggle", GROUP]));
        let updates = chat(&process(&mutations[0], false));
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].id, GROUP);
        assert_eq!(updates[0].group_history_toggle, Some(on));
        assert_eq!(updates[0].conditional, None);
        use baileys_rs::proto_json::JsonField;
        assert_eq!(
            updates[0].to_value(),
            json!({"id": GROUP, "groupHistoryToggle": on})
        );
        // The JSON reads back (the event buffer and own events go through it).
        assert_eq!(
            ChatUpdate::from_value(&updates[0].to_value()).unwrap(),
            updates[0]
        );
    }
}

#[test]
fn the_toggle_waits_for_the_chat_during_the_initial_sync() {
    let updates = chat(&process(
        &mutation(toggle(Some(1)), json!(["group_history_toggle", GROUP])),
        true,
    ));
    assert_eq!(updates.len(), 1);
    assert_eq!(
        updates[0].conditional.as_ref().map(|c| c.id.as_str()),
        Some(GROUP)
    );
    assert_eq!(updates[0].conditional.as_ref().unwrap().message_range, None);
}

#[test]
fn a_toggle_without_an_on_or_off_mode_or_group_is_ignored() {
    for value in [
        proto::SyncActionValue::default(),
        toggle(None),
        toggle(Some(0)),
        toggle(Some(3)),
    ] {
        assert!(
            process(
                &mutation(value, json!(["group_history_toggle", GROUP])),
                false
            )
            .is_empty()
        );
    }
    // Only on a group.
    for id in [json!("1@s.whatsapp.net"), json!("2@lid"), Value::Null] {
        assert!(
            process(
                &mutation(toggle(Some(1)), json!(["group_history_toggle", id])),
                false
            )
            .is_empty()
        );
    }
    // The action alone, at another index, is not the toggle.
    assert!(process(&mutation(toggle(Some(1)), json!(["pin_v1", GROUP])), false).is_empty());
}

// ---- Share mode writes (8146c17d).

#[test]
fn group_create_names_the_share_mode_only_when_asked() {
    let participants = vec!["2@s.whatsapp.net".to_owned()];
    let with = groups::request::create_with(
        "G",
        &participants,
        "KEY",
        &CreateOptions {
            member_share_group_history_mode: Some(MemberShareHistoryMode::AllMemberShare),
        },
    );
    let create = with.child("create").unwrap();
    assert_eq!(create.attrs["subject"], "G");
    assert_eq!(create.attrs["key"], "KEY");
    let children = create.all_children();
    assert_eq!(children[0].tag, "participant");
    assert_eq!(children[0].attrs["jid"], "2@s.whatsapp.net");
    assert_eq!(children[1].tag, "member_share_group_history_mode");
    assert_eq!(
        children[1].content,
        Some(NodeContent::Text("all_member_share".into()))
    );
    assert_eq!(children.len(), 2);
    let admin = groups::request::create_with(
        "G",
        &participants,
        "KEY",
        &CreateOptions {
            member_share_group_history_mode: Some(MemberShareHistoryMode::AdminShare),
        },
    );
    assert_eq!(
        admin.child("create").unwrap().all_children()[1].content,
        Some(NodeContent::Text("admin_share".into()))
    );
    // Without the option the node is the one sent before.
    let plain = groups::request::create("G", &participants, "KEY");
    assert_eq!(
        plain,
        groups::request::create_with("G", &participants, "KEY", &Default::default())
    );
    assert!(
        plain
            .child("create")
            .unwrap()
            .child("member_share_group_history_mode")
            .is_none()
    );
    // It reads back as group metadata exposes it.
    assert_eq!(
        MemberShareHistoryMode::AllMemberShare.as_str(),
        "all_member_share"
    );
}

#[test]
fn the_share_mode_is_wa_webs_group_property_mutation() {
    assert_eq!(groups::GROUP_UPDATE_PROPERTY_QUERY_ID, "9418211574894172");
    assert_eq!(
        groups::GROUP_UPDATE_PROPERTY_PATH,
        "xwa2_group_update_property"
    );
    assert_eq!(
        groups::member_share_history_mode_variables(GROUP, MemberShareHistoryMode::AllMemberShare),
        json!({"group_id": GROUP, "update": {"member_share_group_history_mode": "ALL_MEMBER_SHARE"}})
    );
    assert_eq!(
        groups::member_share_history_mode_variables(GROUP, MemberShareHistoryMode::AdminShare)["update"],
        json!({"member_share_group_history_mode": "ADMIN_SHARE"})
    );
    // Upstream's `mode === 'all_member_share' ? ... : 'ADMIN_SHARE'`.
    assert_eq!(
        MemberShareHistoryMode::from_upstream("all_member_share"),
        MemberShareHistoryMode::AllMemberShare
    );
    for other in ["admin_share", "all_member_share_toggle_on", ""] {
        assert_eq!(
            MemberShareHistoryMode::from_upstream(other),
            MemberShareHistoryMode::AdminShare
        );
    }
}

#[test]
fn a_state_other_than_active_is_a_405() {
    for ok in [
        json!({"id": GROUP, "state": "ACTIVE"}),
        json!({"id": GROUP}),
        json!({"id": GROUP, "state": ""}),
        json!({"id": GROUP, "state": null}),
        Value::Null,
    ] {
        groups::check_property_update(&ok).unwrap();
    }
    let error =
        groups::check_property_update(&json!({"id": GROUP, "state": "SUSPENDED"})).unwrap_err();
    assert_eq!(error.status_code(), 405);
    assert_eq!(
        error.to_string(),
        "group property update failed, group is in SUSPENDED state"
    );
    match error {
        groups::Error::NotActive { state, data } => {
            assert_eq!(state, "SUSPENDED");
            assert_eq!(data, json!({"id": GROUP, "state": "SUSPENDED"}));
        }
        other => panic!("{other:?}"),
    }
}
