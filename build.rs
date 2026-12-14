use std::{env, fs, path::PathBuf};
#[path = "build/proto_json.rs"]
mod proto_json;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/WAProto.proto");
    println!("cargo:rerun-if-changed=proto/tokens.json");
    let mut config = prost_build::Config::new();
    config.boxed(".proto.EmbeddedContent.content.embeddedMessage");
    config.boxed(".proto.EmbeddedContent.content.embeddedMusic");
    config.boxed(".proto.InteractiveAnnotation.action.sticker");
    // 2 kB that every Message would carry inline, set only on messages with bots.
    config.boxed(".proto.MessageContextInfo.botMetadata");
    // The message fields of the 2026-12 schema. Inline, they would grow Message and
    // WebMessageInfo by more than a quarter, and deep async stacks with them.
    for field in [
        ".proto.Message.newsletterAdminProfileMessage",
        ".proto.Message.spoilerMessage",
        ".proto.Message.conditionalRevealMessage",
        ".proto.Message.pollAddOptionMessage",
        ".proto.Message.eventInviteMessage",
        ".proto.Message.groupRootKeyShare",
        ".proto.Message.paymentReminderMessage",
        ".proto.Message.splitPaymentMessage",
        ".proto.Message.newsletterAdminProfileStatusMessage",
        ".proto.Message.rootSecretDistributeMessage",
        ".proto.Message.splitPaymentUpdateMessage",
        ".proto.Message.musicMessage",
        ".proto.Message.statusLinkPreviewMetadata",
        ".proto.Message.botPlatformRegistrationSuccessMessage",
        ".proto.Message.newsletterScheduledMessage",
        ".proto.Message.acp2SettingMessage",
        ".proto.Message.audioStickerMessage",
        ".proto.Message.instantImageMessage",
        ".proto.Message.requestLocationMessage",
        ".proto.Message.botGroupParticipantMessage",
        ".proto.Message.requestLocationUpdateMessage",
        ".proto.Message.vpcRequestMessage",
        ".proto.Message.instantVideoMessage",
        ".proto.Message.paymentDetailsMessage",
        ".proto.Message.audioStickerPackMessage",
        ".proto.ContextInfo.mediaDomainInfo",
        ".proto.ContextInfo.partiallySelectedContent",
        ".proto.ContextInfo.businessInteractionPills",
        ".proto.ContextInfo.instagramThreadLink",
        ".proto.ContextInfo.aiProvenance",
        ".proto.MessageContextInfo.accountEncryptionAttestation",
        ".proto.MessageContextInfo.acp2Setting",
        ".proto.MessageContextInfo.chatModeFutureProof",
        ".proto.BotMetadata.botDocumentMessageMetadata",
        ".proto.BotMetadata.botGroupMetadata",
        ".proto.BotMetadata.botRenderingConfigMetadata",
        ".proto.BotMetadata.botInfrastructureDiagnostics",
        ".proto.BotMetadata.aiMediaCollectionMetadata",
        ".proto.BotMetadata.commandMetadata",
        ".proto.BotMetadata.resolvedToolCallMetadata",
        ".proto.BotMetadata.subscriptionUpsellMetadata",
        ".proto.BotMetadata.pttPromptMetadata",
        ".proto.BotMetadata.botHistoryShareMetadata",
        ".proto.BotMetadata.interjectionMetadata",
        ".proto.SyncActionValue.settingsSyncAction",
        ".proto.SyncActionValue.outContactAction",
        ".proto.SyncActionValue.nctSaltSyncAction",
        ".proto.SyncActionValue.businessBroadcastCampaignAction",
        ".proto.SyncActionValue.businessBroadcastInsightsAction",
        ".proto.SyncActionValue.customerDataAction",
        ".proto.SyncActionValue.subscriptionsSyncV2Action",
        ".proto.SyncActionValue.threadPinAction",
        ".proto.SyncActionValue.autoOrganizeBusinessChatSetting",
        ".proto.SyncActionValue.bizAiSettingsNudgeAction",
        ".proto.SyncActionValue.coexV2VersionAction",
        ".proto.SyncActionValue.wasaRootSecretAction",
        ".proto.SyncActionValue.bubbleLockMessageAction",
        ".proto.SyncActionValue.labelSublistAction",
        ".proto.SyncActionValue.deviceCapabilitiesV2",
        ".proto.SyncActionValue.ctwaMessageReceivedAction",
        ".proto.SyncActionValue.sharedDeviceAllowlistAction",
        ".proto.SyncActionValue.contactManagerMetadataAction",
        ".proto.SyncActionValue.businessFolderActivationAction",
        ".proto.SyncActionValue.groupHistoryToggleAction",
        ".proto.SyncActionValue.bbProPendingCustomerBaseAction",
        ".proto.SyncActionValue.communityNestingStateAction",
        ".proto.SyncActionValue.sharedDeviceSecretAction",
        ".proto.SyncActionValue.hatchCvmSecretAction",
        ".proto.SyncActionValue.businessFolderChatPreferenceAction",
        ".proto.WebMessageInfo.scheduledMessageMetadata",
        ".proto.WebMessageInfo.eventInviteAdditionalMetadata",
    ] {
        config.boxed(field);
    }
    for message in [
        ".proto.ADVSignedDeviceIdentity",
        ".proto.MessageKey",
        ".proto.Message.AppStateSyncKeyData",
        ".proto.Message.AppStateSyncKeyFingerprint",
    ] {
        config.type_attribute(
            message,
            "#[derive(serde::Serialize, serde::Deserialize)] #[serde(rename_all = \"camelCase\", default)]",
        );
    }
    for field in [
        "details",
        "accountSignatureKey",
        "accountSignature",
        "deviceSignature",
    ] {
        config.field_attribute(
            format!(".proto.ADVSignedDeviceIdentity.{field}"),
            "#[serde(default, with = \"crate::serialization::optional_bytes\")]",
        );
    }
    config.field_attribute(
        ".proto.Message.AppStateSyncKeyData.keyData",
        "#[serde(default, with = \"crate::serialization::optional_bytes\")]",
    );
    config.field_attribute(
        ".proto.Message.AppStateSyncKeyData.timestamp",
        "#[serde(default, with = \"crate::serialization::optional_i64\")]",
    );
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    // protobufjs accepts nonzero-first enums; protoc requires a zero value in proto3.
    // Keep the vendored source unchanged and add only synthetic zero variants for codegen.
    let out_dir = PathBuf::from(env::var("OUT_DIR")?);
    let schema = fs::read_to_string("proto/WAProto.proto")?;
    let mut normalized = String::new();
    let mut enum_name = None;
    for line in schema.lines() {
        let trimmed = line.trim();
        if let Some(name) = trimmed.strip_prefix("enum ") {
            enum_name = Some(
                name.split_whitespace()
                    .next()
                    .ok_or("invalid enum")?
                    .to_owned(),
            );
        } else if let Some(name) = enum_name.take() {
            let number = trimmed
                .split_once('=')
                .ok_or("invalid enum value")?
                .1
                .trim();
            if !number.starts_with("0;") {
                normalized.push_str(&format!("        {name}_UNSPECIFIED = 0;\n"));
            }
        }
        normalized.push_str(line);
        normalized.push('\n');
    }
    let normalized_path = out_dir.join("WAProto.proto");
    fs::write(&normalized_path, normalized)?;
    let descriptors = config.load_fds(&[normalized_path], &[&out_dir])?;
    fs::write(
        out_dir.join("proto_json.rs"),
        proto_json::generate(&descriptors),
    )?;
    fs::write(
        out_dir.join("proto_json_schema.json"),
        serde_json::to_vec_pretty(&proto_json::schema(&descriptors))?,
    )?;
    config.compile_fds(descriptors)?;
    let tokens: serde_json::Value = serde_json::from_slice(&fs::read("proto/tokens.json")?)?;
    let mut output = String::from("// Generated from upstream Baileys token tables.\n");
    for (key, name) in [("single", "SINGLE"), ("double", "DOUBLE")] {
        if key == "single" {
            output.push_str(&format!("pub const {name}: &[&str] = &[\n"));
            for token in tokens[key].as_array().ok_or("invalid tokens")? {
                output.push_str(&format!("{:?},\n", token.as_str().ok_or("invalid token")?));
            }
        } else {
            output.push_str(&format!("pub const {name}: &[&[&str]] = &[\n"));
            for dictionary in tokens[key].as_array().ok_or("invalid dictionaries")? {
                output.push_str("&[\n");
                for token in dictionary.as_array().ok_or("invalid dictionary")? {
                    output.push_str(&format!("{:?},\n", token.as_str().ok_or("invalid token")?));
                }
                output.push_str("],\n");
            }
        }
        output.push_str("];\n");
    }
    fs::write(
        PathBuf::from(env::var("OUT_DIR")?).join("tokens.rs"),
        output,
    )?;
    Ok(())
}
