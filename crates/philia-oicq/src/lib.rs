//! Full OICQ / ICQQ compatibility layer for `TRSSo/philia-rs`.

pub mod client;
pub mod common;
pub mod contact;
pub mod converter;
pub mod elements;
pub mod event;
pub mod face;
pub mod message;

pub use client::{OicqClient, OicqConfig, OicqStats};
pub use common::timestamp;
pub use contact::{
  Friend, FriendInfo, Gfs, GfsDf, GfsEntry, Group, GroupInfo, Member, MemberInfo, OnlineStatus,
  safe_mute_left,
};
pub use converter::{
  ConvertedToOicq, ConvertedToPhilia, oicq_to_philia, oicq_to_philia_detailed, philia_to_oicq,
  philia_to_oicq_detailed,
};
pub use elements::{
  ButtonAction, ButtonContent, ButtonPermission, ButtonRenderData, ButtonRow, FileSource,
  Forwardable, MarkdownConfig, OicqButton, OicqElement, segment,
};
pub use event::{
  FriendFileEvent, FriendPokeEvent, FriendRecallEvent, FriendRequestEvent, GroupAdminEvent,
  GroupEssenceEvent, GroupFileEvent, GroupInfoChangeEvent, GroupMemberDecreaseEvent,
  GroupMemberIncreaseEvent, GroupMemberInfoChangeEvent, GroupMuteEvent, GroupPokeEvent,
  GroupRecallEvent, GroupRequestEvent, MessageReactionEvent, OicqEvent, OicqEventEmitter,
  SystemEvent, event_keys, from_philia_event,
};
pub use face::{FACE_MAP, FaceMeta, POKE_MAP, face_meta, face_name, poke_name};
pub use message::{GroupMessage, MessageRet, OicqMessage, PrivateMessage, SenderInfo};
