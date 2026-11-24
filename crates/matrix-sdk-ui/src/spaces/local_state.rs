// Copyright 2025 The Matrix.org Foundation C.I.C.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for that specific language governing permissions and
// limitations under the License.

//! Classify local sync changes before reading a joined space's stored links.

use std::collections::HashMap;

use matrix_sdk::{
    Room, RoomHero,
    deserialized_responses::{RawSyncOrStrippedState, SyncOrStrippedState},
    sync::{JoinedRoomUpdate, State},
};
use ruma::{
    OwnedRoomId,
    events::{
        SyncStateEvent,
        space::{child::SpaceChildEventContent, parent::SpaceParentEventContent},
    },
    serde::Raw,
};
use tracing::{error, trace};

use super::{joined_children::ChildStateRead, room::SpaceRoomChildState};

#[derive(Default)]
pub(super) struct SpaceLinks {
    pub(super) parents: Vec<OwnedRoomId>,
    // Stripped children are graph edges without ordering metadata.
    pub(super) children: HashMap<OwnedRoomId, Option<SpaceRoomChildState>>,
    fully_synced: bool,
    members: u64,
    direct: bool,
    heroes: Vec<RoomHero>,
}

#[derive(Clone, Copy, Default)]
pub(super) struct SpaceChanges {
    pub(super) parents: bool,
    pub(super) children: bool,
    pub(super) presentation: bool,
}

impl SpaceChanges {
    pub(super) fn all() -> Self {
        Self { parents: true, children: true, presentation: true }
    }

    pub(super) fn from_update(
        room: &Room,
        links: &mut SpaceLinks,
        update: &JoinedRoomUpdate,
    ) -> Self {
        let mut changes = Self {
            children: links.fully_synced != room.is_state_fully_synced(),
            presentation: links.update_metadata(room)
                || update.account_data.iter().any(|raw| {
                    matches!(
                        raw.get_field::<ruma::events::RoomAccountDataEventType>("type"),
                        Ok(Some(ruma::events::RoomAccountDataEventType::SpaceOrder))
                    )
                })
                || !update.ambiguity_changes.is_empty()
                || update.avatar_changes.as_ref().is_some_and(|changes| !changes.is_empty()),
            ..Self::default()
        };
        let (State::Before(state) | State::After(state)) = &update.state;
        for event in state {
            changes.observe(event);
        }
        // Timeline state can be the only evidence of a link edit. Reads below
        // use the SDK's resolved store, including when state_after was supplied.
        for event in &update.timeline.events {
            changes.observe(event.raw());
        }
        changes
    }

    fn observe<T>(&mut self, event: &Raw<T>) {
        match event.get_field::<String>("type").ok().flatten().as_deref() {
            Some("m.space.child") => self.children = true,
            Some("m.space.parent") => self.parents = true,
            Some("m.room.redaction") => {
                *self = Self::all();
            }
            Some(
                "m.room.create"
                | "m.room.member"
                | "m.room.name"
                | "m.room.topic"
                | "m.room.avatar"
                | "m.room.canonical_alias"
                | "m.room.join_rules"
                | "m.room.history_visibility"
                | "m.room.guest_access",
            ) => self.presentation = true,
            _ => {}
        }
        self.presentation |= self.parents || self.children;
    }
}

impl SpaceLinks {
    pub(super) fn update_metadata(&mut self, room: &Room) -> bool {
        let members = room.joined_members_count();
        let direct = room.direct_targets_length() != 0;
        let info = room.clone_info();
        let changed =
            self.members != members || self.direct != direct || self.heroes != info.heroes();
        self.members = members;
        self.direct = direct;
        if self.heroes != info.heroes() {
            self.heroes = info.heroes().to_vec();
        }
        changed
    }

    pub(super) async fn read_parents(&mut self, room: &Room) {
        match room.get_state_events_static::<SpaceParentEventContent>().await {
            Ok(parents) => {
                self.parents = parents
                    .into_iter()
                    .filter_map(|raw| match raw.deserialize() {
                        Ok(SyncOrStrippedState::Sync(SyncStateEvent::Original(e))) => {
                            Some(e.state_key)
                        }
                        Ok(SyncOrStrippedState::Stripped(e)) => Some(e.state_key),
                        _ => None,
                    })
                    .collect()
            }
            Err(err) => {
                error!(room_id = ?room.room_id(), "Could not get m.space.parent events: {err}")
            }
        }
    }

    pub(super) async fn read_children(&mut self, room: &Room) -> ChildStateRead {
        let mut read = ChildStateRead::default();
        self.fully_synced = room.is_state_fully_synced();
        let children = match room.get_state_events_static::<SpaceChildEventContent>().await {
            Ok(children) => children,
            Err(err) => {
                error!(room_id = ?room.room_id(), "Could not get m.space.child events: {err}");
                return read;
            }
        };
        read.complete = self.fully_synced;
        let mut edges = HashMap::new();
        for raw in children {
            match raw.deserialize() {
                Ok(SyncOrStrippedState::Sync(SyncStateEvent::Original(e))) => {
                    let state = SpaceRoomChildState {
                        order: e.content.order,
                        origin_server_ts: e.origin_server_ts,
                    };
                    read.entries.insert(
                        e.state_key.clone(),
                        (!e.content.via.is_empty()).then(|| state.clone()),
                    );
                    edges.insert(e.state_key, Some(state));
                }
                Ok(SyncOrStrippedState::Sync(SyncStateEvent::Redacted(e))) => {
                    read.entries.insert(e.state_key, None);
                }
                Ok(SyncOrStrippedState::Stripped(e)) => {
                    read.complete = false;
                    edges.insert(e.state_key, None);
                }
                Err(err) => {
                    if let RawSyncOrStrippedState::Sync(event) = raw
                        && let Ok(Some(key)) = event.get_field("state_key")
                    {
                        read.entries.insert(key, None);
                    }
                    trace!(room_id = ?room.room_id(), "Could not deserialize m.space.child: {err}");
                }
            }
        }
        self.children = edges;
        read
    }
}
