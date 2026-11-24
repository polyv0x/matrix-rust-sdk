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

//! Joined subspaces derived only from parent-advertised child state.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

use eyeball::{Observable, Subscriber};
use ruma::OwnedRoomId;

use super::{SpaceRoom, room::SpaceRoomChildState};

/// The local, ordered direct children of each joined space, restricted to
/// spaces the user currently belongs to. A shared child appears under each
/// advertising parent, with that parent's order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JoinedSubspaces {
    /// Advertised joined subspaces in Matrix child order, keyed by parent.
    pub children: BTreeMap<OwnedRoomId, Vec<OwnedRoomId>>,

    /// Parents whose child state is incomplete or could not be read. Known
    /// links remain usable until a replacement event or complete state arrives.
    pub provisional_parents: BTreeSet<OwnedRoomId>,
}

#[derive(Default)]
pub(super) struct ChildStateRead {
    pub(super) complete: bool,
    pub(super) entries: HashMap<OwnedRoomId, Option<SpaceRoomChildState>>,
}

#[derive(Default)]
pub(super) struct JoinedSubspaceIndex {
    advertised: HashMap<OwnedRoomId, HashMap<OwnedRoomId, SpaceRoomChildState>>,
    snapshot: Observable<Arc<JoinedSubspaces>>,
}

impl JoinedSubspaceIndex {
    pub(super) fn subscribe(&self) -> Subscriber<Arc<JoinedSubspaces>> {
        Observable::subscribe(&self.snapshot)
    }

    pub(super) fn update(&mut self, parents: HashMap<OwnedRoomId, ChildStateRead>) {
        // The keys come from joined_space_rooms(), independently of whether
        // individual child-state reads succeeded.
        let joined: BTreeSet<_> = parents.keys().cloned().collect();
        self.advertised.retain(|id, _| joined.contains(id));
        let mut next = JoinedSubspaces::default();
        for (parent, read) in parents {
            let links = self.advertised.entry(parent.clone()).or_default();
            if read.complete {
                links.clear();
            } else {
                next.provisional_parents.insert(parent.clone());
            }
            for (child, state) in read.entries {
                match state {
                    Some(state) => {
                        links.insert(child, state);
                    }
                    None => {
                        links.remove(&child);
                    }
                }
            }

            let mut children: Vec<_> = links
                .iter()
                .filter(|(child, _)| **child != parent && joined.contains(*child))
                .collect();
            children.sort_unstable_by(|(a, a_state), (b, b_state)| {
                SpaceRoom::compare_rooms((a, Some(a_state)), (b, Some(b_state)))
            });
            next.children.insert(parent, children.into_iter().map(|(id, _)| id.clone()).collect());
        }

        Observable::set_if_not_eq(&mut self.snapshot, Arc::new(next));
    }
}

#[cfg(test)]
mod tests {
    use matrix_sdk::test_utils::mocks::MatrixMockServer;
    use matrix_sdk_test::{
        JoinedRoomBuilder, LeftRoomBuilder, async_test, event_factory::EventFactory,
    };
    use ruma::{
        MilliSecondsSinceUnixEpoch, RoomId, RoomVersionId,
        events::{AnySyncStateEvent, space::parent::SpaceParentEventContent},
        owned_server_name, room_id,
        serde::Raw,
        uint,
    };
    use serde_json::{Value, json};
    use stream_assert::assert_pending;

    use super::*;
    use crate::spaces::SpaceService;

    fn child_event(child: &RoomId, content: Value, time: u64) -> Raw<AnySyncStateEvent> {
        // Ruma deliberately rejects {} and malformed via as original child
        // content. Keep the raw envelope to exercise the actual state store.
        let event = json!({
            "type": "m.space.child", "state_key": child, "sender": "@alice:localhost",
            "content": content, "origin_server_ts": time, "event_id": format!("$child{time}{child}")
        });
        Raw::from_json(serde_json::value::to_raw_value(&event).unwrap())
    }

    #[async_test]
    async fn test_advertised_children_follow_each_parent_order_and_live_membership() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let user = client.user_id().unwrap();
        let events = EventFactory::new().sender(user);
        let p = room_id!("!p:localhost");
        let q = room_id!("!q:localhost");
        let a = room_id!("!a:localhost");
        let b = room_id!("!b:localhost");
        let c = room_id!("!c:localhost");
        let d = room_id!("!d:localhost");
        let reverse = room_id!("!reverse:localhost");
        let ordinary = room_id!("!ordinary:localhost");
        let space = |id: &RoomId| {
            JoinedRoomBuilder::new(id)
                .add_state_event(events.create(user, RoomVersionId::V11).with_space_type())
        };
        let via = json!({"via":["localhost"]});
        let ordered = json!({"via":["localhost"], "order":"first"});

        for id in [a, b, c, d] {
            server.sync_room(&client, space(id)).await;
        }
        server
            .sync_room(
                &client,
                space(reverse).add_state_event(
                    events
                        .event(SpaceParentEventContent::new(vec![owned_server_name!("localhost")]))
                        .state_key(p.as_str()),
                ),
            )
            .await;
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(ordinary)
                    .add_state_event(events.create(user, RoomVersionId::V11)),
            )
            .await;
        server
            .sync_room(
                &client,
                space(p)
                    .add_state_event(child_event(a, ordered.clone(), 20))
                    .add_state_event(child_event(b, ordered.clone(), 10))
                    .add_state_event(child_event(c, via.clone(), 30))
                    .add_state_event(child_event(d, json!({"via":["localhost"],"order":99}), 30))
                    .add_state_event(child_event(p, via.clone(), 40))
                    .add_state_event(child_event(ordinary, via.clone(), 40)),
            )
            .await;
        server
            .sync_room(
                &client,
                space(q)
                    .add_state_event(child_event(a, ordered.clone(), 10))
                    .add_state_event(child_event(b, via.clone(), 20)),
            )
            .await;

        let service = SpaceService::new(client.clone()).await;
        let mut updates = service.subscribe_to_joined_subspaces().await;
        assert_eq!(service.joined_parent_ids_of_child(reverse).await, [p]);
        let initial = updates.next_now();
        assert_eq!(initial.children[p], [b, a, c, d]);
        assert_eq!(initial.children[q], [a, b]);
        assert!(initial.provisional_parents.is_empty());
        assert_pending!(updates);

        // The room set stays fixed while the first parent's order changes.
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(p).add_state_event(child_event(
                    a,
                    json!({"via":["localhost"],"order":"a"}),
                    50,
                )),
            )
            .await;
        let next = updates.next().await.unwrap();
        assert_eq!(next.children[p], [a, b, c, d]);
        assert_eq!(next.children[q], [a, b]);

        let mut redaction = serde_json::to_value(child_event(d, json!({}), 63)).unwrap();
        redaction["unsigned"] = json!({"redacted_because": {
            "type":"m.room.redaction","content":{},"sender":"@alice:localhost","event_id":"$redact","origin_server_ts":64
        }});
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(p)
                    .add_state_event(child_event(a, json!({}), 60))
                    .add_state_event(child_event(b, json!({"via":[]}), 61))
                    .add_state_event(child_event(c, json!({"via":42}), 62))
                    .add_state_event(Raw::<AnySyncStateEvent>::from_json(
                        serde_json::value::to_raw_value(&redaction).unwrap(),
                    )),
            )
            .await;
        let next = updates.next().await.unwrap();
        assert!(next.children[p].is_empty());
        assert_eq!(next.children[q], [a, b]);

        server.sync_room(&client, LeftRoomBuilder::new(a)).await;
        assert_eq!(updates.next().await.unwrap().children[q], [b]);
        server.sync_room(&client, space(a)).await;
        assert_eq!(updates.next().await.unwrap().children[q], [a, b]);

        // Eager legacy reads and an unrelated refresh do not emit duplicate snapshots.
        service.space_filters().await;
        assert_pending!(updates);
    }

    #[test]
    fn partial_and_failed_reads_retain_only_current_joined_links_and_apply_tombstones() {
        let parent = room_id!("!p:here");
        let a = room_id!("!a:here");
        let b = room_id!("!b:here");
        let state = SpaceRoomChildState {
            order: None,
            origin_server_ts: MilliSecondsSinceUnixEpoch(uint!(1)),
        };
        let read =
            |complete, entries: Vec<(&RoomId, Option<SpaceRoomChildState>)>| ChildStateRead {
                complete,
                entries: entries.into_iter().map(|(id, state)| (id.to_owned(), state)).collect(),
            };
        let update = |index: &mut JoinedSubspaceIndex, children: &[&RoomId], parent_read| {
            let mut rooms: HashMap<_, _> =
                children.iter().map(|id| ((*id).to_owned(), read(true, vec![]))).collect();
            rooms.insert(parent.to_owned(), parent_read);
            index.update(rooms);
        };

        let mut index = JoinedSubspaceIndex::default();
        let mut updates = index.subscribe();
        update(&mut index, &[a, b], read(true, vec![(a, Some(state.clone())), (b, Some(state))]));
        assert_eq!(updates.next_now().children[parent], [a, b]);

        update(&mut index, &[a], ChildStateRead::default());
        let partial = updates.next_now();
        assert_eq!(partial.children[parent], [a]);
        assert_eq!(partial.provisional_parents, BTreeSet::from([parent.to_owned()]));
        update(&mut index, &[a, b], read(false, vec![(a, None)]));
        assert_eq!(updates.next_now().children[parent], [b]);

        update(&mut index, &[a, b], read(true, vec![]));
        let complete = updates.next_now();
        assert!(complete.children[parent].is_empty());
        assert!(complete.provisional_parents.is_empty());
    }
}
