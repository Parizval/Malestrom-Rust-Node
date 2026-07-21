use anyhow::{bail, Result};
use maelstrom_rust_node::{Body, Message, MultiThreadNode, Node};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use std::{
    collections::{HashMap, HashSet},
    io::StdoutLock,
    panic,
};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "type")]
#[serde(rename_all = "snake_case")]
pub enum MultiNodeBroadcastPayload {
    Init {
        node_id: String,
        node_ids: Vec<String>,
    },
    InitOk,
    Broadcast {
        message: usize,
    },
    BroadcastOk,
    Read,
    ReadOk {
        messages: HashSet<usize>,
    },
    Topology {
        topology: HashMap<String, Vec<String>>,
    },
    InternalMessage {
        data: HashSet<usize>,
    },
    InternalMessageOk {
        data: HashSet<usize>,
    },
    TopologyOk,
}
#[derive(Debug, Default)]
struct MultiNodeBroadcast {
    id: usize,
    node_id: String,
    neighbours: HashSet<String>,
    storage: HashSet<usize>,
    known: HashMap<String, HashSet<usize>>,
    msg_communicated: HashMap<usize, HashSet<usize>>,
    topology: Vec<String>,
}

impl Node<MultiNodeBroadcastPayload> for MultiNodeBroadcast {
    fn step(
        &mut self,
        input: Message<MultiNodeBroadcastPayload>,
        output: &mut StdoutLock,
    ) -> anyhow::Result<()> {
        let mut reply = input.into_reply(Some(self.id));

        match reply.body.payload {
            MultiNodeBroadcastPayload::Init { node_id, node_ids } => {
                self.node_id = node_id;
                node_ids
                    .into_iter()
                    .filter(|n| *n != self.node_id)
                    .for_each(|node| {
                        self.known.insert(node.to_string(), HashSet::new());
                    });
                self.neighbours = self.known.keys().cloned().collect::<HashSet<String>>();
                reply.body.payload = MultiNodeBroadcastPayload::InitOk;
                <MultiNodeBroadcast as Node<MultiNodeBroadcastPayload>>::send_message(
                    reply, output,
                )?;
                self.id += 1;
            }
            MultiNodeBroadcastPayload::InitOk => bail!("Should not receive InitOk as input"),

            MultiNodeBroadcastPayload::Broadcast { message } => {
                reply.body.payload = MultiNodeBroadcastPayload::BroadcastOk;

                let propagation = self.storage.insert(message);

                <MultiNodeBroadcast as Node<MultiNodeBroadcastPayload>>::send_message(
                    reply, output,
                )?;
                self.id += 1;

                if propagation {
                    for neighbour_node in self.neighbours.clone() {
                        let know_node_data = self
                            .known
                            .get(&neighbour_node)
                            .unwrap_or_else(|| panic!("Failed to get the known data map."));
                        let data = self
                            .storage
                            .difference(know_node_data)
                            .copied()
                            .collect::<HashSet<usize>>();

                        if !data.is_empty() {
                            self.msg_communicated.insert(self.id, data.clone());

                            let internal_message = Message {
                                src: self.node_id.clone(),
                                dst: neighbour_node,
                                body: Body {
                                    id: Some(self.id),
                                    in_reply_to: None,
                                    payload: MultiNodeBroadcastPayload::InternalMessage { data },
                                },
                            };

                            <MultiNodeBroadcast as Node<MultiNodeBroadcastPayload>>::send_message(
                                internal_message.clone(),
                                output,
                            )?;

                            self.id += 1;
                        }
                    }
                }
            }

            MultiNodeBroadcastPayload::Read => {
                reply.body.payload = MultiNodeBroadcastPayload::ReadOk {
                    messages: self.storage.clone(),
                };

                <MultiNodeBroadcast as Node<MultiNodeBroadcastPayload>>::send_message(
                    reply, output,
                )?;
                self.id += 1;
            }
            MultiNodeBroadcastPayload::Topology { mut topology } => {
                self.topology = topology
                    .remove(&self.node_id)
                    .unwrap_or_else(|| panic!("No Topology give for node {}", self.node_id));

                reply.body.payload = MultiNodeBroadcastPayload::TopologyOk;
                <MultiNodeBroadcast as Node<MultiNodeBroadcastPayload>>::send_message(
                    reply, output,
                )?;
                self.id += 1;
            }
            MultiNodeBroadcastPayload::InternalMessage { data } => {
                for value in data {
                    self.storage.insert(value);
                }

                reply.body.payload = MultiNodeBroadcastPayload::InternalMessageOk {
                    data: HashSet::new(),
                };
                <MultiNodeBroadcast as Node<MultiNodeBroadcastPayload>>::send_message(
                    reply, output,
                )?;
                self.id += 1;
            }
            MultiNodeBroadcastPayload::InternalMessageOk { .. } => {
                let in_reply_to = reply.body.in_reply_to.unwrap_or_else(|| panic!(""));

                if let Some(data) = self.msg_communicated.remove(&in_reply_to) {
                    let src_node = reply.src;
                    self.known.entry(src_node).or_default().extend(data);
                }
            }
            MultiNodeBroadcastPayload::BroadcastOk
            | MultiNodeBroadcastPayload::ReadOk { .. }
            | MultiNodeBroadcastPayload::TopologyOk => {}
        }

        Ok(())
    }
}

impl MultiThreadNode<MultiNodeBroadcastPayload> for MultiNodeBroadcast {
    fn step(
        &mut self,
        input: Message<MultiNodeBroadcastPayload>,
    ) -> Option<Message<MultiNodeBroadcastPayload>> {
        let mut reply = input.into_reply(Some(self.id));

        match reply.body.payload {
            MultiNodeBroadcastPayload::Init { node_id, node_ids } => {
                self.node_id = node_id;
                node_ids
                    .into_iter()
                    .filter(|n| *n != self.node_id)
                    .for_each(|node| {
                        self.known.insert(node.to_string(), HashSet::new());
                    });
                self.neighbours = self.known.keys().cloned().collect::<HashSet<String>>();
                reply.body.payload = MultiNodeBroadcastPayload::InitOk;
                self.id += 1;
                Some(reply)
            }
            MultiNodeBroadcastPayload::InitOk => None,

            MultiNodeBroadcastPayload::Broadcast { message } => {
                reply.body.payload = MultiNodeBroadcastPayload::BroadcastOk;

                self.storage.insert(message);
                self.id += 1;

                Some(reply)
            }

            MultiNodeBroadcastPayload::Read => {
                reply.body.payload = MultiNodeBroadcastPayload::ReadOk {
                    messages: self.storage.clone(),
                };

                self.id += 1;

                Some(reply)
            }
            MultiNodeBroadcastPayload::Topology { mut topology } => {
                self.topology = topology
                    .remove(&self.node_id)
                    .unwrap_or_else(|| panic!("No Topology give for node {}", self.node_id));

                reply.body.payload = MultiNodeBroadcastPayload::TopologyOk;
                self.id += 1;
                Some(reply)
            }
            MultiNodeBroadcastPayload::InternalMessage { data } => {
                for value in data.clone() {
                    self.storage.insert(value);
                }

                if let Some(sent_node_data) = self.known.get_mut(&reply.dst) {
                    sent_node_data.extend(data);
                }

                let know_node_data = self
                    .known
                    .get(&reply.dst)
                    .unwrap_or_else(|| panic!("Failed to get the known data map."));
                let data = self
                    .storage
                    .difference(know_node_data)
                    .copied()
                    .collect::<HashSet<usize>>();

                reply.body.payload = MultiNodeBroadcastPayload::InternalMessageOk { data };
                self.id += 1;
                Some(reply)
            }
            MultiNodeBroadcastPayload::InternalMessageOk { data } => {
                for value in data.clone() {
                    self.storage.insert(value);
                }

                let in_reply_to = reply.body.in_reply_to.unwrap_or_else(|| panic!(""));
                let src_node = reply.dst;

                if let Some(reply_node_data) = self.known.get_mut(&src_node) {
                    if let Some(sent_data) = self.msg_communicated.remove(&in_reply_to) {
                        reply_node_data.extend(sent_data);
                        reply_node_data.extend(data);
                    }
                }

                None
            }
            MultiNodeBroadcastPayload::BroadcastOk
            | MultiNodeBroadcastPayload::ReadOk { .. }
            | MultiNodeBroadcastPayload::TopologyOk => None,
        }
    }

    fn send_internal_message(&mut self) -> Option<Vec<Message<MultiNodeBroadcastPayload>>> {
        let mut messages = Vec::new();

        for neighbour_node in self.topology.clone() {
            let know_node_data = self
                .known
                .get(&neighbour_node)
                .unwrap_or_else(|| panic!("Failed to get the known data map."));
            let data = self
                .storage
                .difference(know_node_data)
                .copied()
                .collect::<HashSet<usize>>();

            if !data.is_empty() {
                self.msg_communicated.insert(self.id, data.clone());

                let internal_message = Message {
                    src: self.node_id.clone(),
                    dst: neighbour_node,
                    body: Body {
                        id: Some(self.id),
                        in_reply_to: None,
                        payload: MultiNodeBroadcastPayload::InternalMessage { data },
                    },
                };

                messages.push(internal_message);
                self.id += 1;
            }
        }

        Some(messages)
    }
}

fn main() -> Result<()> {
    let sleep_duration = Duration::from_millis(500); // 500 milliseconds
    maelstrom_rust_node::multi_thread_loop::<MultiNodeBroadcast, MultiNodeBroadcastPayload>(
        sleep_duration,
    )
}
