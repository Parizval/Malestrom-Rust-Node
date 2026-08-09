use anyhow::{bail, Result};
use maelstrom_rust_node::{Message, Node};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, io::StdoutLock};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "type")]
#[serde(rename_all = "snake_case")]
pub enum SingleNodeTransactionsPayload {
    Init {
        node_id: String,
        node_ids: Vec<String>,
    },
    InitOk,

    Txn {
        txn: Vec<(char, usize, Option<usize>)>,
    },
    TxnOk {
        txn: Vec<(char, usize, Option<usize>)>,
    },
}
#[derive(Debug, Default)]
pub struct SingleNodeTransactions {
    id: usize,
    node_id: String,
    storage: HashMap<usize, usize>,
}

impl Node<SingleNodeTransactionsPayload> for SingleNodeTransactions {
    fn step(
        &mut self,
        input: Message<SingleNodeTransactionsPayload>,
        output: &mut StdoutLock,
    ) -> anyhow::Result<()> {
        let mut reply = input.into_reply(Some(self.id));
        match reply.body.payload {
            SingleNodeTransactionsPayload::Init { node_id, .. } => {
                self.node_id = node_id;

                reply.body.payload = SingleNodeTransactionsPayload::InitOk;
                self.id += 1;

                <SingleNodeTransactions as Node<SingleNodeTransactionsPayload>>::send_message(
                    reply, output,
                )?;
            }
            SingleNodeTransactionsPayload::Txn { txn } => {
                let mut response: Vec<(char, usize, Option<usize>)> = Vec::new();

                for (op, key, value) in txn {
                    match op {
                        'r' => {
                            if let Some(stored_value) = self.storage.get(&key) {
                                response.push((op, key, Some(*stored_value)));
                            } else {
                                response.push((op, key, None));
                            }
                        }
                        'w' => {
                            self.storage.insert(key, value.unwrap_or(0));
                            response.push((op, key, Some(value.unwrap_or(0))));
                        }
                        _ => {
                            bail!("INVALID TXN OPERTATION")
                        }
                    }
                }

                reply.body.payload = SingleNodeTransactionsPayload::TxnOk { txn: response };
                self.id += 1;

                <SingleNodeTransactions as Node<SingleNodeTransactionsPayload>>::send_message(
                    reply, output,
                )?;
            }
            SingleNodeTransactionsPayload::TxnOk { .. } | SingleNodeTransactionsPayload::InitOk => {
            }
        }

        Ok(())
    }
}

fn main() -> Result<()> {
    maelstrom_rust_node::main_loop::<SingleNodeTransactions, SingleNodeTransactionsPayload>()
}
