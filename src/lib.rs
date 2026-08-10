use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use std::io::{StdoutLock, Write};

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Message<Payload> {
    pub src: String,
    #[serde(rename = "dest")]
    pub dst: String,
    pub body: Body<Payload>,
}

impl<Payload> Message<Payload> {
    pub fn into_reply(self, id: Option<usize>) -> Self {
        Self {
            src: self.dst,
            dst: self.src,
            body: Body {
                id,
                in_reply_to: self.body.id,
                payload: self.body.payload,
            },
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Body<Payload> {
    #[serde(rename = "msg_id")]
    pub id: Option<usize>,

    #[serde(rename = "in_reply_to", skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<usize>,

    #[serde(flatten)]
    pub payload: Payload,
}

pub trait Node<Payload> {
    fn step(
        &mut self,
        input: Message<Payload>,
        output: &mut std::io::StdoutLock,
    ) -> anyhow::Result<()>;

    fn send_message(message: Message<Payload>, output: &mut StdoutLock) -> anyhow::Result<()>
    where
        Payload: Serialize,
    {
        serde_json::to_writer(&mut *output, &message)?;
        output.write_all(b"\n")?;
        output.flush()?;
        Ok(())
    }
}

pub trait MultiThreadNode<Payload> {
    fn step(&mut self, input: Message<Payload>) -> Option<Vec<Message<Payload>>>;

    fn send_internal_message(&mut self) -> Vec<Message<Payload>>;
}

pub fn main_loop<S, Payload>() -> anyhow::Result<()>
where
    S: Node<Payload> + Default,
    Payload: for<'de> Deserialize<'de>,
{
    let stdin = std::io::stdin().lock();
    let inputs = serde_json::Deserializer::from_reader(stdin).into_iter::<Message<Payload>>();

    let mut stdout = std::io::stdout().lock();

    let mut state = S::default();

    for input in inputs {
        let input = input?;
        state.step(input, &mut stdout)?;
    }

    Ok(())
}

pub fn multi_thread_loop<S, Payload>(sleep_duration: Duration) -> anyhow::Result<()>
where
    S: MultiThreadNode<Payload> + Default + std::marker::Send + 'static,
    Payload: for<'de> Deserialize<'de> + Serialize + Sync + Send + 'static,
{
    let (tx, rx) = mpsc::channel::<Message<Payload>>();

    let state = Arc::new(Mutex::new(S::default()));

    let state_transition = Arc::clone(&state);

    let tx1 = tx.clone();
    let input_thread = thread::spawn(move || {
        let stdin = std::io::stdin().lock();
        let inputs = serde_json::Deserializer::from_reader(stdin).into_iter::<Message<Payload>>();
        for input in inputs {
            if let Ok(input) = input {
                let reply_messages = {
                    state_transition
                        .lock()
                        .expect("Failed to acquire lock")
                        .step(input)
                };
                if let Some(messages) = reply_messages {
                    for message in messages {
                        if tx1.send(message).is_err() {
                            return;
                        }
                    }
                }
            }
        }
    });

    let internal_messaging_thread = thread::spawn(move || loop {
        thread::sleep(sleep_duration);

        let internal_messages = {
            state
                .lock()
                .expect("Failed to acquire lock")
                .send_internal_message()
        };

        for message in internal_messages {
            if tx.send(message).is_err() {
                return;
            }
        }
    });

    let output_thread = thread::spawn(move || {
        let mut stdout = std::io::stdout().lock();

        while let Ok(message) = rx.recv() {
            serde_json::to_writer(&mut stdout, &message).unwrap();
            stdout.write_all(b"\n").unwrap();
            stdout.flush().unwrap();
        }
    });

    input_thread.join().unwrap();
    internal_messaging_thread.join().unwrap();
    output_thread.join().unwrap();

    Ok(())
}
