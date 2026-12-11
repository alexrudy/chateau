//! Pooled framed clients.
#![cfg(all(feature = "client", feature = "codec", feature = "duplex"))]

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chateau::client::conn::protocol::framed::{FramedProtocol, Tagged};
use chateau::client::conn::transport::duplex::DuplexTransport;
use chateau::client::{ConnectionManagerService, PoolConfig};
use futures::{SinkExt as _, StreamExt as _};
use tokio_util::bytes::{Buf as _, BufMut as _, BytesMut};
use tokio_util::codec::{Decoder, Encoder, Framed};
use tower::ServiceExt as _;

/// A message which is nothing but its tag.
#[derive(Debug)]
struct Message(u32);

impl Tagged for Message {
    type Tag = u32;

    fn tag(&self) -> u32 {
        self.0
    }
}

#[derive(Debug, Clone)]
struct MessageCodec;

impl Decoder for MessageCodec {
    type Item = Message;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> io::Result<Option<Message>> {
        Ok((src.len() >= 4).then(|| Message(src.get_u32())))
    }
}

impl Encoder<Message> for MessageCodec {
    type Error = io::Error;

    fn encode(&mut self, message: Message, dst: &mut BytesMut) -> io::Result<()> {
        dst.put_u32(message.0);
        Ok(())
    }
}

/// The reproduction from #99: the server closes the first connection after one
/// reply, and the pool has to replace it.
#[tokio::test]
async fn closed_connection_is_replaced() {
    let (client, mut incoming) = chateau::stream::duplex::pair();
    let accepted = Arc::new(AtomicUsize::new(0));

    let server_accepted = Arc::clone(&accepted);
    tokio::spawn(async move {
        while let Some(stream) = incoming.next().await {
            let first = server_accepted.fetch_add(1, Ordering::SeqCst) == 0;
            let mut framed = Framed::new(stream.unwrap(), MessageCodec);
            tokio::spawn(async move {
                while let Some(Ok(message)) = framed.next().await {
                    framed.send(message).await.unwrap();
                    if first {
                        break;
                    }
                }
            });
        }
    });

    let service = ConnectionManagerService::new(
        DuplexTransport::new(1024, client),
        FramedProtocol::<_, Message, Message>::new(MessageCodec),
        tower::service_fn(|(mut connection, request): (_, Message)| {
            chateau::client::conn::Connection::send_request(&mut connection, request)
        }),
        PoolConfig::default(),
    );

    let mut results = Vec::new();
    for id in 1..=4 {
        let result =
            tokio::time::timeout(Duration::from_secs(1), service.clone().oneshot(Message(id)))
                .await
                .expect("request hung");
        println!("request {id}: {result:?}");
        results.push(result.is_ok());
        // Let the server close the connection.
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Nothing reads from an idle connection, so request 2 is the one which
    // discovers that it closed.
    assert_eq!(results, [true, false, true, true]);
    assert_eq!(accepted.load(Ordering::SeqCst), 2);
}
