//! What becomes of a request whose connection is lost before the response: it is sent once more
//! only when that is safe, and a server which hangs up on everybody is not dialed for ever. And
//! of the requests which come while a connection is being closed or dialed.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use http::{Method, Version};
use rust_extensions::remote_endpoint::RemoteEndpoint;
use tokio::io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;

use crate::{
    MyHttpClientConnector, MyHttpClientError, MyHttpClientHeadersBuilder, RequestBodyStream,
};

use super::streaming_body_tests::{read_request, TestConnector};
use super::{MyHttpClient, MyHttpClientInner, MyHttpRequest, MyHttpResponse};

const TIMEOUT: Duration = Duration::from_secs(5);

const OK_RESPONSE: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok";

/// The last responses of their connections: the server says so, it speaks HTTP/1.0, or nothing but
/// the end of the connection ends the body. The body is `HelloWorld`, and each of the responses is
/// cut in the middle of it
const LAST_RESPONSES: [(&[u8], &[u8]); 4] = [
    (
        b"HTTP/1.1 200 OK\r\nconnection: Close\r\ncontent-length: 10\r\n\r\nHello",
        b"World",
    ),
    (
        b"HTTP/1.1 200 OK\r\nconnection: x-one, close\r\ntransfer-encoding: chunked\r\n\r\n5\r\nHello\r\n",
        b"5\r\nWorld\r\n0\r\n\r\n",
    ),
    (
        b"HTTP/1.0 200 OK\r\ncontent-length: 10\r\n\r\nHello",
        b"World",
    ),
    (b"HTTP/1.1 200 OK\r\n\r\nHello", b"World"),
];

/// What the server does with a request it has read
#[derive(Clone, Copy)]
enum Answer {
    Ok,
    HangUp,
    Silence,
}

/// A server which answers its requests by `script`, whatever connection they come through, and
/// the ones past the end of it with `Ok`
struct Server {
    port: u16,
    connections: Arc<AtomicUsize>,
    requests: Arc<AtomicUsize>,
}

impl Server {
    async fn start(script: &'static [Answer]) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

        let result = Self {
            port: listener.local_addr().unwrap().port(),
            connections: Arc::new(AtomicUsize::new(0)),
            requests: Arc::new(AtomicUsize::new(0)),
        };

        let connections = result.connections.clone();
        let requests = result.requests.clone();

        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                connections.fetch_add(1, Ordering::Relaxed);
                let requests = requests.clone();

                tokio::spawn(async move {
                    let mut buffer = Vec::new();

                    loop {
                        read_request(&mut socket, &mut buffer).await;
                        let request_no = requests.fetch_add(1, Ordering::Relaxed);

                        match script.get(request_no).unwrap_or(&Answer::Ok) {
                            Answer::Ok => socket.write_all(OK_RESPONSE).await.unwrap(),
                            Answer::HangUp => return,
                            Answer::Silence => std::future::pending().await,
                        }
                    }
                });
            }
        });

        result
    }

    fn client(&self) -> MyHttpClient<TcpStream, TestConnector> {
        MyHttpClient::new(TestConnector {
            host_port: format!("127.0.0.1:{}", self.port),
        })
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::Relaxed)
    }

    fn connections(&self) -> usize {
        self.connections.load(Ordering::Relaxed)
    }
}

/// How long a [`Dial::Slow`] takes
const SLOW_DIAL: Duration = Duration::from_millis(200);

/// What becomes of a dial
#[derive(Clone, Copy)]
enum Dial {
    Ok,
    Slow,
    Refused,
    Silence,
}

/// Dials by `script`, and past the end of it with `Ok`
struct ScriptedConnector {
    port: u16,
    script: &'static [Dial],
    dials: Arc<AtomicUsize>,
}

impl ScriptedConnector {
    /// Gives the number of the dials as well
    fn new(port: u16, script: &'static [Dial]) -> (Self, Arc<AtomicUsize>) {
        let dials = Arc::new(AtomicUsize::new(0));

        let result = Self {
            port,
            script,
            dials: dials.clone(),
        };

        (result, dials)
    }
}

#[async_trait::async_trait]
impl MyHttpClientConnector<TcpStream> for ScriptedConnector {
    async fn connect(&self) -> Result<TcpStream, MyHttpClientError> {
        let dial_no = self.dials.fetch_add(1, Ordering::Relaxed);

        match self.script.get(dial_no).unwrap_or(&Dial::Ok) {
            Dial::Ok => {}
            Dial::Slow => tokio::time::sleep(SLOW_DIAL).await,
            Dial::Refused => {
                return Err(MyHttpClientError::CanNotConnectToRemoteHost(
                    "Refused".to_string(),
                ))
            }
            Dial::Silence => std::future::pending().await,
        }

        Ok(TcpStream::connect(("127.0.0.1", self.port)).await.unwrap())
    }

    fn get_remote_endpoint(&self) -> RemoteEndpoint<'_> {
        RemoteEndpoint::try_parse("127.0.0.1:80").unwrap()
    }

    fn is_debug(&self) -> bool {
        false
    }

    fn reunite(read: ReadHalf<TcpStream>, write: WriteHalf<TcpStream>) -> TcpStream {
        read.unsplit(write)
    }
}

fn client_of(listener: &TcpListener) -> Arc<MyHttpClient<TcpStream, TestConnector>> {
    Arc::new(MyHttpClient::new(TestConnector {
        host_port: listener.local_addr().unwrap().to_string(),
    }))
}

fn headers() -> MyHttpClientHeadersBuilder {
    let mut headers = MyHttpClientHeadersBuilder::new();
    headers.add_header("host", "localhost").unwrap();
    headers
}

fn request(method: Method) -> MyHttpRequest {
    MyHttpRequest::new(
        method,
        "/",
        Version::HTTP_11,
        &headers(),
        b"payload".to_vec(),
    )
    .unwrap()
}

fn upload_request() -> MyHttpRequest {
    MyHttpRequest::new_streamed(Method::POST, "/", Version::HTTP_11, &headers()).unwrap()
}

fn is_ok(result: Result<MyHttpResponse<TcpStream>, MyHttpClientError>) -> bool {
    matches!(result, Ok(response) if response.status() == 200)
}

async fn body_of(response: MyHttpResponse<TcpStream>) -> Vec<u8> {
    let MyHttpResponse::Response(response) = response else {
        panic!("Unexpected web socket upgrade");
    };

    response.into_body().into_vec(usize::MAX).await.unwrap()
}

#[tokio::test]
async fn a_request_the_server_hangs_up_on_at_once_is_not_sent_again() {
    for method in [Method::POST, Method::GET] {
        let server = Server::start(&[Answer::HangUp; 100]).await;

        let result = server.client().do_request(&request(method), TIMEOUT).await;

        assert!(
            matches!(result, Err(MyHttpClientError::CanNotExecuteRequest(_))),
            "the request may have been executed, so its error must not call for a repeat"
        );
        assert_eq!(server.requests(), 1);
    }
}

#[tokio::test]
async fn an_idempotent_request_is_sent_once_more_when_a_used_connection_is_lost() {
    let server = Server::start(&[Answer::Ok, Answer::HangUp]).await;
    let client = server.client();

    assert!(is_ok(
        client.do_request(&request(Method::GET), TIMEOUT).await
    ));
    assert!(is_ok(
        client.do_request(&request(Method::GET), TIMEOUT).await
    ));

    assert_eq!(server.requests(), 3);
    assert_eq!(server.connections(), 2);
}

#[tokio::test]
async fn an_idempotent_request_is_sent_twice_at_most() {
    let server = Server::start(&[Answer::Ok, Answer::HangUp, Answer::HangUp]).await;
    let client = server.client();

    assert!(is_ok(
        client.do_request(&request(Method::GET), TIMEOUT).await
    ));

    let result = client.do_request(&request(Method::GET), TIMEOUT).await;

    assert!(matches!(
        result,
        Err(MyHttpClientError::CanNotExecuteRequest(_))
    ));
    assert_eq!(server.requests(), 3);
}

#[tokio::test]
async fn a_post_is_not_sent_again_when_a_used_connection_is_lost() {
    let server = Server::start(&[Answer::Ok, Answer::HangUp]).await;
    let client = server.client();

    assert!(is_ok(
        client.do_request(&request(Method::POST), TIMEOUT).await
    ));

    let result = client.do_request(&request(Method::POST), TIMEOUT).await;

    assert!(matches!(
        result,
        Err(MyHttpClientError::CanNotExecuteRequest(_))
    ));
    assert_eq!(server.requests(), 2);
}

/// A request written into a connection which is about to be closed would be lost, and a `POST` is
/// not sent again. So the next one goes through another connection as soon as the head of the last
/// response is there. The body of that response is still on its way, and gets to its end
#[tokio::test]
async fn a_connection_the_server_is_going_to_close_takes_no_other_request() {
    for (first_part, second_part) in LAST_RESPONSES {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = client_of(&listener);

        let server = tokio::spawn(async move {
            let (mut closing, _) = listener.accept().await.unwrap();
            read_request(&mut closing, &mut Vec::new()).await;
            closing.write_all(first_part).await.unwrap();

            let (mut next, _) = listener.accept().await.unwrap();
            read_request(&mut next, &mut Vec::new()).await;
            next.write_all(OK_RESPONSE).await.unwrap();

            // Nothing comes through the first connection: neither the request, nor the end of the
            // stream - many servers take that for a client which is gone, and drop the body
            let what_comes = closing.read_u8();
            let what_comes = tokio::time::timeout(Duration::from_millis(50), what_comes).await;
            assert!(what_comes.is_err(), "{what_comes:?}");

            closing.write_all(second_part).await.unwrap();
        });

        let last_response = client
            .do_request(&request(Method::POST), TIMEOUT)
            .await
            .unwrap();

        assert!(is_ok(
            client.do_request(&request(Method::POST), TIMEOUT).await
        ));

        server.await.unwrap();
        assert_eq!(body_of(last_response).await, b"HelloWorld");
    }
}

/// The caller has dropped the last response half way through its body. Nothing comes behind it, so
/// the rest of it is not read past, and the connection is let go at once
#[tokio::test]
async fn a_last_response_which_is_dropped_lets_the_connection_go() {
    for (first_part, _) in LAST_RESPONSES {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = client_of(&listener);

        let server = tokio::spawn(async move {
            let (mut closing, _) = listener.accept().await.unwrap();
            read_request(&mut closing, &mut Vec::new()).await;
            closing.write_all(first_part).await.unwrap();

            let the_end = closing.read_u8();
            tokio::time::timeout(super::ABANDONED_BODY_SKIP_TIMEOUT / 2, the_end).await
        });

        drop(client.do_request(&request(Method::GET), TIMEOUT).await);

        assert!(matches!(server.await.unwrap(), Ok(Err(_))));
    }
}

/// The request is queued, and the connection turns out to be closing before it is written
#[tokio::test]
async fn a_queued_request_is_not_written_into_a_closing_connection() {
    let inner = MyHttpClientInner::new("test".to_string(), None);

    // The test is the write loop
    let (sender, _events) = tokio::sync::mpsc::channel(1);
    inner.set_sender(sender).await;

    let (client, mut server) = tokio::io::duplex(1024);
    let (_read_half, write_half) = tokio::io::split(client);
    let progress = inner.new_connection(1, write_half, TIMEOUT).await.unwrap();

    let sent = inner.send(&request(Method::POST)).await.unwrap();
    progress.set_closing();
    inner.flush(1).await;

    // Whatever its method is, it goes through another connection
    let result = tokio::time::timeout(TIMEOUT, sent.awaiter.get_result()).await;
    assert!(matches!(result, Ok(Err(MyHttpClientError::Disconnected))));
    assert!(!sent.progress.is_written(sent.request_no));

    let what_comes = tokio::time::timeout(Duration::from_millis(50), server.read_u8()).await;
    assert!(what_comes.is_err(), "{what_comes:?}");
}

/// The server does not take the upload, says so without waiting for the end of it, and closes the
/// connection. That is what the caller gets, and not the loss of the connection
#[tokio::test]
async fn the_answer_to_an_upload_which_is_not_over_is_not_lost() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = client_of(&listener);

    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        socket.readable().await.unwrap();
        socket
            .write_all(b"HTTP/1.1 413 Payload Too Large\r\nconnection: close\r\ncontent-length: 2\r\n\r\nno")
            .await
            .unwrap();

        // What is on its way is read and thrown away: closing the socket at once would reset the
        // connection, and the answer with it
        while !matches!(socket.read(&mut [0u8; 1024]).await, Ok(0) | Err(_)) {}
    });

    let (publisher, body) = RequestBodyStream::new(1);

    tokio::spawn(async move {
        while publisher.publish(b"more".to_vec()).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });

    let response = client
        .do_streamed_request(&upload_request(), body, None, TIMEOUT)
        .await
        .unwrap();

    assert_eq!(response.status(), 413);
    assert_eq!(body_of(response).await, b"no");
}

/// The server answers an upload before the end of it, and closes the connection behind that. The
/// next request needs another connection, but not at the cost of the upload
#[tokio::test]
async fn an_upload_is_not_cut_off_by_the_next_request() {
    for (first_part, second_part) in LAST_RESPONSES {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = client_of(&listener);

        let server = tokio::spawn(async move {
            let (mut closing, _) = listener.accept().await.unwrap();
            closing.readable().await.unwrap();
            closing.write_all(first_part).await.unwrap();

            let upload = read_request(&mut closing, &mut Vec::new()).await;
            closing.write_all(second_part).await.unwrap();
            drop(closing);

            let (mut next, _) = listener.accept().await.unwrap();
            read_request(&mut next, &mut Vec::new()).await;
            next.write_all(OK_RESPONSE).await.unwrap();

            upload.body
        });

        let (publisher, body) = RequestBodyStream::new(1);

        let upload = tokio::spawn({
            let client = client.clone();
            async move {
                client
                    .do_streamed_request(&upload_request(), body, None, TIMEOUT)
                    .await
            }
        });

        // The head of the response gets to the client, and the next request comes
        publisher.publish(b"first-".to_vec()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let next =
            tokio::spawn(async move { client.do_request(&request(Method::POST), TIMEOUT).await });
        tokio::time::sleep(Duration::from_millis(50)).await;

        publisher.publish(b"second".to_vec()).await.unwrap();
        drop(publisher);

        let response = upload.await.unwrap().unwrap();
        assert_eq!(body_of(response).await, b"HelloWorld");
        assert!(is_ok(next.await.unwrap()));

        let uploaded = tokio::time::timeout(TIMEOUT, server).await.unwrap();
        assert_eq!(uploaded.unwrap(), b"first-second");
    }
}

/// The connection is gone before there is a request for it: nobody has seen the request, and it
/// goes through a new connection whatever its method is
#[tokio::test]
async fn a_post_goes_through_a_new_connection_when_the_old_one_is_closed_already() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            read_request(&mut socket, &mut Vec::new()).await;
            socket.write_all(OK_RESPONSE).await.unwrap();
        }
    });

    let client = MyHttpClient::new(TestConnector {
        host_port: format!("127.0.0.1:{port}"),
    });

    assert!(is_ok(
        client.do_request(&request(Method::POST), TIMEOUT).await
    ));

    // The read loop finds the end of the connection on its own
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert!(is_ok(
        client.do_request(&request(Method::POST), TIMEOUT).await
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn a_server_which_closes_every_connection_is_not_dialed_for_ever() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let connections = Arc::new(AtomicUsize::new(0));

    let accepted = connections.clone();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            accepted.fetch_add(1, Ordering::Relaxed);
            drop(socket);
        }
    });

    let client = MyHttpClient::new(TestConnector {
        host_port: format!("127.0.0.1:{port}"),
    });

    for method in [Method::GET, Method::POST] {
        let result = tokio::time::timeout(TIMEOUT, client.do_request(&request(method), TIMEOUT))
            .await
            .expect("the client gives up on its own");

        assert!(result.is_err());
    }

    assert!(connections.load(Ordering::Relaxed) <= 2 * (super::MAX_RECONNECTS + 1));
}

/// The requests of a connection find it lost at the same time. They go on through one new
/// connection: each of them dialing its own would hang up on the others
#[tokio::test]
async fn the_requests_of_a_lost_connection_share_the_new_one() {
    let server = Server::start(&[Answer::Ok, Answer::HangUp]).await;
    let client = Arc::new(server.client());

    assert!(is_ok(
        client.do_request(&request(Method::GET), TIMEOUT).await
    ));

    let requests: Vec<_> = (0..10)
        .map(|_| {
            let client = client.clone();
            tokio::spawn(async move { client.do_request(&request(Method::GET), TIMEOUT).await })
        })
        .collect();

    for request in requests {
        assert!(is_ok(request.await.unwrap()));
    }

    assert_eq!(server.connections(), 2);
}

/// The host does not answer. With one dial after another, a request would wait for the failures of
/// all the ones before it
#[tokio::test]
async fn the_requests_share_the_failure_of_the_dial() {
    let (connector, dials) = ScriptedConnector::new(0, &[Dial::Silence; 10]);
    let mut client = MyHttpClient::new(connector);
    client.set_connect_timeout(Duration::from_millis(100));
    let client = Arc::new(client);

    let requests: Vec<_> = (0..10)
        .map(|_| {
            let client = client.clone();
            tokio::spawn(async move { client.do_request(&request(Method::GET), TIMEOUT).await })
        })
        .collect();

    for request in requests {
        assert!(matches!(
            request.await.unwrap(),
            Err(MyHttpClientError::CanNotConnectToRemoteHost(_))
        ));
    }

    assert_eq!(dials.load(Ordering::Relaxed), 1);
}

/// The request which has started the dial is dropped, and the other one goes on with the same dial
#[tokio::test]
async fn a_dial_goes_on_without_the_request_which_has_started_it() {
    let server = Server::start(&[]).await;
    let (connector, dials) = ScriptedConnector::new(server.port, &[Dial::Slow]);
    let client = MyHttpClient::new(connector);
    let request = request(Method::GET);

    let (dropped, the_other_one) = tokio::join!(
        tokio::time::timeout(SLOW_DIAL / 4, client.do_request(&request, TIMEOUT)),
        client.do_request(&request, TIMEOUT)
    );

    assert!(dropped.is_err());
    assert!(is_ok(the_other_one));
    assert_eq!(dials.load(Ordering::Relaxed), 1);
}

/// The failure is for the requests which have waited for the dial. The next one dials again, even
/// when it comes before all of them have got to know
#[tokio::test]
async fn a_request_after_a_failed_dial_dials_again() {
    let server = Server::start(&[]).await;
    let (connector, dials) = ScriptedConnector::new(server.port, &[Dial::Slow, Dial::Refused]);
    let mut client = MyHttpClient::new(connector);
    client.set_connect_timeout(SLOW_DIAL / 2);
    let get = request(Method::GET);

    let is_refused =
        |result| matches!(result, Err(MyHttpClientError::CanNotConnectToRemoteHost(_)));

    // It polls them in this very order, unlike the one of tokio
    let (the_next_one, the_last_to_know) = futures::join!(
        async {
            assert!(is_refused(client.do_request(&get, TIMEOUT).await));
            client.do_request(&get, TIMEOUT).await
        },
        client.do_request(&get, TIMEOUT)
    );

    assert!(is_refused(the_last_to_know));
    assert!(is_refused(the_next_one));
    assert_eq!(dials.load(Ordering::Relaxed), 2);

    assert!(is_ok(client.do_request(&get, TIMEOUT).await));
    assert_eq!(dials.load(Ordering::Relaxed), 3);
}

#[tokio::test]
async fn both_attempts_are_within_the_timeout_of_the_request() {
    let server = Server::start(&[Answer::Ok, Answer::HangUp, Answer::Silence]).await;
    let client = server.client();

    assert!(is_ok(
        client.do_request(&request(Method::GET), TIMEOUT).await
    ));

    let timeout = Duration::from_millis(300);
    let started = Instant::now();
    let result = client.do_request(&request(Method::GET), timeout).await;

    assert!(matches!(result, Err(MyHttpClientError::RequestTimeout(_))));
    assert!(started.elapsed() >= timeout);
    assert!(started.elapsed() < timeout * 2);
    assert_eq!(server.requests(), 3);
}
