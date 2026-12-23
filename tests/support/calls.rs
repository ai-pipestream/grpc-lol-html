// SPDX-License-Identifier: Apache-2.0

//! A server on a real socket and the frames of a call, for the tests that
//! need to control when a client reads.

use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Endpoint, Server};

use grpc_lol_html::LolHtmlGrpc;
use grpc_lol_html::proto::v1 as pb;
use grpc_lol_html::proto::v1::lol_html_service_client::LolHtmlServiceClient;

/// A client on its own connection, with HTTP/2 receive windows of `window`
/// bytes.
pub async fn connect_with_window(
    addr: std::net::SocketAddr,
    window: u32,
) -> LolHtmlServiceClient<Channel> {
    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .initial_stream_window_size(window)
        .initial_connection_window_size(window)
        .connect()
        .await
        .expect("connect to server");
    LolHtmlServiceClient::new(channel)
}

/// Serve `service` on an ephemeral localhost port.
pub async fn serve(
    service: pb::lol_html_service_server::LolHtmlServiceServer<LolHtmlGrpc>,
) -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("server failed");
    });
    addr
}

/// The options frame.
pub fn options_frame(options: pb::ExtractOptions) -> pb::ExtractRequest {
    pb::ExtractRequest {
        frame: Some(pb::extract_request::Frame::Options(options)),
    }
}

/// One chunk of document bytes.
pub fn chunk_frame(bytes: &[u8]) -> pb::ExtractRequest {
    pb::ExtractRequest {
        frame: Some(pb::extract_request::Frame::Chunk(bytes.to_vec())),
    }
}

/// `bytes` of `<a x="1">`, repeated: one matched element every nine bytes.
pub fn anchors(bytes: usize) -> Vec<u8> {
    b"<a x=\"1\">".iter().copied().cycle().take(bytes).collect()
}

/// Options matching every anchor, with its tag and attributes.
pub fn every_anchor() -> pb::ExtractOptions {
    pb::ExtractOptions {
        rules: vec![pb::ExtractRule {
            id: "a".to_owned(),
            selector: "a".to_owned(),
            captures: vec![pb::Capture::TagName as i32, pb::Capture::Attributes as i32],
        }],
        ..Default::default()
    }
}
