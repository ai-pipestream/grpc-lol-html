// SPDX-License-Identifier: Apache-2.0

//! What stands between the transport and the generated service: the bounds on
//! memory that the service itself is called too late, or too early, to set.
//!
//! tonic reads the message of a unary call before it calls the service, so
//! the service cannot bound how many calls wait for the rest of theirs, or
//! for how long. And it encodes responses after the service has returned
//! them; see [`crate::held`].

use std::convert::Infallible;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use http_body::Body as _;
use tokio::sync::Semaphore;
use tonic::Status;
use tonic::body::Body;
use tonic::codec::CompressionEncoding;
use tonic::codegen::{BoxFuture, Service, http};
use tonic::server::NamedService;

use crate::held::Held;
use crate::limits::{UNARY_MESSAGE_LIMIT, message_limit};
use crate::outbound::Source;
use crate::proto::v1::lol_html_service_server::{LolHtmlServiceServer, SERVICE_NAME};
use crate::service::LolHtmlGrpc;

/// The path of the one streaming call.
const EXTRACT: &str = "/lolhtml.v1.LolHtmlService/Extract";

impl LolHtmlGrpc {
    /// Wrap this service in its generated tonic server, behind the [`Gate`]
    /// that bounds what the transport holds for it.
    ///
    /// tonic's decoding limit follows the chunk cap, see [`message_limit`].
    /// The unary calls have a smaller one of their own.
    ///
    /// zstd is enabled in both directions. Responses compress well — match
    /// events are repetitive small messages — but a response is only ever
    /// compressed for a client that advertised the encoding, so nothing
    /// changes for one that did not ask.
    #[must_use]
    pub fn into_service(self) -> Gate {
        let service = Arc::new(self);
        let server = |message_limit| {
            LolHtmlServiceServer::from_arc(Arc::clone(&service))
                .accept_compressed(CompressionEncoding::Zstd)
                .send_compressed(CompressionEncoding::Zstd)
                .max_decoding_message_size(message_limit)
        };
        Gate {
            extract: server(message_limit(service.max_chunk_bytes)),
            unary: server(UNARY_MESSAGE_LIMIT),
            unary_permits: Arc::clone(&service.unary_permits),
            idle_timeout: service.idle_timeout,
            send_timeout: service.send_timeout,
        }
    }
}

/// The generated service behind its bounds, made by
/// [`LolHtmlGrpc::into_service`].
#[derive(Clone)]
pub struct Gate {
    /// Takes messages up to the chunk cap, for `Extract`.
    extract: LolHtmlServiceServer<LolHtmlGrpc>,
    /// Takes messages no larger than a unary request may be.
    unary: LolHtmlServiceServer<LolHtmlGrpc>,
    /// One for each unary call, until its response is delivered.
    unary_permits: Arc<Semaphore>,
    idle_timeout: Duration,
    send_timeout: Duration,
}

impl NamedService for Gate {
    const NAME: &'static str = SERVICE_NAME;
}

impl Service<http::Request<Body>> for Gate {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        if request.uri().path() == EXTRACT {
            let response = self.extract.call(request);
            return Box::pin(async move {
                let (mut parts, body) = response.await?.into_parts();
                // A call that was refused has a status and no events.
                let Some(source) = parts.extensions.remove::<Source>() else {
                    return Ok(http::Response::from_parts(parts, body));
                };
                let (_, body) = Held::new(body, Some(source), None);
                Ok(http::Response::from_parts(parts, Body::new(body)))
            });
        }

        let Ok(permit) = Arc::clone(&self.unary_permits).try_acquire_owned() else {
            let refusal = Status::resource_exhausted(
                "the server is at its limit of concurrent calls; retry shortly",
            );
            return Box::pin(async move { Ok(refusal.into_http()) });
        };
        let response = self.unary.call(request);
        let (idle_timeout, send_timeout) = (self.idle_timeout, self.send_timeout);
        Box::pin(async move {
            let Ok(response) = tokio::time::timeout(idle_timeout, response).await else {
                return Ok(Status::deadline_exceeded(format!(
                    "the request did not arrive within {} ms",
                    idle_timeout.as_millis()
                ))
                .into_http());
            };
            let (parts, body) = response?.into_parts();
            if body.is_end_stream() {
                // Refused: the status is in the headers and nothing follows.
                return Ok(http::Response::from_parts(parts, body));
            }
            let (held, body) = Held::new(body, None, Some(permit));
            tokio::spawn(async move {
                let status = Status::resource_exhausted(format!(
                    "the client took nothing of the response for {} ms",
                    send_timeout.as_millis()
                ));
                held.settle(send_timeout, &status).await;
            });
            Ok(http::Response::from_parts(parts, Body::new(body)))
        })
    }
}
