//! The adapter against a gRPC server that speaks Armada's API paths: what a
//! unit test of each piece cannot show, that submitting, following a job set
//! across a dropped stream, and cancelling work over a real connection.
//!
//! The server is a stand-in written for this test. It checks nothing about
//! Armada's behaviour; that needs a real Armada.

use std::collections::BTreeSet;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use armada_client::api::{
    JobSetCancelRequest, JobSubmitRequest, JobSubmitResponse, JobSubmitResponseItem,
};
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::{self, BoxStream};
use rivers_armada::config::{ArmadaConfig, Auth};
use rivers_armada::events::JobUpdate;
use rivers_armada::job::StepJob;
use rivers_armada::router::{Router, pump_events};
use rivers_armada::wire::{
    EventMessage, EventStreamMessage, Events, JobEvent, JobFailedEvent, JobRunningEvent,
    JobSetRequest,
};
use rivers_core::execution::retry::FailureReason;
use tonic::server::{Grpc, NamedService, ServerStreamingService, UnaryService};
use tonic::{Request, Response, Status};
use tonic_prost::ProstCodec;

#[derive(Default)]
struct Seen {
    submitted: Vec<JobSubmitRequest>,
    /// `(queue, job set, from_message_id)` of every stream opened.
    watches: Vec<(String, String, String)>,
    cancelled: Vec<JobSetCancelRequest>,
    authorization: BTreeSet<String>,
}

#[derive(Clone, Default)]
struct FakeArmada {
    seen: Arc<Mutex<Seen>>,
}

fn message(id: &str, events: Events) -> EventStreamMessage {
    EventStreamMessage {
        id: id.to_string(),
        message: Some(EventMessage {
            events: Some(events),
        }),
    }
}

fn job(job_id: &str) -> JobEvent {
    JobEvent {
        job_id: job_id.to_string(),
    }
}

/// The job set's history. The job fails once in a way Armada retries, then
/// succeeds.
fn history(job_id: &str) -> Vec<EventStreamMessage> {
    vec![
        message("1", Events::Queued(job(job_id))),
        message(
            "2",
            Events::Running(JobRunningEvent {
                job_id: job_id.to_string(),
                cluster_id: "cluster-a".to_string(),
                node_name: "node-1".to_string(),
            }),
        ),
        message(
            "3",
            Events::Failed(JobFailedEvent {
                job_id: job_id.to_string(),
                retryable: true,
                ..Default::default()
            }),
        ),
        message("4", Events::Succeeded(job(job_id))),
    ]
}

fn note_authorization<T>(seen: &Mutex<Seen>, request: &Request<T>) {
    if let Some(value) = request.metadata().get("authorization") {
        seen.lock()
            .unwrap()
            .authorization
            .insert(value.to_str().unwrap_or_default().to_string());
    }
}

struct Submit(FakeArmada);

impl UnaryService<JobSubmitRequest> for Submit {
    type Response = JobSubmitResponse;
    type Future = BoxFuture<'static, Result<Response<JobSubmitResponse>, Status>>;

    fn call(&mut self, request: Request<JobSubmitRequest>) -> Self::Future {
        note_authorization(&self.0.seen, &request);
        let request = request.into_inner();
        let items = request
            .job_request_items
            .iter()
            .map(|item| JobSubmitResponseItem {
                job_id: format!("job-{}", item.client_id),
                error: String::new(),
            })
            .collect();
        self.0.seen.lock().unwrap().submitted.push(request);
        Box::pin(async move {
            Ok(Response::new(JobSubmitResponse {
                job_response_items: items,
            }))
        })
    }
}

struct CancelJobSet(FakeArmada);

impl UnaryService<JobSetCancelRequest> for CancelJobSet {
    type Response = ();
    type Future = BoxFuture<'static, Result<Response<()>, Status>>;

    fn call(&mut self, request: Request<JobSetCancelRequest>) -> Self::Future {
        note_authorization(&self.0.seen, &request);
        self.0
            .seen
            .lock()
            .unwrap()
            .cancelled
            .push(request.into_inner());
        Box::pin(async { Ok(Response::new(())) })
    }
}

struct Watch(FakeArmada);

impl ServerStreamingService<JobSetRequest> for Watch {
    type Response = EventStreamMessage;
    type ResponseStream = BoxStream<'static, Result<EventStreamMessage, Status>>;
    type Future = BoxFuture<'static, Result<Response<Self::ResponseStream>, Status>>;

    fn call(&mut self, request: Request<JobSetRequest>) -> Self::Future {
        note_authorization(&self.0.seen, &request);
        let request = request.into_inner();
        let (first_watch, job_id) = {
            let mut seen = self.0.seen.lock().unwrap();
            seen.watches.push((
                request.queue.clone(),
                request.id.clone(),
                request.from_message_id.clone(),
            ));
            let job_id = seen
                .submitted
                .first()
                .and_then(|r| r.job_request_items.first())
                .map(|item| format!("job-{}", item.client_id))
                .unwrap_or_default();
            (seen.watches.len() == 1, job_id)
        };
        let after: u32 = request.from_message_id.parse().unwrap_or(0);
        let events = history(&job_id)
            .into_iter()
            .filter(move |m| m.id.parse::<u32>().unwrap() > after)
            .map(Ok);
        // The first stream breaks after two events, like a dropped
        // connection; later ones stay open, like a watch.
        let stream: Self::ResponseStream = if first_watch {
            stream::iter(events.take(2))
                .chain(stream::once(async {
                    Err(Status::unavailable("connection lost"))
                }))
                .boxed()
        } else {
            stream::iter(events).chain(stream::pending()).boxed()
        };
        Box::pin(async move { Ok(Response::new(stream)) })
    }
}

type HttpResponse = http::Response<tonic::body::Body>;

fn serve(
    armada: FakeArmada,
    request: http::Request<tonic::body::Body>,
) -> BoxFuture<'static, HttpResponse> {
    Box::pin(async move {
        match request.uri().path() {
            "/api.Submit/SubmitJobs" => {
                Grpc::new(ProstCodec::default())
                    .unary(Submit(armada), request)
                    .await
            }
            "/api.Submit/CancelJobSet" => {
                Grpc::new(ProstCodec::default())
                    .unary(CancelJobSet(armada), request)
                    .await
            }
            "/api.Event/GetJobSetEvents" => {
                Grpc::new(ProstCodec::default())
                    .server_streaming(Watch(armada), request)
                    .await
            }
            _ => Status::unimplemented("not part of the fake").into_http(),
        }
    })
}

/// One tower service per gRPC service name, as the tonic router wants.
macro_rules! grpc_service {
    ($name:ident, $grpc_name:literal) => {
        #[derive(Clone)]
        struct $name(FakeArmada);

        impl NamedService for $name {
            const NAME: &'static str = $grpc_name;
        }

        impl tower_service::Service<http::Request<tonic::body::Body>> for $name {
            type Response = HttpResponse;
            type Error = Infallible;
            type Future = BoxFuture<'static, Result<HttpResponse, Infallible>>;

            fn poll_ready(
                &mut self,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Result<(), Infallible>> {
                std::task::Poll::Ready(Ok(()))
            }

            fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
                let response = serve(self.0.clone(), request);
                Box::pin(async move { Ok(response.await) })
            }
        }
    };
}

grpc_service!(SubmitService, "api.Submit");
grpc_service!(EventService, "api.Event");

async fn start(armada: FakeArmada) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(SubmitService(armada.clone()))
            .add_service(EventService(armada))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    address.to_string()
}

async fn next(updates: &mut tokio::sync::mpsc::UnboundedReceiver<JobUpdate>) -> JobUpdate {
    tokio::time::timeout(Duration::from_secs(20), updates.recv())
        .await
        .expect("an update within the time limit")
        .expect("the pump is still running")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_is_submitted_followed_across_a_dropped_stream_and_cancelled() {
    let fake = FakeArmada::default();
    let url = start(fake.clone()).await;
    let armada = rivers_armada::client::connect(&ArmadaConfig {
        url,
        tls: false,
        ca_file: None,
        lookout_url: None,
        worker_surreal_endpoint: None,
        rivers_url: None,
        auth: Auth::Bearer {
            token: "t0ken".to_string(),
        },
    })
    .await
    .unwrap();

    let item = StepJob {
        client_id: "run-1-orders".to_string(),
        namespace: "rivers".to_string(),
        priority: 1000.0,
        labels: Default::default(),
        annotations: Default::default(),
        external_job_uri: Some("https://rivers.example.com/runs/run-1".to_string()),
        pod_spec: Default::default(),
    }
    .into_item()
    .unwrap();
    let response = armada
        .client
        .submit(JobSubmitRequest {
            queue: "team-data".to_string(),
            job_set_id: "run-1".to_string(),
            job_request_items: vec![item],
        })
        .await
        .unwrap();
    let job_id = response.job_response_items[0].job_id.clone();
    assert_eq!(job_id, "job-run-1-orders");

    let router = Arc::new(Router::default());
    let pump = tokio::spawn(pump_events(
        armada.clone(),
        "team-data".to_string(),
        "run-1".to_string(),
        Arc::clone(&router),
    ));
    let mut updates = router.subscribe(&job_id);

    assert_eq!(next(&mut updates).await, JobUpdate::Queued);
    assert_eq!(
        next(&mut updates).await,
        JobUpdate::Running {
            cluster: "cluster-a".to_string(),
            node: "node-1".to_string(),
        }
    );
    // The stream broke here. The pump reopens it after the last message it
    // saw, so nothing is lost and nothing is delivered twice.
    assert_eq!(
        next(&mut updates).await,
        JobUpdate::RetriedByArmada {
            reason: FailureReason::Infrastructure
        }
    );
    assert_eq!(next(&mut updates).await, JobUpdate::Succeeded);
    pump.abort();

    rivers_armada::cancel::cancel_run(
        &armada,
        "run-1",
        &BTreeSet::from(["team-data".to_string()]),
        "rivers run ended",
    )
    .await
    .unwrap();

    let seen = fake.seen.lock().unwrap();
    assert_eq!(seen.submitted[0].job_set_id, "run-1");
    assert_eq!(seen.submitted[0].job_request_items[0].namespace, "rivers");
    assert_eq!(
        seen.watches,
        [
            ("team-data".to_string(), "run-1".to_string(), String::new()),
            (
                "team-data".to_string(),
                "run-1".to_string(),
                "2".to_string()
            ),
        ]
    );
    assert_eq!(seen.cancelled.len(), 1);
    assert_eq!(seen.cancelled[0].queue, "team-data");
    assert_eq!(seen.cancelled[0].job_set_id, "run-1");
    assert_eq!(
        seen.authorization.iter().collect::<Vec<_>>(),
        ["Bearer t0ken"],
        "every call carries the credentials"
    );
}
