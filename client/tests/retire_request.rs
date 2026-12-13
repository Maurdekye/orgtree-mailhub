//! Retire `kind="request"` in the Mail hub client API (`orgtree-mailhub-client`,
//! docket `retire-the-request-message-kind-mail-hub-rejects`).

#![cfg(all(feature = "mock-hub", not(target_arch = "wasm32")))]

use mailhub_client::mock::MockHub;
use mailhub_client::{Auth, Error, HubClient, Identity, RegisterRequest, SendRequest, ThreadSendRequest};

#[tokio::test]
async fn client_send_and_thread_send_refuse_retired_request_kind() {
    let hub = MockHub::start().await;
    let alice = Identity::generate("alice", None).unwrap();
    let bob = Identity::generate("bob", None).unwrap();

    let alice_client = HubClient::builder(hub.url())
        .unwrap()
        .auth(Auth::Shared(alice.clone()))
        .build()
        .unwrap();
    let bob_client = HubClient::builder(hub.url())
        .unwrap()
        .auth(Auth::Shared(bob.clone()))
        .build()
        .unwrap();

    alice_client.register(RegisterRequest::new("Alice")).await.unwrap();
    bob_client.register(RegisterRequest::new("Bob")).await.unwrap();

    // 1. HubClient::send rejects kind="request" client-side as InvalidInput.
    let err = alice_client
        .send(SendRequest::new(bob.slug(), "deprecated").kind("request"))
        .await
        .unwrap_err();
    match err {
        Error::InvalidInput(msg) => {
            assert!(msg.contains("request"), "error must explain kind request is retired: {msg}");
            assert!(msg.contains("message"), "error must suggest sending as a message: {msg}");
        }
        other => panic!("expected Error::InvalidInput for kind=request in send, got {other:?}"),
    }

    // 2. HubClient::send_in_thread rejects kind="request" client-side as InvalidInput.
    let err_t = alice_client
        .send_in_thread(ThreadSendRequest::new(bob.slug(), "t1", "deprecated").kind("request"))
        .await
        .unwrap_err();
    match err_t {
        Error::InvalidInput(msg) => {
            assert!(msg.contains("request"), "error must explain kind request is retired: {msg}");
            assert!(msg.contains("message"), "error must suggest sending as a message: {msg}");
        }
        other => panic!("expected Error::InvalidInput for kind=request in send_in_thread, got {other:?}"),
    }

    // 3. Allowed kinds ("message", "question") still succeed.
    alice_client
        .send(SendRequest::new(bob.slug(), "plain").kind("message"))
        .await
        .unwrap();
    alice_client
        .send(SendRequest::new(bob.slug(), "asking?").kind("question"))
        .await
        .unwrap();
}
