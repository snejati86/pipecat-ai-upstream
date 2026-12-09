// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "sip")]

use pipecat::session::{sip::run_sip_session, SessionParams};
use std::{
    io,
    net::Ipv4Addr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::UdpSocket, time::timeout};

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl io::Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn udp_options_diagnostics_follow_the_compiled_sip_feature_set() {
    // This separate integration-test process owns its tracing subscriber. The
    // global subscriber also observes the transport tasks spawned by rsipstack.
    let captured = Captured::default();
    let writer = captured.clone();
    tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || writer.clone())
        .try_init()
        .unwrap();

    let signaling = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let local = signaling.local_addr().unwrap();
    let peer = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    peer.connect(local).await.unwrap();
    let sender = peer.local_addr().unwrap();
    let call_id = format!("udp-probe-{}@localhost", sender.port());
    let request = format!(
        "OPTIONS sip:pipecat@{local} SIP/2.0\r\n\
         Via: SIP/2.0/UDP {sender};rport;branch=z9hG4bK-options\r\n\
         Max-Forwards: 70\r\n\
         From: <sip:client@{sender}>;tag=probe\r\n\
         To: <sip:pipecat@{local}>\r\n\
         Call-ID: {call_id}\r\n\
         CSeq: 1 OPTIONS\r\n\
         Content-Length: 0\r\n\r\n"
    );
    let exchange = async {
        peer.send(request.as_bytes()).await.unwrap();
        let mut buffer = [0; 8192];
        let len = peer.recv(&mut buffer).await.unwrap();
        let response = std::str::from_utf8(&buffer[..len]).unwrap();
        // This single-dialog UAS returns 481 for out-of-dialog OPTIONS.
        assert!(response.starts_with("SIP/2.0 481 "), "{response}");
        assert!(response.lines().any(|line| {
            line.split_once(':').is_some_and(|(header, value)| {
                header.eq_ignore_ascii_case("Call-ID") && value.trim() == call_id
            })
        }));
    };
    // Dropping run_sip_session triggers its cancellation guard and tears down
    // the endpoint. Neither a successful exchange nor a timeout detaches it.
    let session = run_sip_session(
        signaling,
        Ipv4Addr::LOCALHOST,
        vec![],
        SessionParams::default(),
    );
    timeout(Duration::from_secs(5), async {
        tokio::select! {
            () = exchange => {}
            result = session => panic!("UDP listener exited before the OPTIONS response: {result:?}"),
        }
    }).await.expect("SIP OPTIONS response on loopback");

    let logs = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    #[cfg(not(feature = "sip-tls"))]
    assert!(
        logs.lines()
            .any(|line| line.contains("rsipstack::transport::udp")
                && line.contains("udp received")
                && line.contains("raw_message=")
                && line.contains(&call_id)),
        "upstream UDP receive diagnostic omitted the raw OPTIONS Call-ID"
    );
    #[cfg(feature = "sip-tls")]
    {
        assert!(
            logs.contains("SIP stack event"),
            "missing SIP stack diagnostic"
        );
        assert!(
            !logs.contains(&call_id),
            "TLS-enabled stack exposed the UDP Call-ID"
        );
    }
}
