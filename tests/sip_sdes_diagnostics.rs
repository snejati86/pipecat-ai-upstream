// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "sip-srtp")]

use base64::{engine::general_purpose::STANDARD, Engine as _};
use pipecat::session::{
    sip::{run_tls_sip_session, SipTlsConfig},
    SessionParams,
};
use rustls::pki_types::{PrivatePkcs8KeyDer, ServerName};
use std::{
    io,
    net::Ipv4Addr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream, UdpSocket},
    time::timeout,
};
use tokio_rustls::{client::TlsStream, TlsConnector};
use tokio_util::sync::CancellationToken;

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

async fn response(stream: &mut BufReader<TlsStream<TcpStream>>) -> (u16, String, String) {
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        assert!(stream.read_line(&mut head).await.unwrap() > 0);
        assert!(head.len() < 16384);
    }
    let mut to = None;
    let mut length = None;
    for line in head.lines().skip(1) {
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("To") {
                to = Some(value.trim().to_owned());
            }
            if name.eq_ignore_ascii_case("Content-Length") {
                length = Some(value.trim().parse::<usize>().unwrap());
            }
        }
    }
    let length = length.unwrap();
    assert!(length < 16384);
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await.unwrap();
    let code = head
        .split_ascii_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (code, to.unwrap(), String::from_utf8(body).unwrap())
}

#[tokio::test]
async fn mandatory_sdes_signaling_keeps_wire_and_parse_error_keys_out_of_logs() {
    let captured = Captured::default();
    let output = captured.clone();
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || output.clone())
        .try_init()
        .unwrap();
    tracing::info!("application diagnostics are still visible");

    let server = rcgen::generate_simple_self_signed(["127.0.0.1".into()]).unwrap();
    let client = rcgen::generate_simple_self_signed(["sdes-client".into()]).unwrap();
    let tls = SipTlsConfig::from_sdes_pem_with_client_ca(
        server.cert.pem().as_bytes(),
        server.key_pair.serialize_pem().as_bytes(),
        client.cert.pem().as_bytes(),
    )
    .unwrap();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let server_addr = listener.local_addr().unwrap();
    let session = run_tls_sip_session(
        listener,
        Ipv4Addr::LOCALHOST,
        tls,
        vec![],
        SessionParams::default(),
        CancellationToken::new(),
    );
    let mut roots = rustls::RootCertStore::empty();
    roots.add(server.cert.der().clone()).unwrap();
    let client_builder = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots);
    let anonymous = TlsConnector::from(Arc::new(client_builder.clone().with_no_client_auth()));
    let client_config = client_builder
        .with_client_auth_cert(
            vec![client.cert.der().clone()],
            PrivatePkcs8KeyDer::from(client.key_pair.serialize_der()).into(),
        )
        .unwrap();
    let connector = TlsConnector::from(Arc::new(client_config));
    let connect = || async {
        let stream = TcpStream::connect(server_addr).await.unwrap();
        BufReader::new(
            connector
                .connect(ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()), stream)
                .await
                .unwrap(),
        )
    };
    let offer_key = STANDARD.encode(b"0123456789incoming-audit-key!!");
    let invalid = "CANARY_PARSE_ERROR_DO_NOT_LOG";
    let peer = async {
        // TLS 1.3 can complete the client side before the server's certificate
        // alert arrives. A peer without a client identity cannot exchange SIP.
        let socket = TcpStream::connect(server_addr).await.unwrap();
        if let Ok(mut anonymous) = anonymous
            .connect(ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()), socket)
            .await
        {
            if anonymous.write_all(b"\r\n\r\n").await.is_ok() {
                let mut first = [0u8; 1];
                assert!(!matches!(anonymous.read(&mut first).await, Ok(n) if n > 0));
            }
        }

        // The stack formats an invalid status token into its parser error.
        // No application or endpoint inspector sees this malformed input.
        let mut broken = connect().await;
        broken
            .get_mut()
            .write_all(format!("SIP/2.0 {invalid} Bad\r\nContent-Length: 0\r\n\r\n").as_bytes())
            .await
            .unwrap();
        let mut first = [0u8; 1];
        assert!(!matches!(broken.read(&mut first).await, Ok(n) if n>0));

        let mut wire = connect().await;
        let local = wire.get_ref().get_ref().0.local_addr().unwrap();
        let sdp_port = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = format!("<sips:pipecat@{server_addr}>");
        let request = |method: &str, seq: u32, id: &str, to: &str, body: &str| {
            let mime = if body.is_empty() {
                ""
            } else {
                "Content-Type: application/sdp\r\n"
            };
            format!("{method} sips:pipecat@{server_addr} SIP/2.0\r\nVia: SIP/2.0/TLS {local};branch=z9hG4bK-{id}-{method}-{seq}\r\nMax-Forwards: 70\r\nFrom: <sips:client@{local}>;tag=sdes-client\r\nTo: {to}\r\nContact: <sips:client@{local}>\r\nCall-ID: {id}@test.invalid\r\nCSeq: {seq} {method}\r\n{mime}Content-Length: {}\r\n\r\n{body}",body.len())
        };
        let offer = |profile: &str, attribute: &str| {
            format!("v=0\r\no=test 1 1 IN IP4 127.0.0.1\r\ns=test\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\nm=audio {} {profile} 0\r\na=rtpmap:0 PCMU/8000\r\n{attribute}a=sendrecv\r\n",sdp_port.local_addr().unwrap().port())
        };
        let clear = request("INVITE", 1, "clear", &address, &offer("RTP/AVP", ""));
        wire.get_mut().write_all(clear.as_bytes()).await.unwrap();
        loop {
            let (code, _, _) = response(&mut wire).await;
            if code >= 200 {
                assert_eq!(code, 488);
                break;
            }
        }
        let malformed = request(
            "INVITE",
            1,
            "invalid",
            &address,
            &offer(
                "RTP/SAVP",
                &format!("a=crypto:1 AES_CM_128_HMAC_SHA1_80 inline:{invalid}\r\n"),
            ),
        );
        wire.get_mut()
            .write_all(malformed.as_bytes())
            .await
            .unwrap();
        loop {
            let (code, _, _) = response(&mut wire).await;
            if code >= 200 {
                assert_eq!(code, 488);
                break;
            }
        }
        let invite = request(
            "INVITE",
            1,
            "secure",
            &address,
            &offer(
                "RTP/SAVP",
                &format!("a=crypto:1 AES_CM_128_HMAC_SHA1_80 inline:{offer_key}\r\n"),
            ),
        );
        wire.get_mut().write_all(invite.as_bytes()).await.unwrap();
        let (to, body) = loop {
            let (code, to, body) = response(&mut wire).await;
            if code >= 200 {
                assert_eq!(code, 200);
                break (to, body);
            }
        };
        let key = body
            .lines()
            .find_map(|line| line.strip_prefix("a=crypto:1 AES_CM_128_HMAC_SHA1_80 inline:"))
            .unwrap()
            .to_owned();
        assert_eq!(STANDARD.decode(&key).unwrap().len(), 30);
        assert!(key != offer_key);
        wire.get_mut()
            .write_all(request("ACK", 1, "secure", &to, "").as_bytes())
            .await
            .unwrap();
        wire.get_mut()
            .write_all(request("BYE", 2, "secure", &to, "").as_bytes())
            .await
            .unwrap();
        assert_eq!(response(&mut wire).await.0, 200);
        key
    };
    let (result, answer_key) = timeout(Duration::from_secs(10), async {
        tokio::join!(session, peer)
    })
    .await
    .unwrap();
    result.unwrap();
    let bytes = captured.0.lock().unwrap();
    let text = String::from_utf8_lossy(&bytes);
    assert!(text.contains("application diagnostics are still visible"));
    assert!(text.contains("SIP stack event"));
    // The dependency logs parser failures in a separate connection task.
    // Assert its precise source site was exercised before checking contents.
    let transport_source = include_str!("../vendor/rsipstack/src/transport/transport_layer.rs");
    let parse_failure_line = 1 + transport_source
        .lines()
        .position(|line| line.contains("warn!(") && line.contains("serve_loop error"))
        .expect("pinned stream failure diagnostic");
    let line_number = format!("line={parse_failure_line}");
    assert!(
        text.lines()
            .any(|line| line.contains("transport_layer.rs") && line.contains(&line_number)),
        "the decoder failure did not reach the connection task diagnostic"
    );
    for secret in [
        offer_key.as_str(),
        &answer_key,
        invalid,
        "0123456789incoming-audit-key!!",
        "a=crypto:",
    ] {
        assert!(
            !text.contains(secret),
            "signaling contents reached diagnostics"
        );
    }
}
