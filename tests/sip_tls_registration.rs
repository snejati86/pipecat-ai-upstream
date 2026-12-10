// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "sip-tls")]

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use pipecat::prelude::*;
use pipecat::session::sip::{
    run_registered_tls_sip_session, SipRegistrarTlsConfig, SipRegistration,
};
use rcgen::CertifiedKey;
use rustls::{pki_types::PrivatePkcs8KeyDer, server::WebPkiClientVerifier};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::time::{interval, timeout};
use tokio_rustls::{server::TlsStream, TlsAcceptor};
use tokio_util::sync::CancellationToken;

const SERVER_NAME: &str = "registrar.example";
const REGISTER_URI: &str = "sip:sip.example;transport=TLS";

fn identity(name: &str) -> CertifiedKey {
    rcgen::generate_simple_self_signed([name.into()]).unwrap()
}

fn acceptor(server: &CertifiedKey, client: Option<&CertifiedKey>) -> TlsAcceptor {
    let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ServerConfig::builder_with_provider(crypto.clone())
        .with_safe_default_protocol_versions()
        .unwrap();
    let builder = if let Some(client) = client {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(client.cert.der().clone()).unwrap();
        let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), crypto)
            .build()
            .unwrap();
        builder.with_client_cert_verifier(verifier)
    } else {
        builder.with_no_client_auth()
    };
    let key = PrivatePkcs8KeyDer::from(server.key_pair.serialize_der()).into();
    TlsAcceptor::from(Arc::new(
        builder
            .with_single_cert(vec![server.cert.der().clone()], key)
            .unwrap(),
    ))
}

async fn listener() -> (TcpListener, SipRegistration) {
    let tcp = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let SocketAddr::V4(proxy) = tcp.local_addr().unwrap() else {
        unreachable!()
    };
    let mut account = SipRegistration::new(proxy, "bot", "sip.example", "test-password");
    account.auth_user = Some("bot-auth".into());
    (tcp, account)
}

fn header<'a>(sip: &'a str, name: &str) -> Option<&'a str> {
    sip.lines().take_while(|s| !s.is_empty()).find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.eq_ignore_ascii_case(name).then(|| value.trim())
    })
}

struct Registrar {
    wire: BufReader<TlsStream<TcpStream>>,
    remote: SocketAddr,
    local: SocketAddr,
    binding_id: Option<String>,
    last_cseq: u32,
}

impl Registrar {
    async fn accept(
        tcp: &TcpListener,
        server: &CertifiedKey,
        client: Option<&CertifiedKey>,
    ) -> Self {
        let (transport, remote) = tcp.accept().await.unwrap();
        let wire = acceptor(server, client).accept(transport).await.unwrap();
        let session = wire.get_ref().1;
        assert_eq!(session.server_name(), Some(SERVER_NAME));
        if let Some(client) = client {
            assert_eq!(
                session.peer_certificates().unwrap(),
                std::slice::from_ref(client.cert.der())
            );
        }
        Self {
            wire: BufReader::new(wire),
            local: tcp.local_addr().unwrap(),
            remote,
            binding_id: None,
            last_cseq: 0,
        }
    }

    async fn read(&mut self) -> String {
        let mut message = String::new();
        while !message.ends_with("\r\n\r\n") {
            assert_ne!(
                self.wire.read_line(&mut message).await.unwrap(),
                0,
                "signaling stream closed"
            );
            assert!(message.len() <= 16384);
        }
        let length: usize = header(&message, "Content-Length").unwrap().parse().unwrap();
        assert!(length <= 65536);
        let mut body = vec![0; length];
        self.wire.read_exact(&mut body).await.unwrap();
        message.push_str(std::str::from_utf8(&body).unwrap());
        message
    }

    async fn send(&mut self, message: &str) {
        self.wire
            .get_mut()
            .write_all(message.as_bytes())
            .await
            .unwrap();
        self.wire.get_mut().flush().await.unwrap();
    }

    async fn register(&mut self, expires: u32) -> String {
        let sip = self.read().await;
        assert_eq!(
            sip.lines().next().unwrap(),
            format!("REGISTER {REGISTER_URI} SIP/2.0")
        );
        assert!(header(&sip, "Via").unwrap().starts_with("SIP/2.0/TLS "));
        assert!(header(&sip, "To").unwrap().contains("sip:bot@sip.example"));
        assert!(header(&sip, "Contact")
            .unwrap()
            .contains(&format!("sip:bot@{};transport=TLS", self.remote)));
        assert_eq!(header(&sip, "Expires").unwrap(), expires.to_string());
        let id = header(&sip, "Call-ID").unwrap();
        assert_eq!(self.binding_id.get_or_insert_with(|| id.to_owned()), id);
        let seq: u32 = header(&sip, "CSeq")
            .unwrap()
            .strip_suffix(" REGISTER")
            .unwrap()
            .parse()
            .unwrap();
        assert!(seq > self.last_cseq);
        self.last_cseq = seq;
        sip
    }

    async fn reply(&mut self, request: &str, status: &str, extra: &str) {
        let mut response = format!("SIP/2.0 {status}\r\n");
        for name in ["Via", "From", "To", "Call-ID", "CSeq"] {
            let value = header(request, name).unwrap();
            let tag = if name == "To" && !value.contains(";tag=") {
                ";tag=registrar"
            } else {
                ""
            };
            response.push_str(&format!("{name}: {value}{tag}\r\n"));
        }
        response.push_str(&format!("{extra}Content-Length: 0\r\n\r\n"));
        self.send(&response).await;
    }

    async fn bind(&mut self, expires: u32, granted: u32, nonce: &str, expected_digest: &str) {
        let initial = self.register(expires).await;
        assert!(header(&initial, "Authorization").is_none());
        let challenge = format!(
            "WWW-Authenticate: Digest realm=\"sip.example\", nonce=\"{nonce}\", algorithm=MD5\r\n"
        );
        self.reply(&initial, "401 Unauthorized", &challenge).await;
        let authenticated = self.register(expires).await;
        let auth = rsipstack::sip::typed::Authorization::parse(
            header(&authenticated, "Authorization").unwrap(),
        )
        .unwrap();
        assert_eq!(auth.username, "bot-auth");
        assert_eq!(auth.uri.to_string(), REGISTER_URI);
        // Independent MD5 of HA1:nonce:HA2 for this registrar, method and request URI.
        assert_eq!(auth.response, expected_digest);
        let contact = header(&authenticated, "Contact").unwrap();
        self.reply(
            &authenticated,
            "200 OK",
            &format!("Contact: {contact};expires={granted}\r\n"),
        )
        .await;
    }

    async fn call_request(&mut self, method: &str, cseq: u32, to: &str, target: &str, body: &str) {
        let local = self.local;
        let media_type = if body.is_empty() {
            ""
        } else {
            "Content-Type: application/sdp\r\n"
        };
        let request = format!(
            "{method} {target} SIP/2.0\r\n\
             Via: SIP/2.0/TLS {local};branch=z9hG4bK-{method}{cseq}\r\n\
             Max-Forwards: 70\r\n\
             From: <sip:caller@{local}>;tag=caller\r\n\
             To: {to}\r\n\
             Call-ID: tls-call@registrar.example\r\n\
             CSeq: {cseq} {method}\r\n\
             Contact: <sip:caller@{local};transport=TLS>\r\n\
             {media_type}Content-Length: {}\r\n\r\n{body}",
            body.len()
        );
        self.send(&request).await;
    }

    async fn answer(&mut self, cseq: &str) -> String {
        loop {
            let sip = self.read().await;
            assert_eq!(header(&sip, "CSeq"), Some(cseq));
            assert_eq!(header(&sip, "Call-ID"), Some("tls-call@registrar.example"));
            let code: u16 = sip.split_whitespace().nth(1).unwrap().parse().unwrap();
            if code >= 200 {
                assert_eq!(code, 200, "{sip}");
                return sip;
            }
        }
    }

    async fn call(&mut self) {
        let media = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = media.local_addr().unwrap().port();
        let offer = format!(
            "v=0\r\n\
             o=caller 1 1 IN IP4 127.0.0.1\r\n\
             s=TLS registrar\r\n\
             c=IN IP4 127.0.0.1\r\n\
             t=0 0\r\n\
             m=audio {port} RTP/AVP 0\r\n\
             a=rtpmap:0 PCMU/8000\r\n\
             a=sendrecv\r\n\
             a=ptime:20\r\n"
        );
        let target = format!("sip:bot@{};transport=TLS", self.remote);
        self.call_request("INVITE", 1, &format!("<{target}>"), &target, &offer)
            .await;
        let answer = self.answer("1 INVITE").await;
        let to = header(&answer, "To").unwrap();
        assert!(to.contains(";tag="));
        let contact = header(&answer, "Contact")
            .unwrap()
            .trim_start_matches('<')
            .split('>')
            .next()
            .unwrap();
        self.call_request("ACK", 1, to, contact, "").await;
        let audio = answer
            .lines()
            .find_map(|l| l.strip_prefix("m=audio "))
            .unwrap();
        let (port, profile) = audio.split_once(' ').unwrap();
        assert_eq!(profile, "RTP/AVP 0");
        media
            .connect((Ipv4Addr::LOCALHOST, port.parse::<u16>().unwrap()))
            .await
            .unwrap();
        marked_audio(&media).await;
        self.call_request("BYE", 2, to, contact, "").await;
        self.answer("2 BYE").await;
    }
}

struct Echo {
    id: u64,
    name: &'static str,
}
impl_processor!(Echo);
#[async_trait]
impl Processor for Echo {
    fn id(&self) -> u64 {
        self.id
    }
    fn name(&self) -> &str {
        self.name
    }
    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        if let FrameEnum::InputAudioRaw(input) = frame {
            ctx.send_downstream(
                OutputAudioRawFrame::new(
                    input.audio.audio,
                    input.audio.sample_rate,
                    input.audio.num_channels,
                )
                .into(),
            );
        } else {
            ctx.send(frame, direction);
        }
    }
}

async fn marked_audio(media: &UdpSocket) {
    let mut tick = interval(Duration::from_millis(20));
    let mut seq = 0u16;
    let mut packet = [0u8; 512];
    let mut returned = 0;
    while returned < 3 {
        tokio::select! {
            _ = tick.tick() => {
                let mut rtp = [0xae; 172];
                rtp[0] = 0x80;
                rtp[1] = 0;
                rtp[2..4].copy_from_slice(&seq.to_be_bytes());
                rtp[4..8].copy_from_slice(&(u32::from(seq) * 160).to_be_bytes());
                rtp[8..12].copy_from_slice(&42u32.to_be_bytes());
                media.send(&rtp).await.unwrap();
                seq += 1;
            }
            result = media.recv(&mut packet) => {
                let size = result.unwrap();
                assert_eq!(size, 172);
                assert_eq!(packet[0] >> 6, 2);
                assert_eq!(packet[1] & 0x7f, 0);
                if packet[12..size].iter().all(|&sample| sample == 0xae) {
                    returned += 1;
                }
            }
        }
    }
}

#[tokio::test]
async fn mutually_authenticated_tls_registration_refresh_call_and_removal_share_one_flow() {
    let (tcp, account) = listener().await;
    let server = identity(SERVER_NAME);
    let client = identity("registered-bot");
    let tls = SipRegistrarTlsConfig::from_ca_pem(SERVER_NAME, server.cert.pem().as_bytes())
        .unwrap()
        .with_client_identity(
            client.cert.pem().as_bytes(),
            client.key_pair.serialize_pem().as_bytes(),
        )
        .unwrap();
    let params = SessionParams {
        pipeline_sample_rate: 8000,
        enable_mute: false,
        ..Default::default()
    };
    let session = run_registered_tls_sip_session(
        account,
        tls,
        vec![Box::new(Echo {
            id: obj_id(),
            name: "registration media echo",
        })],
        params,
        CancellationToken::new(),
    );
    let peer = async {
        let mut reg = Registrar::accept(&tcp, &server, Some(&client)).await;
        reg.bind(240, 1, "bind", "541ed2356f622899bd002ea29479b589")
            .await;
        timeout(
            Duration::from_secs(3),
            reg.bind(240, 120, "refresh", "792aff5b376a38065fc443d37bf53905"),
        )
        .await
        .unwrap();
        reg.call().await;
        reg.bind(0, 0, "remove", "f01e95deb7e9f36ffb1cc4de38891437")
            .await;
    };
    let (result, ()) = timeout(Duration::from_secs(10), async {
        tokio::join!(session, peer)
    })
    .await
    .unwrap();
    result.unwrap();
}

#[tokio::test]
async fn registrar_certificate_or_name_mismatch_sends_no_sip() {
    let server = identity(SERVER_NAME);
    let unrelated = identity("other-issuer");
    for (roots, name) in [(&unrelated, SERVER_NAME), (&server, "wrong.example")] {
        let (tcp, account) = listener().await;
        let tls = SipRegistrarTlsConfig::from_ca_pem(name, roots.cert.pem().as_bytes()).unwrap();
        let session = run_registered_tls_sip_session(
            account,
            tls,
            vec![],
            SessionParams::default(),
            CancellationToken::new(),
        );
        let peer = async {
            let (transport, _) = tcp.accept().await.unwrap();
            if let Ok(mut stream) = acceptor(&server, None).accept(transport).await {
                let mut first = [0];
                assert!(
                    !matches!(stream.read(&mut first).await, Ok(n) if n != 0),
                    "SIP bytes reached an untrusted registrar"
                );
            }
        };
        let (result, ()) = timeout(Duration::from_secs(5), async {
            tokio::join!(session, peer)
        })
        .await
        .unwrap();
        assert!(result.is_err(), "client accepted an untrusted registrar");
    }
}

#[tokio::test]
async fn authenticated_connection_loss_is_reported_without_redial() {
    let (tcp, account) = listener().await;
    let server = identity(SERVER_NAME);
    let tls =
        SipRegistrarTlsConfig::from_ca_pem(SERVER_NAME, server.cert.pem().as_bytes()).unwrap();
    let session = run_registered_tls_sip_session(
        account,
        tls,
        vec![],
        SessionParams::default(),
        CancellationToken::new(),
    );
    let peer = async {
        let mut reg = Registrar::accept(&tcp, &server, None).await;
        reg.bind(240, 120, "bind", "541ed2356f622899bd002ea29479b589")
            .await;
        drop(reg);
    };
    let (result, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(session, peer)
    })
    .await
    .unwrap();
    assert!(
        matches!(result, Err(pipecat::session::sip::SipError::Closed(_))),
        "{result:?}"
    );
    assert!(
        timeout(Duration::from_millis(100), tcp.accept())
            .await
            .is_err(),
        "a second TCP flow reached the registrar"
    );
}

#[tokio::test]
async fn registrar_rejects_an_untrusted_client_identity() {
    let (tcp, account) = listener().await;
    let server = identity(SERVER_NAME);
    let trusted_client = identity("registered-bot");
    let unrelated = identity("other-bot");
    let tls = SipRegistrarTlsConfig::from_ca_pem(SERVER_NAME, server.cert.pem().as_bytes())
        .unwrap()
        .with_client_identity(
            unrelated.cert.pem().as_bytes(),
            unrelated.key_pair.serialize_pem().as_bytes(),
        )
        .unwrap();
    let session = run_registered_tls_sip_session(
        account,
        tls,
        vec![],
        SessionParams::default(),
        CancellationToken::new(),
    );
    let peer = async {
        let (socket, _) = tcp.accept().await.unwrap();
        let handshake = acceptor(&server, Some(&trusted_client))
            .accept(socket)
            .await;
        assert!(
            handshake.is_err(),
            "registrar accepted an untrusted client certificate"
        );
    };
    let (result, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(session, peer)
    })
    .await
    .expect("refused mutual TLS handshake timed out");
    assert!(
        result.is_err(),
        "registration succeeded after TLS rejection"
    );
}
