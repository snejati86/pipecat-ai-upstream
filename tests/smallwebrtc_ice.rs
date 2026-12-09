// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "smallwebrtc")]

use std::time::Duration;

use pipecat::frames::{FrameEnum, OutputTransportMessageFrame};
use pipecat::session::smallwebrtc::SmallWebRtcPeer;
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use webrtc::api::{media_engine::MediaEngine, APIBuilder};
use webrtc::data_channel::RTCDataChannel;
use webrtc::peer_connection::offer_answer_options::RTCOfferOptions;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::peer_connection::RTCPeerConnection;
use webrtc::rtp_transceiver::rtp_codec::RTPCodecType;

async fn gathered_offer(client: &RTCPeerConnection, ice_restart: bool) -> String {
    let offer = client
        .create_offer(Some(RTCOfferOptions {
            ice_restart,
            ..Default::default()
        }))
        .await
        .unwrap();
    let mut gathered = client.gathering_complete_promise().await;
    client.set_local_description(offer).await.unwrap();
    timeout(Duration::from_secs(8), gathered.recv())
        .await
        .expect("offer candidates");
    client.local_description().await.unwrap().sdp
}

fn credentials(sdp: &str) -> (String, String) {
    let field = |name| {
        sdp.lines()
            .find_map(|line| line.strip_prefix(name))
            .unwrap()
            .to_owned()
    };
    (field("a=ice-ufrag:"), field("a=ice-pwd:"))
}

async fn round_trip(
    channel: &RTCDataChannel,
    peer: &mut SmallWebRtcPeer,
    replies: &mut mpsc::UnboundedReceiver<Value>,
    stage: &str,
) {
    let request = json!({"probe": stage});
    channel.send_text(request.to_string()).await.unwrap();
    let Some(FrameEnum::InputTransportMessage(frame)) = peer.recv().await else {
        panic!("expected application message from the existing channel");
    };
    assert_eq!(frame.message, request);
    let response = json!({"received": stage});
    assert!(peer
        .output()
        .send(&OutputTransportMessageFrame::new(response.clone()).into())
        .await
        .unwrap());
    assert_eq!(replies.recv().await.unwrap(), response);
}

#[tokio::test]
async fn changed_ice_credentials_keep_the_peer_and_data_channel() {
    timeout(Duration::from_secs(35), async {
        let mut media = MediaEngine::default();
        media.register_default_codecs().unwrap();
        let api = APIBuilder::new().with_media_engine(media).build();
        let client = api.new_peer_connection(Default::default()).await.unwrap();
        client
            .add_transceiver_from_kind(RTPCodecType::Audio, None)
            .await
            .unwrap();
        let channel = client.create_data_channel("app", None).await.unwrap();
        let (open, opened) = oneshot::channel();
        channel.on_open(Box::new(move || {
            Box::pin(async move {
                let _ = open.send(());
            })
        }));
        let (send, mut replies) = mpsc::unbounded_channel();
        channel.on_message(Box::new(move |message| {
            let send = send.clone();
            Box::pin(async move {
                send.send(serde_json::from_slice(&message.data).unwrap())
                    .unwrap();
            })
        }));

        let offer = gathered_offer(&client, false).await;
        let initial_offer = credentials(&offer);
        let (mut peer, answer) = SmallWebRtcPeer::accept_offer(offer, Default::default())
            .await
            .unwrap();
        let initial_answer = credentials(&answer.sdp);
        client
            .set_remote_description(RTCSessionDescription::answer(answer.sdp).unwrap())
            .await
            .unwrap();
        timeout(Duration::from_secs(8), opened)
            .await
            .expect("open data channel")
            .unwrap();
        round_trip(&channel, &mut peer, &mut replies, "before-restart").await;

        let offer = gathered_offer(&client, true).await;
        let restart_offer = credentials(&offer);
        assert_ne!(
            initial_offer.0, restart_offer.0,
            "offer ICE ufrag must rotate"
        );
        assert_ne!(
            initial_offer.1, restart_offer.1,
            "offer ICE password must rotate"
        );
        let update = peer
            .signaling()
            .renegotiate(&answer.pc_id, offer, false)
            .await
            .unwrap();
        assert_eq!(update.pc_id, answer.pc_id);
        let restart_answer = credentials(&update.sdp);
        assert_ne!(
            initial_answer.0, restart_answer.0,
            "answer ICE ufrag must rotate"
        );
        assert_ne!(
            initial_answer.1, restart_answer.1,
            "answer ICE password must rotate"
        );
        client
            .set_remote_description(RTCSessionDescription::answer(update.sdp).unwrap())
            .await
            .unwrap();
        round_trip(&channel, &mut peer, &mut replies, "after-restart").await;
        peer.close().await.unwrap();
        client.close().await.unwrap();
    })
    .await
    .expect("native ICE restart and data-channel roundtrips must complete");
}
