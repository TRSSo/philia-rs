use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use philia_connect::RpcEndpoint;
use philia_connect::encoder::{Codec, Encoder, EncodersConfig, Transform};
use philia_connect::handle::{CacheState, HandleMap, ReplyCache};
use philia_connect::http::{HttpRpcClient, HttpRpcServer};
use philia_connect::protocol::{ConnectOptions, ErrorData, Frame, MetaInfo, TimeoutConfig};
use philia_connect::socket::framing::{FrameDecoder, encode_framed, write_framed};
use philia_connect::socket::{SocketClient, SocketServer, parse_tcp_address};
use philia_connect::websocket::{WsClient, WsServer};
use philia_util::PhiliaError;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[test]
fn test_encoder_all_codecs_and_transforms_roundtrip() {
  let sample = json!({
      "id": "01J00000000000000000000000",
      "code": 0,
      "name": "echo",
      "data": { "text": "hello", "num": 42, "arr": [1, 2, 3], "flag": true }
  });
  let codecs = [Codec::Json, Codec::MsgPack];
  let transforms = [
    Transform::None,
    Transform::Crc32,
    Transform::Md5,
    Transform::Sha256,
    Transform::Sha3_512,
    Transform::Gzip,
    Transform::Zstd,
  ];
  for codec in codecs {
    for transform in transforms {
      let enc = Encoder::new(codec, transform);
      let bytes = enc.encode_value(&sample).expect("encode should succeed");
      let decoded = enc.decode_value(&bytes).expect("decode should succeed");
      assert_eq!(decoded, sample, "mismatch for {codec:?} + {transform:?}");
    }
  }
}

#[test]
fn test_encoder_tampering_and_truncation_detection() {
  let payload = json!({ "msg": "integrity-check" });
  for transform in [
    Transform::Crc32,
    Transform::Md5,
    Transform::Sha256,
    Transform::Sha3_512,
  ] {
    let enc = Encoder::new(Codec::Json, transform);
    let mut bytes = enc.encode_value(&payload).expect("encode");
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    assert!(
      enc.decode_value(&bytes).is_err(),
      "tampered payload should fail for {transform:?}"
    );
    assert!(
      enc.decode_value(&bytes[..2]).is_err(),
      "truncated header should fail for {transform:?}"
    );
  }
}

#[test]
fn test_encoder_directional_negotiation() {
  let local = EncodersConfig::new(
    vec!["JSON".into(), "MsgPack".into()],
    vec!["CRC32".into(), "SHA256".into()],
  );
  let remote = EncodersConfig::new(
    vec!["MsgPack".into(), "JSON".into()],
    vec!["SHA256".into(), "CRC32".into()],
  );
  let enc_local = Encoder::negotiate(&local, &remote).expect("local negotiate");
  let enc_remote = Encoder::negotiate(&remote, &local).expect("remote negotiate");

  assert_eq!(enc_local.encode_codec, Codec::Json);
  assert_eq!(enc_local.decode_codec, Codec::MsgPack);
  assert_eq!(enc_local.encode_transform, Transform::Crc32);
  assert_eq!(enc_local.decode_transform, Transform::Sha256);

  let msg = json!({ "dir": "l->r" });
  let wire = enc_local.encode_value(&msg).expect("local encode");
  assert_eq!(enc_remote.decode_value(&wire).expect("remote decode"), msg);

  let reply = json!({ "dir": "r->l" });
  let wire_reply = enc_remote.encode_value(&reply).expect("remote encode");
  assert_eq!(
    enc_local.decode_value(&wire_reply).expect("local decode"),
    reply
  );
}

#[test]
fn test_encoder_incompatible_negotiation_fails() {
  let a = EncodersConfig::new(vec!["JSON".into()], vec!["CRC32".into()]);
  let b = EncodersConfig::new(vec!["MsgPack".into()], vec!["CRC32".into()]);
  assert!(Encoder::negotiate(&a, &b).is_err());

  let c = EncodersConfig::new(vec!["JSON".into()], vec!["MD5".into()]);
  assert!(Encoder::negotiate(&a, &c).is_err());

  let d = EncodersConfig::new(vec!["Unknown".into()], vec!["CRC32".into()]);
  assert!(Encoder::negotiate(&d, &d).is_err());
}

#[test]
fn test_default_handshake_encoder_is_json_crc32() {
  let hs = Encoder::default_handshake();
  assert_eq!(hs.encode_codec, Codec::Json);
  assert_eq!(hs.decode_codec, Codec::Json);
  assert_eq!(hs.encode_transform, Transform::Crc32);
  assert_eq!(hs.decode_transform, Transform::Crc32);
}

#[test]
fn test_frame_wire_serialization() {
  let hs = Encoder::new(Codec::MsgPack, Transform::None);
  let frames = [
    Frame::Request {
      id: "r1".into(),
      name: "ping".into(),
      data: Some(json!({"x": 1})),
    },
    Frame::Response {
      id: "r1".into(),
      data: Some(json!("pong")),
    },
    Frame::Async {
      id: "r1".into(),
      time: Some(2.5),
    },
    Frame::Error {
      id: "r1".into(),
      data: ErrorData {
        name: "TestError".into(),
        message: "boom".into(),
        error: Some("trace".into()),
      },
    },
  ];
  for frame in frames {
    let json_bytes = serde_json::to_vec(&frame).expect("json ser");
    let json_back: Frame = serde_json::from_slice(&json_bytes).expect("json de");
    assert_eq!(json_back, frame);

    let mp_bytes = hs.encode(&frame).expect("mp ser");
    let mp_back: Frame = hs.decode(&mp_bytes).expect("mp de");
    assert_eq!(mp_back, frame);
  }
}

#[test]
fn test_parse_tcp_address_variants() {
  assert_eq!(
    parse_tcp_address("tcp://127.0.0.1:8080").unwrap(),
    ("127.0.0.1".into(), 8080)
  );
  assert_eq!(
    parse_tcp_address("tcp://[::1]:9090").unwrap(),
    ("::1".into(), 9090)
  );
  assert_eq!(parse_tcp_address("tcp://:0").unwrap(), ("".into(), 0));
  assert!(parse_tcp_address("http://127.0.0.1:8080").is_err());
  assert!(parse_tcp_address("tcp://127.0.0.1:70000").is_err());
  assert!(parse_tcp_address("tcp://127.0.0.1:abc").is_err());
  assert!(parse_tcp_address("tcp://127.0.0.1:80/path").is_err());
}

#[test]
fn test_frame_decoder_split_and_joined_chunks() {
  let f1 = encode_framed(b"alpha");
  let f2 = encode_framed(b"beta-longer-payload");
  let mut joined = Vec::new();
  joined.extend_from_slice(&f1);
  joined.extend_from_slice(&f2);

  // Feed byte by byte (split header + split payload).
  let mut dec = FrameDecoder::new();
  let mut out = Vec::new();
  for b in &joined {
    dec.push(&[*b]);
    while let Some(frame) = dec.next_frame() {
      out.push(frame);
    }
  }
  assert_eq!(
    out,
    vec![b"alpha".to_vec(), b"beta-longer-payload".to_vec()]
  );

  // Feed all at once (joined multi-frame read).
  let mut dec2 = FrameDecoder::new();
  dec2.push(&joined);
  assert_eq!(dec2.next_frame(), Some(b"alpha".to_vec()));
  assert_eq!(dec2.next_frame(), Some(b"beta-longer-payload".to_vec()));
  assert_eq!(dec2.next_frame(), None);
}

#[tokio::test]
async fn test_handle_map_lifecycle_and_once_and_default() {
  let map = HandleMap::new();
  map.set_value("version", json!(1));
  map.set("echo", |params, _ep| async move { Ok(params) });
  map.set_once("one_shot", |_params, _ep| async move { Ok(json!("first")) });
  map.set_default(|name, _params, _ep| async move { Ok(json!({ "fallback": name })) });

  struct Dummy;
  #[async_trait::async_trait]
  impl RpcEndpoint for Dummy {
    fn id(&self) -> &str {
      "d"
    }
    fn is_open(&self) -> bool {
      true
    }
    async fn request_raw(&self, _: &str, _: Value) -> philia_util::Result<Value> {
      Ok(Value::Null)
    }
  }
  let ep: Arc<dyn RpcEndpoint> = Arc::new(Dummy);

  assert_eq!(
    map
      .call("version", Value::Null, Arc::clone(&ep))
      .await
      .unwrap(),
    json!(1)
  );
  assert_eq!(
    map
      .call("echo", json!("hi"), Arc::clone(&ep))
      .await
      .unwrap(),
    json!("hi")
  );
  assert_eq!(
    map
      .call("one_shot", Value::Null, Arc::clone(&ep))
      .await
      .unwrap(),
    json!("first")
  );
  assert_eq!(
    map
      .call("one_shot", Value::Null, Arc::clone(&ep))
      .await
      .unwrap(),
    json!({ "fallback": "one_shot" })
  );
  let keys = map
    .call("getHandleList", Value::Null, Arc::clone(&ep))
    .await
    .unwrap();
  assert!(keys.as_array().unwrap().contains(&json!("echo")));

  assert!(map.del("echo"));
  assert_eq!(map.del_many(&["version", "missing"]), vec![true, false]);

  map.clear();
  let err = map
    .call("echo", Value::Null, Arc::clone(&ep))
    .await
    .unwrap_err();
  assert_eq!(err.name, "NotFoundError");
  assert_eq!(
    map.call("heartbeat", Value::Null, ep).await.unwrap(),
    Value::Null
  );
}

async fn wait_until<F>(timeout: Duration, mut cond: F)
where
  F: FnMut() -> bool,
{
  let deadline = tokio::time::Instant::now() + timeout;
  loop {
    if cond() {
      return;
    }
    assert!(
      tokio::time::Instant::now() < deadline,
      "condition not met within {timeout:?}"
    );
    tokio::time::sleep(Duration::from_millis(5)).await;
  }
}

#[tokio::test]
async fn test_handle_map_async_ack_threshold() {
  let map = HandleMap::new().with_async_threshold(Duration::from_millis(20));
  map.set_async_ack_time(Some(5.0));
  let release = Arc::new(tokio::sync::Notify::new());
  let release_handler = Arc::clone(&release);
  map.set("slow", move |_p, _ep| {
    let release_handler = Arc::clone(&release_handler);
    async move {
      release_handler.notified().await;
      Ok(json!("done"))
    }
  });

  struct Dummy;
  #[async_trait::async_trait]
  impl RpcEndpoint for Dummy {
    fn id(&self) -> &str {
      "d"
    }
    fn is_open(&self) -> bool {
      true
    }
    async fn request_raw(&self, _: &str, _: Value) -> philia_util::Result<Value> {
      Ok(Value::Null)
    }
  }
  let ep: Arc<dyn RpcEndpoint> = Arc::new(Dummy);
  let acks = Arc::new(std::sync::Mutex::new(Vec::new()));
  let acks_c = Arc::clone(&acks);

  let release_on_ack = Arc::clone(&release);
  let frame = map
    .execute_frame("id1".into(), "slow".into(), None, ep, move |time| {
      acks_c.lock().unwrap().push(time);
      release_on_ack.notify_one();
    })
    .await;
  assert_eq!(*acks.lock().unwrap(), vec![Some(5.0)]);
  assert_eq!(
    frame,
    Frame::Response {
      id: "id1".into(),
      data: Some(json!("done")),
    }
  );
}

#[tokio::test]
async fn test_reply_cache_ttl_and_session_reset() {
  let mut cache = ReplyCache::new(Duration::from_millis(40));
  let epoch0 = cache.session();
  assert!(cache.begin_or_get("req-1").is_none());
  assert!(matches!(
    cache.begin_or_get("req-1"),
    Some(CacheState::InFlight {
      acknowledged: false,
      ..
    })
  ));
  assert!(cache.mark_acknowledged(epoch0, "req-1", Some(10.0)));
  assert!(matches!(
    cache.begin_or_get("req-1"),
    Some(CacheState::InFlight {
      acknowledged: true,
      time: Some(10.0)
    })
  ));
  let resp = Frame::Response {
    id: "req-1".into(),
    data: Some(json!("cached")),
  };
  assert!(cache.complete(epoch0, "req-1", resp.clone()));
  assert!(matches!(
    cache.begin_or_get("req-1"),
    Some(CacheState::Completed { .. })
  ));

  wait_until(Duration::from_secs(2), || {
    cache.begin_or_get("req-1").is_none()
  })
  .await;

  cache.reset_session();
  assert!(!cache.complete(epoch0, "req-1", resp));
}

#[tokio::test]
async fn test_tcp_ipv4_bidirectional_rpc() {
  let srv_handle = HandleMap::new();
  srv_handle.set("add", |params, ep| async move {
    let a = params["a"].as_i64().unwrap_or(0);
    let b = params["b"].as_i64().unwrap_or(0);
    // Also verify server->client callback inside handler.
    let bonus = ep.request_raw("clientBonus", json!(null)).await?;
    Ok(json!(a + b + bonus.as_i64().unwrap_or(0)))
  });

  let server = SocketServer::from_defaults(srv_handle);
  server.listen("tcp://127.0.0.1:0").await.expect("listen");
  let addr = server.local_addr().unwrap();

  let cli_handle = HandleMap::new();
  cli_handle.set("clientBonus", |_params, _ep| async move { Ok(json!(10)) });
  let client = SocketClient::from_defaults(cli_handle);
  client
    .connect(&format!("tcp://{addr}"))
    .await
    .expect("connect");

  let res = client
    .request_raw("add", json!({ "a": 5, "b": 7 }))
    .await
    .expect("add");
  assert_eq!(res, json!(22));

  // Direct server->client RPC call.
  let clients = server.clients();
  assert_eq!(clients.len(), 1);
  let cb = clients[0]
    .request("clientBonus", Value::Null)
    .await
    .unwrap();
  assert_eq!(cb, json!(10));

  client.close().await;
  server.close().await;
}

#[tokio::test]
async fn test_tcp_ipv6_loopback_rpc() {
  let srv_handle = HandleMap::new();
  srv_handle.set("ping6", |_p, _ep| async move { Ok(json!("pong6")) });
  let server = SocketServer::from_defaults(srv_handle);
  if server.listen("tcp://[::1]:0").await.is_err() {
    // IPv6 loopback disabled in container.
    return;
  }
  let addr = server.local_addr().unwrap();
  let client = SocketClient::from_defaults(HandleMap::new());
  client
    .connect(&format!("tcp://[::1]:{}", addr.port()))
    .await
    .expect("connect ipv6");
  let res = client.request_raw("ping6", Value::Null).await.unwrap();
  assert_eq!(res, json!("pong6"));
  client.close().await;
  server.close().await;
}

#[tokio::test]
async fn test_tcp_handshake_with_trailing_rpc_frame_drained() {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let addr = listener.local_addr().unwrap();

  let server_task = tokio::spawn(async move {
    let (mut stream, _) = listener.accept().await.unwrap();
    let hs_enc = Encoder::default_handshake();
    let mut dec = FrameDecoder::new();
    let mut buf = [0u8; 4096];
    let remote_meta: MetaInfo = loop {
      if let Some(frame) = dec.next_frame() {
        break hs_enc.decode(&frame).unwrap();
      }
      let n = stream.read(&mut buf).await.unwrap();
      dec.push(&buf[..n]);
    };

    let server_meta = MetaInfo::default_server();
    let data_enc = Encoder::negotiate(
      &server_meta.encoders_config(),
      &remote_meta.encoders_config(),
    )
    .unwrap();
    let hs_bytes = hs_enc.encode(&server_meta).unwrap();
    let req = Frame::Request {
      id: "early-1".into(),
      name: "greet".into(),
      data: Some(json!("joined")),
    };
    let req_bytes = data_enc.encode(&req).unwrap();

    // Concatenate handshake + first RPC frame in a SINGLE write.
    let mut combined = encode_framed(&hs_bytes);
    combined.extend_from_slice(&encode_framed(&req_bytes));
    stream.write_all(&combined).await.unwrap();
    stream.flush().await.unwrap();

    // Expect client's response to the early RPC frame.
    let resp_bytes = loop {
      if let Some(frame) = dec.next_frame() {
        break frame;
      }
      let n = stream.read(&mut buf).await.unwrap();
      assert!(n > 0, "unexpected EOF waiting for early response");
      dec.push(&buf[..n]);
    };
    let resp: Frame = data_enc.decode(&resp_bytes).unwrap();
    assert_eq!(
      resp,
      Frame::Response {
        id: "early-1".into(),
        data: Some(json!("hi:joined")),
      }
    );
  });

  let cli_handle = HandleMap::new();
  cli_handle.set("greet", |params, _ep| async move {
    Ok(json!(format!("hi:{}", params.as_str().unwrap_or(""))))
  });
  let client = SocketClient::from_defaults(cli_handle);
  client.connect(&format!("tcp://{addr}")).await.unwrap();
  server_task.await.unwrap();
  client.close().await;
}

#[tokio::test]
async fn test_tcp_handshake_version_mismatch_rejected() {
  let mut bad_meta = MetaInfo::default_server();
  bad_meta.version = 99;
  let opts = ConnectOptions::default().with_meta(bad_meta);
  let server = SocketServer::new(HandleMap::new(), opts, None);
  server.listen("tcp://127.0.0.1:0").await.unwrap();
  let addr = server.local_addr().unwrap();

  let client = SocketClient::from_defaults(HandleMap::new());
  let err = client.connect(&format!("tcp://{addr}")).await.unwrap_err();
  assert_eq!(err.name, "ProtocolError");
  server.close().await;
}

#[tokio::test]
async fn test_tcp_handshake_early_close_rejected() {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let addr = listener.local_addr().unwrap();
  let server_task = tokio::spawn(async move {
    let (stream, _) = listener.accept().await.unwrap();
    drop(stream);
  });
  let client = SocketClient::from_defaults(HandleMap::new());
  let err = client.connect(&format!("tcp://{addr}")).await.unwrap_err();
  assert!(err.message.contains("closed") || err.name == "IoError" || err.name == "Error");
  server_task.await.unwrap();
}

#[tokio::test]
async fn test_tcp_overlapping_connect_rejected() {
  let server = SocketServer::from_defaults(HandleMap::new());
  server.listen("tcp://127.0.0.1:0").await.unwrap();
  let addr = server.local_addr().unwrap();

  let client = SocketClient::from_defaults(HandleMap::new());
  client.connect(&format!("tcp://{addr}")).await.unwrap();
  let err = client.connect(&format!("tcp://{addr}")).await.unwrap_err();
  assert!(err.message.contains("already open"));
  client.close().await;
  server.close().await;
}

#[tokio::test]
async fn test_tcp_connection_limit_enforced() {
  let server = SocketServer::new(HandleMap::new(), ConnectOptions::default(), Some(1));
  server.listen("tcp://127.0.0.1:0").await.unwrap();
  let addr = server.local_addr().unwrap();

  let c1 = SocketClient::from_defaults(HandleMap::new());
  c1.connect(&format!("tcp://{addr}")).await.unwrap();

  wait_until(Duration::from_secs(2), || server.client_count() == 1).await;

  let c2 = SocketClient::from_defaults(HandleMap::new());
  let res = c2.connect(&format!("tcp://{addr}")).await;
  assert!(res.is_err());

  c1.close().await;
  server.close().await;
}

#[tokio::test]
async fn test_tcp_retry_reuses_request_id_and_reply_cache() {
  let executions = Arc::new(AtomicUsize::new(0));
  let exec_c = Arc::clone(&executions);
  let srv_handle = HandleMap::new();
  srv_handle.set("charge", move |_p, _ep| {
    let count = exec_c.fetch_add(1, Ordering::SeqCst) + 1;
    async move { Ok(json!({ "count": count })) }
  });
  let server = SocketServer::from_defaults(srv_handle);
  server.listen("tcp://127.0.0.1:0").await.unwrap();
  let addr = server.local_addr().unwrap();

  // Raw TCP peer sends the same request ID twice and verifies handler runs only once.
  let mut stream = TcpStream::connect(addr).await.unwrap();
  let hs_enc = Encoder::default_handshake();
  let local_meta = MetaInfo::default_client();
  write_framed(&mut stream, &hs_enc.encode(&local_meta).unwrap())
    .await
    .unwrap();

  let mut dec = FrameDecoder::new();
  let mut buf = [0u8; 4096];
  let remote_meta: MetaInfo = loop {
    if let Some(frame) = dec.next_frame() {
      break hs_enc.decode(&frame).unwrap();
    }
    let n = stream.read(&mut buf).await.unwrap();
    dec.push(&buf[..n]);
  };
  let enc = Encoder::negotiate(
    &local_meta.encoders_config(),
    &remote_meta.encoders_config(),
  )
  .unwrap();

  let req = Frame::Request {
    id: "dup-id-1".into(),
    name: "charge".into(),
    data: None,
  };
  let req_bytes = enc.encode(&req).unwrap();
  write_framed(&mut stream, &req_bytes).await.unwrap();
  let r1: Frame = loop {
    if let Some(frame) = dec.next_frame() {
      break enc.decode(&frame).unwrap();
    }
    let n = stream.read(&mut buf).await.unwrap();
    dec.push(&buf[..n]);
  };

  // Retry with identical ID.
  write_framed(&mut stream, &req_bytes).await.unwrap();
  let r2: Frame = loop {
    if let Some(frame) = dec.next_frame() {
      break enc.decode(&frame).unwrap();
    }
    let n = stream.read(&mut buf).await.unwrap();
    dec.push(&buf[..n]);
  };
  assert_eq!(r1, r2);
  assert_eq!(executions.load(Ordering::SeqCst), 1);

  drop(stream);
  server.close().await;
}

#[tokio::test]
async fn test_tcp_ack_wait_override_and_no_head_of_line_blocking() {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let addr = listener.local_addr().unwrap();
  let slow_received = Arc::new(tokio::sync::Notify::new());
  let slow_received_srv = Arc::clone(&slow_received);

  let server_task = tokio::spawn(async move {
    let (mut stream, _) = listener.accept().await.unwrap();
    let hs_enc = Encoder::default_handshake();
    let mut dec = FrameDecoder::new();
    let mut buf = [0u8; 4096];
    let remote_meta: MetaInfo = loop {
      if let Some(frame) = dec.next_frame() {
        break hs_enc.decode(&frame).unwrap();
      }
      let n = stream.read(&mut buf).await.unwrap();
      dec.push(&buf[..n]);
    };
    let server_meta = MetaInfo::default_server();
    let enc = Encoder::negotiate(
      &server_meta.encoders_config(),
      &remote_meta.encoders_config(),
    )
    .unwrap();
    write_framed(&mut stream, &hs_enc.encode(&server_meta).unwrap())
      .await
      .unwrap();

    // Receive first request ("slow"), reply with Async ACK (time = 2s).
    let slow_id = loop {
      if let Some(frame) = dec.next_frame()
        && let Frame::Request { id, name, .. } = enc.decode(&frame).unwrap()
      {
        assert_eq!(name, "slow");
        break id;
      }
      let n = stream.read(&mut buf).await.unwrap();
      dec.push(&buf[..n]);
    };
    let ack = Frame::Async {
      id: slow_id.clone(),
      time: Some(2.0),
    };
    write_framed(&mut stream, &enc.encode(&ack).unwrap())
      .await
      .unwrap();
    slow_received_srv.notify_one();

    // Because ACK released the in_flight slot, "fast" must arrive immediately!
    let fast_id = loop {
      if let Some(frame) = dec.next_frame()
        && let Frame::Request { id, name, .. } = enc.decode(&frame).unwrap()
      {
        assert_eq!(name, "fast");
        break id;
      }
      let n = stream.read(&mut buf).await.unwrap();
      dec.push(&buf[..n]);
    };
    let fast_resp = Frame::Response {
      id: fast_id,
      data: Some(json!("fast-ok")),
    };
    write_framed(&mut stream, &enc.encode(&fast_resp).unwrap())
      .await
      .unwrap();

    // Wait longer than client's send timeout (120ms) to confirm ACK postponed retry deadline.
    tokio::time::sleep(Duration::from_millis(220)).await;
    let slow_resp = Frame::Response {
      id: slow_id,
      data: Some(json!("slow-ok")),
    };
    write_framed(&mut stream, &enc.encode(&slow_resp).unwrap())
      .await
      .unwrap();
  });

  let opts = ConnectOptions::default().with_timeout(TimeoutConfig {
    send: Duration::from_millis(120),
    wait: Duration::from_secs(2),
    idle: Duration::from_secs(60),
    retry: 0,
  });
  let client = SocketClient::new(HandleMap::new(), opts);
  client.connect(&format!("tcp://{addr}")).await.unwrap();

  let c1 = Arc::clone(&client);
  let slow_task = tokio::spawn(async move { c1.request_raw("slow", Value::Null).await });
  slow_received.notified().await;
  let fast_res = client.request_raw("fast", Value::Null).await.unwrap();
  assert_eq!(fast_res, json!("fast-ok"));

  let slow_res = slow_task.await.unwrap().unwrap();
  assert_eq!(slow_res, json!("slow-ok"));

  server_task.await.unwrap();
  client.close().await;
}

#[tokio::test]
async fn test_tcp_reconnect_isolates_pending_calls_and_close_cancels() {
  let calls = Arc::new(AtomicUsize::new(0));
  let calls_c = Arc::clone(&calls);
  let srv_handle = HandleMap::new();
  srv_handle.set("ping", move |_p, _ep| {
    calls_c.fetch_add(1, Ordering::SeqCst);
    async move {
      tokio::time::sleep(Duration::from_millis(120)).await;
      Ok(json!("pong"))
    }
  });
  let server = SocketServer::from_defaults(srv_handle);
  server.listen("tcp://127.0.0.1:0").await.unwrap();
  let addr = server.local_addr().unwrap();

  let client = SocketClient::from_defaults(HandleMap::new());
  client
    .connect_with_reconnect(&format!("tcp://{addr}"), Duration::from_millis(50))
    .unwrap();

  wait_until(Duration::from_secs(2), || client.is_open()).await;

  let c1 = Arc::clone(&client);
  let pending = tokio::spawn(async move { c1.request_raw("ping", Value::Null).await });
  tokio::time::sleep(Duration::from_millis(20)).await;

  // Close client cancels reconnect and rejects pending call without replay.
  client.close().await;
  let res = pending.await.unwrap();
  assert!(res.is_err());
  assert!(!client.is_open());

  server.close().await;
}

#[tokio::test]
async fn test_tcp_server_shutdown_closes_active_and_handshaking() {
  let server = SocketServer::from_defaults(HandleMap::new());
  server.listen("tcp://127.0.0.1:0").await.unwrap();
  let addr = server.local_addr().unwrap();

  let client = SocketClient::from_defaults(HandleMap::new());
  client.connect(&format!("tcp://{addr}")).await.unwrap();

  // Open a raw TCP socket that never sends handshake metadata.
  let _stuck = TcpStream::connect(addr).await.unwrap();
  wait_until(Duration::from_secs(2), || {
    server.handshaking_count() == 1 && server.client_count() == 1
  })
  .await;

  tokio::time::timeout(Duration::from_secs(2), server.close())
    .await
    .expect("server close should not hang");
  assert_eq!(server.client_count(), 0);
  assert_eq!(server.handshaking_count(), 0);
  client.close().await;
}

#[tokio::test]
async fn test_websocket_bidirectional_rpc_and_shutdown() {
  let srv_handle = HandleMap::new();
  srv_handle.set("mul", |params, ep| async move {
    let a = params["a"].as_i64().unwrap_or(0);
    let b = params["b"].as_i64().unwrap_or(0);
    let offset = ep.request_raw("offset", Value::Null).await?;
    Ok(json!(a * b + offset.as_i64().unwrap_or(0)))
  });
  let server = WsServer::from_defaults(srv_handle);
  let addr = server.listen("127.0.0.1:0").await.unwrap();

  let cli_handle = HandleMap::new();
  cli_handle.set("offset", |_p, _ep| async move { Ok(json!(3)) });
  let client = WsClient::from_defaults(cli_handle);
  client.connect(&format!("ws://{addr}")).await.unwrap();

  let res = client
    .request_raw("mul", json!({ "a": 6, "b": 7 }))
    .await
    .unwrap();
  assert_eq!(res, json!(45));

  let clients = server.clients();
  assert_eq!(clients.len(), 1);
  assert_eq!(
    clients[0].request("offset", Value::Null).await.unwrap(),
    json!(3)
  );

  client.close().await;
  server.close().await;
}

#[tokio::test]
async fn test_websocket_handshake_mismatch_and_reconnect_cancel() {
  let mut bad_meta = MetaInfo::default_server();
  bad_meta.version = 2;
  let opts = ConnectOptions::default().with_meta(bad_meta);
  let server = WsServer::new(HandleMap::new(), opts, None);
  let addr = server.listen("127.0.0.1:0").await.unwrap();

  let client = WsClient::from_defaults(HandleMap::new());
  let err = client.connect(&format!("ws://{addr}")).await.unwrap_err();
  assert_eq!(err.name, "ProtocolError");

  // Reconnect attempt should be cancelled cleanly by close().
  let client2 = WsClient::from_defaults(HandleMap::new());
  client2
    .connect_with_reconnect(&format!("ws://{addr}"), Duration::from_millis(50))
    .unwrap();
  tokio::time::sleep(Duration::from_millis(20)).await;
  client2.close().await;
  assert!(!client2.is_open());

  server.close().await;
}

#[tokio::test]
async fn test_http_json_get_post_and_error_statuses() {
  let handle = HandleMap::new();
  handle.set("hello", |params, _ep| async move {
    Ok(json!({ "hello": params }))
  });
  handle.set("fail", |_params, _ep| async move {
    Err(PhiliaError::new("CustomError", "nope"))
  });
  let server = HttpRpcServer::from_defaults(handle);
  let addr = server.start("127.0.0.1:0").await.unwrap();
  let base = format!("http://{addr}");

  let raw = reqwest::Client::new();
  // GET
  let resp = raw.get(format!("{base}/hello")).send().await.unwrap();
  assert_eq!(resp.status(), 200);
  let body: Value = resp.json().await.unwrap();
  assert_eq!(body, json!({ "hello": null }));

  // 405 Method Not Allowed on PUT
  let resp = raw.put(format!("{base}/hello")).send().await.unwrap();
  assert_eq!(resp.status(), 405);

  // 404 Not Found on missing handler
  let resp = raw
    .post(format!("{base}/missing"))
    .body("{}")
    .send()
    .await
    .unwrap();
  assert_eq!(resp.status(), 404);

  // 400 Bad Request on invalid JSON
  let resp = raw
    .post(format!("{base}/hello"))
    .header("content-type", "application/json")
    .body("{bad")
    .send()
    .await
    .unwrap();
  assert_eq!(resp.status(), 400);

  // 400 Bad Request on unsupported Content-Encoding
  let resp = raw
    .post(format!("{base}/hello"))
    .header("content-encoding", "brotli-fake")
    .body("abc")
    .send()
    .await
    .unwrap();
  assert_eq!(resp.status(), 400);

  // 500 on handler error
  let client = HttpRpcClient::new(&base);
  let err = client.request_raw("fail", Value::Null).await.unwrap_err();
  assert_eq!(err.name, "CustomError");
  assert_eq!(err.message, "nope");

  // POST JSON
  let ok = client.request_raw("hello", json!("world")).await.unwrap();
  assert_eq!(ok, json!({ "hello": "world" }));

  server.stop().await;
}

#[tokio::test]
async fn test_http_msgpack_and_gzip_and_zstd() {
  let handle = HandleMap::new();
  handle.set("echo", |params, _ep| async move { Ok(params) });
  let server = HttpRpcServer::from_defaults(handle);
  let addr = server.start("127.0.0.1:0").await.unwrap();
  let base = format!("http://{addr}");

  let payload = json!({ "nested": { "arr": [1, 2, 3] }, "text": "compression-test" });

  // MsgPack + no compression
  let mp = HttpRpcClient::new(&base).with_msgpack(true);
  assert_eq!(
    mp.request_raw("echo", payload.clone()).await.unwrap(),
    payload
  );

  // MsgPack + gzip
  let mp_gz = HttpRpcClient::new(&base)
    .with_msgpack(true)
    .with_compress(Some("gzip"));
  assert_eq!(
    mp_gz.request_raw("echo", payload.clone()).await.unwrap(),
    payload
  );

  // JSON + zstd
  let json_zstd = HttpRpcClient::new(&base).with_compress(Some("zstd"));
  assert_eq!(
    json_zstd
      .request_raw("echo", payload.clone())
      .await
      .unwrap(),
    payload
  );

  // Case-insensitive MsgPack with media-type parameter
  let raw = reqwest::Client::new();
  let req_bytes = Codec::MsgPack.encode(&payload).unwrap();
  let resp = raw
    .post(format!("{base}/echo"))
    .header("content-type", "Application/VND.MsgPack; charset=utf-8")
    .body(req_bytes)
    .send()
    .await
    .unwrap();
  assert_eq!(resp.status(), 200);
  let resp_bytes = resp.bytes().await.unwrap();
  let decoded: Value = Codec::MsgPack.decode(&resp_bytes).unwrap();
  assert_eq!(decoded, payload);

  server.stop().await;
}

#[tokio::test]
async fn test_http_async_202_polling_and_shared_inflight_and_ttl() {
  let calls = Arc::new(AtomicUsize::new(0));
  let calls_c = Arc::clone(&calls);
  let first_gate = Arc::new(tokio::sync::Notify::new());
  let first_gate_handler = Arc::clone(&first_gate);
  let handle = HandleMap::new().with_async_threshold(Duration::from_millis(15));
  handle.set("job", move |params, _ep| {
    let count = calls_c.fetch_add(1, Ordering::SeqCst) + 1;
    let gate = Arc::clone(&first_gate_handler);
    async move {
      if count == 1 {
        gate.notified().await;
      } else {
        tokio::time::sleep(Duration::from_millis(40)).await;
      }
      Ok(json!({ "count": count, "input": params }))
    }
  });

  let server = HttpRpcServer::new(handle, Duration::from_millis(120));
  let addr = server.start("127.0.0.1:0").await.unwrap();
  let base = format!("http://{addr}");

  // First verify raw 202 Accepted is returned for ?id=...&async while handler waits on gate.
  let raw = reqwest::Client::new();
  let first = raw
    .post(format!("{base}/job?id=shared-1&async"))
    .header("content-type", "application/json")
    .body(r#""task""#)
    .send()
    .await
    .unwrap();
  assert_eq!(first.status(), 202);

  // Release gate after polling starts so concurrent client observes in-flight -> 200 completion.
  let release_task = tokio::spawn({
    let gate = Arc::clone(&first_gate);
    async move {
      tokio::time::sleep(Duration::from_millis(30)).await;
      gate.notify_waiters();
    }
  });
  let client = HttpRpcClient::new(&base).with_async_polling(true, Duration::from_millis(15));
  let res = client
    .call_with_id("job", json!("task"), "shared-1")
    .await
    .unwrap();
  release_task.await.unwrap();
  assert_eq!(res, json!({ "count": 1, "input": "task" }));
  assert_eq!(calls.load(Ordering::SeqCst), 1);

  // Immediate repeat hits cache.
  let cached = client
    .call_with_id("job", json!("task"), "shared-1")
    .await
    .unwrap();
  assert_eq!(cached, json!({ "count": 1, "input": "task" }));
  assert_eq!(calls.load(Ordering::SeqCst), 1);

  // After idle TTL expires, same ID re-executes.
  tokio::time::sleep(Duration::from_millis(220)).await;
  let fresh = client
    .call_with_id("job", json!("task"), "shared-1")
    .await
    .unwrap();
  assert_eq!(fresh, json!({ "count": 2, "input": "task" }));
  assert_eq!(calls.load(Ordering::SeqCst), 2);

  server.stop().await;
}

#[test]
fn test_msgpack_raw_bin_and_non_string_map_keys_decode_compat() {
  // Construct a MsgPack map matching TS @msgpack/msgpack output where Buffer/Uint8Array
  // is encoded as MsgPack bin and integer map keys may appear.
  let mut buf = Vec::new();
  // fixmap with 4 entries: { "id": "b1", "code": 0, "name": "upload", "data": { "bin": <raw bin>, 7: "seven" } }
  buf.push(0x84);
  rmp_serde::encode::write(&mut buf, "id").unwrap();
  rmp_serde::encode::write(&mut buf, "b1").unwrap();
  rmp_serde::encode::write(&mut buf, "code").unwrap();
  rmp_serde::encode::write(&mut buf, &0u8).unwrap();
  rmp_serde::encode::write(&mut buf, "name").unwrap();
  rmp_serde::encode::write(&mut buf, "upload").unwrap();
  rmp_serde::encode::write(&mut buf, "data").unwrap();
  // inner fixmap with 2 entries
  buf.push(0x82);
  rmp_serde::encode::write(&mut buf, "bin").unwrap();
  // MsgPack bin8 (0xc4), length 4, payload [0xDE, 0xAD, 0xBE, 0xEF]
  buf.extend_from_slice(&[0xc4, 4, 0xDE, 0xAD, 0xBE, 0xEF]);
  // numeric key 7 -> "seven"
  buf.push(0x07);
  rmp_serde::encode::write(&mut buf, "seven").unwrap();

  let enc = Encoder::new(Codec::MsgPack, Transform::None);
  let frame: Frame = enc.decode(&buf).expect("MsgPack raw bin frame decode");
  match frame {
    Frame::Request { id, name, data } => {
      assert_eq!(id, "b1");
      assert_eq!(name, "upload");
      let d = data.expect("data present");
      assert_eq!(d["bin"], json!("base64://3q2+7w=="));
      assert_eq!(d["7"], json!("seven"));
    }
    other => panic!("expected Request frame, got {other:?}"),
  }
}

#[test]
fn test_error_frame_lenient_deserialization() {
  // Missing name/message and non-string error object from third-party JS peers
  let raw = json!({
    "id": "e1",
    "code": 3,
    "data": {
      "error": { "errno": -2, "code": "ENOENT" }
    }
  });
  let frame: Frame = serde_json::from_value(raw).expect("lenient error frame");
  match frame {
    Frame::Error { id, data } => {
      assert_eq!(id, "e1");
      assert_eq!(data.name, "Error");
      assert_eq!(data.message, "");
      assert!(data.error.as_deref().unwrap_or("").contains("ENOENT"));
    }
    other => panic!("expected Error frame, got {other:?}"),
  }
}

#[tokio::test]
async fn test_default_async_ack_and_idle_heartbeat_and_lifecycle_callbacks() {
  let connected_count = Arc::new(AtomicUsize::new(0));
  let closed_count = Arc::new(AtomicUsize::new(0));

  let srv_handle = HandleMap::new();
  srv_handle.set("slowOp", |_params, _ep| async move {
    tokio::time::sleep(Duration::from_millis(550)).await;
    Ok(json!("completed"))
  });

  let srv_opts = ConnectOptions::default();
  let server = SocketServer::new(srv_handle, srv_opts, Some(16));
  server.listen("tcp://127.0.0.1:0").await.unwrap();
  let addr = server.local_addr().unwrap();

  let cc = Arc::clone(&connected_count);
  let cl = Arc::clone(&closed_count);
  let cli_opts = ConnectOptions::default()
    .with_timeout(TimeoutConfig {
      send: Duration::from_millis(150),
      // Set wait comfortably above the 200ms default Frame::Async timer and below
      // slowOp (550ms) so shared CI runners do not flake on timer jitter.
      wait: Duration::from_millis(380),
      idle: Duration::from_millis(80),
      retry: 1,
    })
    .with_on_connected(move || {
      cc.fetch_add(1, Ordering::SeqCst);
    })
    .with_on_closed(move || {
      cl.fetch_add(1, Ordering::SeqCst);
    });

  let cli_handle = HandleMap::new();
  let heartbeats_seen = Arc::new(AtomicUsize::new(0));
  let hb = Arc::clone(&heartbeats_seen);
  cli_handle.set("heartbeat", move |_p, _ep| {
    hb.fetch_add(1, Ordering::SeqCst);
    async move { Ok(Value::Null) }
  });

  let client = SocketClient::new(cli_handle, cli_opts);
  client.connect(&format!("tcp://{addr}")).await.unwrap();
  assert_eq!(connected_count.load(Ordering::SeqCst), 1);

  // Verify default 200ms Async ACK extends client deadline past 235ms wait window.
  let res = client.request_raw("slowOp", Value::Null).await.unwrap();
  assert_eq!(res, json!("completed"));

  // Allow idle timer (80ms) to fire at least one heartbeat without dropping connection.
  tokio::time::sleep(Duration::from_millis(140)).await;
  assert!(client.is_open());

  client.close().await;
  wait_until(Duration::from_secs(2), || {
    closed_count.load(Ordering::SeqCst) >= 1
  })
  .await;
  server.close().await;
}

#[tokio::test]
async fn test_local_ipc_resolution_and_abstract_uds_roundtrip() {
  let tmp = std::env::temp_dir().join(format!("philia-ipc-{}", philia_util::new_ulid()));
  let nested = tmp.join("Project/App/Bot");
  let impl_dir = tmp.join("Project/Impl/Mock");
  std::fs::create_dir_all(&nested).unwrap();
  std::fs::create_dir_all(&impl_dir).unwrap();

  let server_target = impl_dir.join("Philia").to_string_lossy().into_owned();
  let client_rel_target = nested
    .join("../../Impl/Mock/Philia")
    .to_string_lossy()
    .into_owned();

  let srv_handle = HandleMap::new();
  srv_handle.set("ping", |_p, _ep| async move { Ok(json!("ipc-pong")) });
  let server = SocketServer::new(srv_handle, ConnectOptions::default(), Some(8));
  server.listen(&server_target).await.unwrap();

  let client = SocketClient::new(HandleMap::new(), ConnectOptions::default());
  // Relative `..` segments normalize lexically to the exact same abstract/filesystem IPC address.
  client.connect(&client_rel_target).await.unwrap();
  assert_eq!(
    client.request_raw("ping", Value::Null).await.unwrap(),
    json!("ipc-pong")
  );

  client.close().await;
  server.close().await;

  #[cfg(unix)]
  {
    let short_sock = format!(
      "unix:///tmp/ph-unix-{}.sock",
      &philia_util::new_ulid()[16..]
    );
    let fs_handle = HandleMap::new();
    fs_handle.set("ping", |_p, _ep| async move { Ok(json!("unix-fs-pong")) });
    let fs_srv = SocketServer::new(fs_handle, ConnectOptions::default(), Some(4));
    fs_srv.listen(&short_sock).await.unwrap();
    let fs_cli = SocketClient::new(HandleMap::new(), ConnectOptions::default());
    fs_cli.connect(&short_sock).await.unwrap();
    assert_eq!(
      fs_cli.request_raw("ping", Value::Null).await.unwrap(),
      json!("unix-fs-pong")
    );
    fs_cli.close().await;
    fs_srv.close().await;
  }

  let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_http_bearer_auth_base_path_and_null_get_requests() {
  let seen_methods = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
  let handle = HandleMap::new();
  handle.set("getVersion", |_params, _ep| async move {
    Ok(json!({ "version": "1.0.0" }))
  });
  handle.set("echoObj", |params, _ep| async move { Ok(params) });
  let _ = seen_methods;

  let server = HttpRpcServer::from_defaults(handle)
    .with_path(Some("/philia/rpc".to_string()))
    .with_access_token(Some("secret-token-123".to_string()));
  let addr = server.start("127.0.0.1:0").await.unwrap();
  let base_url = format!("http://{addr}/philia/rpc");

  // Missing token -> 401 Unauthorized
  let unauth = HttpRpcClient::new(&base_url);
  let err = unauth
    .request_raw("getVersion", Value::Null)
    .await
    .unwrap_err();
  assert!(err.name == "UnauthorizedError" || err.message.contains("Unauthorized"));

  // Wrong token -> 401 Unauthorized
  let wrong = HttpRpcClient::new(&base_url).with_access_token(Some("wrong".to_string()));
  assert!(wrong.request_raw("getVersion", Value::Null).await.is_err());

  // Valid Bearer token -> 200 OK for both GET (Value::Null) and POST (object)
  let authed =
    HttpRpcClient::new(&base_url).with_access_token(Some("secret-token-123".to_string()));
  assert_eq!(
    authed.request_raw("getVersion", Value::Null).await.unwrap(),
    json!({ "version": "1.0.0" })
  );
  assert_eq!(
    authed
      .request_raw("echoObj", json!({ "k": "v" }))
      .await
      .unwrap(),
    json!({ "k": "v" })
  );

  server.stop().await;
}

#[test]
fn test_cross_platform_windows_lexical_normalization_and_named_pipe_format() {
  use philia_connect::socket::{
    format_windows_named_pipe, normalize_lexical_path, normalize_windows_lexical_str,
    strip_ipc_uri_prefix,
  };
  use std::path::Path;

  // Drive letters, mixed `/` and `\`, `.` and `..`, and trailing slashes
  assert_eq!(
    normalize_windows_lexical_str(r"D:/work\Project/Impl\../App/Bot/Philia/"),
    r"D:\work\Project\App\Bot\Philia"
  );
  assert_eq!(normalize_windows_lexical_str(r"c:\a\b\..\..\.."), r"c:\");
  // UNC paths cannot pop above `\\server\share\`
  assert_eq!(
    normalize_windows_lexical_str(r"\\server\share\dir\..\Philia\"),
    r"\\server\share\Philia"
  );
  assert_eq!(
    normalize_windows_lexical_str(r"\\server\share\..\.."),
    r"\\server\share\"
  );

  // Named pipe formatting matches Node.js `Path.join("\\?\pipe", Path.resolve(path))`
  assert_eq!(
    format_windows_named_pipe(r"D:/workspace/Project/Impl/NapCat/Philia/"),
    r"\\?\pipe\D:\workspace\Project\Impl\NapCat\Philia"
  );
  assert_eq!(
    format_windows_named_pipe(r"\\server\share\Project\Philia"),
    r"\\?\pipe\server\share\Project\Philia"
  );
  assert_eq!(
    format_windows_named_pipe(r"\\?\pipe\already-prefixed"),
    r"\\?\pipe\already-prefixed"
  );

  // Relative `..` preservation when input is unrooted
  assert_eq!(
    normalize_lexical_path(Path::new("../Impl/Philia")),
    Path::new("../Impl/Philia")
  );
  assert_eq!(
    strip_ipc_uri_prefix("file:///tmp/philia%20test.sock"),
    Path::new("/tmp/philia test.sock")
  );
}

#[cfg(unix)]
#[tokio::test]
async fn test_filesystem_unix_socket_protects_regular_files_and_cleans_up_on_close() {
  use std::path::PathBuf;

  let short_id = &philia_util::new_ulid()[16..];
  let regular_file = PathBuf::from(format!("/tmp/ph-reg-{short_id}"));
  std::fs::write(&regular_file, b"do-not-delete").unwrap();

  // Binding `unix://` over an existing regular file MUST fail rather than unlinking user data.
  let guard_srv = SocketServer::from_defaults(HandleMap::new());
  let bind_res = guard_srv
    .listen(&format!("unix://{}", regular_file.display()))
    .await;
  assert!(bind_res.is_err());
  assert_eq!(std::fs::read(&regular_file).unwrap(), b"do-not-delete");
  let _ = std::fs::remove_file(&regular_file);

  // Binding `unix://` creates a socket file, allows Linux abstract-to-filesystem fallback when client
  // omits `unix://`, and deterministically removes the socket file when `close()` completes.
  let sock_file = PathBuf::from(format!("/tmp/ph-fs-{short_id}.sock"));
  let explicit_target = format!("unix://{}", sock_file.display());
  let handle = HandleMap::new();
  handle.set("ping", |_p, _ep| async move { Ok(json!("fs-fallback-ok")) });
  let srv = SocketServer::from_defaults(handle);
  srv.listen(&explicit_target).await.unwrap();
  assert!(sock_file.exists());

  let cli = SocketClient::from_defaults(HandleMap::new());
  cli.connect(&sock_file.to_string_lossy()).await.unwrap();
  assert_eq!(
    cli.request_raw("ping", Value::Null).await.unwrap(),
    json!("fs-fallback-ok")
  );
  cli.close().await;
  srv.close().await;
  assert!(
    !sock_file.exists(),
    "SocketServer::close() should deterministically unlink filesystem UDS"
  );
}

#[test]
fn test_ipc_uri_percent_decoding_drive_unc_and_malformed_sequences() {
  use philia_connect::socket::{
    decode_ipc_uri_str, format_windows_named_pipe, has_unix_uri_scheme, strip_ipc_uri_prefix,
  };
  use std::path::Path;

  assert!(has_unix_uri_scheme("unix:///tmp/a.sock"));
  assert!(has_unix_uri_scheme("UNIX:///tmp/a.sock"));
  assert!(has_unix_uri_scheme("\0unix:///tmp/a.sock"));
  assert!(!has_unix_uri_scheme("file:///tmp/a.sock"));

  // Drive-less POSIX `file://` and `unix://` URIs
  assert_eq!(
    strip_ipc_uri_prefix("file:///tmp/philia%20test.sock"),
    Path::new("/tmp/philia test.sock")
  );
  assert_eq!(
    strip_ipc_uri_prefix("file://localhost/tmp/philia%20%E6%B5%8B%E8%AF%95.sock"),
    Path::new("/tmp/philia 测试.sock")
  );
  assert_eq!(
    strip_ipc_uri_prefix("unix:///tmp/philia%20test.sock"),
    Path::new("/tmp/philia test.sock")
  );
  assert_eq!(
    strip_ipc_uri_prefix("\0file:///tmp/philia%20test.sock"),
    Path::new("/tmp/philia test.sock")
  );

  // Relative `unix://` paths stay relative (never misclassified as UNC authority)
  assert_eq!(
    strip_ipc_uri_prefix("unix://run/my%20dir/a.sock"),
    Path::new("run/my dir/a.sock")
  );

  // Windows drive paths (`file:///C:/...` and `unix:///C:/...`)
  assert_eq!(
    strip_ipc_uri_prefix("file:///C:/my%20dir/a.sock"),
    Path::new("C:/my dir/a.sock")
  );
  assert_eq!(
    strip_ipc_uri_prefix("unix:///C:/my%20dir/a.sock"),
    Path::new("C:/my dir/a.sock")
  );
  assert_eq!(
    decode_ipc_uri_str("file:///C:/my%20dir/%E4%B8%AD%E6%96%87.sock", true),
    r"C:\my dir\中文.sock"
  );
  assert_eq!(
    decode_ipc_uri_str("unix:///c%3A/my%20dir/a.sock", true),
    r"c:\my dir\a.sock"
  );
  assert_eq!(
    format_windows_named_pipe(
      &strip_ipc_uri_prefix("file:///C:/my%20dir/a.sock").to_string_lossy()
    ),
    r"\\?\pipe\C:\my dir\a.sock"
  );

  // UNC paths (`file://server/share/...`, `file:////server/share/...`, `unix:////server/share/...`)
  assert_eq!(
    strip_ipc_uri_prefix("file://server/share/my%20dir/a.sock")
      .to_string_lossy()
      .replace('\\', "/"),
    "//server/share/my dir/a.sock"
  );
  assert_eq!(
    decode_ipc_uri_str("file://server/share/my%20dir/a.sock", true),
    r"\\server\share\my dir\a.sock"
  );
  assert_eq!(
    decode_ipc_uri_str("file:////server/share/my%20dir/a.sock", true),
    r"\\server\share\my dir\a.sock"
  );
  assert_eq!(
    decode_ipc_uri_str("unix:////server/share/my%20dir/a.sock", true),
    r"\\server\share\my dir\a.sock"
  );
  assert_eq!(
    format_windows_named_pipe(
      &strip_ipc_uri_prefix("file://server/share/my%20dir/a.sock").to_string_lossy()
    ),
    r"\\?\pipe\server\share\my dir\a.sock"
  );

  // Malformed `%` sequences preserve literal `%` safely, and non-URI paths stay untouched
  assert_eq!(
    strip_ipc_uri_prefix("file:///tmp/100%_raw%2/a%ZZb%20ok%.sock"),
    Path::new("/tmp/100%_raw%2/a%ZZb ok%.sock")
  );
  assert_eq!(
    strip_ipc_uri_prefix("unix:///tmp/%FF%20100%.sock"),
    Path::new("/tmp/%FF 100%.sock")
  );
  assert_eq!(
    strip_ipc_uri_prefix("/tmp/literal%20path.sock"),
    Path::new("/tmp/literal%20path.sock")
  );
}

#[cfg(unix)]
#[tokio::test]
async fn test_overlong_unix_socket_fallback_and_symlink_ancestor_roundtrip() {
  use philia_connect::socket::{
    MAX_UNIX_SOCKET_PATH_LEN, canonicalize_existing_ancestor, unix_socket_bind_path,
  };
  use std::os::unix::ffi::OsStrExt;

  let id = philia_util::new_ulid();
  let root = std::env::temp_dir().join(format!("philia-long-uds-{id}"));
  let real_dir = root.join("real");
  let link_dir = root.join("link");
  std::fs::create_dir_all(&real_dir).unwrap();
  std::os::unix::fs::symlink(&real_dir, &link_dir).unwrap();

  let suffix = format!("{}/{}/Manager/Philia.sock", "a".repeat(56), "b".repeat(56));
  let via_real = real_dir.join(&suffix);
  let via_link = link_dir.join(&suffix);
  assert!(
    via_real.as_os_str().as_bytes().len() > 130,
    "expected >130-byte logical socket path"
  );

  let canon_real = canonicalize_existing_ancestor(&via_real);
  let canon_link = canonicalize_existing_ancestor(&via_link);
  assert_eq!(canon_real, canon_link);

  let bind_real = unix_socket_bind_path(&via_real);
  let bind_link = unix_socket_bind_path(&via_link);
  assert_eq!(bind_real, bind_link);
  assert!(bind_real.as_os_str().as_bytes().len() <= MAX_UNIX_SOCKET_PATH_LEN);

  let srv_handle = HandleMap::new();
  srv_handle.set("ping", |_p, _ep| async move { Ok(json!("overlong-ok")) });
  let srv = SocketServer::from_defaults(srv_handle);
  srv
    .listen(&format!("unix://{}", via_real.display()))
    .await
    .unwrap();
  assert!(bind_real.exists());

  // Connect via the symlinked overlong path to verify identical fallback resolution across aliases.
  let cli = SocketClient::from_defaults(HandleMap::new());
  cli
    .connect(&format!("unix://{}", via_link.display()))
    .await
    .unwrap();
  assert_eq!(
    cli.request_raw("ping", Value::Null).await.unwrap(),
    json!("overlong-ok")
  );

  cli.close().await;
  srv.close().await;
  assert!(
    !bind_real.exists(),
    "SocketServer::close() should unlink overlong fallback socket"
  );
  let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn auth_helpers_and_boot_id() {
  use philia_connect::{constant_time_eq, hmac_sha256_hex, process_boot_id, redact_query_token};
  let id1 = process_boot_id();
  let id2 = process_boot_id();
  assert!(!id1.is_empty());
  assert_eq!(id1, id2);
  assert!(constant_time_eq("secret", "secret"));
  assert!(!constant_time_eq("secret", "secreu"));
  assert!(!constant_time_eq("secret", "short"));
  let mac = hmac_sha256_hex("key", "msg");
  assert_eq!(mac.len(), 64);
  assert_eq!(mac, hmac_sha256_hex("key", "msg"));
  assert_ne!(mac, hmac_sha256_hex("key2", "msg"));
  assert_eq!(
    redact_query_token("/ws?access_token=topsecret&foo=bar"),
    "/ws?access_token=[REDACTED]&foo=bar"
  );
  assert_eq!(redact_query_token("/ws?token=abc"), "/ws?token=[REDACTED]");
}

#[tokio::test]
async fn websocket_access_token_enforced() {
  use philia_connect::{ConnectOptions, RpcEndpoint, WsClient, WsServer};
  let srv = WsServer::new(
    HandleMap::new(),
    ConnectOptions::default().with_access_token(Some("tok123")),
    None,
  );
  let addr = srv.listen("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{addr}");

  // Missing token rejected
  let cli_missing = WsClient::new(HandleMap::new(), ConnectOptions::default());
  assert!(cli_missing.connect(&url).await.is_err());

  // Wrong token rejected
  let cli_wrong = WsClient::new(
    HandleMap::new(),
    ConnectOptions::default().with_access_token(Some("wrong")),
  );
  assert!(cli_wrong.connect(&url).await.is_err());

  // Matching token succeeds
  let cli_ok = WsClient::new(
    HandleMap::new(),
    ConnectOptions::default().with_access_token(Some("tok123")),
  );
  cli_ok.connect(&url).await.unwrap();
  assert!(cli_ok.is_open());

  cli_ok.close().await;
  srv.close().await;
}

#[tokio::test]
async fn socket_access_token_enforced() {
  let root = std::env::temp_dir().join(format!(
    "philia-sock-auth-{}",
    std::time::SystemTime::now()
      .duration_since(std::time::UNIX_EPOCH)
      .unwrap()
      .as_nanos()
  ));
  std::fs::create_dir_all(&root).unwrap();
  let sock_path = root.join("auth.sock");
  let target = sock_path.to_string_lossy().to_string();

  let server_handles = HandleMap::new();
  server_handles.set("ping", |_data, _meta| Box::pin(async { Ok(json!("pong")) }));
  let srv = SocketServer::new(
    server_handles,
    ConnectOptions::default().with_access_token(Some("sock-secret")),
    None,
  );
  srv.listen(&target).await.unwrap();

  let cli_bad = SocketClient::new(
    HandleMap::new(),
    ConnectOptions::default().with_access_token(Some("bad")),
  );
  let bad_res = cli_bad.connect(&target).await;
  assert!(bad_res.is_err() || cli_bad.request_raw("ping", Value::Null).await.is_err());

  let cli_ok = SocketClient::new(
    HandleMap::new(),
    ConnectOptions::default().with_access_token(Some("sock-secret")),
  );
  cli_ok.connect(&target).await.unwrap();
  assert_eq!(
    cli_ok.request_raw("ping", Value::Null).await.unwrap(),
    json!("pong")
  );

  cli_ok.close().await;
  srv.close().await;
  let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn http_sse_events_publish_and_resync() {
  use philia_connect::HttpRpcServer;
  use tokio::io::{AsyncReadExt, AsyncWriteExt};

  let srv = HttpRpcServer::from_defaults(HandleMap::new())
    .with_path(Some("/api"))
    .with_access_token(Some("sse-tok"));
  let addr = srv.start("127.0.0.1:0").await.unwrap();

  // Unauthorized rejected with 401
  let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
  stream
    .write_all(b"GET /api/events HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
    .await
    .unwrap();
  let mut buf = vec![0u8; 512];
  let n = stream.read(&mut buf).await.unwrap();
  let resp = String::from_utf8_lossy(&buf[..n]);
  assert!(resp.contains("401"), "expected 401, got: {resp}");

  // Publish an event and read it via SSE stream
  let seq = srv.publish_event("receiveEvent", json!({ "ok": true }));
  assert!(seq >= 1);

  let mut sse_stream = tokio::net::TcpStream::connect(addr).await.unwrap();
  sse_stream
    .write_all(
      b"GET /api/events?resume_from_seq=0 HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer sse-tok\r\n\r\n",
    )
    .await
    .unwrap();
  let mut body = String::new();
  let mut sse_buf = vec![0u8; 2048];
  let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
  while !body.contains("receiveEvent") {
    let remain = deadline.saturating_duration_since(tokio::time::Instant::now());
    assert!(
      !remain.is_zero(),
      "timed out waiting for SSE event; got: {body}"
    );
    let n = tokio::time::timeout(remain, sse_stream.read(&mut sse_buf))
      .await
      .expect("SSE read timeout")
      .unwrap();
    if n == 0 {
      break;
    }
    body.push_str(&String::from_utf8_lossy(&sse_buf[..n]));
  }
  drop(sse_stream);
  assert!(body.contains("200 OK"), "expected 200 OK, got: {body}");
  assert!(
    body.contains("text/event-stream"),
    "expected text/event-stream, got: {body}"
  );
  assert!(
    body.contains("receiveEvent"),
    "expected replayed event in body, got: {body}"
  );

  srv.stop().await;
}

#[test]
fn frame_decoder_enforces_handshake_and_post_handshake_budgets() {
  use philia_connect::socket::framing::{MAX_FRAME_BYTES, MAX_HANDSHAKE_FRAME_BYTES};

  let mut hs = FrameDecoder::with_max_frame_bytes(MAX_HANDSHAKE_FRAME_BYTES);
  let oversized = (MAX_HANDSHAKE_FRAME_BYTES as u32 + 1).to_be_bytes();
  hs.try_push(&oversized).unwrap();
  assert!(hs.try_next_frame().is_err());

  let mut hs_cont = FrameDecoder::with_max_frame_bytes(MAX_HANDSHAKE_FRAME_BYTES);
  hs_cont.try_push(&u32::MAX.to_be_bytes()).unwrap();
  assert!(hs_cont.try_next_frame().is_err());

  let mut hs_buf = FrameDecoder::with_max_frame_bytes(1024);
  assert!(hs_buf.try_push(&vec![0u8; 1029]).is_err());

  let mut post = FrameDecoder::with_max_frame_bytes(MAX_FRAME_BYTES);
  post
    .try_push(&(MAX_FRAME_BYTES as u32 + 1).to_be_bytes())
    .unwrap();
  assert!(post.try_next_frame().is_err());
}

#[tokio::test]
async fn socket_server_enforces_max_handshaking_and_rejects_oversized_handshake() {
  let handle = HandleMap::new();
  handle.set("ping", |_params, _ctx| async { Ok(json!("pong")) });

  let server = SocketServer::new(
    handle,
    ConnectOptions::default().with_timeout(TimeoutConfig {
      send: Duration::from_millis(400),
      wait: Duration::from_secs(1),
      idle: Duration::from_secs(5),
      retry: 1,
    }),
    None,
  )
  .with_max_handshaking(2);
  server.listen("tcp://127.0.0.1:0").await.unwrap();
  let port = server.local_addr().unwrap().port();
  let addr = format!("127.0.0.1:{port}");

  // Oversized 4-byte length prefix rejected immediately during handshake
  let mut bad = TcpStream::connect(&addr).await.unwrap();
  let hdr = (64u32 * 1024 + 1).to_be_bytes();
  bad.write_all(&hdr).await.unwrap();
  let mut buf = [0u8; 64];
  let closed = tokio::time::timeout(Duration::from_secs(1), async {
    loop {
      let n = bad.read(&mut buf).await.unwrap_or(0);
      if n == 0 {
        break true;
      }
    }
  })
  .await
  .unwrap_or(false);
  assert!(
    closed,
    "expected oversized handshake connection to be closed"
  );

  // Burst of idle TCP connections capped by max_handshaking=2
  let mut idle = Vec::new();
  for _ in 0..8 {
    if let Ok(s) = TcpStream::connect(&addr).await {
      idle.push(s);
    }
  }
  tokio::time::sleep(Duration::from_millis(80)).await;
  assert!(
    server.handshaking_count() <= 2,
    "handshaking_count {} exceeded max_handshaking 2",
    server.handshaking_count()
  );

  drop(idle);
  let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
  while server.handshaking_count() > 0 && tokio::time::Instant::now() < drain_deadline {
    tokio::time::sleep(Duration::from_millis(20)).await;
  }
  assert_eq!(server.handshaking_count(), 0);

  let client = SocketClient::from_defaults(HandleMap::new());
  client.connect(&format!("tcp://{addr}")).await.unwrap();
  assert_eq!(client.request_raw("ping", json!({})).await.unwrap(), "pong");
  client.close().await;
  server.close().await;
}

#[tokio::test]
async fn ws_server_enforces_max_handshaking_and_pre_handshake_limit() {
  use futures_util::{SinkExt, StreamExt};
  use tokio_tungstenite::tungstenite::Message;

  let handle = HandleMap::new();
  handle.set("ping", |_params, _ctx| async { Ok(json!("pong")) });

  let server = WsServer::new(handle, ConnectOptions::default().with_compress(true), None)
    .with_max_handshaking(2);
  let bound = server.listen("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{bound}");

  // Oversized pre-handshake message rejected
  let (mut raw, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
  let _ = raw
    .send(Message::Binary(vec![0x42u8; 64 * 1024 + 1].into()))
    .await;
  let mut closed = false;
  let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
  while tokio::time::Instant::now() < deadline {
    match tokio::time::timeout(Duration::from_millis(200), raw.next()).await {
      Ok(Some(Ok(Message::Close(_)))) | Ok(None) | Ok(Some(Err(_))) => {
        closed = true;
        break;
      }
      _ => {}
    }
  }
  assert!(closed, "expected oversized WS handshake to close");

  let mut idle = Vec::new();
  for _ in 0..6 {
    if let Ok((ws, _)) = tokio_tungstenite::connect_async(&url).await {
      idle.push(ws);
    }
  }
  tokio::time::sleep(Duration::from_millis(80)).await;
  assert!(
    server.handshaking_count() <= 2,
    "WS handshaking_count {} exceeded max_handshaking 2",
    server.handshaking_count()
  );
  drop(idle);
  let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
  while server.handshaking_count() > 0 && tokio::time::Instant::now() < drain_deadline {
    tokio::time::sleep(Duration::from_millis(20)).await;
  }
  assert_eq!(server.handshaking_count(), 0);

  let good = WsClient::from_defaults(HandleMap::new());
  good.connect(&url).await.unwrap();
  assert_eq!(good.request_raw("ping", json!({})).await.unwrap(), "pong");
  good.close().await;
  server.close().await;
}

#[cfg(unix)]
#[tokio::test]
async fn unix_socket_liveness_probe_and_inode_ownership_guard() {
  use philia_connect::socket::{MAX_UNIX_SOCKET_PATH_LEN, unix_socket_bind_path};
  use std::os::unix::ffi::OsStrExt;
  use std::os::unix::fs::MetadataExt;
  use std::path::PathBuf;

  // Use a short `/tmp` directory (canonicalized for macOS `/private/tmp`) so `sock_path` and
  // `stale_path` stay well under `MAX_UNIX_SOCKET_PATH_LEN` (`103` bytes on macOS/BSD) and bind
  // directly without triggering overlong hash redirection.
  let short_id = &philia_util::new_ulid()[16..];
  let raw_dir = PathBuf::from(format!("/tmp/ph-guard-{short_id}"));
  std::fs::create_dir_all(&raw_dir).unwrap();
  let dir = std::fs::canonicalize(&raw_dir).unwrap_or(raw_dir);
  let sock_path = dir.join("test.sock");
  assert!(
    sock_path.as_os_str().as_bytes().len() <= MAX_UNIX_SOCKET_PATH_LEN,
    "test socket path {} exceeds MAX_UNIX_SOCKET_PATH_LEN ({MAX_UNIX_SOCKET_PATH_LEN})",
    sock_path.display()
  );
  let uri = format!("unix://{}", sock_path.display());

  let h_a = HandleMap::new();
  h_a.set("who", |_p, _c| async { Ok(json!("A")) });
  let server_a = SocketServer::new(h_a, ConnectOptions::default(), None);
  server_a.listen(&uri).await.unwrap();

  // Live listener must refuse duplicate bind with AddrInUse without unlinking A
  let dup = SocketServer::from_defaults(HandleMap::new());
  let err = dup.listen(&uri).await.unwrap_err();
  assert!(
    err.message.contains("AddrInUse") || err.message.contains("already in use"),
    "unexpected error: {err}"
  );

  let client_a = SocketClient::from_defaults(HandleMap::new());
  client_a.connect(&uri).await.unwrap();
  assert_eq!(client_a.request_raw("who", json!({})).await.unwrap(), "A");
  client_a.close().await;

  // Replace socket path with Server B (new inode) while Server A is still alive
  std::fs::remove_file(&sock_path).unwrap();
  let h_b = HandleMap::new();
  h_b.set("who", |_p, _c| async { Ok(json!("B")) });
  let server_b = SocketServer::new(h_b, ConnectOptions::default(), None);
  server_b.listen(&uri).await.unwrap();
  let meta_b = std::fs::symlink_metadata(&sock_path).unwrap();

  // Closing Server A MUST leave Server B's socket intact and connectable
  server_a.close().await;
  let meta_after = std::fs::symlink_metadata(&sock_path).unwrap();
  assert_eq!(meta_after.dev(), meta_b.dev());
  assert_eq!(meta_after.ino(), meta_b.ino());

  let client_b = SocketClient::from_defaults(HandleMap::new());
  client_b.connect(&uri).await.unwrap();
  assert_eq!(client_b.request_raw("who", json!({})).await.unwrap(), "B");
  client_b.close().await;
  server_b.close().await;

  // Stale socket file (no listener) must be unlinked and replaced cleanly
  let stale_path = dir.join("stale.sock");
  {
    let _dead = std::os::unix::net::UnixListener::bind(&stale_path).unwrap();
  }
  assert!(std::fs::symlink_metadata(&stale_path).is_ok());
  let stale_uri = format!("unix://{}", stale_path.display());
  let h_c = HandleMap::new();
  h_c.set("who", |_p, _c| async { Ok(json!("C")) });
  let server_c = SocketServer::new(h_c, ConnectOptions::default(), None);
  server_c.listen(&stale_uri).await.unwrap();
  let client_c = SocketClient::from_defaults(HandleMap::new());
  client_c.connect(&stale_uri).await.unwrap();
  assert_eq!(client_c.request_raw("who", json!({})).await.unwrap(), "C");
  client_c.close().await;
  server_c.close().await;

  // Overlong path mapped via `unix_socket_bind_path` also enforces live AddrInUse protection
  let long_dir = dir.join("a".repeat(64)).join("b".repeat(64));
  std::fs::create_dir_all(&long_dir).unwrap();
  let long_sock = long_dir.join("overlong.sock");
  assert!(long_sock.as_os_str().as_bytes().len() > MAX_UNIX_SOCKET_PATH_LEN);
  let hashed_bind = unix_socket_bind_path(&long_sock);
  let long_uri = format!("unix://{}", long_sock.display());
  let srv_long = SocketServer::from_defaults(HandleMap::new());
  srv_long.listen(&long_uri).await.unwrap();
  assert!(std::fs::symlink_metadata(&hashed_bind).is_ok());
  let dup_long = SocketServer::from_defaults(HandleMap::new());
  assert!(dup_long.listen(&long_uri).await.is_err());
  srv_long.close().await;
  assert!(std::fs::symlink_metadata(&hashed_bind).is_err());

  let _ = std::fs::remove_dir_all(&dir);
}
