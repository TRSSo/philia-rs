use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use philia_util::{
  LogEntry, LogLevel, LoggerManager, MatchMode, ModeMatch, PhiliaError, StringOrList, TcpEndpoint,
  file_uri_to_path, find_arrays, format_category, format_date, format_datetime, format_time,
  get_project_dir, is_equal_value, is_equal_value_with_depth, is_sub_value,
  is_sub_value_with_depth, make_config, make_config_with_keep, merge_yaml, new_ulid,
  parse_tcp_address, string_or_buffer, string_or_buffer_lossy, string_or_buffer_or_base64,
  to_bytes, truncate_log, unix_timestamp_ms, unix_timestamp_sec,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn unique_temp_dir(prefix: &str) -> PathBuf {
  let dir = std::env::temp_dir().join(format!("{prefix}_{}", new_ulid()));
  std::fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SampleNested {
  retries: u32,
  timeout_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SampleConfig {
  host: String,
  port: u16,
  enabled: bool,
  nested: SampleNested,
}

impl Default for SampleConfig {
  fn default() -> Self {
    Self {
      host: "127.0.0.1".to_string(),
      port: 2536,
      enabled: true,
      nested: SampleNested {
        retries: 3,
        timeout_ms: 5000,
      },
    }
  }
}

// --- Address tests ---

#[test]
fn parse_tcp_ipv4_and_localhost() {
  assert_eq!(
    parse_tcp_address("tcp://127.0.0.1:2536").unwrap(),
    TcpEndpoint {
      host: "127.0.0.1".to_string(),
      port: 2536,
    }
  );
  assert_eq!(
    parse_tcp_address("tcp://localhost:0").unwrap(),
    TcpEndpoint {
      host: "localhost".to_string(),
      port: 0,
    }
  );
  assert_eq!(
    parse_tcp_address("tcp://example.com:65535").unwrap(),
    TcpEndpoint {
      host: "example.com".to_string(),
      port: 65535,
    }
  );
}

#[test]
fn parse_tcp_ipv6_bracketed_and_display() {
  let ep = parse_tcp_address("tcp://[::1]:8080").unwrap();
  assert_eq!(ep.host, "::1");
  assert_eq!(ep.port, 8080);
  assert_eq!(ep.to_string(), "[::1]:8080");

  let v4 = parse_tcp_address("tcp://0.0.0.0:9000").unwrap();
  assert_eq!(v4.to_string(), "0.0.0.0:9000");
}

#[test]
fn parse_tcp_rejects_invalid_inputs() {
  assert!(parse_tcp_address("tcp://127.0.0.1:65536").is_err());
  assert!(parse_tcp_address("tcp://127.0.0.1:99999").is_err());
  assert!(parse_tcp_address("tcp://127.0.0.1").is_err());
  assert!(parse_tcp_address("tcp://::1:8080").is_err());
  assert!(parse_tcp_address("http://127.0.0.1:8080").is_err());
  assert!(parse_tcp_address("ws://127.0.0.1:8080").is_err());
  assert!(parse_tcp_address("tcp://127.0.0.1:8080/ws").is_err());
  assert!(parse_tcp_address("127.0.0.1:8080").is_err());
}

#[test]
fn parse_tcp_empty_host_allowed() {
  assert_eq!(
    parse_tcp_address("tcp://:8080").unwrap(),
    TcpEndpoint {
      host: String::new(),
      port: 8080,
    }
  );
}

// --- Config tests ---

#[test]
fn config_creates_default_file_when_missing() {
  let dir = unique_temp_dir("philia_cfg_default");
  let path = dir.join("sub").join("app.yml");

  let store = make_config(&path, SampleConfig::default()).unwrap();
  assert_eq!(store.get(), &SampleConfig::default());
  assert!(path.exists());

  let content = std::fs::read_to_string(&path).unwrap();
  assert!(content.contains("port: 2536"));
  assert!(content.contains("retries: 3"));

  let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn config_merges_existing_yaml_and_enforces_keep() {
  let dir = unique_temp_dir("philia_cfg_merge");
  let path = dir.join("app.yml");

  std::fs::write(&path, "port: 9001\nenabled: false\nnested:\n  retries: 7\n").unwrap();

  let keep: serde_yaml_ng::Value = serde_yaml_ng::from_str("host: 0.0.0.0\n").unwrap();
  let mut store = make_config_with_keep(&path, SampleConfig::default(), keep).unwrap();

  assert_eq!(store.get().host, "0.0.0.0");
  assert_eq!(store.get().port, 9001);
  assert!(!store.get().enabled);
  assert_eq!(store.get().nested.retries, 7);
  assert_eq!(store.get().nested.timeout_ms, 5000);

  // Mutate host in memory and save; keep must still enforce 0.0.0.0 on disk.
  store.get_mut().host = "10.0.0.1".to_string();
  store.get_mut().port = 9002;
  store.save().unwrap();

  let reloaded = std::fs::read_to_string(&path).unwrap();
  let parsed: SampleConfig = serde_yaml_ng::from_str(&reloaded).unwrap();
  assert_eq!(parsed.host, "0.0.0.0");
  assert_eq!(parsed.port, 9002);

  let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn config_handles_empty_and_corrupted_yaml() {
  let dir = unique_temp_dir("philia_cfg_corrupt");
  let empty_path = dir.join("empty.yml");
  std::fs::write(&empty_path, "   \n  \n").unwrap();

  let store_empty = make_config(&empty_path, SampleConfig::default()).unwrap();
  assert_eq!(store_empty.get(), &SampleConfig::default());

  let corrupt_path = dir.join("corrupt.yml");
  std::fs::write(&corrupt_path, "port: [unclosed\n").unwrap();

  let store_corrupt = make_config(&corrupt_path, SampleConfig::default()).unwrap();
  assert_eq!(store_corrupt.get(), &SampleConfig::default());

  let backup_path = dir.join("corrupt.yml.bak");
  assert!(backup_path.exists());
  assert_eq!(
    std::fs::read_to_string(&backup_path).unwrap(),
    "port: [unclosed\n"
  );

  let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn config_update_and_reload_round_trip() {
  let dir = unique_temp_dir("philia_cfg_update");
  let path = dir.join("app.yml");

  let mut store = make_config(&path, SampleConfig::default()).unwrap();
  store
    .update(|cfg| {
      cfg.port = 4040;
      cfg.nested.timeout_ms = 1234;
    })
    .unwrap();

  store.get_mut().port = 1111;
  store.reload().unwrap();
  assert_eq!(store.get().port, 4040);
  assert_eq!(store.get().nested.timeout_ms, 1234);

  let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn merge_yaml_deeply_merges_mappings() {
  let mut base: serde_yaml_ng::Value =
    serde_yaml_ng::from_str("a: 1\nnested:\n  x: 10\n  y: 20\n").unwrap();
  let overlay: serde_yaml_ng::Value = serde_yaml_ng::from_str("b: 2\nnested:\n  y: 99\n").unwrap();
  merge_yaml(&mut base, &overlay);

  assert_eq!(base["a"].as_i64(), Some(1));
  assert_eq!(base["b"].as_i64(), Some(2));
  assert_eq!(base["nested"]["x"].as_i64(), Some(10));
  assert_eq!(base["nested"]["y"].as_i64(), Some(99));
}

// --- Logger tests ---

#[test]
fn log_level_ordering_display_and_parse() {
  assert!(LogLevel::Trace < LogLevel::Debug);
  assert!(LogLevel::Debug < LogLevel::Info);
  assert!(LogLevel::Info < LogLevel::Warn);
  assert!(LogLevel::Warn < LogLevel::Error);
  assert!(LogLevel::Error < LogLevel::Mark);
  assert!(LogLevel::Mark < LogLevel::Fatal);

  assert_eq!("info".parse::<LogLevel>().unwrap(), LogLevel::Info);
  assert_eq!("WARNING".parse::<LogLevel>().unwrap(), LogLevel::Warn);
  assert_eq!(LogLevel::Mark.to_string(), "MARK");
  assert!("UNKNOWN".parse::<LogLevel>().is_err());
}

#[test]
fn logger_manager_caching_and_hook_isolation() {
  let mgr = LoggerManager::new();
  let global_events: Arc<Mutex<Vec<LogEntry>>> = Arc::new(Mutex::new(Vec::new()));
  let global_events_clone = Arc::clone(&global_events);
  mgr.set_hook(Some(Arc::new(move |entry| {
    global_events_clone.lock().unwrap().push(entry.clone());
  })));
  mgr.close_stdout();
  assert!(mgr.is_stdout_closed());

  let log_a = mgr.make_logger("alpha", LogLevel::Warn);
  let log_a_cached = mgr.get_logger("alpha");
  assert_eq!(log_a.level(), LogLevel::Warn);
  assert_eq!(log_a_cached.level(), LogLevel::Warn);

  log_a.info("via global hook");
  assert_eq!(global_events.lock().unwrap().len(), 1);
  assert_eq!(global_events.lock().unwrap()[0].name, "alpha");
  assert_eq!(global_events.lock().unwrap()[0].level, LogLevel::Info);

  // Override hook on specific logger; global hook should not receive its entries.
  let local_events: Arc<Mutex<Vec<LogEntry>>> = Arc::new(Mutex::new(Vec::new()));
  let local_events_clone = Arc::clone(&local_events);
  log_a.set_hook(Some(Arc::new(move |entry| {
    local_events_clone.lock().unwrap().push(entry.clone());
  })));

  log_a.error("only local");
  assert_eq!(global_events.lock().unwrap().len(), 1);
  assert_eq!(local_events.lock().unwrap().len(), 1);
  assert_eq!(local_events.lock().unwrap()[0].message, "only local");

  // Clearing local hook falls back to global hook.
  log_a.set_hook(None);
  log_a.warn("back to global");
  assert_eq!(global_events.lock().unwrap().len(), 2);

  // Updating level via make_logger updates cached logger.
  let log_a_updated = mgr.make_logger("alpha", LogLevel::Debug);
  assert_eq!(log_a_updated.level(), LogLevel::Debug);
  assert_eq!(log_a.level(), LogLevel::Debug);
  assert!(mgr.categories().contains(&"alpha".to_string()));
}

#[test]
fn logger_default_set_hook_updates_global_fallback() {
  let mgr = LoggerManager::new();
  mgr.close_stdout();

  let default_logger = mgr.make_logger("default", LogLevel::Info);
  let worker_logger = mgr.make_logger("worker", LogLevel::Info);

  let captured: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
  let captured_clone = Arc::clone(&captured);
  default_logger.set_hook(Some(Arc::new(move |entry| {
    captured_clone
      .lock()
      .unwrap()
      .push(format!("{}:{}", entry.name, entry.message));
  })));

  worker_logger.mark("ready");
  assert_eq!(*captured.lock().unwrap(), vec!["worker:ready".to_string()]);
}

#[test]
fn format_category_pads_and_truncates() {
  assert_eq!(format_category("app", 7), "  app  ");
  assert_eq!(format_category("ab", 5), "  ab ");
  assert_eq!(format_category("exact", 5), "exact");
  assert_eq!(format_category("verylongname", 6), "veryl.");
}

#[test]
fn logger_all_severity_methods_reach_hook() {
  let mgr = LoggerManager::new();
  mgr.close_stdout();
  let log = mgr.make_logger("svc", LogLevel::Trace);

  let levels: Arc<Mutex<Vec<LogLevel>>> = Arc::new(Mutex::new(Vec::new()));
  let levels_clone = Arc::clone(&levels);
  log.set_hook(Some(Arc::new(move |entry| {
    levels_clone.lock().unwrap().push(entry.level);
  })));

  log.trace("t");
  log.debug("d");
  log.info("i");
  log.warn("w");
  log.error("e");
  log.mark("m");
  log.fatal("f");

  assert_eq!(
    *levels.lock().unwrap(),
    vec![
      LogLevel::Trace,
      LogLevel::Debug,
      LogLevel::Info,
      LogLevel::Warn,
      LogLevel::Error,
      LogLevel::Mark,
      LogLevel::Fatal,
    ]
  );

  mgr.open_stdout();
  assert!(!mgr.is_stdout_closed());
}

// --- Data / Helpers tests ---

#[test]
fn find_arrays_preserves_first_slice_priority() {
  let a = ["x", "b", "c"];
  let b = ["c", "b", "z"];
  assert_eq!(find_arrays(&a, &b), Some(&"b"));

  let c = [1, 2, 3];
  let d = [4, 5, 6];
  assert_eq!(find_arrays(&c, &d), None);

  let empty: [i32; 0] = [];
  assert_eq!(find_arrays(&empty, &d), None);
}

#[test]
fn string_or_buffer_helpers() {
  assert_eq!(string_or_buffer(b"hello").unwrap(), "hello");
  assert!(string_or_buffer(&[0xff, 0xfe]).is_err());

  assert_eq!(string_or_buffer_lossy(&[b'a', 0xff, b'b']), "a\u{fffd}b");
  assert_eq!(string_or_buffer_or_base64(b"utf8 ok"), "utf8 ok");
  assert_eq!(string_or_buffer_or_base64(&[0xff, 0xfe]), "base64:////4=");
}

#[tokio::test]
async fn to_bytes_base64_and_files() {
  let decoded = to_bytes("base64://aGVsbG8=").await.unwrap();
  assert_eq!(decoded, b"hello");

  let decoded_ws = to_bytes("base64://aGVs\nbG8=").await.unwrap();
  assert_eq!(decoded_ws, b"hello");

  assert!(to_bytes("base64://!!!invalid!!!").await.is_err());

  let dir = unique_temp_dir("philia_to_bytes");
  let file_path = dir.join("payload.bin");
  std::fs::write(&file_path, [1u8, 2, 3, 4]).unwrap();

  let by_path = to_bytes(file_path.to_str().unwrap()).await.unwrap();
  assert_eq!(by_path, vec![1, 2, 3, 4]);

  let file_url = url::Url::from_file_path(&file_path).unwrap().to_string();
  let by_url = to_bytes(&file_url).await.unwrap();
  assert_eq!(by_url, vec![1, 2, 3, 4]);
  assert_eq!(file_uri_to_path(&file_url), file_path);

  let spaced_path = dir.join("space name.bin");
  std::fs::write(&spaced_path, [9u8, 8, 7]).unwrap();
  let spaced_url = url::Url::from_file_path(&spaced_path).unwrap().to_string();
  assert!(spaced_url.contains("%20"));
  assert_eq!(file_uri_to_path(&spaced_url), spaced_path);
  assert_eq!(to_bytes(&spaced_url).await.unwrap(), vec![9, 8, 7]);

  assert!(
    to_bytes(dir.join("missing.bin").to_str().unwrap())
      .await
      .is_err()
  );

  let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn to_bytes_http_local_server() {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let addr = listener.local_addr().unwrap();

  let server = tokio::spawn(async move {
    for _ in 0..2 {
      let (mut socket, _) = listener.accept().await.unwrap();
      let mut buf = [0u8; 1024];
      let n = socket.read(&mut buf).await.unwrap();
      let req = String::from_utf8_lossy(&buf[..n]);
      let resp = if req.starts_with("GET /ok ") {
        "HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\nhello world"
      } else {
        "HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\nConnection: close\r\n\r\nnot found"
      };
      socket.write_all(resp.as_bytes()).await.unwrap();
      socket.shutdown().await.unwrap();
    }
  });

  let ok_url = format!("http://{addr}/ok");
  let body = to_bytes(&ok_url).await.unwrap();
  assert_eq!(body, b"hello world");

  let missing_url = format!("http://{addr}/missing");
  assert!(to_bytes(&missing_url).await.is_err());

  server.await.unwrap();
}

#[test]
fn is_sub_value_and_is_equal_value() {
  let sub = json!({ "a": 1, "b": null });
  let full = json!({ "a": 1, "b": 2, "c": 3 });
  assert!(is_sub_value(&sub, &full));
  assert!(!is_equal_value(&sub, &full));

  let nested_sub = json!({ "outer": { "inner": 42 } });
  let nested_full = json!({ "outer": { "inner": 42, "extra": true } });
  assert!(!is_sub_value_with_depth(&nested_sub, &nested_full, 1));
  assert!(is_sub_value_with_depth(&nested_sub, &nested_full, 2));

  assert!(is_equal_value(
    &json!({ "a": 1, "b": [1, 2] }),
    &json!({ "b": [1, 2], "a": 1 })
  ));
  assert!(!is_equal_value_with_depth(
    &json!({ "a": { "x": 1 } }),
    &json!({ "a": { "x": 2 } }),
    2
  ));
  assert!(is_equal_value_with_depth(
    &json!({ "a": { "x": 1 } }),
    &json!({ "a": { "x": 1 } }),
    2
  ));
}

#[test]
fn date_time_and_timestamp_helpers() {
  assert_eq!(format_date(0), "1970-01-01");
  assert_eq!(format_time(0), "00:00:00.000");
  assert_eq!(format_datetime(0), "1970-01-01 00:00:00.000");

  // 2024-02-29T12:34:56.789Z (leap year day)
  let ts_leap = 1_709_210_096_789_i64;
  assert_eq!(format_date(ts_leap), "2024-02-29");
  assert_eq!(format_time(ts_leap), "12:34:56.789");
  assert_eq!(format_datetime(ts_leap), "2024-02-29 12:34:56.789");

  assert!(unix_timestamp_sec() > 1_700_000_000);
  assert!(unix_timestamp_ms() > 1_700_000_000_000);
}

#[test]
fn project_dir_and_truncate_log() {
  let dir = get_project_dir(Path::new("/srv/philia"), "OneBot");
  assert_eq!(dir, PathBuf::from("/srv/philia/Project/OneBot"));

  assert_eq!(truncate_log("short", 10), "short");
  assert_eq!(truncate_log("abcdefghij", 4), "abcd... 6 more characters");
  assert_eq!(truncate_log("αβγδεζη", 3), "αβγ... 4 more characters");
}

// --- Existing lib.rs compatibility tests ---

#[test]
fn existing_public_items_work_unchanged() {
  let err = PhiliaError::msg("boom").with_detail(json!({ "code": 42 }));
  assert_eq!(err.name, "Error");
  assert_eq!(err.message, "boom");
  assert_eq!(err.to_string(), "Error: boom");

  let inc = ModeMatch {
    mode: MatchMode::Include,
    list: StringOrList::Many(vec!["a".into(), "b".into()]),
  };
  assert!(inc.matches("a"));
  assert!(!inc.matches("c"));

  let exc = ModeMatch {
    mode: MatchMode::Exclude,
    list: StringOrList::One("bad".into()),
  };
  assert!(exc.matches("good"));
  assert!(!exc.matches("bad"));

  let re = ModeMatch {
    mode: MatchMode::Regexp,
    list: StringOrList::One("^user_\\d+$".into()),
  };
  assert!(re.matches("user_123"));
  assert!(!re.matches("admin"));

  let id1 = new_ulid();
  let id2 = new_ulid();
  assert_eq!(id1.len(), 26);
  assert_ne!(id1, id2);
}

#[test]
fn percent_decode_utf8_and_cross_platform_file_uri_decoding() {
  use philia_util::{decode_file_uri_str, has_windows_drive_prefix, percent_decode_utf8};

  // UTF-8 percent-decoding: ASCII, multi-byte UTF-8, mixed raw UTF-8, and single-pass `%25`
  assert_eq!(
    percent_decode_utf8("/tmp/philia%20test.sock"),
    "/tmp/philia test.sock"
  );
  assert_eq!(
    percent_decode_utf8("/tmp/%E4%B8%AD%e6%96%87%20目录/%F0%9F%9A%80.sock"),
    "/tmp/中文 目录/🚀.sock"
  );
  assert_eq!(
    percent_decode_utf8("/tmp/philia%2520literal.sock"),
    "/tmp/philia%20literal.sock"
  );

  // Malformed `%` sequences (trailing `%`, truncated `%2`, non-hex `%ZZ` / `%2G` / `%_`)
  // and invalid UTF-8 byte runs (`%FF`, truncated `%E4%B8`) preserve literal `%` safely
  assert_eq!(
    percent_decode_utf8("/tmp/100%_raw%2/a%ZZb%2Gc%20ok%"),
    "/tmp/100%_raw%2/a%ZZb%2Gc ok%"
  );
  assert_eq!(
    percent_decode_utf8("/tmp/%FF%20%E4%B8%20%E4%B8%AD.sock"),
    "/tmp/%FF %E4%B8 中.sock"
  );

  // Drive-prefix helper
  assert!(has_windows_drive_prefix("C:"));
  assert!(has_windows_drive_prefix("C:/dir"));
  assert!(has_windows_drive_prefix(r"d:\dir"));
  assert!(!has_windows_drive_prefix("C:relative_without_sep"));
  assert!(!has_windows_drive_prefix("/C:/dir"));

  // Explicit Windows (`windows_style = true`) & POSIX (`windows_style = false`) URI decoding
  for win in [false, true] {
    assert_eq!(
      decode_file_uri_str("file:///tmp/philia%20test.sock", win),
      "/tmp/philia test.sock"
    );
    assert_eq!(
      decode_file_uri_str("FILE://localhost/tmp/%E4%B8%AD%E6%96%87%20test.sock", win),
      "/tmp/中文 test.sock"
    );
    assert_eq!(
      decode_file_uri_str("file:///tmp/100%_raw%2/a%ZZb%20ok%.sock", win),
      "/tmp/100%_raw%2/a%ZZb ok%.sock"
    );
    // Plain filesystem paths without `file://` are never percent-decoded
    assert_eq!(
      decode_file_uri_str("/tmp/literal%20file.sock", win),
      "/tmp/literal%20file.sock"
    );
    assert_eq!(
      decode_file_uri_str(r"C:\literal%20dir\a.sock", win),
      r"C:\literal%20dir\a.sock"
    );
  }

  // Windows drive URIs (`file:///C:/...`, `%3A`, `localhost`, 2-slash `file://C:/...`, bare `C:`)
  assert_eq!(
    decode_file_uri_str("file:///C:/my%20dir/a.sock", true),
    r"C:\my dir\a.sock"
  );
  assert_eq!(
    decode_file_uri_str("file:///C:/my%20dir/a.sock", false),
    "C:/my dir/a.sock"
  );
  assert_eq!(
    decode_file_uri_str("file:///c%3a/my%20dir/%E4%B8%AD%E6%96%87.sock", true),
    r"c:\my dir\中文.sock"
  );
  assert_eq!(
    decode_file_uri_str("file://localhost/D:/my%20dir/100%_raw/a.sock", true),
    r"D:\my dir\100%_raw\a.sock"
  );
  assert_eq!(
    decode_file_uri_str("file://C:/my%20dir/a.sock", true),
    r"C:\my dir\a.sock"
  );
  assert_eq!(decode_file_uri_str("file:///C:", true), r"C:\");
  assert_eq!(decode_file_uri_str("file:///C:", false), "C:/");

  // UNC URIs (`file://server/share/...` and `file:////server/share/...`)
  assert_eq!(
    decode_file_uri_str("file://server/share/my%20dir/a.sock", true),
    r"\\server\share\my dir\a.sock"
  );
  assert_eq!(
    decode_file_uri_str("file://server/share/my%20dir/a.sock", false),
    "//server/share/my dir/a.sock"
  );
  assert_eq!(
    decode_file_uri_str(
      "file:////server/share/my%20dir/%E4%B8%AD%E6%96%87.sock",
      true
    ),
    r"\\server\share\my dir\中文.sock"
  );
  assert_eq!(
    decode_file_uri_str(
      "file:////server/share/my%20dir/%E4%B8%AD%E6%96%87.sock",
      false
    ),
    "//server/share/my dir/中文.sock"
  );

  // Platform-independent `file_uri_to_path` assertions (valid on both Unix and Windows)
  assert_eq!(
    file_uri_to_path("file:///tmp/philia%20test.sock"),
    Path::new("/tmp/philia test.sock")
  );
  assert_eq!(
    file_uri_to_path("file://localhost/tmp/%E4%B8%AD%E6%96%87%20test.sock"),
    Path::new("/tmp/中文 test.sock")
  );
  assert_eq!(
    file_uri_to_path("file:///C:/my%20dir/a.sock"),
    Path::new("C:/my dir/a.sock")
  );
  assert_eq!(
    file_uri_to_path("file://server/share/my%20dir/a.sock")
      .to_string_lossy()
      .replace('\\', "/"),
    "//server/share/my dir/a.sock"
  );
  assert_eq!(
    file_uri_to_path("file:///tmp/100%_raw%2/philia%20test%.sock"),
    Path::new("/tmp/100%_raw%2/philia test%.sock")
  );
  assert_eq!(
    file_uri_to_path("/tmp/plain%20literal.sock"),
    Path::new("/tmp/plain%20literal.sock")
  );
}
