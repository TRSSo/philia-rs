use std::fmt;
use std::io::{Read, Write};

use base64::Engine as _;
use crc32fast::Hasher as Crc32Hasher;
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use md5::Md5;
use philia_util::{PhiliaError, Result};
use serde::de::{DeserializeOwned, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Number, Value};
use sha2::Sha256;
use sha3::Sha3_512;

pub const DEFAULT_ENCODERS: &[&str] = &["MsgPack", "JSON"];
pub const DEFAULT_VERIFIES: &[&str] = &["None", "CRC32", "MD5", "SHA256", "SHA3-512"];
pub const COMPRESS_ALGORITHMS: &[&str] = &["ZSTD", "GZIP"];

/// Serde wrapper around `serde_json::Value` that losslessly accepts MessagePack
/// binary (`bin`) payloads as `"base64://<STANDARD>"`, non-string map keys, and
/// non-finite floats without failing deserialization.
#[derive(Debug, Clone, PartialEq)]
pub struct FlexibleValue(pub Value);

impl From<FlexibleValue> for Value {
  fn from(value: FlexibleValue) -> Self {
    value.0
  }
}

impl From<Value> for FlexibleValue {
  fn from(value: Value) -> Self {
    Self(value)
  }
}

impl Serialize for FlexibleValue {
  fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
    self.0.serialize(serializer)
  }
}

struct FlexibleMapKey(String);

impl<'de> Deserialize<'de> for FlexibleMapKey {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
    struct KeyVisitor;

    impl<'de> Visitor<'de> for KeyVisitor {
      type Value = FlexibleMapKey;

      fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a map key convertible to string")
      }

      fn visit_str<E: serde::de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
        Ok(FlexibleMapKey(v.to_owned()))
      }

      fn visit_string<E: serde::de::Error>(self, v: String) -> std::result::Result<Self::Value, E> {
        Ok(FlexibleMapKey(v))
      }

      fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> std::result::Result<Self::Value, E> {
        match std::str::from_utf8(v) {
          Ok(s) => Ok(FlexibleMapKey(s.to_owned())),
          Err(_) => Ok(FlexibleMapKey(format!(
            "base64://{}",
            base64::engine::general_purpose::STANDARD.encode(v)
          ))),
        }
      }

      fn visit_i64<E: serde::de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
        Ok(FlexibleMapKey(v.to_string()))
      }

      fn visit_u64<E: serde::de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
        Ok(FlexibleMapKey(v.to_string()))
      }

      fn visit_bool<E: serde::de::Error>(self, v: bool) -> std::result::Result<Self::Value, E> {
        Ok(FlexibleMapKey(v.to_string()))
      }
    }

    deserializer.deserialize_any(KeyVisitor)
  }
}

impl<'de> Deserialize<'de> for FlexibleValue {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
    struct FlexVisitor;

    impl<'de> Visitor<'de> for FlexVisitor {
      type Value = FlexibleValue;

      fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON or MessagePack value")
      }

      fn visit_bool<E: serde::de::Error>(self, v: bool) -> std::result::Result<Self::Value, E> {
        Ok(FlexibleValue(Value::Bool(v)))
      }

      fn visit_i64<E: serde::de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
        Ok(FlexibleValue(Value::Number(v.into())))
      }

      fn visit_i128<E: serde::de::Error>(self, v: i128) -> std::result::Result<Self::Value, E> {
        if let Ok(n) = i64::try_from(v) {
          Ok(FlexibleValue(Value::Number(n.into())))
        } else {
          Ok(FlexibleValue(Value::String(v.to_string())))
        }
      }

      fn visit_u64<E: serde::de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
        Ok(FlexibleValue(Value::Number(v.into())))
      }

      fn visit_u128<E: serde::de::Error>(self, v: u128) -> std::result::Result<Self::Value, E> {
        if let Ok(n) = u64::try_from(v) {
          Ok(FlexibleValue(Value::Number(n.into())))
        } else {
          Ok(FlexibleValue(Value::String(v.to_string())))
        }
      }

      fn visit_f64<E: serde::de::Error>(self, v: f64) -> std::result::Result<Self::Value, E> {
        Ok(FlexibleValue(
          Number::from_f64(v).map_or(Value::Null, Value::Number),
        ))
      }

      fn visit_str<E: serde::de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
        Ok(FlexibleValue(Value::String(v.to_owned())))
      }

      fn visit_string<E: serde::de::Error>(self, v: String) -> std::result::Result<Self::Value, E> {
        Ok(FlexibleValue(Value::String(v)))
      }

      fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> std::result::Result<Self::Value, E> {
        Ok(FlexibleValue(Value::String(format!(
          "base64://{}",
          base64::engine::general_purpose::STANDARD.encode(v)
        ))))
      }

      fn visit_byte_buf<E: serde::de::Error>(
        self,
        v: Vec<u8>,
      ) -> std::result::Result<Self::Value, E> {
        self.visit_bytes(&v)
      }

      fn visit_none<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
        Ok(FlexibleValue(Value::Null))
      }

      fn visit_some<D2: Deserializer<'de>>(
        self,
        deserializer: D2,
      ) -> std::result::Result<Self::Value, D2::Error> {
        Deserialize::deserialize(deserializer)
      }

      fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
        Ok(FlexibleValue(Value::Null))
      }

      fn visit_seq<A: SeqAccess<'de>>(
        self,
        mut seq: A,
      ) -> std::result::Result<Self::Value, A::Error> {
        let mut vec = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        while let Some(elem) = seq.next_element::<FlexibleValue>()? {
          vec.push(elem.0);
        }
        Ok(FlexibleValue(Value::Array(vec)))
      }

      fn visit_map<A: MapAccess<'de>>(
        self,
        mut map: A,
      ) -> std::result::Result<Self::Value, A::Error> {
        let mut out = Map::new();
        while let Some((key, val)) = map.next_entry::<FlexibleMapKey, FlexibleValue>()? {
          out.insert(key.0, val.0);
        }
        Ok(FlexibleValue(Value::Object(out)))
      }
    }

    deserializer.deserialize_any(FlexVisitor)
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Codec {
  MsgPack,
  Json,
}

impl Codec {
  pub fn from_name(name: &str) -> Option<Self> {
    match name {
      "MsgPack" => Some(Self::MsgPack),
      "JSON" => Some(Self::Json),
      _ => None,
    }
  }

  pub fn as_str(self) -> &'static str {
    match self {
      Self::MsgPack => "MsgPack",
      Self::Json => "JSON",
    }
  }

  pub fn encode<T: Serialize + ?Sized>(self, data: &T) -> Result<Vec<u8>> {
    match self {
      Self::MsgPack => rmp_serde::to_vec_named(data)
        .map_err(|e| PhiliaError::new("EncodeError", format!("MsgPack encode failed: {e}"))),
      Self::Json => serde_json::to_vec(data)
        .map_err(|e| PhiliaError::new("EncodeError", format!("JSON encode failed: {e}"))),
    }
  }

  pub fn decode<T: DeserializeOwned>(self, data: &[u8]) -> Result<T> {
    match self {
      Self::MsgPack => rmp_serde::from_slice(data)
        .map_err(|e| PhiliaError::new("DecodeError", format!("MsgPack decode failed: {e}"))),
      Self::Json => serde_json::from_slice(data)
        .map_err(|e| PhiliaError::new("DecodeError", format!("JSON decode failed: {e}"))),
    }
  }

  /// Decode into `serde_json::Value`, converting MessagePack `bin` fields into `"base64://..."`.
  pub fn decode_flexible_value(self, data: &[u8]) -> Result<Value> {
    match self {
      Self::MsgPack => rmp_serde::from_slice::<FlexibleValue>(data)
        .map(|v| v.0)
        .map_err(|e| PhiliaError::new("DecodeError", format!("MsgPack decode failed: {e}"))),
      Self::Json => serde_json::from_slice(data)
        .map_err(|e| PhiliaError::new("DecodeError", format!("JSON decode failed: {e}"))),
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transform {
  None,
  Crc32,
  Md5,
  Sha256,
  Sha3_512,
  Zstd,
  Gzip,
}

impl Transform {
  pub fn from_name(name: &str) -> Option<Self> {
    match name {
      "None" => Some(Self::None),
      "CRC32" => Some(Self::Crc32),
      "MD5" => Some(Self::Md5),
      "SHA256" => Some(Self::Sha256),
      "SHA3-512" => Some(Self::Sha3_512),
      "ZSTD" => Some(Self::Zstd),
      "GZIP" => Some(Self::Gzip),
      _ => None,
    }
  }

  pub fn as_str(self) -> &'static str {
    match self {
      Self::None => "None",
      Self::Crc32 => "CRC32",
      Self::Md5 => "MD5",
      Self::Sha256 => "SHA256",
      Self::Sha3_512 => "SHA3-512",
      Self::Zstd => "ZSTD",
      Self::Gzip => "GZIP",
    }
  }

  pub fn encode(self, data: Vec<u8>) -> Result<Vec<u8>> {
    match self {
      Self::None => Ok(data),
      Self::Crc32 => {
        let mut hasher = Crc32Hasher::new();
        hasher.update(&data);
        let hash = hasher.finalize().to_be_bytes();
        let mut out = Vec::with_capacity(4 + data.len());
        out.extend_from_slice(&hash);
        out.extend_from_slice(&data);
        Ok(out)
      }
      Self::Md5 => Ok(prefix_hash::<Md5>(&data)),
      Self::Sha256 => Ok(prefix_hash::<Sha256>(&data)),
      Self::Sha3_512 => Ok(prefix_hash::<Sha3_512>(&data)),
      Self::Zstd => compress_zstd(&data),
      Self::Gzip => compress_gzip(&data),
    }
  }

  pub fn decode<'a>(self, data: &'a [u8]) -> Result<std::borrow::Cow<'a, [u8]>> {
    match self {
      Self::None => Ok(std::borrow::Cow::Borrowed(data)),
      Self::Crc32 => {
        if data.len() < 4 {
          return Err(PhiliaError::new(
            "VerifyError",
            "Data checksum verification failed: truncated CRC32 header",
          ));
        }
        let expected = u32::from_be_bytes([data[0], data[1], data[2], data[3]]);
        let body = &data[4..];
        let mut hasher = Crc32Hasher::new();
        hasher.update(body);
        let actual = hasher.finalize();
        if actual != expected {
          return Err(PhiliaError::new(
            "VerifyError",
            format!(
              "Data checksum verification failed: CRC32 expected {expected:#010x}, got {actual:#010x}"
            ),
          ));
        }
        Ok(std::borrow::Cow::Borrowed(body))
      }
      Self::Md5 => verify_hash::<Md5>(data, 16, "MD5").map(std::borrow::Cow::Borrowed),
      Self::Sha256 => verify_hash::<Sha256>(data, 32, "SHA256").map(std::borrow::Cow::Borrowed),
      Self::Sha3_512 => {
        verify_hash::<Sha3_512>(data, 64, "SHA3-512").map(std::borrow::Cow::Borrowed)
      }
      Self::Zstd => decompress_zstd(data).map(std::borrow::Cow::Owned),
      Self::Gzip => decompress_gzip(data).map(std::borrow::Cow::Owned),
    }
  }
}

fn prefix_hash<D: sha2::Digest>(data: &[u8]) -> Vec<u8> {
  let digest = D::digest(data);
  let mut out = Vec::with_capacity(digest.len() + data.len());
  out.extend_from_slice(&digest);
  out.extend_from_slice(data);
  out
}

fn verify_hash<'a, D: sha2::Digest>(data: &'a [u8], len: usize, label: &str) -> Result<&'a [u8]> {
  if data.len() < len {
    return Err(PhiliaError::new(
      "VerifyError",
      format!("Data checksum verification failed: truncated {label} header"),
    ));
  }
  let expected = &data[..len];
  let body = &data[len..];
  let actual = D::digest(body);
  if actual.as_slice() != expected {
    return Err(PhiliaError::new(
      "VerifyError",
      format!("Data checksum verification failed: {label} mismatch"),
    ));
  }
  Ok(body)
}

pub fn compress_gzip(data: &[u8]) -> Result<Vec<u8>> {
  let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
  encoder
    .write_all(data)
    .map_err(|e| PhiliaError::new("CompressError", format!("GZIP compress failed: {e}")))?;
  encoder
    .finish()
    .map_err(|e| PhiliaError::new("CompressError", format!("GZIP finish failed: {e}")))
}

pub fn decompress_gzip(data: &[u8]) -> Result<Vec<u8>> {
  let mut decoder = GzDecoder::new(data);
  let mut out = Vec::new();
  decoder
    .read_to_end(&mut out)
    .map_err(|e| PhiliaError::new("DecompressError", format!("GZIP decompress failed: {e}")))?;
  Ok(out)
}

pub fn compress_zstd(data: &[u8]) -> Result<Vec<u8>> {
  zstd::stream::encode_all(data, 0)
    .map_err(|e| PhiliaError::new("CompressError", format!("ZSTD compress failed: {e}")))
}

pub fn decompress_zstd(data: &[u8]) -> Result<Vec<u8>> {
  zstd::stream::decode_all(data)
    .map_err(|e| PhiliaError::new("DecompressError", format!("ZSTD decompress failed: {e}")))
}

pub fn compress_by_name(name: &str, data: &[u8]) -> Result<Vec<u8>> {
  match name.trim().to_ascii_uppercase().as_str() {
    "GZIP" => compress_gzip(data),
    "ZSTD" => compress_zstd(data),
    other => Err(PhiliaError::new(
      "UnsupportedEncoding",
      format!("Unsupported compression encoding: {other}"),
    )),
  }
}

pub fn decompress_by_name(name: &str, data: &[u8]) -> Result<Vec<u8>> {
  match name.trim().to_ascii_uppercase().as_str() {
    "GZIP" => decompress_gzip(data),
    "ZSTD" => decompress_zstd(data),
    other => Err(PhiliaError::new(
      "UnsupportedEncoding",
      format!("Unsupported compression encoding: {other}"),
    )),
  }
}

pub fn is_supported_compression(name: &str) -> bool {
  matches!(name.trim().to_ascii_uppercase().as_str(), "GZIP" | "ZSTD")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodersConfig {
  pub encode: Vec<String>,
  pub verify: Vec<String>,
}

impl EncodersConfig {
  pub fn new(encode: Vec<String>, verify: Vec<String>) -> Self {
    Self { encode, verify }
  }

  pub fn default_list(compress_first: bool) -> Self {
    let encode = DEFAULT_ENCODERS.iter().map(|s| (*s).to_string()).collect();
    let mut verify: Vec<String> = DEFAULT_VERIFIES.iter().map(|s| (*s).to_string()).collect();
    let compress: Vec<String> = COMPRESS_ALGORITHMS
      .iter()
      .map(|s| (*s).to_string())
      .collect();
    if compress_first {
      let mut ordered = compress;
      ordered.extend(verify);
      verify = ordered;
    } else {
      verify.extend(compress);
    }
    Self { encode, verify }
  }
}

fn find_first_common<'a>(preferred: &'a [String], allowed: &[String]) -> Option<&'a str> {
  preferred
    .iter()
    .find(|item| allowed.iter().any(|other| other == *item))
    .map(String::as_str)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Encoder {
  pub encode_codec: Codec,
  pub decode_codec: Codec,
  pub encode_transform: Transform,
  pub decode_transform: Transform,
}

impl Encoder {
  pub fn default_handshake() -> Self {
    Self {
      encode_codec: Codec::Json,
      decode_codec: Codec::Json,
      encode_transform: Transform::Crc32,
      decode_transform: Transform::Crc32,
    }
  }

  pub fn new(codec: Codec, transform: Transform) -> Self {
    Self {
      encode_codec: codec,
      decode_codec: codec,
      encode_transform: transform,
      decode_transform: transform,
    }
  }

  /// Negotiate directional codecs and transforms matching TypeScript `Encoder(local, remote)`.
  ///
  /// Outgoing encoding uses the first match from `local` present in `remote`.
  /// Incoming decoding uses the first match from `remote` present in `local`.
  pub fn negotiate(local: &EncodersConfig, remote: &EncodersConfig) -> Result<Self> {
    let encode_name = find_first_common(&local.encode, &remote.encode).ok_or_else(|| {
      PhiliaError::new(
        "ProtocolError",
        format!(
          "Unsupported protocol encoding: local={:?}, remote={:?}",
          local.encode, remote.encode
        ),
      )
    })?;
    let decode_name = find_first_common(&remote.encode, &local.encode).ok_or_else(|| {
      PhiliaError::new(
        "ProtocolError",
        format!(
          "Unsupported protocol encoding: local={:?}, remote={:?}",
          local.encode, remote.encode
        ),
      )
    })?;
    let encode_codec = Codec::from_name(encode_name).ok_or_else(|| {
      PhiliaError::new(
        "ProtocolError",
        format!("Unsupported protocol encoding: {encode_name}"),
      )
    })?;
    let decode_codec = Codec::from_name(decode_name).ok_or_else(|| {
      PhiliaError::new(
        "ProtocolError",
        format!("Unsupported protocol encoding: {decode_name}"),
      )
    })?;

    let verify_encode_name = find_first_common(&local.verify, &remote.verify).ok_or_else(|| {
      PhiliaError::new(
        "ProtocolError",
        format!(
          "Unsupported protocol verification: local={:?}, remote={:?}",
          local.verify, remote.verify
        ),
      )
    })?;
    let verify_decode_name = find_first_common(&remote.verify, &local.verify).ok_or_else(|| {
      PhiliaError::new(
        "ProtocolError",
        format!(
          "Unsupported protocol verification: local={:?}, remote={:?}",
          local.verify, remote.verify
        ),
      )
    })?;
    let encode_transform = Transform::from_name(verify_encode_name).ok_or_else(|| {
      PhiliaError::new(
        "ProtocolError",
        format!("Unsupported protocol verification: {verify_encode_name}"),
      )
    })?;
    let decode_transform = Transform::from_name(verify_decode_name).ok_or_else(|| {
      PhiliaError::new(
        "ProtocolError",
        format!("Unsupported protocol verification: {verify_decode_name}"),
      )
    })?;

    Ok(Self {
      encode_codec,
      decode_codec,
      encode_transform,
      decode_transform,
    })
  }

  pub fn encode<T: Serialize + ?Sized>(&self, data: &T) -> Result<Vec<u8>> {
    let raw = self.encode_codec.encode(data)?;
    self.encode_transform.encode(raw)
  }

  pub fn decode<T: DeserializeOwned>(&self, data: &[u8]) -> Result<T> {
    let verified = self.decode_transform.decode(data)?;
    self.decode_codec.decode(verified.as_ref())
  }

  pub fn encode_value(&self, data: &Value) -> Result<Vec<u8>> {
    self.encode(data)
  }

  pub fn decode_value(&self, data: &[u8]) -> Result<Value> {
    let verified = self.decode_transform.decode(data)?;
    self.decode_codec.decode_flexible_value(verified.as_ref())
  }
}

impl Default for Encoder {
  fn default() -> Self {
    Self::default_handshake()
  }
}
