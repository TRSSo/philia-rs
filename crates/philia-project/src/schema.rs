use std::path::Path;

use philia_util::{PhiliaError, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::config::{
  MilkyImplConfig, OneBotv11AppConfig, OneBotv11ImplConfig, PhiliaRpcRole, ProjectKind,
};
use crate::plugin_host::PluginProjectConfig;

pub const JSON_SCHEMA_DRAFT_2020_12: &str = "https://json-schema.org/draft/2020-12/schema";
pub const SECRET_MASK: &str = "••••••••";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PhiliaWidgetKind {
  Text,
  Password,
  Number,
  Port,
  Select,
  Multiselect,
  Checkbox,
  Tags,
  Url,
  Hidden,
  Object,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PhiliaOptionItem {
  pub label: String,
  pub value: Value,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub description: Option<String>,
}

impl PhiliaOptionItem {
  pub fn new(label: impl Into<String>, value: impl Into<Value>) -> Self {
    Self {
      label: label.into(),
      value: value.into(),
      description: None,
    }
  }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PhiliaFieldCondition {
  pub path: String,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub equals: Option<Value>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub not_equals: Option<Value>,
  #[serde(default, rename = "in", skip_serializing_if = "Option::is_none")]
  pub in_values: Option<Vec<Value>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PhiliaFieldLock {
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub when: Option<Vec<PhiliaFieldCondition>>,
  pub target_path: String,
  pub value: Value,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PhiliaFieldVariant {
  pub when: Vec<PhiliaFieldCondition>,
  pub schema: Value,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PhiliaSchemaExt {
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub title: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub prompt: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub description: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub placeholder: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub widget: Option<PhiliaWidgetKind>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub options: Option<Vec<PhiliaOptionItem>>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub source: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub allow_custom: Option<bool>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub custom_prompt: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub custom_separator: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub custom_transform: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub secret: Option<bool>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub omit_if_empty: Option<bool>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub readonly: Option<bool>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub skip_in_wizard: Option<bool>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub auto_generate: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub group: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub order: Option<i32>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub when: Option<Vec<PhiliaFieldCondition>>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub locks: Option<Vec<PhiliaFieldLock>>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub variants: Option<Vec<PhiliaFieldVariant>>,
}

/// Trait implemented by Philia configuration structs to emit a declarative
/// `JSON Schema Draft 2020-12 + x-philia` schema consumed natively by both TUI and WebUI.
pub trait ConfigSchemaProvider {
  fn config_schema(default_name: &str) -> Value;
}

/// Attach `x-philia` extension metadata (and top-level `title` / `description` if absent)
/// to an existing JSON Schema object value.
pub fn with_x_philia(mut schema: Value, ext: PhiliaSchemaExt) -> Value {
  if let Value::Object(ref mut map) = schema {
    if let Some(ref title) = ext.title
      && !map.contains_key("title")
    {
      map.insert("title".to_string(), Value::String(title.clone()));
    }
    if let Some(ref desc) = ext.description
      && !map.contains_key("description")
    {
      map.insert("description".to_string(), Value::String(desc.clone()));
    }
    if let Ok(ext_val) = serde_json::to_value(ext) {
      map.insert("x-philia".to_string(), ext_val);
    }
  }
  schema
}

/// Fluent builder for constructing a root or nested `JSON Schema Draft 2020-12 + x-philia` object.
#[derive(Debug, Clone)]
pub struct SchemaBuilder {
  is_root: bool,
  title: String,
  description: Option<String>,
  properties: Map<String, Value>,
  required: Vec<String>,
  ext: Option<PhiliaSchemaExt>,
}

impl SchemaBuilder {
  pub fn root_object(title: impl Into<String>) -> Self {
    let title_str = title.into();
    Self {
      is_root: true,
      title: title_str.clone(),
      description: None,
      properties: Map::new(),
      required: Vec::new(),
      ext: Some(PhiliaSchemaExt {
        title: Some(title_str),
        ..Default::default()
      }),
    }
  }

  pub fn nested_object(title: impl Into<String>) -> Self {
    Self {
      is_root: false,
      title: title.into(),
      description: None,
      properties: Map::new(),
      required: Vec::new(),
      ext: None,
    }
  }

  pub fn description(mut self, desc: impl Into<String>) -> Self {
    self.description = Some(desc.into());
    self
  }

  pub fn property(mut self, name: impl Into<String>, required: bool, schema: Value) -> Self {
    let key = name.into();
    if required && !self.required.contains(&key) {
      self.required.push(key.clone());
    }
    self.properties.insert(key, schema);
    self
  }

  pub fn x_philia(mut self, ext: PhiliaSchemaExt) -> Self {
    self.ext = Some(ext);
    self
  }

  pub fn build(self) -> Value {
    let mut map = Map::new();
    if self.is_root {
      map.insert(
        "$schema".to_string(),
        Value::String(JSON_SCHEMA_DRAFT_2020_12.to_string()),
      );
    }
    map.insert("type".to_string(), Value::String("object".to_string()));
    map.insert("title".to_string(), Value::String(self.title));
    if let Some(desc) = self.description {
      map.insert("description".to_string(), Value::String(desc));
    }
    if !self.required.is_empty() {
      map.insert(
        "required".to_string(),
        Value::Array(self.required.into_iter().map(Value::String).collect()),
      );
    }
    map.insert("properties".to_string(), Value::Object(self.properties));
    let out = Value::Object(map);
    if let Some(ext) = self.ext {
      with_x_philia(out, ext)
    } else {
      out
    }
  }
}

pub fn field_ulid_id() -> Value {
  with_x_philia(
    json!({
      "type": "string",
      "minLength": 1,
      "format": "ulid",
    }),
    PhiliaSchemaExt {
      title: Some("项目实例 ID".to_string()),
      auto_generate: Some("ulid".to_string()),
      readonly: Some(true),
      widget: Some(PhiliaWidgetKind::Hidden),
      order: Some(1),
      ..Default::default()
    },
  )
}

pub fn field_readonly_name(default_name: &str, title: &str) -> Value {
  with_x_philia(
    json!({
      "type": "string",
      "minLength": 1,
      "default": default_name,
    }),
    PhiliaSchemaExt {
      title: Some(title.to_string()),
      readonly: Some(true),
      skip_in_wizard: Some(true),
      order: Some(2),
      ..Default::default()
    },
  )
}

pub fn logger_config_schema() -> Value {
  let levels = [
    "ALL", "TRACE", "DEBUG", "INFO", "WARN", "ERROR", "FATAL", "MARK", "OFF",
  ];
  let options: Vec<PhiliaOptionItem> = levels
    .iter()
    .map(|lv| PhiliaOptionItem::new(*lv, *lv))
    .collect();
  let level_field = with_x_philia(
    json!({
      "type": "string",
      "enum": levels,
    }),
    PhiliaSchemaExt {
      title: Some("日志等级".to_string()),
      prompt: Some("请选择项目日志等级".to_string()),
      widget: Some(PhiliaWidgetKind::Select),
      options: Some(options),
      omit_if_empty: Some(true),
      group: Some("日志与管理".to_string()),
      order: Some(90),
      ..Default::default()
    },
  );
  SchemaBuilder::nested_object("日志配置")
    .property("level", false, level_field)
    .x_philia(PhiliaSchemaExt {
      title: Some("日志配置".to_string()),
      group: Some("日志与管理".to_string()),
      skip_in_wizard: Some(true),
      order: Some(90),
      ..Default::default()
    })
    .build()
}

pub fn command_config_schema() -> Value {
  let prefix = with_x_philia(
    json!({ "type": "string", "default": "/" }),
    PhiliaSchemaExt {
      title: Some("命令前缀".to_string()),
      prompt: Some("请输入命令前缀:".to_string()),
      widget: Some(PhiliaWidgetKind::Text),
      group: Some("命令插件配置".to_string()),
      order: Some(10),
      ..Default::default()
    },
  );
  let split = with_x_philia(
    json!({ "type": "string", "default": " " }),
    PhiliaSchemaExt {
      title: Some("命令分隔符".to_string()),
      prompt: Some("请输入命令分隔符:".to_string()),
      widget: Some(PhiliaWidgetKind::Text),
      group: Some("命令插件配置".to_string()),
      order: Some(11),
      ..Default::default()
    },
  );
  SchemaBuilder::nested_object("命令插件配置")
    .property("prefix", true, prefix)
    .property("split", true, split)
    .x_philia(PhiliaSchemaExt {
      title: Some("命令插件配置".to_string()),
      group: Some("命令插件配置".to_string()),
      order: Some(10),
      ..Default::default()
    })
    .build()
}

pub fn philia_rpc_schema(connect_target: ProjectKind, locked_role: Option<PhiliaRpcRole>) -> Value {
  let source_name = match connect_target {
    ProjectKind::Impl => "socket-servers-impl",
    ProjectKind::App => "socket-servers-app",
  };
  let default_role = match locked_role {
    Some(PhiliaRpcRole::Server) => "Server",
    Some(PhiliaRpcRole::Client) => "Client",
    None => match connect_target {
      ProjectKind::App => "Server",
      ProjectKind::Impl => "Client",
    },
  };

  let name_field = with_x_philia(
    json!({ "type": "string", "minLength": 1, "default": "Philia" }),
    PhiliaSchemaExt {
      title: Some("Philia 通信端名称".to_string()),
      prompt: Some("请输入 Philia 通信端名称:".to_string()),
      widget: Some(PhiliaWidgetKind::Text),
      skip_in_wizard: Some(true),
      group: Some("Philia RPC 通信".to_string()),
      order: Some(50),
      ..Default::default()
    },
  );

  let type_field = with_x_philia(
    json!({
      "type": "string",
      "enum": ["Socket", "WebSocket"],
      "default": "Socket",
    }),
    PhiliaSchemaExt {
      title: Some("Philia 协议类型".to_string()),
      prompt: Some("请选择 Philia 协议类型".to_string()),
      widget: Some(PhiliaWidgetKind::Select),
      options: Some(vec![
        PhiliaOptionItem::new("Socket", "Socket"),
        PhiliaOptionItem::new("WebSocket", "WebSocket"),
      ]),
      group: Some("Philia RPC 通信".to_string()),
      order: Some(51),
      ..Default::default()
    },
  );

  let role_field = with_x_philia(
    json!({
      "type": "string",
      "enum": ["Server", "Client"],
      "default": default_role,
    }),
    PhiliaSchemaExt {
      title: Some("Philia 协议端类型".to_string()),
      prompt: Some("请选择 Philia 协议端类型".to_string()),
      widget: Some(PhiliaWidgetKind::Select),
      options: Some(vec![
        PhiliaOptionItem::new("服务端", "Server"),
        PhiliaOptionItem::new("客户端", "Client"),
      ]),
      readonly: locked_role.map(|_| true),
      skip_in_wizard: locked_role.map(|_| true),
      group: Some("Philia RPC 通信".to_string()),
      order: Some(52),
      ..Default::default()
    },
  );

  let path_field = with_x_philia(
    json!({
      "anyOf": [
        { "type": "string" },
        { "type": "integer", "minimum": 1, "maximum": 65535 },
        { "type": "array", "minItems": 1, "items": { "type": "string", "minLength": 1 } }
      ]
    }),
    PhiliaSchemaExt {
      title: Some("Philia 连接/监听地址".to_string()),
      group: Some("Philia RPC 通信".to_string()),
      order: Some(53),
      variants: Some(vec![
        PhiliaFieldVariant {
          when: vec![
            PhiliaFieldCondition {
              path: "./type".to_string(),
              equals: Some(json!("Socket")),
              not_equals: None,
              in_values: None,
            },
            PhiliaFieldCondition {
              path: "./role".to_string(),
              equals: Some(json!("Server")),
              not_equals: None,
              in_values: None,
            },
          ],
          schema: json!({
            "type": "string",
            "title": "Socket 监听路径",
            "description": "留空默认使用项目目录下的 Philia 套接字，也可填 tcp://host:port",
            "x-philia": {
              "title": "Socket 监听路径",
              "prompt": "请输入 Socket 监听路径 (留空默认 Philia):",
              "placeholder": "Philia 或 tcp://127.0.0.1:2536",
              "widget": "text",
              "omitIfEmpty": true,
              "skipInWizard": true
            }
          }),
        },
        PhiliaFieldVariant {
          when: vec![
            PhiliaFieldCondition {
              path: "./type".to_string(),
              equals: Some(json!("Socket")),
              not_equals: None,
              in_values: None,
            },
            PhiliaFieldCondition {
              path: "./role".to_string(),
              equals: Some(json!("Client")),
              not_equals: None,
              in_values: None,
            },
          ],
          schema: json!({
            "type": "array",
            "minItems": 1,
            "items": { "type": "string", "minLength": 1 },
            "title": "连接的 Socket 服务端项目",
            "x-philia": {
              "title": "连接的 Socket 服务端项目",
              "prompt": "请选择项目",
              "widget": "multiselect",
              "source": source_name,
              "allowCustom": true,
              "customPrompt": "请输入 Philia Socket 服务器地址，多个按半角逗号分隔:",
              "customSeparator": ",",
              "customTransform": "socket-uri"
            }
          }),
        },
        PhiliaFieldVariant {
          when: vec![
            PhiliaFieldCondition {
              path: "./type".to_string(),
              equals: Some(json!("WebSocket")),
              not_equals: None,
              in_values: None,
            },
            PhiliaFieldCondition {
              path: "./role".to_string(),
              equals: Some(json!("Server")),
              not_equals: None,
              in_values: None,
            },
          ],
          schema: json!({
            "type": "integer",
            "minimum": 1,
            "maximum": 65535,
            "default": 2536,
            "title": "WebSocket 监听端口",
            "x-philia": {
              "title": "WebSocket 监听端口",
              "prompt": "请输入 WebSocket 服务端监听端口:",
              "widget": "port"
            }
          }),
        },
        PhiliaFieldVariant {
          when: vec![
            PhiliaFieldCondition {
              path: "./type".to_string(),
              equals: Some(json!("WebSocket")),
              not_equals: None,
              in_values: None,
            },
            PhiliaFieldCondition {
              path: "./role".to_string(),
              equals: Some(json!("Client")),
              not_equals: None,
              in_values: None,
            },
          ],
          schema: json!({
            "type": "array",
            "minItems": 1,
            "items": { "type": "string", "format": "ws-url" },
            "title": "WebSocket 服务端地址列表",
            "x-philia": {
              "title": "WebSocket 服务端地址列表",
              "prompt": "请输入 Philia WebSocket 服务器 URL，多个按半角逗号分隔:",
              "placeholder": "ws://127.0.0.1:2536",
              "widget": "tags",
              "customSeparator": ",",
              "customTransform": "trim"
            }
          }),
        },
      ]),
      ..Default::default()
    },
  );

  SchemaBuilder::nested_object("Philia RPC 通信")
    .property("name", true, name_field)
    .property("type", true, type_field)
    .property("role", true, role_field)
    .property("path", false, path_field)
    .x_philia(PhiliaSchemaExt {
      title: Some("Philia RPC 通信".to_string()),
      group: Some("Philia RPC 通信".to_string()),
      order: Some(50),
      ..Default::default()
    })
    .build()
}

pub fn rust_app_plugin_schema(default_name: &str) -> Value {
  let plugin_field = with_x_philia(
    json!({ "type": "string", "default": default_name }),
    PhiliaSchemaExt {
      title: Some("绑定 Rust 插件目录名".to_string()),
      readonly: Some(true),
      skip_in_wizard: Some(true),
      omit_if_empty: Some(true),
      order: Some(3),
      ..Default::default()
    },
  );
  SchemaBuilder::root_object(format!("{default_name} Rust 应用插件配置"))
    .property("id", true, field_ulid_id())
    .property(
      "name",
      true,
      field_readonly_name(default_name, "应用插件名称"),
    )
    .property("plugin", false, plugin_field)
    .property("command", true, command_config_schema())
    .property("philia", true, philia_rpc_schema(ProjectKind::Impl, None))
    .property("logger", false, logger_config_schema())
    .build()
}

pub fn onebotv11_impl_schema(default_name: &str) -> Value {
  let server_type = with_x_philia(
    json!({ "type": "string", "enum": ["ws-reverse", "ws"], "default": "ws-reverse" }),
    PhiliaSchemaExt {
      title: Some("OneBotv11 连接类型".to_string()),
      widget: Some(PhiliaWidgetKind::Select),
      options: Some(vec![
        PhiliaOptionItem::new(
          "反向 WebSocket (作为应用端监听端口 / ws-reverse)",
          "ws-reverse",
        ),
        PhiliaOptionItem::new("正向 WebSocket (连接 OneBotv11 服务端 / ws)", "ws"),
      ]),
      locks: Some(vec![PhiliaFieldLock {
        when: Some(vec![PhiliaFieldCondition {
          path: "./type".to_string(),
          equals: Some(json!("ws-reverse")),
          not_equals: None,
          in_values: None,
        }]),
        target_path: "/philia/role".to_string(),
        value: json!("Client"),
        reason: Some("OneBotv11 反向 WS 模式下建议通过 Philia Client 主动连接应用端".to_string()),
      }]),
      group: Some("OneBotv11 协议连接".to_string()),
      order: Some(11),
      ..Default::default()
    },
  );
  let server_path = with_x_philia(
    json!({
      "anyOf": [
        { "type": "integer", "minimum": 1, "maximum": 65535 },
        { "type": "string", "minLength": 1 }
      ]
    }),
    PhiliaSchemaExt {
      title: Some("OneBotv11 端口或 URL".to_string()),
      group: Some("OneBotv11 协议连接".to_string()),
      order: Some(12),
      variants: Some(vec![
        PhiliaFieldVariant {
          when: vec![PhiliaFieldCondition {
            path: "./type".to_string(),
            equals: Some(json!("ws-reverse")),
            not_equals: None,
            in_values: None,
          }],
          schema: json!({
            "type": "integer",
            "minimum": 1,
            "maximum": 65535,
            "default": 2536,
            "title": "反向 WS 监听端口",
            "x-philia": { "title": "反向 WS 监听端口", "widget": "port" }
          }),
        },
        PhiliaFieldVariant {
          when: vec![PhiliaFieldCondition {
            path: "./type".to_string(),
            equals: Some(json!("ws")),
            not_equals: None,
            in_values: None,
          }],
          schema: json!({
            "type": "string",
            "format": "ws-url",
            "title": "正向 WS 连接地址",
            "x-philia": {
              "title": "正向 WS 连接地址",
              "placeholder": "ws://127.0.0.1:3001",
              "widget": "url"
            }
          }),
        },
      ]),
      ..Default::default()
    },
  );
  let server_obj = SchemaBuilder::nested_object("OneBotv11 协议连接")
    .property("type", true, server_type)
    .property("path", true, server_path)
    .x_philia(PhiliaSchemaExt {
      title: Some("OneBotv11 协议连接".to_string()),
      group: Some("OneBotv11 协议连接".to_string()),
      order: Some(10),
      ..Default::default()
    })
    .build();
  let token = with_x_philia(
    json!({ "type": "string" }),
    PhiliaSchemaExt {
      title: Some("鉴权 Access Token".to_string()),
      widget: Some(PhiliaWidgetKind::Password),
      secret: Some(true),
      omit_if_empty: Some(true),
      group: Some("OneBotv11 协议连接".to_string()),
      order: Some(15),
      ..Default::default()
    },
  );
  SchemaBuilder::root_object(format!("{default_name} OneBotv11 实现端配置"))
    .property("id", true, field_ulid_id())
    .property(
      "name",
      true,
      field_readonly_name(default_name, "协议实现端名称"),
    )
    .property("server", true, server_obj)
    .property("access_token", false, token)
    .property("philia", true, philia_rpc_schema(ProjectKind::App, None))
    .property("logger", false, logger_config_schema())
    .build()
}

pub fn onebotv11_app_schema(default_name: &str) -> Value {
  let server_type = with_x_philia(
    json!({ "type": "string", "enum": ["ws", "ws-reverse"], "default": "ws" }),
    PhiliaSchemaExt {
      title: Some("OneBotv11 连接类型".to_string()),
      widget: Some(PhiliaWidgetKind::Select),
      options: Some(vec![
        PhiliaOptionItem::new("正向 WebSocket (作为 OneBotv11 服务端监听 / ws)", "ws"),
        PhiliaOptionItem::new(
          "反向 WebSocket (连接 OneBotv11 应用端 / ws-reverse)",
          "ws-reverse",
        ),
      ]),
      group: Some("OneBotv11 协议连接".to_string()),
      order: Some(11),
      ..Default::default()
    },
  );
  let server_path = with_x_philia(
    json!({
      "anyOf": [
        { "type": "integer", "minimum": 1, "maximum": 65535 },
        { "type": "string", "minLength": 1 }
      ]
    }),
    PhiliaSchemaExt {
      title: Some("OneBotv11 监听端口或应用端 URL".to_string()),
      group: Some("OneBotv11 协议连接".to_string()),
      order: Some(12),
      variants: Some(vec![
        PhiliaFieldVariant {
          when: vec![PhiliaFieldCondition {
            path: "./type".to_string(),
            equals: Some(json!("ws")),
            not_equals: None,
            in_values: None,
          }],
          schema: json!({
            "type": "integer",
            "minimum": 1,
            "maximum": 65535,
            "default": 2536,
            "title": "正向 WS 监听端口",
            "x-philia": { "title": "正向 WS 监听端口", "widget": "port" }
          }),
        },
        PhiliaFieldVariant {
          when: vec![PhiliaFieldCondition {
            path: "./type".to_string(),
            equals: Some(json!("ws-reverse")),
            not_equals: None,
            in_values: None,
          }],
          schema: json!({
            "type": "string",
            "format": "ws-url",
            "title": "反向 WS 应用端地址",
            "x-philia": {
              "title": "反向 WS 应用端地址",
              "placeholder": "ws://127.0.0.1:8080/onebot/v11/ws",
              "widget": "url"
            }
          }),
        },
      ]),
      ..Default::default()
    },
  );
  let server_obj = SchemaBuilder::nested_object("OneBotv11 下游服务")
    .property("type", true, server_type)
    .property("path", true, server_path)
    .x_philia(PhiliaSchemaExt {
      title: Some("OneBotv11 下游服务".to_string()),
      group: Some("OneBotv11 协议连接".to_string()),
      order: Some(10),
      ..Default::default()
    })
    .build();
  let token = with_x_philia(
    json!({ "type": "string" }),
    PhiliaSchemaExt {
      title: Some("鉴权 Access Token".to_string()),
      widget: Some(PhiliaWidgetKind::Password),
      secret: Some(true),
      omit_if_empty: Some(true),
      group: Some("OneBotv11 协议连接".to_string()),
      order: Some(15),
      ..Default::default()
    },
  );
  SchemaBuilder::root_object(format!("{default_name} OneBotv11 应用端配置"))
    .property("id", true, field_ulid_id())
    .property(
      "name",
      true,
      field_readonly_name(default_name, "应用桥接名称"),
    )
    .property("server", true, server_obj)
    .property("access_token", false, token)
    .property("philia", true, philia_rpc_schema(ProjectKind::Impl, None))
    .property("logger", false, logger_config_schema())
    .build()
}

pub fn milky_impl_schema(default_name: &str) -> Value {
  let server = with_x_philia(
    json!({ "type": "string", "format": "http-url" }),
    PhiliaSchemaExt {
      title: Some("Milky 服务端地址".to_string()),
      placeholder: Some("http://127.0.0.1:3000".to_string()),
      widget: Some(PhiliaWidgetKind::Url),
      group: Some("Milky 协议连接".to_string()),
      order: Some(10),
      ..Default::default()
    },
  );
  let token = with_x_philia(
    json!({ "type": "string" }),
    PhiliaSchemaExt {
      title: Some("Milky Access Token".to_string()),
      widget: Some(PhiliaWidgetKind::Password),
      secret: Some(true),
      omit_if_empty: Some(true),
      group: Some("Milky 协议连接".to_string()),
      order: Some(11),
      ..Default::default()
    },
  );
  SchemaBuilder::root_object(format!("{default_name} Milky 实现端配置"))
    .property("id", true, field_ulid_id())
    .property(
      "name",
      true,
      field_readonly_name(default_name, "协议实现端名称"),
    )
    .property("server", true, server)
    .property("access_token", false, token)
    .property("philia", true, philia_rpc_schema(ProjectKind::App, None))
    .property("logger", false, logger_config_schema())
    .build()
}

impl ConfigSchemaProvider for OneBotv11ImplConfig {
  fn config_schema(default_name: &str) -> Value {
    onebotv11_impl_schema(default_name)
  }
}

impl ConfigSchemaProvider for OneBotv11AppConfig {
  fn config_schema(default_name: &str) -> Value {
    onebotv11_app_schema(default_name)
  }
}

impl ConfigSchemaProvider for MilkyImplConfig {
  fn config_schema(default_name: &str) -> Value {
    milky_impl_schema(default_name)
  }
}

impl ConfigSchemaProvider for PluginProjectConfig {
  fn config_schema(default_name: &str) -> Value {
    rust_app_plugin_schema(default_name)
  }
}

/// Declarative helper macro for quickly defining a `JSON Schema Draft 2020-12 + x-philia` object
/// without requiring external proc-macro crates.
#[macro_export]
macro_rules! philia_config_schema {
  (
    title: $title:expr,
    properties: {
      $( $name:literal $( [$req:ident] )? : $schema:expr ),* $(,)?
    }
  ) => {{
    let mut builder = $crate::schema::SchemaBuilder::root_object($title);
    $(
      let is_req = $crate::__philia_is_req!($( $req )?);
      builder = builder.property($name, is_req, $schema);
    )*
    builder.build()
  }};
}

#[doc(hidden)]
#[macro_export]
macro_rules! __philia_is_req {
  (required) => {
    true
  };
  () => {
    false
  };
}

/// Synchronizes an exported JSON Schema `Value` into a `philia.yml` manifest under `schema:`.
pub fn sync_schema_into_philia_yml(philia_yml_path: &Path, schema: &Value) -> Result<()> {
  let mut doc: serde_yaml_ng::Mapping = if philia_yml_path.is_file() {
    let raw = std::fs::read_to_string(philia_yml_path).map_err(|e| {
      PhiliaError::msg(format!("failed to read {}: {e}", philia_yml_path.display()))
    })?;
    serde_yaml_ng::from_str(&raw).map_err(|e| {
      PhiliaError::msg(format!(
        "invalid YAML in {}: {e}",
        philia_yml_path.display()
      ))
    })?
  } else {
    serde_yaml_ng::Mapping::new()
  };

  let schema_yaml: serde_yaml_ng::Value = serde_yaml_ng::to_value(schema)
    .map_err(|e| PhiliaError::msg(format!("failed to convert JSON schema to YAML: {e}")))?;
  doc.insert(
    serde_yaml_ng::Value::String("schema".to_string()),
    schema_yaml,
  );

  let serialized = serde_yaml_ng::to_string(&serde_yaml_ng::Value::Mapping(doc))
    .map_err(|e| PhiliaError::msg(format!("failed to serialize philia.yml: {e}")))?;
  std::fs::write(philia_yml_path, serialized).map_err(|e| {
    PhiliaError::msg(format!(
      "failed to write {}: {e}",
      philia_yml_path.display()
    ))
  })
}
