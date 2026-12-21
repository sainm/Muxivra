use crate::config::{Config, ServerConfig};
use anyhow::{Result, Context, ensure, bail};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImportRequest { pub format: String, pub content: String }
/// Import is a preview only. Every migrated backend is disabled and denied by default.
pub fn preview(request: ImportRequest) -> Result<Value> {
    let value: Value = match request.format.as_str() {
        "vscode" | "claude" => serde_json::from_str(&request.content).context("invalid JSON")?,
        "codex" => serde_json::to_value(toml::from_str::<toml::Value>(&request.content).context("invalid TOML")?)?,
        _ => bail!("format must be vscode, claude or codex"),
    };
    let field = match request.format.as_str() { "vscode" => "servers", "claude" => "mcpServers", _ => "mcp_servers" };
    let source = value.get(field).and_then(Value::as_object).context("server table missing")?;
    ensure!(source.len() <= 64, "at most 64 servers per import");
    let mut servers = Vec::new();
    let mut skipped = Vec::new();
    let mut warnings = Vec::new();
    for (name, entry) in source {
        let Some(obj) = entry.as_object() else { skipped.push(json!({"name":name,"reason":"invalid entry"})); continue };
        let transport = obj.get("type").and_then(Value::as_str).unwrap_or(if obj.contains_key("command") {"stdio"} else {"http"});
        let mut connection = match transport {
            "stdio" if obj.get("command").is_some_and(Value::is_string) => json!({
                "transport":"stdio","command":obj["command"],"args":obj.get("args").cloned().unwrap_or(json!([])),
                "cwd":obj.get("cwd"),"inherit_env":obj.get("env_vars").cloned().unwrap_or(json!([]))
            }),
            "http" | "streamable-http" if obj.get("url").is_some_and(Value::is_string) => json!({
                "transport":"http","url":obj["url"],"bearer_token_env":obj.get("bearer_token_env_var")
            }),
            _ => { skipped.push(json!({"name":name,"reason":"unsupported transport (legacy SSE not migrated)"})); continue }
        };
        // Never import plaintext credential values or silently interpret client-specific variable syntax.
        if let Some(env) = obj.get("env").and_then(Value::as_object) {
            if !env.is_empty() {
                warnings.push(json!({"name":name,"message":"Environment values omitted; configure inherit_env or env manually"}));
            }
        }
        if obj.contains_key("headers") || obj.contains_key("http_headers") || obj.contains_key("env_http_headers") {
            warnings.push(json!({"name":name,"message":"HTTP headers omitted; set bearer_token_env or OAuth explicitly"}));
        }
        if let Some(command) = connection.get("command").and_then(Value::as_str) {
            if command.contains("${") { warnings.push(json!({"name":name,"message":"Resolve client-specific workspace variables before enabling"})); }
        }
        // Never copy obvious secrets from argument flags, inline URLs or assignments.
        let suspicious = connection.get("args").and_then(Value::as_array).is_some_and(|args| args.iter().any(|a| a.as_str().is_some_and(|v| {
            let lower = v.to_ascii_lowercase();
            ["token","secret","password","api-key","api_key","apikey","authorization","credential"].iter().any(|key| lower.contains(key))
                || url::Url::parse(v).is_ok_and(|u| u.query().is_some() || !u.username().is_empty() || u.password().is_some())
        }))) || connection.get("url").and_then(Value::as_str).is_some_and(|v| url::Url::parse(v).is_ok_and(|u| u.query().is_some()));
        if suspicious {
            skipped.push(json!({"name":name,"reason":"possible credential in arguments or URL; register manually with environment references"}));
            continue;
        }
        if let Some(args) = connection.get("args").and_then(Value::as_array) {
            if args.iter().any(|a| a.as_str().is_some_and(|v| v.contains("${"))) {
                warnings.push(json!({"name":name,"message":"Resolve client-specific argument variables before enabling"}));
            }
        }
        if connection.get("transport").and_then(Value::as_str) == Some("stdio") {
            connection["env"] = json!({});
        }
        let candidate = serde_json::from_value::<ServerConfig>(json!({
            "name":name,"enabled":false,"allow_all_tools":false,"allowed_tools":[],"connection":connection,
        }));
        match candidate {
            Ok(server) => {
                let mut config: Config = serde_yaml::from_str("{}")?;
                config.servers.push(server.clone());
                if config.validate().is_ok() { servers.push(server); }
                else { skipped.push(json!({"name":name,"reason":"invalid name or connection"})); }
            }
            Err(_) => skipped.push(json!({"name":name,"reason":"invalid connection fields"})),
        }
    }
    Ok(json!({"servers":servers,"skipped":skipped,"warnings":warnings,"preview_only":true}))
}
pub fn export_gateway(format: &str, url: &str, token_env: Option<&str>) -> Result<Value> {
    // Export the gateway itself, not the original upstreams; keep only one client registration.
    let authenticated = token_env.is_some();
    let token = token_env.unwrap_or("MUXIVRA_DATA_TOKEN");
    let result = match format {
        "vscode" => {
            let mut server = json!({"type":"http","url":url});
            if authenticated { server["headers"] = json!({"Authorization":"Bearer ${input:muxivraToken}"}); }
            let mut result = json!({"servers":{"muxivra":server}});
            if authenticated { result["inputs"] = json!([{"type":"promptString","id":"muxivraToken","description":"Muxivra data token","password":true}]); }
            result
        }
        "claude" => {
            let mut server = json!({"type":"http","url":url});
            if authenticated { server["headers"] = json!({"Authorization":format!("Bearer ${{{token}}}")}); }
            json!({"mcpServers":{"muxivra": server}})
        }
        "codex" => {
            let mut server = json!({"url":url});
            if authenticated { server["bearer_token_env_var"] = json!(token); }
            let config = toml::to_string_pretty(&json!({"mcp_servers":{"muxivra":server}}))?;
            json!({"format":"toml","content":config})
        }
        _ => bail!("format must be vscode, claude or codex"),
    };
    Ok(result)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn safe_preview() {
        let v = preview(ImportRequest{format:"vscode".into(),content:r#"{"servers":{"local":{"type":"stdio","command":"test","env":{"SECRET":"DO_NOT_IMPORT"}},"old":{"type":"sse","url":"http://localhost/sse"}}}"#.into()}).unwrap();
        assert_eq!(v["servers"][0]["enabled"],false);
        assert_eq!(v["servers"][0]["allow_all_tools"],false);
        assert!(!v.to_string().contains("DO_NOT_IMPORT"));
        assert_eq!(v["skipped"].as_array().unwrap().len(),1);
        let t = export_gateway("codex","http://127.0.0.1:8080/mcp",Some("CUSTOM_TOKEN")).unwrap();
        assert!(t["content"].as_str().unwrap().contains("CUSTOM_TOKEN"));
    }
}
