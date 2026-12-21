use crate::config::{ExposureConfig, ExposureMode, ServerConfig};
use anyhow::{Result, bail};
use rmcp::model::{Tool, JsonObject};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::{BTreeMap, BTreeSet, HashMap}, sync::Arc};

pub const SEARCH: &str = "search_tools";
pub const GET: &str = "get_tool";
pub const CALL: &str = "call_tool";

#[derive(Clone)]
pub struct Entry {
    pub backend: String,
    pub original: String,
    pub tool: Tool,
    frequencies: Arc<HashMap<String,usize>>,
    length: usize,
    validator: Option<Arc<jsonschema::Validator>>,
}

impl Entry {
    pub fn validate(&self, args: &JsonObject) -> Result<()> {
        let validator = self.validator.as_ref().ok_or_else(|| anyhow::anyhow!("unsupported or invalid input schema"))?;
        if !validator.is_valid(&Value::Object(args.clone())) { bail!("arguments do not satisfy the tool input schema"); }
        Ok(())
    }
}
pub type Catalog = BTreeMap<String, Entry>;

pub fn public_alias(server: &str, original: &str) -> String {
    let normal = format!("{server}__{original}");
    // A readable suffix cannot start with an underscore; this makes the right
    // edge of the delimiter unambiguous even if the server name ends in "_".
    if normal.len() <= 64 && !original.starts_with("x_") && !original.starts_with('_') && !original.is_empty()
        && original.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-') {
        return normal;
    }
    let digest = Sha256::digest(original.as_bytes());
    let hash: String = digest[..16].iter().map(|b| format!("{b:02x}")).collect();
    format!("{server}__x_{hash}")
}

/// Backend names cannot contain a double underscore. Tool suffixes cannot start
/// with an underscore, so the first underscore run of length >= 2 ends the prefix.
pub fn alias_backend(alias: &str) -> Option<&str> {
    let start = alias.find("__")?;
    let end = start + alias[start..].bytes().take_while(|b| *b == b'_').count();
    let backend = &alias[..end - 2];
    (!backend.is_empty() && !alias[end..].is_empty()).then_some(backend)
}

pub fn add_tools(catalog: &mut Catalog, server: &ServerConfig, tools: Vec<Tool>) -> Result<()> {
    // Build completely before committing: never retain a partially admitted backend.
    let mut local = BTreeMap::new();
    for mut tool in tools {
        if !server.permits(&tool.name) { continue; }
        let original = tool.name.to_string();
        let alias = public_alias(&server.name, &original);
        if catalog.contains_key(&alias) || local.contains_key(&alias) {
            bail!("duplicate public tool alias for backend {}", server.name);
        }
        tool.name = alias.clone().into();
        // The MVP serves tools only; don't advertise upstream app/resource metadata or icons.
        tool.meta = None;
        tool.icons = None;
        // Cap individual context contributions without corrupting JSON schemas.
        if serde_json::to_vec(&tool)?.len() > 65536 { bail!("tool definition exceeds 64 KiB"); }
        let mut terms = tokenize(&format!("{alias} {original} {}",server.name));
        terms.extend(terms.clone());
        terms.extend(tokenize(tool.description.as_deref().unwrap_or("")));
        terms.extend(tokenize(&Value::Object((*tool.input_schema).clone()).to_string()));
        let length = terms.len();
        let mut frequencies = HashMap::new();
        for term in terms { *frequencies.entry(term).or_default() += 1; }
        let schema = Value::Object((*tool.input_schema).clone());
        let validator = if contains_external_reference(&schema) { None } else { jsonschema::validator_for(&schema).ok().map(Arc::new) };
        local.insert(alias, Entry { backend: server.name.clone(), original, tool, frequencies: Arc::new(frequencies), length, validator });
    }
    catalog.extend(local);
    Ok(())
}

fn schema(v: Value) -> JsonObject { v.as_object().expect("schema object").clone() }
pub fn meta_tools() -> Vec<Tool> {
    vec![
        Tool::new(SEARCH, "Search permitted backend tools by intent, name or description; use get_tool before calling a discovered tool.",
            schema(json!({"type":"object","properties":{"query":{"type":"string","minLength":1,"maxLength":1024},"server":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":20}},"required":["query"],"additionalProperties":false}))),
        Tool::new(GET, "Get a permitted tool schema by name, or read a retained result by result_id and byte offset.",
            schema(json!({"type":"object","properties":{"name":{"type":"string"},"result_id":{"type":"integer","minimum":1},"offset":{"type":"integer","minimum":0}},"oneOf":[{"required":["name"],"not":{"anyOf":[{"required":["result_id"]},{"required":["offset"]}]}},{"required":["result_id"],"not":{"required":["name"]}}],"additionalProperties":false}))),
        Tool::new(CALL, "Execute a permitted backend tool. Use get_tool to obtain its schema first. Arguments must match that schema.",
            schema(json!({"type":"object","properties":{"name":{"type":"string"},"arguments":{"type":"object"}},"required":["name","arguments"],"additionalProperties":false}))),
    ]
}
pub fn visible_tools(catalog: &Catalog, exposure: &ExposureConfig) -> Result<Vec<Tool>> {
    let mut tools: Vec<Tool> = match exposure.mode {
        ExposureMode::Direct => catalog.values().map(|e| e.tool.clone()).collect(),
        ExposureMode::Search | ExposureMode::Hybrid => meta_tools(),
    };
    if exposure.mode == ExposureMode::Hybrid {
        for pin in &exposure.pinned_tools {
            if let Some(entry) = catalog.get(pin) { tools.push(entry.tool.clone()); }
        }
    }
    if tools.len() > exposure.max_visible_tools {
        bail!("visible tool budget exceeded: {} > {}; choose search/hybrid or reduce the allowlist", tools.len(), exposure.max_visible_tools);
    }
    if serde_json::to_vec(&tools)?.len() > 256 * 1024 { bail!("visible definition budget exceeds 256 KiB; use search mode"); }
    Ok(tools)
}
pub fn direct_allowed(name: &str, exposure: &ExposureConfig) -> bool {
    exposure.mode == ExposureMode::Direct
        || (exposure.mode == ExposureMode::Hybrid && exposure.pinned_tools.iter().any(|p| p == name))
}
pub fn validate_arguments(tool: &Tool, args: &JsonObject) -> Result<()> {
    let schema = Value::Object((*tool.input_schema).clone());
    if contains_external_reference(&schema) { bail!("external schema references are not supported"); }
    let validator = jsonschema::validator_for(&schema).map_err(|_| anyhow::anyhow!("unsupported or invalid input schema"))?;
    let value = Value::Object(args.clone());
    if !validator.is_valid(&value) { bail!("arguments do not satisfy the tool input schema"); }
    Ok(())
}
fn contains_external_reference(v: &Value) -> bool {
    match v {
        Value::Object(o) => o.iter().any(|(k, v)| {
            (matches!(k.as_str(), "$ref" | "$dynamicRef" | "$recursiveRef")
                && !v.as_str().is_some_and(|s| s.starts_with('#'))) || contains_external_reference(v)
        }),
        Value::Array(a) => a.iter().any(contains_external_reference),
        _ => false,
    }
}

fn tokenize(s: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut last_cjk: Option<char> = None;
    for c in s.chars().flat_map(char::to_lowercase) {
        let cjk = matches!(c as u32, 0x3400..=0x9fff | 0x3040..=0x30ff | 0xac00..=0xd7af);
        if cjk {
            if !word.is_empty() { words.push(std::mem::take(&mut word)); }
            words.push(c.to_string());
            if let Some(p) = last_cjk { words.push(format!("{p}{c}")); }
            last_cjk = Some(c);
        } else {
            last_cjk = None;
            if c.is_alphanumeric() { word.push(c); }
            else if !word.is_empty() { words.push(std::mem::take(&mut word)); }
        }
    }
    if !word.is_empty() { words.push(word); }
    words
}
/// Cached BM25 statistics for all permitted documents and each backend filter.
#[derive(Default)]
struct Corpus {
    count: usize,
    length: usize,
    df: HashMap<String,usize>,
}
impl Corpus {
    fn add(&mut self, entry: &Entry) {
        self.count += 1;
        self.length += entry.length;
        for term in entry.frequencies.keys() { *self.df.entry(term.clone()).or_default() += 1; }
    }
}
pub struct SearchIndex {
    catalog: Catalog,
    all: Corpus,
    by_backend: HashMap<String,Corpus>,
}
impl SearchIndex {
    pub fn new(catalog: Catalog) -> Self {
        let mut all = Corpus::default();
        let mut by_backend = HashMap::<String,Corpus>::new();
        for entry in catalog.values() {
            all.add(entry);
            by_backend.entry(entry.backend.clone()).or_default().add(entry);
        }
        Self { catalog, all, by_backend }
    }
    pub fn search(&self, query: &str, backend: Option<&str>, limit: usize) -> Vec<Value> {
        let query_terms: BTreeSet<_> = tokenize(query).into_iter().collect();
        if query_terms.is_empty() { return vec![]; }
        let corpus = match backend { Some(b) => match self.by_backend.get(b) { Some(c) => c, None => return vec![] }, None => &self.all };
        let n = corpus.count as f64;
        let avg = if n > 0.0 { (corpus.length as f64 / n).max(1.0) } else { 1.0 };
        let mut scored = Vec::new();
        for (name, entry) in &self.catalog {
            if backend.is_some_and(|b| b != entry.backend) { continue; }
            let mut score = 0.0;
            for term in &query_terms {
                let tf = *entry.frequencies.get(term).unwrap_or(&0) as f64;
                let frequency = *corpus.df.get(term).unwrap_or(&0) as f64;
                if tf > 0.0 {
                    let idf = ((n - frequency + 0.5) / (frequency + 0.5) + 1.0).ln();
                    score += idf * tf * 2.2 / (tf + 1.2 * (0.25 + 0.75 * entry.length as f64 / avg));
                }
            }
            if name.eq_ignore_ascii_case(query.trim()) || entry.original.eq_ignore_ascii_case(query.trim()) { score += 100.0; }
            if score > 0.0 {
                let description: String = entry.tool.description.as_deref().unwrap_or("").chars().take(400).collect();
                scored.push((score, name.clone(), json!({"name": name, "server": entry.backend, "description": description})));
            }
        }
        scored.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        scored.into_iter().take(limit.min(20)).map(|(_, _, value)| value).collect()
    }
}
#[cfg(test)]
fn search(catalog: &Catalog, query: &str, backend: Option<&str>, limit: usize) -> Vec<Value> {
    SearchIndex::new(catalog.clone()).search(query,backend,limit)
}
pub fn tool_definition(entry: &Entry) -> Value {
    json!({"name": entry.tool.name, "server": entry.backend, "description": entry.tool.description,
        "inputSchema": &*entry.tool.input_schema, "outputSchema": entry.tool.output_schema.as_ref().map(Arc::as_ref),
        "annotations": entry.tool.annotations})
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    #[test]
    fn search_limit_schema_policy_and_modes() {
        let cfg: Config = serde_yaml::from_str("servers:\n  - name: kb\n    connection:\n      transport: stdio\n      command: sample\n    allowed_tools: [read, graph]\n").unwrap();
        let mut catalog = Catalog::new();
        add_tools(&mut catalog, &cfg.servers[0], vec![
            Tool::new("read", "Read knowledge documents 文書検索", schema(json!({"type":"object","required":["id"],"properties":{"id":{"type":"string"}}}))),
            Tool::new("graph", "find graph dependencies", schema(json!({"type":"object"}))),
            Tool::new("delete", "delete documents", schema(json!({"type":"object"}))),
        ]).unwrap();
        assert_eq!(catalog.len(), 2);
        assert_eq!(visible_tools(&catalog,&cfg.exposure).unwrap().len(), 3);
        assert_eq!(search(&catalog,"文書検索",None,1)[0]["name"], "kb__read");
        assert_eq!(search(&catalog,"graph",None,1)[0]["name"], "kb__graph");
        assert!(search(&catalog,"delete",None,5).is_empty());
        assert!(validate_arguments(&catalog["kb__read"].tool, &schema(json!({"id":"a"}))).is_ok());
        assert!(validate_arguments(&catalog["kb__read"].tool, &schema(json!({}))).is_err());
        let hybrid = ExposureConfig { mode: ExposureMode::Hybrid, max_visible_tools: 4, pinned_tools: vec!["kb__graph".into()] };
        assert_eq!(visible_tools(&catalog, &hybrid).unwrap().len(), 4);
        assert!(!direct_allowed("kb__read", &hybrid));
        let direct = ExposureConfig { mode: ExposureMode::Direct, max_visible_tools: 1, pinned_tools: vec![] };
        assert!(visible_tools(&catalog,&direct).is_err());
    }
    #[test]
    fn hundreds_of_tools_and_aliases() {
        let cfg: Config = serde_yaml::from_str("servers:\n  - name: large\n    connection:\n      transport: stdio\n      command: tool\n    allow_all_tools: true\n").unwrap();
        let mut catalog = Catalog::new();
        add_tools(&mut catalog,&cfg.servers[0],(0..500).map(|i| Tool::new(format!("tool_{i}"),format!("operation {i}"),schema(json!({"type":"object"})))).collect()).unwrap();
        assert_eq!(catalog.len(),500);
        assert_eq!(visible_tools(&catalog,&cfg.exposure).unwrap().len(),3);
        assert_eq!(search(&catalog,"large__tool_451",None,1)[0]["name"],"large__tool_451");
        assert!(public_alias("large",&"a".repeat(200)).len() <= 64);
        assert_ne!(public_alias("large","a/b"),public_alias("large","a_b"));
        assert_ne!(public_alias("alpha", "_echo"), public_alias("alpha_", "echo"));
        assert_eq!(alias_backend(&public_alias("alpha", "_echo")), Some("alpha"));
        assert_eq!(alias_backend(&public_alias("alpha_", "echo")), Some("alpha_"));
        assert_eq!(alias_backend(&public_alias("_alpha", "echo__name")), Some("_alpha"));
    }
}
