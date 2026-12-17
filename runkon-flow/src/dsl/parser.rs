use std::collections::HashMap;
use std::fs;
use std::path::Path;

use super::lexer::{Lexer, Token};
use super::types::{
    AgentRef, AlwaysNode, CallNode, CallWorkflowNode, Condition, DoNode, DoWhileNode, ForEachNode,
    GateKind, GateNode, GateOptions, IfNode, InputDecl, InputType, OnChildFail, OnChildStop,
    OnCycle, OnFail, OnFailAction, OnMaxIter, OnReject, OnTimeout, ParallelNode, QualityGateConfig,
    Schedule, ScheduleSpec, ScriptNode, StopNode, UnlessNode, WhileNode, WorkflowDef, WorkflowNode,
    WorkflowTrigger,
};

// ---------------------------------------------------------------------------
// Parser helpers
// ---------------------------------------------------------------------------

/// Reject an agent path that contains parent-directory components (`..`).
///
/// Enforced at parse time so any future code path that constructs an
/// `AgentRef::Path` via the parser cannot bypass `script_utils::resolve_script_path`'s
/// containment check.
fn validate_agent_path(s: &str) -> std::result::Result<(), String> {
    if Path::new(s)
        .components()
        .any(|c| c == std::path::Component::ParentDir)
    {
        return Err(format!(
            "agent path contains parent-directory traversal (..): {s}"
        ));
    }
    Ok(())
}

/// A value from a key-value pair in the DSL, remembering whether it was quoted.
#[derive(Debug, Clone)]
enum KvValue {
    Quoted(String),
    Bare(String),
    Array(Vec<String>),
    Map(HashMap<String, String>),
}

impl KvValue {
    fn as_str(&self) -> &str {
        match self {
            Self::Quoted(s) | Self::Bare(s) => s.as_str(),
            Self::Array(_) => unreachable!("BUG: as_str() called on KvValue::Array"),
            Self::Map(_) => unreachable!("BUG: as_str() called on KvValue::Map"),
        }
    }

    fn into_string(self) -> String {
        match self {
            Self::Quoted(s) | Self::Bare(s) => s,
            Self::Array(_) => unreachable!("BUG: into_string() called on KvValue::Array"),
            Self::Map(_) => unreachable!("BUG: into_string() called on KvValue::Map"),
        }
    }

    fn into_string_array(self) -> Vec<String> {
        match self {
            Self::Array(v) => v,
            Self::Quoted(s) | Self::Bare(s) => vec![s],
            Self::Map(_) => unreachable!("BUG: into_string_array() called on KvValue::Map"),
        }
    }

    fn into_agent_ref(self) -> std::result::Result<AgentRef, String> {
        match self {
            Self::Bare(s) => Ok(AgentRef::Name(s)),
            Self::Quoted(s) if s.contains('/') => {
                validate_agent_path(&s)?;
                Ok(AgentRef::Path(s))
            }
            Self::Quoted(s) => Ok(AgentRef::Name(s)),
            Self::Array(_) => unreachable!("BUG: into_agent_ref() called on KvValue::Array"),
            Self::Map(_) => unreachable!("BUG: into_agent_ref() called on KvValue::Map"),
        }
    }

    fn into_bool(self) -> std::result::Result<bool, String> {
        match self {
            Self::Quoted(s) | Self::Bare(s) => match s.as_str() {
                "true" => Ok(true),
                "false" => Ok(false),
                _ => Err(format!("invalid boolean `{s}`: expected true or false")),
            },
            Self::Array(_) => Err("expected true or false, found an array".to_string()),
            Self::Map(_) => Err("expected true or false, found a map".to_string()),
        }
    }

    fn into_u32(self) -> std::result::Result<u32, String> {
        match self {
            Self::Quoted(s) | Self::Bare(s) => {
                s.parse::<u32>().map_err(|_| format!("invalid u32: {s}"))
            }
            Self::Array(_) => Err("BUG: into_u32() called on KvValue::Array".to_string()),
            Self::Map(_) => Err("BUG: into_u32() called on KvValue::Map".to_string()),
        }
    }
}

// ---------------------------------------------------------------------------
// Parser
// ---------------------------------------------------------------------------

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
    warnings: Vec<String>,
}

impl Parser {
    fn new(tokens: Vec<Token>) -> Self {
        Self {
            tokens,
            pos: 0,
            warnings: Vec::new(),
        }
    }

    fn peek(&self) -> &Token {
        self.tokens.get(self.pos).unwrap_or(&Token::Eof)
    }

    fn advance(&mut self) -> Token {
        let tok = self.tokens.get(self.pos).cloned().unwrap_or(Token::Eof);
        self.pos += 1;
        tok
    }

    fn expect(&mut self, expected: &Token) -> std::result::Result<(), String> {
        let tok = self.advance();
        if &tok == expected {
            Ok(())
        } else {
            Err(format!("Expected {expected:?}, got {tok:?}"))
        }
    }
}

fn keyword_token_to_ident(tok: Token) -> std::result::Result<String, Token> {
    match tok {
        Token::Required => Ok("required".to_string()),
        Token::Default => Ok("default".to_string()),
        Token::Description => Ok("description".to_string()),
        Token::Boolean => Ok("boolean".to_string()),
        Token::Call => Ok("call".to_string()),
        Token::If => Ok("if".to_string()),
        Token::Unless => Ok("unless".to_string()),
        Token::While => Ok("while".to_string()),
        Token::Parallel => Ok("parallel".to_string()),
        Token::Gate => Ok("gate".to_string()),
        Token::Always => Ok("always".to_string()),
        Token::Script => Ok("script".to_string()),
        Token::ForEach => Ok("foreach".to_string()),
        Token::Workflow => Ok("workflow".to_string()),
        Token::Inputs => Ok("inputs".to_string()),
        other => Err(other),
    }
}

// Keys each construct reads; any other key is a parse error (#250).
const META_KEYS: &[&str] = &[
    "title",
    "description",
    "trigger",
    "targets",
    "group",
    "every",
    "cron",
    "timezone",
];
const CALL_KEYS: &[&str] = &[
    "optional",
    "retries",
    "on_fail",
    "as",
    "output",
    "with",
    "plugin_dirs",
    "timeout",
    "max_turns",
    "require_output",
    "resource",
];
const CALL_WORKFLOW_KEYS: &[&str] = &[
    "optional",
    "retries",
    "on_fail",
    "as",
    "on_child_stop",
    "resource",
];
/// The options shared by `while` and `do … while`.
struct LoopOptions {
    max_iterations: u32,
    stuck_after: Option<u32>,
    on_max_iter: OnMaxIter,
    max_cost_usd: Option<String>,
    on_max_cost: Option<OnMaxIter>,
}

const LOOP_KEYS: &[&str] = &[
    "max_iterations",
    "stuck_after",
    "on_max_iter",
    "max_cost_usd",
    "on_max_cost",
];
const PARALLEL_KEYS: &[&str] = &["fail_fast", "min_success", "output", "with", "resource"];
const PARALLEL_CALL_KEYS: &[&str] = &["output", "with", "if", "retries", "require_output"];
const QUALITY_GATE_KEYS: &[&str] = &["source", "threshold", "on_fail", "as"];
const GATE_KEYS: &[&str] = &[
    "prompt",
    "min_approvals",
    "mode",
    "timeout",
    "on_timeout",
    "on_reject",
    "as",
    "options",
];
const SCRIPT_KEYS: &[&str] = &[
    "run", "env", "timeout", "retries", "on_fail", "as", "resource",
];
const FOREACH_KEYS: &[&str] = &[
    "over",
    "max_parallel",
    "workflow",
    "scope",
    "filter",
    "inputs",
    "ordered",
    "on_cycle",
    "on_child_fail",
    "resource",
];

impl Parser {
    fn expect_ident(&mut self) -> std::result::Result<String, String> {
        match self.advance() {
            Token::Ident(s) => Ok(s),
            tok => {
                keyword_token_to_ident(tok).map_err(|t| format!("Expected identifier, got {t:?}"))
            }
        }
    }

    fn expect_value(&mut self) -> std::result::Result<KvValue, String> {
        match self.advance() {
            Token::StringLit(s) => Ok(KvValue::Quoted(s)),
            Token::Int(n) => Ok(KvValue::Bare(n.to_string())),
            Token::Ident(s) => {
                if self.peek() == &Token::Dot {
                    self.advance();
                    let field = self.expect_ident()?;
                    Ok(KvValue::Bare(format!("{s}.{field}")))
                } else {
                    Ok(KvValue::Bare(s))
                }
            }
            Token::LBrace => {
                let kvs = self.parse_kvs()?;
                self.expect(&Token::RBrace)?;
                let map: HashMap<String, String> =
                    kvs.into_iter().map(|(k, v)| (k, v.into_string())).collect();
                Ok(KvValue::Map(map))
            }
            Token::LBracket => {
                let mut items = Vec::new();
                while self.peek() != &Token::RBracket && self.peek() != &Token::Eof {
                    let item = self.expect_value()?;
                    items.push(item.into_string());
                    if self.peek() == &Token::Comma {
                        self.advance();
                    }
                }
                self.expect(&Token::RBracket)?;
                Ok(KvValue::Array(items))
            }
            tok => keyword_token_to_ident(tok)
                .map(KvValue::Bare)
                .map_err(|t| format!("Expected value (string, int, ident, or array), got {t:?}")),
        }
    }

    fn expect_agent_ref(&mut self) -> std::result::Result<AgentRef, String> {
        match self.advance() {
            Token::Ident(s) => Ok(AgentRef::Name(s)),
            Token::Required => Ok(AgentRef::Name("required".to_string())),
            Token::Default => Ok(AgentRef::Name("default".to_string())),
            Token::Description => Ok(AgentRef::Name("description".to_string())),
            Token::StringLit(s) => {
                validate_agent_path(&s)?;
                Ok(AgentRef::Path(s))
            }
            other => Err(format!(
                "Expected agent name (identifier) or path (quoted string), got {other:?}"
            )),
        }
    }

    fn parse_kvs(&mut self) -> std::result::Result<HashMap<String, KvValue>, String> {
        let mut kvs = HashMap::new();
        loop {
            if self.pos + 1 < self.tokens.len() {
                let is_kv_key = matches!(
                    self.peek(),
                    Token::Ident(_)
                        | Token::Required
                        | Token::Default
                        | Token::Description
                        | Token::If
                        | Token::Workflow
                        | Token::Inputs
                );
                let next_is_eq = self.tokens.get(self.pos + 1) == Some(&Token::Equals);
                if is_kv_key && next_is_eq {
                    let key = self.expect_ident()?;
                    self.expect(&Token::Equals)?;
                    let value = self.expect_value()?;
                    kvs.insert(key, value);
                    continue;
                }
            }
            break;
        }
        Ok(kvs)
    }

    fn parse_workflow(&mut self) -> std::result::Result<WorkflowDef, String> {
        self.expect(&Token::Workflow)?;
        let name = self.expect_ident()?;
        self.expect(&Token::LBrace)?;

        let mut title: Option<String> = None;
        let mut description = String::new();
        let mut trigger = WorkflowTrigger::Manual;
        let mut every: Option<String> = None;
        let mut cron: Option<String> = None;
        let mut timezone: Option<String> = None;
        let mut targets: Vec<String> = Vec::new();
        let mut group: Option<String> = None;
        let mut inputs = Vec::new();
        let mut body = Vec::new();
        let mut always = Vec::new();

        while self.peek() != &Token::RBrace && self.peek() != &Token::Eof {
            match self.peek() {
                Token::Meta => {
                    self.advance();
                    self.expect(&Token::LBrace)?;
                    let kvs = self.parse_kvs()?;
                    self.expect(&Token::RBrace)?;
                    Self::reject_optional(&kvs, "`meta`")?;
                    Self::reject_unknown(&kvs, META_KEYS, "`meta`")?;

                    if let Some(t) = kvs.get("title") {
                        title = Some(t.as_str().to_string());
                    }
                    if let Some(desc) = kvs.get("description") {
                        description = desc.as_str().to_string();
                    }
                    if let Some(trig) = kvs.get("trigger") {
                        let trig_str = trig.as_str();
                        trigger = trig_str
                            .parse::<WorkflowTrigger>()
                            .map_err(|e| format!("In meta block: {e}"))?;
                        if trigger == WorkflowTrigger::Pr {
                            self.warnings.push(format!(
                                "trigger '{}' is not implemented in v1; only 'manual' is active",
                                trig_str
                            ));
                        }
                    }
                    let read = |key: &str| kvs.get(key).map(|v| v.as_str().to_string());
                    every = read("every").or(every);
                    cron = read("cron").or(cron);
                    timezone = read("timezone").or(timezone);
                    if let Some(tgts) = kvs.get("targets") {
                        targets = tgts.clone().into_string_array();
                    }
                    if let Some(grp) = kvs.get("group") {
                        group = Some(grp.as_str().to_string());
                    }
                }
                Token::Inputs => {
                    self.advance();
                    self.expect(&Token::LBrace)?;
                    while self.peek() != &Token::RBrace && self.peek() != &Token::Eof {
                        let input_name = self.expect_ident()?;
                        let mut required = false;
                        let mut default: Option<String> = None;
                        let mut description: Option<String> = None;
                        let mut input_type = InputType::String;
                        loop {
                            match self.peek() {
                                Token::Required => {
                                    self.advance();
                                    required = true;
                                }
                                Token::Boolean => {
                                    self.advance();
                                    input_type = InputType::Boolean;
                                }
                                Token::Default => {
                                    self.advance();
                                    self.expect(&Token::Equals)?;
                                    default = Some(self.expect_value()?.into_string());
                                }
                                Token::Description => {
                                    self.advance();
                                    self.expect(&Token::Equals)?;
                                    description = Some(self.expect_value()?.into_string());
                                }
                                _ => break,
                            }
                        }
                        if input_type == InputType::Boolean {
                            required = false;
                        } else if !required && default.is_none() {
                            required = true;
                        }
                        inputs.push(InputDecl {
                            name: input_name,
                            required,
                            default,
                            description,
                            input_type,
                        });
                    }
                    self.expect(&Token::RBrace)?;
                }
                Token::Always => {
                    self.advance();
                    self.expect(&Token::LBrace)?;
                    always.extend(self.parse_body()?);
                }
                _ => {
                    body.push(self.parse_node()?);
                }
            }
        }

        self.expect(&Token::RBrace)?;

        let schedule = build_schedule(&name, &trigger, every, cron, timezone)?;

        Ok(WorkflowDef {
            name,
            title,
            description,
            trigger,
            schedule,
            targets,
            group,
            inputs,
            body,
            always,
            source_path: String::new(),
        })
    }

    fn parse_node(&mut self) -> std::result::Result<WorkflowNode, String> {
        match self.peek() {
            Token::Call => {
                if self.tokens.get(self.pos + 1) == Some(&Token::Workflow) {
                    self.parse_call_workflow().map(WorkflowNode::CallWorkflow)
                } else {
                    self.parse_call().map(WorkflowNode::Call)
                }
            }
            Token::If => self.parse_if().map(WorkflowNode::If),
            Token::Unless => self.parse_unless().map(WorkflowNode::Unless),
            Token::While => self.parse_while().map(WorkflowNode::While),
            Token::Do => self.parse_do(),
            Token::Parallel => self.parse_parallel().map(WorkflowNode::Parallel),
            Token::Gate => self.parse_gate().map(WorkflowNode::Gate),
            Token::Always => self.parse_always().map(WorkflowNode::Always),
            Token::Script => self.parse_script().map(WorkflowNode::Script),
            Token::ForEach => self.parse_foreach().map(WorkflowNode::ForEach),
            Token::Ident(s) if s == "stop" => self.parse_stop().map(WorkflowNode::Stop),
            other => Err(format!(
                "Expected a workflow node (call, if, unless, while, do, parallel, gate, always, script, foreach, stop), got {other:?}"
            )),
        }
    }

    /// Take the `resource = "<pool key>"` option: a non-empty string, which may hold
    /// `{{input}}` templates resolved when the step runs.
    fn extract_resource(
        kvs: &mut HashMap<String, KvValue>,
        construct: &str,
    ) -> std::result::Result<Option<String>, String> {
        match kvs.remove("resource") {
            None => Ok(None),
            Some(KvValue::Quoted(s) | KvValue::Bare(s)) if !s.trim().is_empty() => Ok(Some(s)),
            Some(KvValue::Quoted(_) | KvValue::Bare(_)) => Err(format!(
                "{construct}: `resource` must name a pool, e.g. resource = \"merge:{{{{repo}}}}\""
            )),
            Some(KvValue::Array(_) | KvValue::Map(_)) => Err(format!(
                "{construct}: `resource` must be a single pool key string"
            )),
        }
    }

    fn extract_retries_on_fail_as_identity(
        kvs: &mut HashMap<String, KvValue>,
        err_prefix: &str,
    ) -> std::result::Result<(u32, Option<OnFail>, Option<String>), String> {
        let retries = kvs
            .get("retries")
            .map(|v| v.as_str().parse::<u32>())
            .transpose()
            .map_err(|e| format!("{err_prefix}invalid retries: {e}"))?
            .unwrap_or(0);
        let on_fail = match kvs.remove("on_fail") {
            None => None,
            Some(v) if v.as_str() == "continue" => Some(OnFail::Continue),
            Some(v) => Some(OnFail::Agent(v.into_agent_ref()?)),
        };
        let as_identity = kvs.remove("as").map(|v| v.into_string());
        Ok((retries, on_fail, as_identity))
    }

    /// `optional` is only meaningful on `call` and `call workflow`; reject it on every
    /// other construct instead of silently ignoring it.
    fn reject_optional(
        kvs: &HashMap<String, KvValue>,
        construct: &str,
    ) -> std::result::Result<(), String> {
        if kvs.contains_key("optional") {
            return Err(format!(
                "`optional` is only allowed on `call` and `call workflow`, not on {construct}"
            ));
        }
        Ok(())
    }

    /// Reject any key of a block that its construct doesn't read, instead of silently
    /// ignoring it (#250): a typo, or a key from a newer engine, fails at parse time.
    fn reject_unknown(
        kvs: &HashMap<String, KvValue>,
        allowed: &[&str],
        construct: &str,
    ) -> std::result::Result<(), String> {
        let mut unknown: Vec<&str> = kvs
            .keys()
            .map(String::as_str)
            .filter(|k| !allowed.contains(k))
            .collect();
        if unknown.is_empty() {
            return Ok(());
        }
        if unknown.contains(&"resource") {
            let hint = if construct == "a `parallel` call" {
                "; put it on the `parallel` block, which holds one place for all its calls"
            } else {
                ""
            };
            return Err(format!(
                "`resource` is not allowed on {construct}; it is allowed on `call`, `script`, \
                 `call workflow`, `parallel` and `foreach` steps{hint}"
            ));
        }
        unknown.sort_unstable();
        let plural = if unknown.len() == 1 { "" } else { "s" };
        Err(format!(
            "unknown option{plural} {} on {construct} (allowed: {})",
            unknown
                .iter()
                .map(|k| format!("`{k}`"))
                .collect::<Vec<_>>()
                .join(", "),
            allowed.join(", ")
        ))
    }

    fn parse_call(&mut self) -> std::result::Result<CallNode, String> {
        self.expect(&Token::Call)?;
        let agent = self.expect_agent_ref()?;

        let mut retries = 0u32;
        let mut on_fail = None;
        let mut output = None;
        let mut with = Vec::new();
        let mut as_identity = None;
        let mut plugin_dirs = Vec::new();
        let mut timeout = None;
        let mut max_turns = None;
        let mut require_output = None;
        let mut optional = false;
        let mut resource = None;

        if self.peek() == &Token::LBrace {
            self.advance();
            let mut kvs = self.parse_kvs()?;
            self.expect(&Token::RBrace)?;
            Self::reject_unknown(&kvs, CALL_KEYS, "`call`")?;

            if let Some(o) = kvs.remove("optional") {
                optional = o
                    .into_bool()
                    .map_err(|e| format!("call: invalid optional: {e}"))?;
            }

            (retries, on_fail, as_identity) =
                Self::extract_retries_on_fail_as_identity(&mut kvs, "")?;
            if let Some(o) = kvs.remove("output") {
                output = Some(o.into_string());
            }
            if let Some(w) = kvs.remove("with") {
                with = w.into_string_array();
            }
            if let Some(pd) = kvs.remove("plugin_dirs") {
                plugin_dirs = pd.into_string_array();
            }
            if let Some(t) = kvs.remove("timeout") {
                timeout = Some(t.into_string());
            }
            if let Some(mt) = kvs.remove("max_turns") {
                max_turns = Some(mt.into_u32()?);
            }
            if let Some(ro) = kvs.remove("require_output") {
                require_output = Some(
                    ro.into_bool()
                        .map_err(|e| format!("call: invalid require_output: {e}"))?,
                );
            }
            resource = Self::extract_resource(&mut kvs, "call")?;
        }

        Ok(CallNode {
            agent,
            retries,
            on_fail,
            output,
            with,
            as_identity,
            plugin_dirs,
            timeout,
            max_turns,
            require_output,
            optional,
            resource,
        })
    }

    fn parse_call_workflow(&mut self) -> std::result::Result<CallWorkflowNode, String> {
        self.expect(&Token::Call)?;
        self.expect(&Token::Workflow)?;
        let workflow_name = self.expect_ident()?;

        let mut inputs = HashMap::new();
        let mut retries = 0u32;
        let mut on_fail = None;
        let mut as_identity = None;
        let mut optional = false;
        let mut on_child_stop = OnChildStop::default();
        let mut resource = None;

        if self.peek() == &Token::LBrace {
            self.advance();

            let mut kvs = self.parse_kvs()?;

            if self.peek() == &Token::Inputs {
                self.advance();
                self.expect(&Token::LBrace)?;
                let input_kvs = self.parse_kvs()?;
                self.expect(&Token::RBrace)?;
                for (k, v) in input_kvs {
                    inputs.insert(k, v.into_string());
                }
            }

            kvs.extend(self.parse_kvs()?);
            self.expect(&Token::RBrace)?;
            Self::reject_unknown(&kvs, CALL_WORKFLOW_KEYS, "`call workflow`")?;

            if let Some(o) = kvs.remove("optional") {
                optional = o.into_bool().map_err(|e| {
                    format!("call workflow '{workflow_name}': invalid optional: {e}")
                })?;
            }
            if let Some(v) = kvs.remove("on_child_stop") {
                let text = match &v {
                    KvValue::Quoted(s) | KvValue::Bare(s) => Some(s.as_str()),
                    KvValue::Array(_) | KvValue::Map(_) => None,
                };
                on_child_stop = match text {
                    Some("stop") => OnChildStop::Stop,
                    Some("continue") => OnChildStop::Continue,
                    _ => {
                        return Err(format!(
                            "call workflow '{workflow_name}': invalid on_child_stop value{} \
                             (expected: stop, continue)",
                            text.map(|s| format!(" '{s}'")).unwrap_or_default()
                        ))
                    }
                };
            }
            (retries, on_fail, as_identity) =
                Self::extract_retries_on_fail_as_identity(&mut kvs, "")?;
            resource =
                Self::extract_resource(&mut kvs, &format!("call workflow '{workflow_name}'"))?;
        }

        Ok(CallWorkflowNode {
            workflow: workflow_name,
            inputs,
            retries,
            on_fail,
            as_identity,
            optional,
            on_child_stop,
            resource,
        })
    }

    /// `stop "reason"`. `stop` is a contextual keyword: it starts a node only where a
    /// node is expected, so `stop` stays usable as a name elsewhere.
    fn parse_stop(&mut self) -> std::result::Result<StopNode, String> {
        self.advance(); // `stop`
        match self.advance() {
            Token::StringLit(reason) => Ok(StopNode { reason }),
            other => Err(format!(
                "`stop` expects a quoted reason, e.g. stop \"not ready\", got {other:?}"
            )),
        }
    }

    fn parse_condition(&mut self) -> std::result::Result<Condition, String> {
        let first = self.expect_ident()?;
        if self.peek() == &Token::Dot {
            self.advance();
            let marker = self.expect_ident()?;
            Ok(Condition::StepMarker {
                step: first,
                marker,
            })
        } else {
            Ok(Condition::BoolInput { input: first })
        }
    }

    fn parse_condition_body(
        &mut self,
    ) -> std::result::Result<(Condition, Vec<WorkflowNode>), String> {
        let condition = self.parse_condition()?;
        self.expect(&Token::LBrace)?;
        let kvs = self.parse_kvs()?;
        Self::reject_optional(&kvs, "an `if`/`unless` block")?;
        let body = self.parse_body()?;
        Ok((condition, body))
    }

    fn parse_body(&mut self) -> std::result::Result<Vec<WorkflowNode>, String> {
        let mut body = Vec::new();
        while self.peek() != &Token::RBrace && self.peek() != &Token::Eof {
            body.push(self.parse_node()?);
        }
        self.expect(&Token::RBrace)?;
        Ok(body)
    }

    fn parse_if(&mut self) -> std::result::Result<IfNode, String> {
        self.expect(&Token::If)?;
        let (condition, body) = self.parse_condition_body()?;
        Ok(IfNode { condition, body })
    }

    fn parse_unless(&mut self) -> std::result::Result<UnlessNode, String> {
        self.expect(&Token::Unless)?;
        let (condition, body) = self.parse_condition_body()?;
        Ok(UnlessNode { condition, body })
    }

    /// Parse a `continue` / `fail` loop key (`on_max_iter`, `on_max_cost`); `None` when absent.
    fn parse_on_max(
        kvs: &HashMap<String, KvValue>,
        key: &str,
    ) -> std::result::Result<Option<OnMaxIter>, String> {
        match kvs.get(key).map(|s| s.as_str()) {
            None => Ok(None),
            Some("continue") => Ok(Some(OnMaxIter::Continue)),
            Some("fail") => Ok(Some(OnMaxIter::Fail)),
            Some(other) => Err(format!("Invalid {key}: {other}")),
        }
    }

    fn parse_loop_options(
        kvs: &HashMap<String, KvValue>,
        loop_kind: &str,
    ) -> std::result::Result<LoopOptions, String> {
        let max_iterations = kvs
            .get("max_iterations")
            .ok_or(format!("{loop_kind} loop requires max_iterations"))?
            .as_str()
            .parse::<u32>()
            .map_err(|e| format!("Invalid max_iterations: {e}"))?;

        let stuck_after = kvs
            .get("stuck_after")
            .map(|v| v.as_str().parse::<u32>())
            .transpose()
            .map_err(|e| format!("Invalid stuck_after: {e}"))?;

        let on_max_iter = Self::parse_on_max(kvs, "on_max_iter")?.unwrap_or(OnMaxIter::Fail);

        let max_cost_usd = match kvs.get("max_cost_usd").map(|v| v.as_str().trim()) {
            None => None,
            Some(raw) if crate::dsl::types::is_cost_template(raw) => Some(raw.to_string()),
            Some(raw) => {
                crate::dsl::types::parse_cost_ceiling(raw)?;
                Some(raw.to_string())
            }
        };

        let on_max_cost = Self::parse_on_max(kvs, "on_max_cost")?;
        if on_max_cost.is_some() && max_cost_usd.is_none() {
            return Err(format!(
                "`on_max_cost` on a {loop_kind} loop needs `max_cost_usd`"
            ));
        }

        Ok(LoopOptions {
            max_iterations,
            stuck_after,
            on_max_iter,
            max_cost_usd,
            on_max_cost,
        })
    }

    fn parse_while(&mut self) -> std::result::Result<WhileNode, String> {
        self.expect(&Token::While)?;
        let (step, marker) = match self.parse_condition()? {
            Condition::StepMarker { step, marker } => (step, marker),
            Condition::BoolInput { input } => {
                return Err(format!(
                    "while condition must be `step.marker`, not a bare identifier `{input}`"
                ))
            }
        };
        self.expect(&Token::LBrace)?;

        let kvs = self.parse_kvs()?;
        Self::reject_optional(&kvs, "`while`")?;
        Self::reject_unknown(&kvs, LOOP_KEYS, "`while`")?;
        let opts = Self::parse_loop_options(&kvs, "while")?;

        let body = self.parse_body()?;

        Ok(WhileNode {
            step,
            marker,
            max_iterations: opts.max_iterations,
            stuck_after: opts.stuck_after,
            on_max_iter: opts.on_max_iter,
            max_cost_usd: opts.max_cost_usd,
            on_max_cost: opts.on_max_cost,
            body,
        })
    }

    fn parse_do(&mut self) -> std::result::Result<WorkflowNode, String> {
        self.expect(&Token::Do)?;

        if matches!(self.peek(), Token::Ident(_)) {
            return Err(
                "expected `{` after `do`, found identifier\n  hint: do-while syntax is now `do { ... } while x.y`".to_string()
            );
        }
        self.expect(&Token::LBrace)?;

        let mut kvs = self.parse_kvs()?;

        let body = self.parse_body()?;

        if self.peek() == &Token::While {
            self.advance();
            let (step, marker) = match self.parse_condition()? {
                Condition::StepMarker { step, marker } => (step, marker),
                Condition::BoolInput { input } => {
                    return Err(format!(
                        "do-while condition must be `step.marker`, not a bare identifier `{input}`"
                    ))
                }
            };
            Self::reject_optional(&kvs, "`do ... while`")?;
            Self::reject_unknown(&kvs, LOOP_KEYS, "`do ... while`")?;
            let opts = Self::parse_loop_options(&kvs, "do")?;
            Ok(WorkflowNode::DoWhile(DoWhileNode {
                step,
                marker,
                max_iterations: opts.max_iterations,
                stuck_after: opts.stuck_after,
                on_max_iter: opts.on_max_iter,
                max_cost_usd: opts.max_cost_usd,
                on_max_cost: opts.on_max_cost,
                body,
            }))
        } else {
            let output = kvs.remove("output").map(|v| v.as_str().to_string());
            let with = kvs
                .remove("with")
                .map(|v| v.into_string_array())
                .unwrap_or_default();
            if let Some(key) = kvs.keys().next() {
                return Err(format!(
                    "unknown option `{key}` in plain `do` block (only `output` and `with` are allowed)"
                ));
            }
            Ok(WorkflowNode::Do(DoNode { output, with, body }))
        }
    }

    fn parse_parallel(&mut self) -> std::result::Result<ParallelNode, String> {
        self.expect(&Token::Parallel)?;
        self.expect(&Token::LBrace)?;

        let mut kvs = self.parse_kvs()?;
        Self::reject_optional(&kvs, "`parallel`")?;
        Self::reject_unknown(&kvs, PARALLEL_KEYS, "`parallel`")?;

        let fail_fast = kvs
            .get("fail_fast")
            .map(|v| v.as_str() == "true")
            .unwrap_or(true);

        let min_success = kvs
            .get("min_success")
            .map(|v| v.as_str().parse::<u32>())
            .transpose()
            .map_err(|e| format!("Invalid min_success: {e}"))?;

        let output = kvs.get("output").map(|v| v.as_str().to_string());
        let resource = Self::extract_resource(&mut kvs, "parallel")?;

        let block_with = kvs
            .remove("with")
            .map(|v| v.into_string_array())
            .unwrap_or_default();

        let mut calls = Vec::new();
        let mut call_outputs: HashMap<String, String> = HashMap::new();
        let mut call_with: HashMap<String, Vec<String>> = HashMap::new();
        let mut call_if: HashMap<String, (String, String)> = HashMap::new();
        let mut call_retries: HashMap<String, u32> = HashMap::new();
        let mut call_require_output: HashMap<String, bool> = HashMap::new();
        while self.peek() == &Token::Call {
            self.advance();
            let agent = self.expect_agent_ref()?;
            let idx = calls.len().to_string();
            if self.peek() == &Token::LBrace {
                self.advance();
                let mut call_kvs = self.parse_kvs()?;
                self.expect(&Token::RBrace)?;
                Self::reject_optional(&call_kvs, "a `parallel` call")?;
                Self::reject_unknown(&call_kvs, PARALLEL_CALL_KEYS, "a `parallel` call")?;
                if let Some(o) = call_kvs.get("output") {
                    call_outputs.insert(idx.clone(), o.as_str().to_string());
                }
                if let Some(w) = call_kvs.remove("with") {
                    call_with.insert(idx.clone(), w.into_string_array());
                }
                if let Some(v) = call_kvs.get("if") {
                    let s = v.as_str();
                    let (step_name, marker_name) = s.split_once('.').ok_or_else(|| {
                        format!("if value `{s}` must be in the form `step.marker` (no dot found)")
                    })?;
                    call_if.insert(
                        idx.clone(),
                        (step_name.to_string(), marker_name.to_string()),
                    );
                }
                if let Some(v) = call_kvs.get("retries") {
                    let r = v
                        .as_str()
                        .parse::<u32>()
                        .map_err(|e| format!("parallel call {idx}: invalid retries: {e}"))?;
                    call_retries.insert(idx.clone(), r);
                }
                if let Some(v) = call_kvs.remove("require_output") {
                    let b = v
                        .into_bool()
                        .map_err(|e| format!("parallel call {idx}: invalid require_output: {e}"))?;
                    call_require_output.insert(idx, b);
                }
            }
            calls.push(agent);
        }
        self.expect(&Token::RBrace)?;

        if calls.is_empty() {
            return Err("parallel block must contain at least one call".to_string());
        }

        Ok(ParallelNode {
            fail_fast,
            min_success,
            calls,
            output,
            call_outputs,
            with: block_with,
            call_with,
            call_if,
            call_retries,
            call_require_output,
            resource,
        })
    }

    fn parse_gate(&mut self) -> std::result::Result<GateNode, String> {
        self.expect(&Token::Gate)?;
        let name = self.expect_ident()?;

        // Any identifier is accepted (unknown names are custom kinds, validated at runtime).
        let gate_type = GateKind::parse(&name);

        self.expect(&Token::LBrace)?;
        let kvs = self.parse_kvs()?;
        self.expect(&Token::RBrace)?;
        Self::reject_optional(&kvs, "`gate`")?;

        // Checked before the quality_gate branch returns, so every gate type gets the reason.
        if kvs.get("timeout").is_some_and(|v| v.as_str() == "none")
            && !gate_type.accepts_timeout_none()
        {
            return Err(format!(
                "`timeout = none` is valid only on {} gates, not {gate_type}: other gates wait for a machine, where no answer within the limit usually means something is stuck",
                GateKind::timeout_none_kinds()
            ));
        }

        if gate_type == GateKind::Quality {
            let source = kvs
                .get("source")
                .ok_or("quality_gate requires a `source` field referencing a prior step")?
                .as_str()
                .to_string();
            let threshold = kvs
                .get("threshold")
                .ok_or("quality_gate requires a `threshold` field (0-100)")?
                .as_str()
                .parse::<u32>()
                .map_err(|e| format!("Invalid threshold: {e}"))?;
            if threshold > 100 {
                return Err(format!(
                    "quality_gate threshold must be 0-100, got {threshold}"
                ));
            }
            let on_fail_action = match kvs.get("on_fail").map(|v| v.as_str()) {
                Some("fail") | None => OnFailAction::Fail,
                Some("continue") => OnFailAction::Continue,
                Some(other) => return Err(format!("Invalid on_fail for quality_gate: {other}")),
            };
            let as_identity = kvs.get("as").map(|v| v.as_str().to_string());

            if kvs.contains_key("options") {
                return Err("`options` is not valid on quality_gate gates".to_string());
            }
            if kvs.contains_key("on_reject") {
                return Err("`on_reject` is not valid on quality_gate gates".to_string());
            }
            Self::reject_unknown(&kvs, QUALITY_GATE_KEYS, "a quality_gate")?;

            return Ok(GateNode {
                name,
                gate_type,
                prompt: None,
                min_approvals: 1,
                approval_mode: Default::default(),
                timeout_secs: Some(0),
                on_timeout: OnTimeout::Fail,
                on_reject: OnReject::Fail,
                as_identity,
                quality_gate: Some(QualityGateConfig {
                    source,
                    threshold,
                    on_fail_action,
                }),
                options: None,
            });
        }

        Self::reject_unknown(&kvs, GATE_KEYS, &format!("a {gate_type} gate"))?;
        let prompt = kvs.get("prompt").map(|v| v.as_str().to_string());
        let min_approvals = kvs
            .get("min_approvals")
            .map(|v| v.as_str().parse::<u32>())
            .transpose()
            .map_err(|e| format!("Invalid min_approvals: {e}"))?
            .unwrap_or(1);

        let approval_mode = match kvs.get("mode").map(|v| v.as_str()) {
            Some("review_decision") => super::types::ApprovalMode::ReviewDecision,
            Some("min_approvals") | None => super::types::ApprovalMode::MinApprovals,
            Some(other) => return Err(format!("Invalid mode for pr_approval: {other}")),
        };
        if approval_mode == super::types::ApprovalMode::ReviewDecision
            && kvs.contains_key("min_approvals")
        {
            return Err(
                "Cannot specify both mode = \"review_decision\" and min_approvals".to_string(),
            );
        }

        // No `timeout` key: 24 hours. `timeout = none` (bare or quoted): no limit, on
        // human gates only (checked above). `"0s"` is a zero limit, not "no limit".
        let timeout_secs = match kvs.get("timeout").map(|v| v.as_str()) {
            None => Some(24 * 3600),
            Some("none") => {
                if kvs.contains_key("on_timeout") {
                    return Err(
                        "`timeout = none` cannot be combined with `on_timeout`: a gate with no time limit never times out"
                            .to_string(),
                    );
                }
                None
            }
            Some(raw) => Some(parse_duration_str(raw)?),
        };

        let on_timeout = match kvs.get("on_timeout").map(|s| s.as_str()) {
            Some("continue") => OnTimeout::Continue,
            Some("fail") | None => OnTimeout::Fail,
            Some(other) => return Err(format!("Invalid on_timeout: {other}")),
        };

        let on_reject = match kvs.get("on_reject").map(|s| s.as_str()) {
            Some("continue") => OnReject::Continue,
            Some("fail") | None => OnReject::Fail,
            Some(other) => return Err(format!("Invalid on_reject: {other}")),
        };
        if on_reject == OnReject::Continue && !gate_type.accepts_on_reject_continue() {
            return Err(format!(
                "`on_reject = continue` is valid only on {} gates, not {gate_type}",
                GateKind::on_reject_continue_kinds()
            ));
        }

        let as_identity = kvs.get("as").map(|v| v.as_str().to_string());

        let options = match kvs.get("options") {
            None => None,
            Some(v) => {
                let parsed = match v {
                    KvValue::Array(items) => {
                        let map: HashMap<String, String> =
                            items.iter().map(|s| (s.clone(), s.clone())).collect();
                        GateOptions::Static(map)
                    }
                    KvValue::Map(map) => GateOptions::Static(map.clone()),
                    KvValue::Bare(s) | KvValue::Quoted(s) if s.contains('.') => {
                        GateOptions::StepRef(s.clone())
                    }
                    KvValue::Bare(s) | KvValue::Quoted(s) => {
                        return Err(format!(
                            "Invalid `options` value '{s}': expected a map {{key: value, ...}}, an array [\"...\"], or a step field reference like 'step.field'"
                        ));
                    }
                };
                Some(parsed)
            }
        };

        Ok(GateNode {
            name,
            gate_type,
            prompt,
            min_approvals,
            approval_mode,
            timeout_secs,
            on_timeout,
            on_reject,
            as_identity,
            quality_gate: None,
            options,
        })
    }

    fn parse_always(&mut self) -> std::result::Result<AlwaysNode, String> {
        self.expect(&Token::Always)?;
        self.expect(&Token::LBrace)?;
        let body = self.parse_body()?;
        Ok(AlwaysNode { body })
    }

    fn parse_script(&mut self) -> std::result::Result<ScriptNode, String> {
        self.expect(&Token::Script)?;
        let name = self.expect_ident()?;
        self.expect(&Token::LBrace)?;

        let mut kvs = self.parse_kvs()?;
        self.expect(&Token::RBrace)?;
        Self::reject_optional(&kvs, "`script`")?;

        if kvs.contains_key("require_output") {
            return Err(format!(
                "script '{name}': require_output is not allowed on a script step; a script \
                 sets its own markers and fails when its FLOW_OUTPUT block can't be parsed"
            ));
        }

        Self::reject_unknown(&kvs, SCRIPT_KEYS, &format!("script '{name}'"))?;

        let run = kvs
            .remove("run")
            .ok_or_else(|| format!("script '{name}' is missing required `run` field"))?
            .into_string();

        let env = kvs
            .remove("env")
            .map(|v| match v {
                KvValue::Map(m) => Ok(m),
                _ => Err(format!(
                    "script '{name}': `env` must be a map `{{ KEY = \"value\" }}`"
                )),
            })
            .transpose()?
            .unwrap_or_default();

        let timeout = kvs
            .get("timeout")
            .map(|v| v.as_str().parse::<u64>())
            .transpose()
            .map_err(|e| format!("script '{name}': invalid timeout: {e}"))?;

        let (retries, on_fail, as_identity) =
            Self::extract_retries_on_fail_as_identity(&mut kvs, &format!("script '{name}': "))?;
        let resource = Self::extract_resource(&mut kvs, &format!("script '{name}'"))?;

        Ok(ScriptNode {
            name,
            run,
            env,
            timeout,
            retries,
            on_fail,
            as_identity,
            resource,
        })
    }

    fn parse_foreach(&mut self) -> std::result::Result<ForEachNode, String> {
        self.expect(&Token::ForEach)?;
        let name = self.expect_ident()?;
        self.expect(&Token::LBrace)?;

        let mut kvs = self.parse_kvs()?;
        self.expect(&Token::RBrace)?;
        Self::reject_optional(&kvs, "`foreach`")?;
        Self::reject_unknown(&kvs, FOREACH_KEYS, &format!("foreach '{name}'"))?;

        let over: String = match kvs.get("over").map(|v| v.as_str()) {
            Some(s) => s.to_string(),
            None => return Err(format!("foreach '{name}': missing required key 'over'")),
        };

        let max_parallel = kvs
            .get("max_parallel")
            .ok_or_else(|| format!("foreach '{name}': missing required key 'max_parallel'"))?
            .as_str()
            .parse::<u32>()
            .map_err(|e| format!("foreach '{name}': invalid max_parallel: {e}"))?;

        let workflow = kvs
            .get("workflow")
            .ok_or_else(|| format!("foreach '{name}': missing required key 'workflow'"))?
            .as_str()
            .to_string();

        let scope = if let Some(s) = kvs.remove("scope") {
            match s {
                KvValue::Map(m) => Some(m),
                _ => return Err(format!("foreach '{name}': scope must be a map")),
            }
        } else {
            None
        };

        let filter = if let Some(f) = kvs.remove("filter") {
            match f {
                KvValue::Map(m) => m,
                _ => {
                    return Err(format!(
                        "foreach '{name}': filter must be a map {{ key = \"value\" }}"
                    ))
                }
            }
        } else {
            HashMap::new()
        };

        let inputs = if let Some(inp) = kvs.remove("inputs") {
            match inp {
                KvValue::Map(m) => m,
                _ => {
                    return Err(format!(
                        "foreach '{name}': inputs must be a map {{ key = \"value\" }}"
                    ))
                }
            }
        } else {
            HashMap::new()
        };

        let ordered = match kvs.get("ordered").map(|v| v.as_str()) {
            Some("true") => true,
            Some("false") | None => false,
            Some(other) => {
                return Err(format!(
                    "foreach '{name}': invalid ordered value '{other}' (expected: true or false)"
                ))
            }
        };

        let on_cycle = match kvs.get("on_cycle").map(|v| v.as_str()) {
            Some("warn") => OnCycle::Warn,
            Some("fail") | None => OnCycle::Fail,
            Some(other) => {
                return Err(format!(
                    "foreach '{name}': invalid on_cycle value '{other}' (expected: fail, warn)"
                ))
            }
        };

        let resource = Self::extract_resource(&mut kvs, &format!("foreach '{name}'"))?;

        let on_child_fail = match kvs.get("on_child_fail").map(|v| v.as_str()) {
            Some("halt") => OnChildFail::Halt,
            Some("continue") => OnChildFail::Continue,
            Some("skip_dependents") => OnChildFail::SkipDependents,
            None => OnChildFail::Continue,
            Some(other) => {
                return Err(format!(
                    "foreach '{name}': invalid on_child_fail value '{other}' \
                     (expected: halt, continue, skip_dependents)"
                ))
            }
        };

        Ok(ForEachNode {
            name,
            over,
            scope,
            filter,
            ordered,
            on_cycle,
            max_parallel,
            workflow,
            inputs,
            on_child_fail,
            resource,
        })
    }
}

// ---------------------------------------------------------------------------
// Schedule validation
// ---------------------------------------------------------------------------

/// Build and validate the schedule from the `every` / `cron` / `timezone` meta keys.
/// Errors name the workflow.
fn build_schedule(
    name: &str,
    trigger: &WorkflowTrigger,
    every: Option<String>,
    cron: Option<String>,
    timezone: Option<String>,
) -> std::result::Result<Option<Schedule>, String> {
    let fail = |msg: String| format!("workflow '{name}': {msg}");
    if *trigger != WorkflowTrigger::Scheduled {
        let key = [
            ("every", every.is_some()),
            ("cron", cron.is_some()),
            ("timezone", timezone.is_some()),
        ]
        .into_iter()
        .find_map(|(key, present)| present.then_some(key));
        return match key {
            Some(key) => Err(fail(format!(
                "'{key}' in meta needs trigger = scheduled (trigger is '{trigger}')"
            ))),
            None => Ok(None),
        };
    }

    let spec = match (every, cron) {
        (None, None) => {
            return Err(fail(
                "trigger = scheduled needs a schedule: set every = \"<duration>\" \
                 or cron = \"<5-field cron>\" in meta"
                    .to_string(),
            ))
        }
        (Some(_), Some(_)) => {
            return Err(fail(
                "set only one of 'every' or 'cron' in meta, not both".to_string(),
            ))
        }
        (Some(e), None) => {
            let seconds = parse_duration_str(&e)
                .map_err(|err| fail(format!("invalid 'every' value: {err}")))?;
            if seconds == 0 {
                return Err(fail(format!(
                    "'every' must be greater than zero (got '{e}')"
                )));
            }
            ScheduleSpec::Every { seconds }
        }
        (None, Some(c)) => ScheduleSpec::Cron {
            expr: validate_cron(&c)
                .map_err(|err| fail(format!("invalid 'cron' value '{c}': {err}")))?,
        },
    };

    if let Some(tz) = &timezone {
        if tz.is_empty() || tz.chars().any(char::is_whitespace) {
            return Err(fail(format!(
                "invalid 'timezone' value '{tz}': must be a non-empty zone name without whitespace"
            )));
        }
    }

    Ok(Some(Schedule { spec, timezone }))
}

/// Validate a numeric five-field cron expression and return it with fields separated by
/// single spaces. Names (`MON`, `JAN`) and macros (`@daily`) are not accepted.
fn validate_cron(expr: &str) -> std::result::Result<String, String> {
    const FIELDS: [(&str, u32, u32); 5] = [
        ("minute", 0, 59),
        ("hour", 0, 23),
        ("day-of-month", 1, 31),
        ("month", 1, 12),
        ("day-of-week", 0, 7),
    ];
    let parts: Vec<&str> = expr.split_whitespace().collect();
    if parts.len() != FIELDS.len() {
        return Err(format!(
            "expected 5 fields (minute hour day-of-month month day-of-week), found {}",
            parts.len()
        ));
    }
    for (part, (field, min, max)) in parts.iter().zip(FIELDS) {
        validate_cron_field(part, min, max).map_err(|e| format!("{field} field '{part}': {e}"))?;
    }
    Ok(parts.join(" "))
}

fn is_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

fn validate_cron_field(field: &str, min: u32, max: u32) -> std::result::Result<(), String> {
    let num = |s: &str| -> std::result::Result<u32, String> {
        if !is_digits(s) {
            return Err(format!(
                "'{s}' is not a number (use numbers, not names or macros)"
            ));
        }
        let n: u32 = s.parse().map_err(|_| format!("'{s}' is out of range"))?;
        if n < min || n > max {
            return Err(format!("{n} is out of range {min}-{max}"));
        }
        Ok(n)
    };
    for item in field.split(',') {
        let (range, step) = match item.split_once('/') {
            Some((r, s)) => (r, Some(s)),
            None => (item, None),
        };
        if let Some(step) = step {
            if !is_digits(step) {
                return Err(format!("step '{step}' is not a number"));
            }
            if step.parse::<u32>().map_or(true, |n| n == 0) {
                return Err("step must be greater than zero".to_string());
            }
        }
        if range == "*" {
            continue;
        }
        match range.split_once('-') {
            Some((a, b)) => {
                let (a, b) = (num(a)?, num(b)?);
                if a > b {
                    return Err(format!("range {a}-{b} is inverted"));
                }
            }
            None => {
                num(range)?;
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Duration parser
// ---------------------------------------------------------------------------

pub fn parse_duration_str(s: &str) -> std::result::Result<u64, String> {
    let s = s.trim().trim_matches('"');
    if let Some(hours) = s.strip_suffix('h') {
        let n: u64 = hours
            .parse()
            .map_err(|e| format!("Invalid duration '{s}': {e}"))?;
        n.checked_mul(3600)
            .ok_or_else(|| format!("Duration overflow: '{s}' exceeds u64 range"))
    } else if let Some(mins) = s.strip_suffix('m') {
        let n: u64 = mins
            .parse()
            .map_err(|e| format!("Invalid duration '{s}': {e}"))?;
        n.checked_mul(60)
            .ok_or_else(|| format!("Duration overflow: '{s}' exceeds u64 range"))
    } else if let Some(secs) = s.strip_suffix('s') {
        secs.parse()
            .map_err(|e| format!("Invalid duration '{s}': {e}"))
    } else {
        s.parse()
            .map_err(|e| format!("Invalid duration '{s}': {e}"))
    }
}

// ---------------------------------------------------------------------------
// Public parse entry points
// ---------------------------------------------------------------------------

pub(crate) fn parse_workflow_file(path: &Path) -> Result<WorkflowDef, String> {
    let content =
        fs::read_to_string(path).map_err(|e| format!("Failed to read {}: {e}", path.display()))?;

    parse_workflow_str(&content, path.to_string_lossy().as_ref())
}

pub fn parse_workflow_str(input: &str, source_path: &str) -> Result<WorkflowDef, String> {
    let mut lexer = Lexer::new(input);
    let mut tokens = Vec::new();
    loop {
        let tok = lexer
            .next_token()
            .map_err(|e| format!("Lexer error in {source_path}: {e}"))?;
        let is_eof = tok == Token::Eof;
        tokens.push(tok);
        if is_eof {
            break;
        }
    }

    let mut parser = Parser::new(tokens);
    let mut def = parser
        .parse_workflow()
        .map_err(|e| format!("Parse error in {source_path}: {e}"))?;
    def.source_path = source_path.to_string();

    for warning in &parser.warnings {
        tracing::warn!("Warning in {source_path}: {warning}");
    }

    Ok(def)
}

#[cfg(test)]
mod tests {
    use super::validate_cron;
    use super::{parse_duration_str, parse_workflow_str};
    use crate::dsl::{
        AgentRef, Condition, GateKind, GateNode, InputType, OnChildStop, OnMaxIter, OnReject,
        ScheduleSpec, WorkflowDef, WorkflowNode, WorkflowTrigger,
    };

    // ---- basic workflow structure ----

    #[test]
    fn parse_minimal_workflow() {
        let src = "workflow my_wf {\n}";
        let def = parse_workflow_str(src, "test.wf").unwrap();
        assert_eq!(def.name, "my_wf");
        assert!(def.body.is_empty());
        assert!(def.always.is_empty());
        assert_eq!(def.source_path, "test.wf");
    }

    #[test]
    fn parse_workflow_with_description_and_trigger() {
        let src = r#"
workflow deploy {
    meta {
        description = "Deploy the service"
        trigger = manual
    }
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        assert_eq!(def.name, "deploy");
        assert_eq!(def.description, "Deploy the service");
        assert_eq!(def.trigger, WorkflowTrigger::Manual);
    }

    fn parse_meta(meta: &str) -> std::result::Result<WorkflowDef, String> {
        let src = format!("workflow w {{\n meta {{\n {meta}\n }}\n}}\n");
        parse_workflow_str(&src, "t.wf").map_err(|e| e.to_string())
    }

    fn meta_warnings(meta: &str) -> Vec<String> {
        use super::{Lexer, Parser, Token};
        let src = format!("workflow w {{\n meta {{\n {meta}\n }}\n}}\n");
        let mut lexer = Lexer::new(&src);
        let mut tokens = Vec::new();
        loop {
            let tok = lexer.next_token().unwrap();
            let is_eof = tok == Token::Eof;
            tokens.push(tok);
            if is_eof {
                break;
            }
        }
        let mut parser = Parser::new(tokens);
        parser.parse_workflow().unwrap();
        parser.warnings
    }

    #[test]
    fn trigger_warnings_only_for_pr() {
        assert!(meta_warnings(r#"trigger = scheduled every = "15m""#).is_empty());
        assert!(meta_warnings("trigger = manual").is_empty());
        let pr = meta_warnings("trigger = pr");
        assert_eq!(pr.len(), 1);
        assert!(pr[0].contains("not implemented"));
    }

    fn sched_err(meta: &str) -> String {
        parse_meta(meta).unwrap_err()
    }

    fn sched_ok(meta: &str) -> WorkflowDef {
        parse_meta(meta).unwrap()
    }

    #[test]
    fn scheduled_every_parses() {
        let def = sched_ok(r#"trigger = scheduled every = "15m""#);
        let s = def.schedule.unwrap();
        assert_eq!(s.spec, ScheduleSpec::Every { seconds: 900 });
        assert_eq!(s.interval(), Some(std::time::Duration::from_secs(900)));
        assert_eq!(s.timezone, None);
    }

    #[test]
    fn scheduled_cron_parses_with_and_without_timezone() {
        let s = sched_ok(r#"trigger = scheduled cron = "0 8 * * 1-5""#)
            .schedule
            .unwrap();
        assert_eq!(s.cron(), Some("0 8 * * 1-5"));
        assert_eq!(s.timezone, None);
        let s =
            sched_ok(r#"trigger = scheduled cron = "0 8 * * 1-5" timezone = "America/New_York""#)
                .schedule
                .unwrap();
        assert_eq!(s.timezone.as_deref(), Some("America/New_York"));
    }

    #[test]
    fn manual_and_pr_have_no_schedule() {
        assert!(sched_ok("trigger = manual").schedule.is_none());
        assert!(sched_ok("trigger = pr").schedule.is_none());
        assert!(sched_ok(r#"description = "x""#).schedule.is_none());
    }

    #[test]
    fn invalid_schedule_combinations_name_the_workflow() {
        for meta in [
            "trigger = scheduled",
            r#"trigger = scheduled every = "5m" cron = "* * * * *""#,
            r#"trigger = pr every = "5m""#,
            r#"cron = "* * * * *""#,
            r#"trigger = manual timezone = "UTC""#,
            r#"trigger = scheduled every = "0m""#,
            r#"trigger = scheduled every = "abc""#,
            r#"trigger = scheduled cron = "* * * *""#,
            r#"trigger = scheduled cron = "60 * * * *""#,
            r#"trigger = scheduled cron = "*/0 * * * *""#,
            r#"trigger = scheduled cron = "0 0 * * MON""#,
            r#"trigger = scheduled every = "5m" timezone = "a b""#,
            r#"trigger = scheduled every = "5m" timezone = """#,
        ] {
            let err = sched_err(meta);
            assert!(err.contains("workflow 'w'"), "{meta}: {err}");
        }
        assert!(sched_err(r#"trigger = scheduled every = "0m""#).contains("'every'"));
        assert!(sched_err(r#"trigger = scheduled every = "abc""#).contains("'every'"));
    }

    #[test]
    fn cron_validator() {
        for ok in [
            "*/15 * * * *",
            "0,30 9-17 * * 1-5",
            "0 0 1 1 7",
            "0 0-23/2 * * *",
            "5/10 * * * *",
            "  0   8 * * *  ",
        ] {
            assert!(validate_cron(ok).is_ok(), "{ok}");
        }
        assert_eq!(validate_cron("  0   8 * * *  ").unwrap(), "0 8 * * *");
        for bad in [
            "* * * *",
            "* * * * * *",
            "60 * * * *",
            "* 24 * * *",
            "* * 0 * *",
            "* * * 13 *",
            "* * * * 8",
            "5-1 * * * *",
            "*/0 * * * *",
            "* * * JAN *",
            "@daily",
            "*/ * * * *",
            "1,,2 * * * *",
            "-5 * * * *",
        ] {
            assert!(validate_cron(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn parse_single_call_node() {
        let src = r#"
workflow wf {
    call plan
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        assert_eq!(def.body.len(), 1);
        match &def.body[0] {
            WorkflowNode::Call(c) => assert_eq!(c.agent, AgentRef::Name("plan".to_string())),
            other => panic!("expected Call node, got {other:?}"),
        }
    }

    #[test]
    fn parse_call_node_with_path_agent() {
        let src = r#"
workflow wf {
    call ".claude/agents/plan.md"
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        match &def.body[0] {
            WorkflowNode::Call(c) => {
                assert_eq!(
                    c.agent,
                    AgentRef::Path(".claude/agents/plan.md".to_string())
                );
                assert_eq!(c.agent.step_key(), "plan");
            }
            other => panic!("expected Call node, got {other:?}"),
        }
    }

    #[test]
    fn parse_script_node() {
        let src = r#"
workflow wf {
    script lint {
        run = "./scripts/lint.sh"
    }
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        match &def.body[0] {
            WorkflowNode::Script(s) => {
                assert_eq!(s.name, "lint");
                assert_eq!(s.run, "./scripts/lint.sh");
            }
            other => panic!("expected Script node, got {other:?}"),
        }
    }

    #[test]
    fn parse_if_with_step_marker_condition() {
        let src = r#"
workflow wf {
    call step1
    if step1.approved {
        call step2
    }
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        assert_eq!(def.body.len(), 2);
        match &def.body[1] {
            WorkflowNode::If(n) => match &n.condition {
                Condition::StepMarker { step, marker } => {
                    assert_eq!(step, "step1");
                    assert_eq!(marker, "approved");
                }
                other => panic!("expected StepMarker condition, got {other:?}"),
            },
            other => panic!("expected If node, got {other:?}"),
        }
    }

    #[test]
    fn parse_unless_with_bool_input_condition() {
        let src = r#"
workflow wf {
    inputs {
        skip_tests boolean
    }
    unless skip_tests {
        call run_tests
    }
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        match &def.body[0] {
            WorkflowNode::Unless(n) => match &n.condition {
                Condition::BoolInput { input } => assert_eq!(input, "skip_tests"),
                other => panic!("expected BoolInput condition, got {other:?}"),
            },
            other => panic!("expected Unless node, got {other:?}"),
        }
    }

    #[test]
    fn parse_while_node() {
        let src = r#"
workflow wf {
    call review
    while review.needs_revision {
        max_iterations = 5
        call fix
    }
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        match &def.body[1] {
            WorkflowNode::While(w) => {
                assert_eq!(w.step, "review");
                assert_eq!(w.marker, "needs_revision");
                assert_eq!(w.max_iterations, 5);
                assert_eq!(w.body.len(), 1);
            }
            other => panic!("expected While node, got {other:?}"),
        }
    }

    // ---- loop cost ceiling (#257) ----

    fn loop_src(kind: &str, opts: &str) -> String {
        match kind {
            "while" => format!(
                "workflow wf {{\n  call review\n  while review.blocking {{\n    max_iterations = 5\n    {opts}\n    call fix\n  }}\n}}\n"
            ),
            _ => format!(
                "workflow wf {{\n  do {{\n    max_iterations = 5\n    {opts}\n    call review\n  }} while review.blocking\n}}\n"
            ),
        }
    }

    fn loop_cost_options(kind: &str, opts: &str) -> (Option<String>, Option<OnMaxIter>) {
        let def = parse_workflow_str(&loop_src(kind, opts), "t.wf")
            .unwrap_or_else(|e| panic!("{kind} with `{opts}` must parse: {e:?}"));
        match def.body.last() {
            Some(WorkflowNode::While(w)) => (w.max_cost_usd.clone(), w.on_max_cost.clone()),
            Some(WorkflowNode::DoWhile(w)) => (w.max_cost_usd.clone(), w.on_max_cost.clone()),
            other => panic!("expected a loop node, got {other:?}"),
        }
    }

    fn loop_parse_error(kind: &str, opts: &str) -> String {
        parse_workflow_str(&loop_src(kind, opts), "t.wf")
            .expect_err(&format!("{kind} with `{opts}` must not parse"))
    }

    #[test]
    fn loops_without_cost_keys_have_no_ceiling() {
        for kind in ["while", "do"] {
            assert_eq!(loop_cost_options(kind, ""), (None, None), "{kind}");
        }
    }

    #[test]
    fn loops_parse_max_cost_usd_and_on_max_cost() {
        for kind in ["while", "do"] {
            assert_eq!(
                loop_cost_options(kind, "max_cost_usd = 8"),
                (Some("8".to_string()), None),
                "{kind}"
            );
            assert_eq!(
                loop_cost_options(kind, "max_cost_usd = \"7.50\"\n on_max_cost = continue"),
                (Some("7.50".to_string()), Some(OnMaxIter::Continue)),
                "{kind}"
            );
            assert_eq!(
                loop_cost_options(kind, "max_cost_usd = \"{{budget}}\"\n on_max_cost = fail"),
                (Some("{{budget}}".to_string()), Some(OnMaxIter::Fail)),
                "{kind}"
            );
        }
    }

    #[test]
    fn loops_reject_bad_cost_options() {
        for kind in ["while", "do"] {
            for bad in [
                "max_cost_usd = 0",
                "max_cost_usd = \"-1\"",
                "max_cost_usd = lots",
                "max_cost_usd = \"NaN\"",
                "max_cost_usd = \"inf\"",
            ] {
                let err = loop_parse_error(kind, bad);
                assert!(
                    err.contains("Invalid max_cost_usd"),
                    "{kind} `{bad}`: {err}"
                );
            }
            let err = loop_parse_error(kind, "max_cost_usd = 5\n on_max_cost = maybe");
            assert!(err.contains("Invalid on_max_cost: maybe"), "{kind}: {err}");
            let err = loop_parse_error(kind, "on_max_cost = continue");
            assert!(err.contains("needs `max_cost_usd`"), "{kind}: {err}");
        }
    }

    #[test]
    fn parse_gate_human_approval() {
        let src = r#"
workflow wf {
    gate human_approval {
        prompt = "Approve deployment?"
        timeout = 3600
    }
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        match &def.body[0] {
            WorkflowNode::Gate(g) => {
                assert_eq!(g.gate_type, GateKind::HumanApproval);
                assert_eq!(g.prompt.as_deref(), Some("Approve deployment?"));
                assert_eq!(g.timeout_secs, Some(3600));
            }
            other => panic!("expected Gate node, got {other:?}"),
        }
    }

    #[test]
    fn parse_inputs_block() {
        let src = r#"
workflow wf {
    inputs {
        env required
        debug boolean
        branch default = "main"
    }
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        assert_eq!(def.inputs.len(), 3);

        let env_input = def.inputs.iter().find(|i| i.name == "env").unwrap();
        assert!(env_input.required);
        assert_eq!(env_input.input_type, InputType::String);

        let debug_input = def.inputs.iter().find(|i| i.name == "debug").unwrap();
        assert_eq!(debug_input.input_type, InputType::Boolean);
        assert!(!debug_input.required);

        let branch_input = def.inputs.iter().find(|i| i.name == "branch").unwrap();
        assert_eq!(branch_input.default.as_deref(), Some("main"));
    }

    #[test]
    fn parse_always_block() {
        let src = r#"
workflow wf {
    call main_step
    always {
        call cleanup
    }
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        assert_eq!(def.body.len(), 1);
        assert_eq!(def.always.len(), 1);
        match &def.always[0] {
            WorkflowNode::Call(c) => assert_eq!(c.agent.step_key(), "cleanup"),
            other => panic!("expected Call node in always block, got {other:?}"),
        }
    }

    #[test]
    fn parse_do_block() {
        let src = r#"
workflow wf {
    do {
        call step_a
        call step_b
    }
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        match &def.body[0] {
            WorkflowNode::Do(d) => {
                assert_eq!(d.body.len(), 2);
            }
            other => panic!("expected Do node, got {other:?}"),
        }
    }

    #[test]
    fn parse_call_workflow_node() {
        let src = r#"
workflow wf {
    call workflow child_wf {
        inputs {
            env = "production"
        }
    }
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        match &def.body[0] {
            WorkflowNode::CallWorkflow(cw) => {
                assert_eq!(cw.workflow, "child_wf");
                assert_eq!(cw.inputs.get("env").map(|s| s.as_str()), Some("production"));
            }
            other => panic!("expected CallWorkflow node, got {other:?}"),
        }
    }

    #[test]
    fn parse_call_workflow_on_child_stop() {
        let of = |src: &str| match &parse_workflow_str(src, "t.wf").unwrap().body[0] {
            WorkflowNode::CallWorkflow(cw) => cw.on_child_stop,
            other => panic!("expected CallWorkflow node, got {other:?}"),
        };
        assert_eq!(of("workflow wf { call workflow c }"), OnChildStop::Stop);
        assert_eq!(
            of("workflow wf { call workflow c { on_child_stop = stop } }"),
            OnChildStop::Stop
        );
        assert_eq!(
            of("workflow wf { call workflow c { on_child_stop = continue } }"),
            OnChildStop::Continue
        );
    }

    #[test]
    fn parse_call_workflow_rejects_unknown_on_child_stop() {
        let src = "workflow wf { call workflow c { on_child_stop = fail } }";
        let err = parse_workflow_str(src, "t.wf").unwrap_err().to_string();
        assert!(err.contains("on_child_stop"), "{err}");
        assert!(err.contains("stop, continue"), "{err}");
        let src = r#"workflow wf { call workflow c { on_child_stop = ["stop"] } }"#;
        let err = parse_workflow_str(src, "t.wf").unwrap_err().to_string();
        assert!(err.contains("on_child_stop"), "{err}");
    }

    fn stop_reason(node: &WorkflowNode) -> &str {
        match node {
            WorkflowNode::Stop(s) => &s.reason,
            other => panic!("expected Stop node, got {other:?}"),
        }
    }

    #[test]
    fn parse_stop_at_top_level() {
        let def = parse_workflow_str(r#"workflow wf { stop "not ready" }"#, "t.wf").unwrap();
        assert_eq!(stop_reason(&def.body[0]), "not ready");
    }

    #[test]
    fn parse_stop_inside_control_flow() {
        let src = r#"
workflow wf {
    call check
    if check.blocked { stop "blocked" }
    unless check.ready { stop "not ready" }
    while check.again { max_iterations = 2  stop "looped" }
    do { max_iterations = 2  stop "in do" } while check.again
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        let reasons: Vec<&str> = def.body[1..]
            .iter()
            .map(|n| stop_reason(&n.body().expect("block node")[0]))
            .collect();
        assert_eq!(reasons, ["blocked", "not ready", "looped", "in do"]);
    }

    #[test]
    fn parse_stop_requires_a_quoted_reason() {
        for src in [
            "workflow wf { stop }",
            "workflow wf { stop not_ready }",
            "workflow wf { stop 3 }",
        ] {
            let err = parse_workflow_str(src, "t.wf").unwrap_err().to_string();
            assert!(err.contains("quoted reason"), "{src}: {err}");
        }
    }

    #[test]
    fn stop_stays_usable_as_a_name() {
        let src = "workflow wf { call stop  if stop.done { call next } }";
        let def = parse_workflow_str(src, "t.wf").unwrap();
        assert!(matches!(&def.body[0], WorkflowNode::Call(_)));
    }

    #[test]
    fn parse_error_on_invalid_syntax() {
        let src = "this is not valid DSL";
        let result = parse_workflow_str(src, "bad.wf");
        assert!(result.is_err(), "invalid syntax should return an error");
    }

    #[test]
    fn parse_error_missing_workflow_keyword() {
        let src = "my_wf { call plan }";
        let result = parse_workflow_str(src, "bad.wf");
        assert!(result.is_err());
    }

    fn require_output_of(src: &str) -> Option<bool> {
        let def = parse_workflow_str(src, "t.wf").unwrap();
        match &def.body[0] {
            WorkflowNode::Call(c) => c.require_output,
            other => panic!("expected Call node, got {other:?}"),
        }
    }

    #[test]
    fn parse_call_require_output_true_false_and_absent() {
        let t = "workflow wf { call verify { require_output = true } }";
        let f = "workflow wf { call verify { require_output = false } }";
        let a = "workflow wf { call verify { retries = 1 } }";
        assert_eq!(require_output_of(t), Some(true));
        assert_eq!(require_output_of(f), Some(false));
        assert_eq!(require_output_of(a), None);
    }

    #[test]
    fn parse_call_require_output_rejects_non_boolean() {
        let src = "workflow wf { call verify { require_output = maybe } }";
        let err = parse_workflow_str(src, "t.wf").unwrap_err().to_string();
        assert!(err.contains("require_output"), "{err}");
        let src = r#"workflow wf { call verify { require_output = ["a"] } }"#;
        let err = parse_workflow_str(src, "t.wf").unwrap_err().to_string();
        assert!(err.contains("require_output"), "{err}");
    }

    #[test]
    fn parse_parallel_call_require_output() {
        let src = r#"
workflow wf {
    parallel {
        call a { require_output = false }
        call b { require_output = true }
        call c
    }
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        match &def.body[0] {
            WorkflowNode::Parallel(p) => {
                assert_eq!(p.call_require_output.get("0"), Some(&false));
                assert_eq!(p.call_require_output.get("1"), Some(&true));
                assert_eq!(p.call_require_output.get("2"), None);
            }
            other => panic!("expected Parallel node, got {other:?}"),
        }
        let bad = "workflow wf { parallel { call a { require_output = 3 } } }";
        let err = parse_workflow_str(bad, "t.wf").unwrap_err().to_string();
        assert!(err.contains("require_output"), "{err}");
    }

    #[test]
    fn parse_script_rejects_require_output() {
        let src = r#"
workflow wf {
    script lint {
        run = "./lint.sh"
        require_output = true
    }
}
"#;
        let err = parse_workflow_str(src, "t.wf").unwrap_err().to_string();
        assert!(err.contains("require_output"), "{err}");
    }

    #[test]
    fn parse_parallel_node() {
        let src = r#"
workflow wf {
    parallel {
        call agent_a
        call agent_b
    }
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        match &def.body[0] {
            WorkflowNode::Parallel(p) => {
                assert_eq!(p.calls.len(), 2);
                assert_eq!(p.calls[0], AgentRef::Name("agent_a".to_string()));
                assert_eq!(p.calls[1], AgentRef::Name("agent_b".to_string()));
            }
            other => panic!("expected Parallel node, got {other:?}"),
        }
    }

    #[test]
    fn parse_optional_on_call_and_call_workflow() {
        let src = r#"
workflow wf {
    call hook_a { optional = true }
    call hook_b { optional = false }
    call hook_c
    call workflow hook_w {
        optional = true
        inputs { x = "1" }
    }
    call workflow hook_v {
        inputs { x = "1" }
        optional = true
    }
    call workflow hook_u { optional = false }
    call workflow hook_t
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        let call = |i: usize| match &def.body[i] {
            WorkflowNode::Call(c) => c.optional,
            other => panic!("expected Call, got {other:?}"),
        };
        let wf = |i: usize| match &def.body[i] {
            WorkflowNode::CallWorkflow(c) => c.optional,
            other => panic!("expected CallWorkflow, got {other:?}"),
        };
        assert!(call(0));
        assert!(!call(1));
        assert!(!call(2));
        assert!(wf(3));
        assert!(wf(4));
        assert!(!wf(5));
        assert!(!wf(6));
    }

    #[test]
    fn parse_optional_rejects_non_bool() {
        let err = parse_workflow_str("workflow wf { call a { optional = \"maybe\" } }", "t.wf")
            .unwrap_err()
            .to_string();
        assert!(err.contains("invalid optional"), "{err}");
        let err = parse_workflow_str(
            "workflow wf { call workflow w { optional = \"maybe\" } }",
            "t.wf",
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("invalid optional"), "{err}");
    }

    #[test]
    fn parse_optional_rejected_elsewhere() {
        let cases = [
            (
                "parallel block",
                "parallel { optional = true\n call a\n call b }",
            ),
            (
                "parallel call",
                "parallel { call a { optional = true }\n call b }",
            ),
            ("script", "script s { run = \"x.sh\"\n optional = true }"),
            (
                "gate",
                "gate human_approval { prompt = \"ok?\"\n optional = true }",
            ),
            (
                "foreach",
                "foreach f { over = tickets\n scope = {}\n optional = true\n }",
            ),
            ("while", "while a.b { optional = true\n call c }"),
            ("do-while", "do { optional = true\n call c } while a.b"),
            ("plain do", "do { optional = true\n call c }"),
            ("if", "if a.b { optional = true\n call c }"),
            ("unless", "unless a.b { optional = true\n call c }"),
        ];
        for (label, body) in cases {
            let src = format!("workflow wf {{\n{body}\n}}");
            let err = parse_workflow_str(&src, "t.wf")
                .expect_err(label)
                .to_string();
            assert!(err.contains("optional"), "{label}: {err}");
        }
    }

    #[test]
    fn parse_meta_targets() {
        let src = r#"
workflow wf {
    meta {
        targets = ["worktree", "ticket"]
    }
    call agent
}
"#;
        let def = parse_workflow_str(src, "t.wf").unwrap();
        assert_eq!(def.targets, vec!["worktree", "ticket"]);
    }

    #[test]
    fn parse_source_path_is_set() {
        let src = "workflow wf {}";
        let def = parse_workflow_str(src, "my/path/wf.wf").unwrap();
        assert_eq!(def.source_path, "my/path/wf.wf");
    }

    #[test]
    fn parse_rejects_dotdot_in_quoted_agent_path() {
        let src = r#"
workflow wf {
    call "../../etc/passwd"
}
"#;
        let err = parse_workflow_str(src, "t.wf").expect_err("must reject ..");
        assert!(
            err.contains("parent-directory traversal"),
            "expected traversal error, got: {err}"
        );
    }

    #[test]
    fn parse_rejects_dotdot_in_on_fail_agent_path() {
        let src = r#"
workflow wf {
    call planner {
        on_fail = "../oops/handler.md"
    }
}
"#;
        let err = parse_workflow_str(src, "t.wf").expect_err("must reject ..");
        assert!(
            err.contains("parent-directory traversal"),
            "expected traversal error, got: {err}"
        );
    }

    #[test]
    fn parse_accepts_safe_agent_path_with_slash() {
        // Quoted strings containing `/` but no `..` should still produce
        // AgentRef::Path successfully — the validation must only reject
        // traversal, not legitimate relative paths.
        let src = r#"
workflow wf {
    call ".claude/agents/plan.md"
}
"#;
        let def = parse_workflow_str(src, "t.wf").expect("safe path must parse");
        match &def.body[0] {
            WorkflowNode::Call(c) => assert_eq!(
                c.agent,
                AgentRef::Path(".claude/agents/plan.md".to_string())
            ),
            other => panic!("expected Call, got {other:?}"),
        }
    }

    #[test]
    fn parse_gate_quality_gate_rejects_options() {
        let src = r#"
workflow wf {
    gate quality_gate {
        source = prior_step
        threshold = 80
        options = { key = "value" }
    }
}
"#;
        let err = parse_workflow_str(src, "t.wf").expect_err("quality_gate with options must fail");
        assert!(
            err.contains("`options` is not valid on quality_gate gates"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn parse_gate_quality_gate_without_options_accepted() {
        let src = r#"
workflow wf {
    gate quality_gate {
        source = prior_step
        threshold = 80
    }
}
"#;
        let def = parse_workflow_str(src, "t.wf").expect("quality_gate without options must parse");
        match &def.body[0] {
            WorkflowNode::Gate(g) => {
                assert_eq!(g.gate_type, GateKind::Quality);
                assert!(g.options.is_none(), "options should be absent");
            }
            other => panic!("expected Gate node, got {other:?}"),
        }
    }

    #[test]
    fn parse_gate_custom_type_accepts_options() {
        let src = r#"
workflow wf {
    gate slack_reaction {
        prompt = "React to approve"
        options = { thumbs_up = "approve" thumbs_down = "reject" }
    }
}
"#;
        let def =
            parse_workflow_str(src, "t.wf").expect("custom gate type with options must parse");
        match &def.body[0] {
            WorkflowNode::Gate(g) => {
                assert_eq!(g.gate_type, GateKind::Custom("slack_reaction".to_string()));
                assert!(g.options.is_some(), "options should be parsed");
            }
            other => panic!("expected Gate node, got {other:?}"),
        }
    }

    // ---- timeout ----

    #[test]
    fn parse_gate_without_timeout_waits_24_hours() {
        for gate_type in ["human_approval", "human_review", "pr_checks"] {
            assert_eq!(
                parsed_gate(&gate_src(gate_type, "")).timeout_secs,
                Some(86_400),
                "{gate_type}"
            );
        }
    }

    #[test]
    fn parse_gate_timeout_zero_is_a_zero_limit_not_no_limit() {
        assert_eq!(
            parsed_gate(&gate_src("human_approval", "timeout = \"0s\"")).timeout_secs,
            Some(0)
        );
    }

    #[test]
    fn parse_gate_timeout_none_on_human_gates() {
        for gate_type in ["human_approval", "human_review"] {
            for spelling in ["timeout = none", "timeout = \"none\""] {
                let g = parsed_gate(&gate_src(gate_type, spelling));
                assert_eq!(g.timeout_secs, None, "{gate_type} `{spelling}`");
            }
        }
    }

    #[test]
    fn parse_gate_timeout_none_only_on_human_gates() {
        let quality_src =
            "workflow wf {\n gate quality_gate { source = s\n threshold = 50\n timeout = none }\n}";
        let mut cases: Vec<(&str, String)> = ["pr_approval", "pr_checks", "slack_reaction"]
            .into_iter()
            .map(|gate_type| (gate_type, gate_src(gate_type, "timeout = none")))
            .collect();
        cases.push(("quality_gate", quality_src.to_string()));

        for (gate_type, src) in cases {
            let err = parse_workflow_str(&src, "t.wf")
                .expect_err("timeout = none must fail on a non-human gate");
            assert!(
                err.contains(
                    "`timeout = none` is valid only on human_approval and human_review gates"
                ),
                "{gate_type}: unexpected error: {err}"
            );
            assert!(
                err.contains(&format!("not {gate_type}")),
                "{gate_type}: unexpected error: {err}"
            );
            assert!(
                err.contains("wait for a machine"),
                "{gate_type}: unexpected error: {err}"
            );
        }
    }

    #[test]
    fn parse_gate_timeout_none_with_on_timeout_is_an_error() {
        for on_timeout in ["fail", "continue"] {
            let extra = format!("timeout = none\n        on_timeout = {on_timeout}");
            let err = parse_workflow_str(&gate_src("human_approval", &extra), "t.wf")
                .expect_err("timeout = none with on_timeout must fail");
            assert!(
                err.contains("`timeout = none` cannot be combined with `on_timeout`"),
                "{on_timeout}: unexpected error: {err}"
            );
            assert!(
                err.contains("never times out"),
                "{on_timeout}: unexpected error: {err}"
            );
        }
    }

    // ---- on_reject ----

    fn gate_src(gate_type: &str, extra: &str) -> String {
        format!("workflow wf {{\n    gate {gate_type} {{\n        prompt = \"ok?\"\n        {extra}\n    }}\n}}\n")
    }

    fn parsed_gate(src: &str) -> GateNode {
        match parse_workflow_str(src, "t.wf")
            .expect("gate must parse")
            .body
            .remove(0)
        {
            WorkflowNode::Gate(g) => g,
            other => panic!("expected Gate node, got {other:?}"),
        }
    }

    #[test]
    fn parse_gate_on_reject_defaults_to_fail() {
        assert_eq!(
            parsed_gate(&gate_src("human_review", "")).on_reject,
            OnReject::Fail
        );
    }

    #[test]
    fn parse_gate_on_reject_values() {
        for gate_type in ["human_approval", "human_review"] {
            let g = parsed_gate(&gate_src(gate_type, "on_reject = continue"));
            assert_eq!(g.on_reject, OnReject::Continue, "{gate_type}");
            let g = parsed_gate(&gate_src(gate_type, "on_reject = fail"));
            assert_eq!(g.on_reject, OnReject::Fail, "{gate_type}");
        }
    }

    #[test]
    fn parse_gate_on_reject_invalid_value_is_an_error() {
        let err = parse_workflow_str(&gate_src("human_review", "on_reject = retry"), "t.wf")
            .expect_err("unknown on_reject must fail");
        assert!(
            err.contains("Invalid on_reject: retry"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn parse_gate_on_reject_continue_only_on_human_gates() {
        for gate_type in ["pr_approval", "pr_checks", "slack_reaction"] {
            let err = parse_workflow_str(&gate_src(gate_type, "on_reject = continue"), "t.wf")
                .expect_err("on_reject = continue must fail on a non-human gate");
            assert!(
                err.contains("valid only on human_approval and human_review gates"),
                "{gate_type}: unexpected error: {err}"
            );
        }
        // `fail` is today's behaviour, so it is accepted anywhere but a quality gate.
        assert_eq!(
            parsed_gate(&gate_src("pr_checks", "on_reject = fail")).on_reject,
            OnReject::Fail
        );
    }

    #[test]
    fn parse_gate_quality_gate_rejects_on_reject() {
        let src = r#"
workflow wf {
    gate quality_gate {
        source = prior_step
        threshold = 80
        on_reject = fail
    }
}
"#;
        let err =
            parse_workflow_str(src, "t.wf").expect_err("quality_gate with on_reject must fail");
        assert!(
            err.contains("`on_reject` is not valid on quality_gate gates"),
            "unexpected error: {err}"
        );
    }

    // ---- parse_duration_str ----

    #[test]
    fn parse_duration_hours() {
        assert_eq!(parse_duration_str("2h").unwrap(), 7200);
    }

    #[test]
    fn parse_duration_minutes() {
        assert_eq!(parse_duration_str("30m").unwrap(), 1800);
    }

    #[test]
    fn parse_duration_seconds() {
        assert_eq!(parse_duration_str("45s").unwrap(), 45);
    }

    #[test]
    fn parse_duration_bare_number() {
        assert_eq!(parse_duration_str("120").unwrap(), 120);
    }

    #[test]
    fn parse_duration_quoted_value() {
        assert_eq!(parse_duration_str("\"1h\"").unwrap(), 3600);
    }

    #[test]
    fn parse_duration_invalid_input_returns_error() {
        assert!(parse_duration_str("not_a_number").is_err());
    }

    #[test]
    fn parse_duration_empty_string_returns_error() {
        assert!(parse_duration_str("").is_err());
    }

    #[test]
    fn parse_duration_overflow_returns_error() {
        // u64::MAX hours would overflow
        assert!(parse_duration_str("99999999999999999999h").is_err());
    }

    // ---- foreach node parsing ----

    #[test]
    fn parse_foreach_node() {
        let src = r#"
workflow wf {
    foreach process_tickets {
        over = tickets
        max_parallel = 4
        workflow = handle_ticket
        filter = { status = "open" }
    }
}
"#;
        let def = parse_workflow_str(src, "t.wf").expect("foreach must parse");
        match &def.body[0] {
            WorkflowNode::ForEach(n) => {
                assert_eq!(n.name, "process_tickets");
                assert_eq!(n.over, "tickets");
                assert_eq!(n.max_parallel, 4);
                assert_eq!(n.workflow, "handle_ticket");
                assert_eq!(n.filter.get("status").map(|s| s.as_str()), Some("open"));
            }
            other => panic!("expected ForEach node, got {other:?}"),
        }
    }

    // ---- do-while node parsing ----

    #[test]
    fn parse_do_while_node() {
        let src = r#"
workflow wf {
    call review
    do {
        max_iterations = 3
        call fix
    } while review.needs_revision
}
"#;
        let def = parse_workflow_str(src, "t.wf").expect("do-while must parse");
        match &def.body[1] {
            WorkflowNode::DoWhile(n) => {
                assert_eq!(n.step, "review");
                assert_eq!(n.marker, "needs_revision");
                assert_eq!(n.max_iterations, 3);
                assert_eq!(n.body.len(), 1);
            }
            other => panic!("expected DoWhile node, got {other:?}"),
        }
    }

    // ---- error message quality ----

    #[test]
    fn parse_error_contains_helpful_keyword() {
        let src = r#"
workflow wf {
    while review.needs_revision {
        call fix
    }
}
"#;
        // Missing max_iterations in while loop
        let err = parse_workflow_str(src, "t.wf").expect_err("missing max_iterations must fail");
        assert!(!err.is_empty(), "error message must not be empty");
        assert!(
            err.contains("max_iterations") || err.contains("while") || err.contains("requires"),
            "error should mention max_iterations or while; got: {err}"
        );
    }

    // #250: a key a construct doesn't read is a parse error, never silently dropped.
    #[test]
    fn parse_unknown_option_rejected_everywhere() {
        let cases = [
            (
                "meta",
                "meta { trigger = \"manual\"\n bogus = 1 }\n call a",
                "`meta`",
            ),
            ("call", "call a { bogus = 1 }", "`call`"),
            (
                "call workflow",
                "call workflow w { inputs { k = \"v\" }\n bogus = 1 }",
                "`call workflow`",
            ),
            (
                "script",
                "script s { run = \"x.sh\"\n bogus = 1 }",
                "script 's'",
            ),
            (
                "human gate",
                "gate human_approval { prompt = \"ok?\"\n on_bogus = continue }",
                "a human_approval gate",
            ),
            (
                "quality gate",
                "gate quality_gate { source = s\n threshold = 50\n bogus = 1 }",
                "a quality_gate",
            ),
            (
                "parallel block",
                "parallel { bogus = 1\n call a\n call b }",
                "`parallel`",
            ),
            (
                "parallel call",
                "parallel { call a { bogus = 1 }\n call b }",
                "a `parallel` call",
            ),
            (
                "foreach",
                "foreach f { over = tickets\n max_parallel = 1\n workflow = w\n bogus = 1 }",
                "foreach 'f'",
            ),
            (
                "while",
                "while a.b { max_iterations = 2\n bogus = 1\n call c }",
                "`while`",
            ),
            (
                "do-while",
                "do { max_iterations = 2\n bogus = 1\n call c } while a.b",
                "`do ... while`",
            ),
        ];
        for (label, body, construct) in cases {
            let src = format!("workflow wf {{\n{body}\n}}");
            let err = parse_workflow_str(&src, "t.wf")
                .expect_err(label)
                .to_string();
            let key = if label == "human gate" {
                "on_bogus"
            } else {
                "bogus"
            };
            assert!(
                err.contains(&format!("unknown option `{key}` on {construct}")),
                "{label}: unexpected error: {err}"
            );
            assert!(
                err.contains("(allowed: "),
                "{label}: no allowed list: {err}"
            );
        }
    }

    #[test]
    fn parse_unknown_options_are_all_named_sorted() {
        let err = parse_workflow_str("workflow wf {\n call a { zeta = 1\n alpha = 2 }\n}", "t.wf")
            .expect_err("two unknown keys")
            .to_string();
        assert!(
            err.contains("unknown options `alpha`, `zeta` on `call`"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn parse_gate_keys_follow_the_gate_kind() {
        // A human gate doesn't read quality_gate's keys, and a quality gate doesn't read
        // a human gate's.
        let err = parse_workflow_str(&gate_src("human_review", "threshold = 50"), "t.wf")
            .expect_err("threshold on a human gate");
        assert!(
            err.contains("unknown option `threshold` on a human_review gate"),
            "unexpected error: {err}"
        );
        let err = parse_workflow_str(
            "workflow wf {\n gate quality_gate { source = s\n threshold = 50\n prompt = \"x\" }\n}",
            "t.wf",
        )
        .expect_err("prompt on a quality gate");
        assert!(
            err.contains("unknown option `prompt` on a quality_gate"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn parse_known_options_still_parse() {
        let src = r#"workflow wf {
  meta { title = "T" description = "d" trigger = "manual" targets = ["worktree"] group = "g" }
  call a { optional = true retries = 1 on_fail = continue as = "bot" output = "o" with = ["x"] plugin_dirs = ["p"] timeout = "1m" max_turns = 3 require_output = true }
  call workflow w { inputs { k = "v" } optional = true retries = 1 on_fail = continue as = "bot" }
  script s { run = "x.sh" env = { A = "1" } timeout = 30 retries = 1 on_fail = continue as = "bot" }
  gate human_review { prompt = "ok?" timeout = "1h" on_timeout = continue on_reject = continue as = "bot" options = ["a"] }
  gate pr_approval { min_approvals = 2 timeout = "1h" }
  gate quality_gate { source = s threshold = 50 on_fail = continue as = "bot" }
  parallel { fail_fast = false min_success = 1 output = "o" with = ["x"]
    call b { output = "o" with = ["x"] if = s.m retries = 1 require_output = false }
    call c }
  foreach f { over = tickets max_parallel = 2 workflow = w scope = { k = "v" } filter = { k = "v" } inputs = { k = "v" } ordered = true on_cycle = warn on_child_fail = halt }
  while s.m { max_iterations = 2 stuck_after = 1 on_max_iter = continue
    call d }
  do { max_iterations = 2 stuck_after = 1 on_max_iter = fail
    call e } while s.m
}"#;
        parse_workflow_str(src, "t.wf").expect("every documented key must still parse");
    }

    // #284: `resource = "<pool key>"` on the five step kinds that take a pool place.
    #[test]
    fn parse_resource_on_each_allowed_construct() {
        let src = r#"workflow wf {
  call a { resource = "agent" }
  call workflow w { inputs { k = "v" } resource = "merge:{{repo}}/{{base}}" }
  script s { run = "x.sh" resource = "check" }
  parallel { resource = "simulator"
    call b
    call c }
  foreach f { over = tickets max_parallel = 2 workflow = w resource = "lane" }
  call d
}"#;
        let def = parse_workflow_str(src, "t.wf").expect("resource parses");
        let resources: Vec<Option<&str>> = def
            .body
            .iter()
            .map(|n| match n {
                WorkflowNode::Call(c) => c.resource.as_deref(),
                WorkflowNode::CallWorkflow(c) => c.resource.as_deref(),
                WorkflowNode::Script(s) => s.resource.as_deref(),
                WorkflowNode::Parallel(p) => p.resource.as_deref(),
                WorkflowNode::ForEach(f) => f.resource.as_deref(),
                other => panic!("unexpected node {other:?}"),
            })
            .collect();
        assert_eq!(
            resources,
            vec![
                Some("agent"),
                Some("merge:{{repo}}/{{base}}"),
                Some("check"),
                Some("simulator"),
                Some("lane"),
                None,
            ]
        );
    }

    #[test]
    fn parse_resource_elsewhere_says_where_it_is_allowed() {
        let cases = [
            (
                "gate",
                "gate human_approval { prompt = \"ok?\"\n resource = \"agent\" }",
                "a human_approval gate",
            ),
            (
                "while",
                "while a.b { max_iterations = 2\n resource = \"agent\"\n call c }",
                "`while`",
            ),
            (
                "meta",
                "meta { trigger = \"manual\"\n resource = \"agent\" }\n call a",
                "`meta`",
            ),
            (
                "parallel call",
                "parallel { call a { resource = \"agent\" }\n call b }",
                "a `parallel` call",
            ),
        ];
        for (label, body, construct) in cases {
            let src = format!("workflow wf {{\n{body}\n}}");
            let err = parse_workflow_str(&src, "t.wf")
                .expect_err(label)
                .to_string();
            assert!(
                err.contains(&format!("`resource` is not allowed on {construct}")),
                "{label}: unexpected error: {err}"
            );
            assert!(
                err.contains("`call`, `script`, `call workflow`, `parallel` and `foreach`"),
                "{label}: no allowed list: {err}"
            );
        }
        let err = parse_workflow_str(
            "workflow wf {\n parallel { call a { resource = \"agent\" }\n call b }\n}",
            "t.wf",
        )
        .expect_err("resource on a parallel call");
        assert!(
            err.contains("put it on the `parallel` block"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn parse_resource_must_name_a_pool() {
        let err = parse_workflow_str("workflow wf {\n call a { resource = \"\" }\n}", "t.wf")
            .expect_err("empty resource");
        assert!(err.contains("`resource` must name a pool"), "{err}");
    }
}
