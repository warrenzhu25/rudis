//! Stage 1 Lightweight Lakehouse Query Accelerator & 3-Tier Snapshot-Aware Cache.
//!
//! Connects directly to **Delta Lake** (`_delta_log/*.json`) and **Apache Iceberg**
//! (`metadata.json` / REST Catalog + JSON or Avro OCF manifests) tables, executes a
//! fast single-table SQL subset with file-level Min/Max pruning and Parquet column
//! projection, and caches results across three snapshot-aware tiers:
//!
//! - **L1 Query Result Cache**: keyed by `(table, snapshot_id, canonical_query_hash)`.
//!   Zero stale reads when the snapshot advances, bounded by global LRU + per-query cap.
//! - **L2 Metadata & Parquet Footer Cache**: caches resolved `TableSnapshot` and
//!   immutable `ParquetFooterSummary` entries across snapshot upgrades.
//! - **L3 Immutable Parquet Byte Cache**: caches immutable Parquet file bytes across
//!   snapshot upgrades so 99% of unchanged files stay warm in RAM.
//!
//! Also provides `LH.MATERIALIZE` to pipeline query results directly into native Rudis
//! Hashes (`HSET <prefix><pk> ...`) for sub-millisecond online serving.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use xxhash_rust::xxh3::xxh3_64;

use crate::parquet_export::{
    ColumnData, ParquetFooterSummary, read_parquet_columns_projected, read_parquet_footer_summary,
};

const DEFAULT_REFRESH_MS: u64 = 5_000;
const DEFAULT_CACHE_TTL_SECS: u64 = 300;
const DEFAULT_MAX_L1_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_MAX_L3_BYTES: usize = 128 * 1024 * 1024;
const DEFAULT_MAX_RESULT_CACHE_BYTES: usize = 4 * 1024 * 1024;

// ============================================================================
// Core Data Types
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableFormat {
    Delta,
    Iceberg,
}

impl TableFormat {
    pub fn as_str(&self) -> &'static str {
        match self {
            TableFormat::Delta => "delta",
            TableFormat::Iceberg => "iceberg",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum ScalarValue {
    Null,
    Int(i64),
    Float(f64),
    Str(String),
    Bool(bool),
}

impl ScalarValue {
    pub fn to_display_string(&self) -> String {
        match self {
            ScalarValue::Null => String::new(),
            ScalarValue::Int(i) => i.to_string(),
            ScalarValue::Float(f) => {
                if f.fract() == 0.0 && f.abs() < 1e15 {
                    format!("{:.1}", f)
                } else {
                    f.to_string()
                }
            }
            ScalarValue::Str(s) => s.clone(),
            ScalarValue::Bool(b) => if *b { "true" } else { "false" }.to_string(),
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            ScalarValue::Int(i) => Some(*i as f64),
            ScalarValue::Float(f) => Some(*f),
            ScalarValue::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
            ScalarValue::Str(s) => s.parse::<f64>().ok(),
            ScalarValue::Null => None,
        }
    }

    fn from_json(v: &serde_json::Value) -> Self {
        match v {
            serde_json::Value::Null => ScalarValue::Null,
            serde_json::Value::Bool(b) => ScalarValue::Bool(*b),
            serde_json::Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    ScalarValue::Int(i)
                } else if let Some(f) = n.as_f64() {
                    ScalarValue::Float(f)
                } else {
                    ScalarValue::Str(n.to_string())
                }
            }
            serde_json::Value::String(s) => ScalarValue::Str(s.clone()),
            other => ScalarValue::Str(other.to_string()),
        }
    }

    fn cmp_value(&self, other: &ScalarValue) -> Option<std::cmp::Ordering> {
        match (self, other) {
            (ScalarValue::Int(a), ScalarValue::Int(b)) => Some(a.cmp(b)),
            (ScalarValue::Int(a), ScalarValue::Float(b)) => (*a as f64).partial_cmp(b),
            (ScalarValue::Float(a), ScalarValue::Int(b)) => a.partial_cmp(&(*b as f64)),
            (ScalarValue::Float(a), ScalarValue::Float(b)) => a.partial_cmp(b),
            (ScalarValue::Str(a), ScalarValue::Str(b)) => Some(a.cmp(b)),
            (ScalarValue::Bool(a), ScalarValue::Bool(b)) => Some(a.cmp(b)),
            (ScalarValue::Int(a), ScalarValue::Bool(b)) => Some((*a != 0).cmp(b)),
            (ScalarValue::Bool(a), ScalarValue::Int(b)) => Some(a.cmp(&(*b != 0))),
            _ => None,
        }
    }

    fn eq_value(&self, other: &ScalarValue) -> bool {
        match (self, other) {
            (ScalarValue::Null, ScalarValue::Null) => true,
            (ScalarValue::Null, _) | (_, ScalarValue::Null) => false,
            _ => self.cmp_value(other) == Some(std::cmp::Ordering::Equal),
        }
    }

    fn approx_bytes(&self) -> usize {
        match self {
            ScalarValue::Str(s) => 24 + s.len(),
            _ => 16,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DataFileMeta {
    pub path: String,
    pub size_bytes: u64,
    pub num_records: Option<u64>,
    pub min_values: HashMap<String, ScalarValue>,
    pub max_values: HashMap<String, ScalarValue>,
}

#[derive(Debug, Clone)]
pub struct TableSnapshot {
    pub snapshot_id: u64,
    pub schema: Vec<String>,
    pub files: Vec<DataFileMeta>,
    pub refreshed_at: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheMode {
    Auto,
    PlanOnly,
    Bypass,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsistencyMode {
    Cached,
    Latest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryEngine {
    Auto,
    Native,
    DataFusion,
}

#[derive(Debug, Clone)]
pub struct QueryOptions {
    pub cache_mode: CacheMode,
    pub cache_ttl_secs: u64,
    pub max_result_cache_bytes: usize,
    pub consistency: ConsistencyMode,
    pub engine: QueryEngine,
}

impl Default for QueryOptions {
    fn default() -> Self {
        Self {
            cache_mode: CacheMode::Auto,
            cache_ttl_secs: DEFAULT_CACHE_TTL_SECS,
            max_result_cache_bytes: DEFAULT_MAX_RESULT_CACHE_BYTES,
            consistency: ConsistencyMode::Cached,
            engine: QueryEngine::Auto,
        }
    }
}

#[derive(Debug, Clone)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<ScalarValue>>,
    pub snapshot_id: u64,
    pub from_l1_cache: bool,
    pub files_total: usize,
    pub files_pruned: usize,
    pub files_scanned: usize,
}

impl QueryResult {
    fn approx_bytes(&self) -> usize {
        let col_bytes: usize = self.columns.iter().map(|c| 24 + c.len()).sum();
        let row_bytes: usize = self
            .rows
            .iter()
            .map(|r| 24 + r.iter().map(ScalarValue::approx_bytes).sum::<usize>())
            .sum();
        64 + col_bytes + row_bytes
    }
}

// ============================================================================
// Lightweight SQL Subset Parser & AST
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggFunc {
    CountStar,
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectionItem {
    Wildcard,
    Column {
        name: String,
        alias: Option<String>,
    },
    Aggregate {
        func: AggFunc,
        col: Option<String>,
        alias: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Neq,
    Lt,
    Lte,
    Gt,
    Gte,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Predicate {
    Cmp {
        col: String,
        op: CmpOp,
        val: ScalarValue,
    },
    InList {
        col: String,
        values: Vec<ScalarValue>,
    },
    IsNull {
        col: String,
        negated: bool,
    },
    And(Box<Predicate>, Box<Predicate>),
    Or(Box<Predicate>, Box<Predicate>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct SimplePlan {
    pub projections: Vec<ProjectionItem>,
    pub table: String,
    pub filter: Option<Predicate>,
    pub group_by: Vec<String>,
    pub order_by: Option<(String, bool)>, // (col, ascending)
    pub limit: Option<usize>,
}

impl SimplePlan {
    pub fn has_aggregates(&self) -> bool {
        !self.group_by.is_empty()
            || self
                .projections
                .iter()
                .any(|p| matches!(p, ProjectionItem::Aggregate { .. }))
    }

    pub fn canonical_hash(&self) -> u64 {
        let repr = format!("{:?}", self);
        xxh3_64(repr.as_bytes())
    }

    /// Returns `None` if all columns are needed (`SELECT *`), or `Some(cols)` for
    /// true Parquet column projection.
    pub fn needed_columns(&self) -> Option<Vec<String>> {
        if self
            .projections
            .iter()
            .any(|p| matches!(p, ProjectionItem::Wildcard))
        {
            return None;
        }
        let mut set = HashSet::new();
        for p in &self.projections {
            match p {
                ProjectionItem::Wildcard => return None,
                ProjectionItem::Column { name, .. } => {
                    set.insert(name.to_ascii_lowercase());
                }
                ProjectionItem::Aggregate { col: Some(c), .. } => {
                    set.insert(c.to_ascii_lowercase());
                }
                ProjectionItem::Aggregate { col: None, .. } => {}
            }
        }
        if let Some(ref pred) = self.filter {
            collect_predicate_cols(pred, &mut set);
        }
        for g in &self.group_by {
            set.insert(g.to_ascii_lowercase());
        }
        if let Some((ref o, _)) = self.order_by {
            // Order-by might reference an alias; include it if it's a real column.
            set.insert(o.to_ascii_lowercase());
        }
        let mut out: Vec<String> = set.into_iter().collect();
        out.sort();
        Some(out)
    }
}

fn collect_predicate_cols(pred: &Predicate, out: &mut HashSet<String>) {
    match pred {
        Predicate::Cmp { col, .. }
        | Predicate::InList { col, .. }
        | Predicate::IsNull { col, .. } => {
            out.insert(col.to_ascii_lowercase());
        }
        Predicate::And(a, b) | Predicate::Or(a, b) => {
            collect_predicate_cols(a, out);
            collect_predicate_cols(b, out);
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Ident(String),
    Number(String),
    Str(String),
    Star,
    Comma,
    LParen,
    RParen,
    Eq,
    Neq,
    Lt,
    Lte,
    Gt,
    Gte,
    Semicolon,
}

fn tokenize_sql(sql: &str) -> Result<Vec<Token>, String> {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut tokens = Vec::new();
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        match b {
            b'*' => {
                tokens.push(Token::Star);
                i += 1;
            }
            b',' => {
                tokens.push(Token::Comma);
                i += 1;
            }
            b'(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            b')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            b';' => {
                tokens.push(Token::Semicolon);
                i += 1;
            }
            b'=' => {
                tokens.push(Token::Eq);
                i += 1;
            }
            b'!' if i + 1 < bytes.len() && bytes[i + 1] == b'=' => {
                tokens.push(Token::Neq);
                i += 2;
            }
            b'<' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'=' {
                    tokens.push(Token::Lte);
                    i += 2;
                } else if i + 1 < bytes.len() && bytes[i + 1] == b'>' {
                    tokens.push(Token::Neq);
                    i += 2;
                } else {
                    tokens.push(Token::Lt);
                    i += 1;
                }
            }
            b'>' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'=' {
                    tokens.push(Token::Gte);
                    i += 2;
                } else {
                    tokens.push(Token::Gt);
                    i += 1;
                }
            }
            b'\'' => {
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                            s.push('\'');
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        s.push(bytes[i] as char);
                        i += 1;
                    }
                }
                if !closed {
                    return Err("unterminated string literal in SQL".to_string());
                }
                tokens.push(Token::Str(s));
            }
            b'-' if i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit() => {
                let start = i;
                i += 1;
                while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                    i += 1;
                }
                tokens.push(Token::Number(sql[start..i].to_string()));
            }
            c if c.is_ascii_digit() => {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                    i += 1;
                }
                tokens.push(Token::Number(sql[start..i].to_string()));
            }
            c if c.is_ascii_alphabetic() || c == b'_' || c == b'`' || c == b'"' => {
                if c == b'`' || c == b'"' {
                    let quote = c;
                    i += 1;
                    let start = i;
                    while i < bytes.len() && bytes[i] != quote {
                        i += 1;
                    }
                    if i >= bytes.len() {
                        return Err("unterminated quoted identifier in SQL".to_string());
                    }
                    tokens.push(Token::Ident(sql[start..i].to_string()));
                    i += 1;
                } else {
                    let start = i;
                    while i < bytes.len()
                        && (bytes[i].is_ascii_alphanumeric()
                            || bytes[i] == b'_'
                            || bytes[i] == b'.')
                    {
                        i += 1;
                    }
                    tokens.push(Token::Ident(sql[start..i].to_string()));
                }
            }
            other => {
                return Err(format!("unexpected character '{}' in SQL", other as char));
            }
        }
    }
    Ok(tokens)
}

struct SqlParser {
    tokens: Vec<Token>,
    pos: usize,
}

impl SqlParser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Token> {
        if self.pos < self.tokens.len() {
            let t = self.tokens[self.pos].clone();
            self.pos += 1;
            Some(t)
        } else {
            None
        }
    }

    fn peek_kw(&self, kw: &str) -> bool {
        matches!(self.peek(), Some(Token::Ident(s)) if s.eq_ignore_ascii_case(kw))
    }

    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.peek_kw(kw) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_ident(&mut self, ctx: &str) -> Result<String, String> {
        match self.next() {
            Some(Token::Ident(s)) => Ok(s),
            other => Err(format!("expected {} identifier, got {:?}", ctx, other)),
        }
    }

    fn parse_plan(&mut self) -> Result<SimplePlan, String> {
        if !self.eat_kw("SELECT") {
            return Err("Stage 1 SQL only supports SELECT queries".to_string());
        }
        let projections = self.parse_projections()?;
        if !self.eat_kw("FROM") {
            return Err("expected FROM clause".to_string());
        }
        let table = self.expect_ident("table")?;
        // Reject JOINs clearly so callers know Stage 2 is needed.
        if self.peek_kw("JOIN")
            || self.peek_kw("INNER")
            || self.peek_kw("LEFT")
            || self.peek_kw("RIGHT")
            || self.peek_kw("FULL")
            || self.peek_kw("CROSS")
        {
            return Err(
                "JOIN is not supported in Stage 1 native engine; use Stage 2 (DataFusion) for multi-table JOINs"
                    .to_string(),
            );
        }

        let filter = if self.eat_kw("WHERE") {
            Some(self.parse_or()?)
        } else {
            None
        };

        let mut group_by = Vec::new();
        if self.eat_kw("GROUP") {
            if !self.eat_kw("BY") {
                return Err("expected BY after GROUP".to_string());
            }
            loop {
                group_by.push(self.expect_ident("GROUP BY column")?);
                if matches!(self.peek(), Some(Token::Comma)) {
                    self.next();
                } else {
                    break;
                }
            }
        }

        let mut order_by = None;
        if self.eat_kw("ORDER") {
            if !self.eat_kw("BY") {
                return Err("expected BY after ORDER".to_string());
            }
            let col = self.expect_ident("ORDER BY column")?;
            let asc = if self.eat_kw("DESC") {
                false
            } else {
                let _ = self.eat_kw("ASC");
                true
            };
            order_by = Some((col, asc));
        }

        let mut limit = None;
        if self.eat_kw("LIMIT") {
            match self.next() {
                Some(Token::Number(n)) => {
                    let v = n
                        .parse::<usize>()
                        .map_err(|_| format!("invalid LIMIT value '{}'", n))?;
                    limit = Some(v);
                }
                other => return Err(format!("expected LIMIT integer, got {:?}", other)),
            }
        }

        while matches!(self.peek(), Some(Token::Semicolon)) {
            self.next();
        }
        if let Some(tok) = self.peek() {
            return Err(format!("unexpected trailing SQL token: {:?}", tok));
        }

        Ok(SimplePlan {
            projections,
            table,
            filter,
            group_by,
            order_by,
            limit,
        })
    }

    fn parse_projections(&mut self) -> Result<Vec<ProjectionItem>, String> {
        let mut items = Vec::new();
        loop {
            if matches!(self.peek(), Some(Token::Star)) {
                self.next();
                items.push(ProjectionItem::Wildcard);
            } else {
                let name = self.expect_ident("projection")?;
                if matches!(self.peek(), Some(Token::LParen)) {
                    self.next(); // consume '('
                    let upper = name.to_ascii_uppercase();
                    let (func, col) =
                        if upper == "COUNT" && matches!(self.peek(), Some(Token::Star)) {
                            self.next();
                            (AggFunc::CountStar, None)
                        } else {
                            let arg_col = self.expect_ident("aggregate argument")?;
                            let f = match upper.as_str() {
                                "COUNT" => AggFunc::Count,
                                "SUM" => AggFunc::Sum,
                                "MIN" => AggFunc::Min,
                                "MAX" => AggFunc::Max,
                                "AVG" => AggFunc::Avg,
                                _ => {
                                    return Err(format!(
                                        "unsupported aggregate function '{}' in Stage 1",
                                        name
                                    ));
                                }
                            };
                            (f, Some(arg_col))
                        };
                    if !matches!(self.next(), Some(Token::RParen)) {
                        return Err("expected ')' after aggregate argument".to_string());
                    }
                    let alias = self.parse_optional_alias()?;
                    items.push(ProjectionItem::Aggregate { func, col, alias });
                } else {
                    let alias = self.parse_optional_alias()?;
                    items.push(ProjectionItem::Column { name, alias });
                }
            }
            if matches!(self.peek(), Some(Token::Comma)) {
                self.next();
            } else {
                break;
            }
        }
        if items.is_empty() {
            return Err("SELECT list cannot be empty".to_string());
        }
        Ok(items)
    }

    fn parse_optional_alias(&mut self) -> Result<Option<String>, String> {
        if self.eat_kw("AS") {
            Ok(Some(self.expect_ident("alias")?))
        } else {
            Ok(None)
        }
    }

    fn parse_or(&mut self) -> Result<Predicate, String> {
        let mut left = self.parse_and()?;
        while self.eat_kw("OR") {
            let right = self.parse_and()?;
            left = Predicate::Or(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Predicate, String> {
        let mut left = self.parse_atom()?;
        while self.eat_kw("AND") {
            let right = self.parse_atom()?;
            left = Predicate::And(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_atom(&mut self) -> Result<Predicate, String> {
        if matches!(self.peek(), Some(Token::LParen)) {
            self.next();
            let inner = self.parse_or()?;
            if !matches!(self.next(), Some(Token::RParen)) {
                return Err("missing closing ')' in WHERE clause".to_string());
            }
            return Ok(inner);
        }
        let col = self.expect_ident("WHERE column")?;
        if self.eat_kw("IS") {
            let negated = self.eat_kw("NOT");
            if !self.eat_kw("NULL") {
                return Err("expected NULL after IS [NOT]".to_string());
            }
            return Ok(Predicate::IsNull { col, negated });
        }
        if self.eat_kw("IN") {
            if !matches!(self.next(), Some(Token::LParen)) {
                return Err("expected '(' after IN".to_string());
            }
            let mut values = Vec::new();
            loop {
                values.push(self.parse_literal()?);
                if matches!(self.peek(), Some(Token::Comma)) {
                    self.next();
                } else {
                    break;
                }
            }
            if !matches!(self.next(), Some(Token::RParen)) {
                return Err("expected ')' after IN list".to_string());
            }
            return Ok(Predicate::InList { col, values });
        }
        let op = match self.next() {
            Some(Token::Eq) => CmpOp::Eq,
            Some(Token::Neq) => CmpOp::Neq,
            Some(Token::Lt) => CmpOp::Lt,
            Some(Token::Lte) => CmpOp::Lte,
            Some(Token::Gt) => CmpOp::Gt,
            Some(Token::Gte) => CmpOp::Gte,
            other => return Err(format!("expected comparison operator, got {:?}", other)),
        };
        let val = self.parse_literal()?;
        Ok(Predicate::Cmp { col, op, val })
    }

    fn parse_literal(&mut self) -> Result<ScalarValue, String> {
        match self.next() {
            Some(Token::Str(s)) => Ok(ScalarValue::Str(s)),
            Some(Token::Number(n)) => {
                if n.contains('.') {
                    let f = n
                        .parse::<f64>()
                        .map_err(|_| format!("invalid float literal '{}'", n))?;
                    Ok(ScalarValue::Float(f))
                } else {
                    let i = n
                        .parse::<i64>()
                        .map_err(|_| format!("invalid integer literal '{}'", n))?;
                    Ok(ScalarValue::Int(i))
                }
            }
            Some(Token::Ident(s)) if s.eq_ignore_ascii_case("TRUE") => Ok(ScalarValue::Bool(true)),
            Some(Token::Ident(s)) if s.eq_ignore_ascii_case("FALSE") => {
                Ok(ScalarValue::Bool(false))
            }
            Some(Token::Ident(s)) if s.eq_ignore_ascii_case("NULL") => Ok(ScalarValue::Null),
            other => Err(format!("expected literal value, got {:?}", other)),
        }
    }
}

pub fn parse_simple_sql(sql: &str) -> Result<SimplePlan, String> {
    let tokens = tokenize_sql(sql)?;
    let mut parser = SqlParser { tokens, pos: 0 };
    parser.parse_plan()
}

// ============================================================================
// File-Level Min/Max Pruning & Row-Level Predicate Evaluation
// ============================================================================

fn lookup_ci<'a, V>(map: &'a HashMap<String, V>, key: &str) -> Option<&'a V> {
    map.get(key).or_else(|| {
        map.iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v)
    })
}

/// Returns `false` ONLY when file-level `[min, max]` statistics prove that ZERO rows
/// in `file` can satisfy `pred`. Conservative (`true`) when stats are absent.
pub fn file_may_match_predicate(file: &DataFileMeta, pred: &Predicate) -> bool {
    match pred {
        Predicate::And(a, b) => {
            file_may_match_predicate(file, a) && file_may_match_predicate(file, b)
        }
        Predicate::Or(a, b) => {
            file_may_match_predicate(file, a) || file_may_match_predicate(file, b)
        }
        Predicate::IsNull { .. } => true,
        Predicate::Cmp { col, op, val } => {
            let min_v = lookup_ci(&file.min_values, col);
            let max_v = lookup_ci(&file.max_values, col);
            match op {
                CmpOp::Eq => {
                    if let Some(mn) = min_v
                        && val.cmp_value(mn) == Some(std::cmp::Ordering::Less)
                    {
                        return false;
                    }
                    if let Some(mx) = max_v
                        && val.cmp_value(mx) == Some(std::cmp::Ordering::Greater)
                    {
                        return false;
                    }
                    true
                }
                CmpOp::Neq => {
                    if let (Some(mn), Some(mx)) = (min_v, max_v)
                        && mn.eq_value(mx)
                        && mn.eq_value(val)
                    {
                        return false;
                    }
                    true
                }
                CmpOp::Lt => {
                    if let Some(mn) = min_v
                        && matches!(
                            mn.cmp_value(val),
                            Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                        )
                    {
                        return false;
                    }
                    true
                }
                CmpOp::Lte => {
                    if let Some(mn) = min_v
                        && mn.cmp_value(val) == Some(std::cmp::Ordering::Greater)
                    {
                        return false;
                    }
                    true
                }
                CmpOp::Gt => {
                    if let Some(mx) = max_v
                        && matches!(
                            mx.cmp_value(val),
                            Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
                        )
                    {
                        return false;
                    }
                    true
                }
                CmpOp::Gte => {
                    if let Some(mx) = max_v
                        && mx.cmp_value(val) == Some(std::cmp::Ordering::Less)
                    {
                        return false;
                    }
                    true
                }
            }
        }
        Predicate::InList { col, values } => {
            if values.is_empty() {
                return false;
            }
            values.iter().any(|v| {
                file_may_match_predicate(
                    file,
                    &Predicate::Cmp {
                        col: col.clone(),
                        op: CmpOp::Eq,
                        val: v.clone(),
                    },
                )
            })
        }
    }
}

fn eval_predicate_on_row(pred: &Predicate, row_lookup: &dyn Fn(&str) -> ScalarValue) -> bool {
    match pred {
        Predicate::And(a, b) => {
            eval_predicate_on_row(a, row_lookup) && eval_predicate_on_row(b, row_lookup)
        }
        Predicate::Or(a, b) => {
            eval_predicate_on_row(a, row_lookup) || eval_predicate_on_row(b, row_lookup)
        }
        Predicate::IsNull { col, negated } => {
            let is_null = matches!(row_lookup(col), ScalarValue::Null);
            if *negated { !is_null } else { is_null }
        }
        Predicate::InList { col, values } => {
            let v = row_lookup(col);
            values.iter().any(|item| v.eq_value(item))
        }
        Predicate::Cmp { col, op, val } => {
            let v = row_lookup(col);
            if matches!(v, ScalarValue::Null) || matches!(val, ScalarValue::Null) {
                return false;
            }
            match op {
                CmpOp::Eq => v.eq_value(val),
                CmpOp::Neq => !v.eq_value(val),
                CmpOp::Lt => v.cmp_value(val) == Some(std::cmp::Ordering::Less),
                CmpOp::Lte => matches!(
                    v.cmp_value(val),
                    Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
                ),
                CmpOp::Gt => v.cmp_value(val) == Some(std::cmp::Ordering::Greater),
                CmpOp::Gte => matches!(
                    v.cmp_value(val),
                    Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                ),
            }
        }
    }
}

// ============================================================================
// Storage / HTTP I/O Helper (Local FS + Simple HTTP/1.1 GET for REST Catalog)
// ============================================================================

fn strip_file_scheme(uri: &str) -> &str {
    uri.strip_prefix("file://").unwrap_or(uri)
}

fn http_get_bytes(url: &str) -> Result<Vec<u8>, String> {
    let rest = url.strip_prefix("http://").ok_or_else(|| {
        format!(
            "unsupported URL scheme (expected file:// or http://): {}",
            url
        )
    })?;
    let (host_port, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    let addr = if host_port.contains(':') {
        host_port.to_string()
    } else {
        format!("{}:80", host_port)
    };
    let mut stream =
        TcpStream::connect(&addr).map_err(|e| format!("HTTP connect to {} failed: {}", addr, e))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let req = format!(
        "GET {} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nAccept: application/json, application/octet-stream\r\n\r\n",
        path, host_port
    );
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("HTTP write failed: {}", e))?;
    let mut resp = Vec::new();
    stream
        .read_to_end(&mut resp)
        .map_err(|e| format!("HTTP read failed: {}", e))?;
    let sep = resp
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "malformed HTTP response (no header terminator)".to_string())?;
    let header_str = std::str::from_utf8(&resp[..sep]).unwrap_or("");
    let status_line = header_str.lines().next().unwrap_or("");
    let status_code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    if !(200..300).contains(&status_code) {
        return Err(format!("HTTP GET {} returned status {}", url, status_code));
    }
    Ok(resp[sep + 4..].to_vec())
}

fn read_uri_bytes(uri: &str) -> Result<Vec<u8>, String> {
    if uri.starts_with("http://") {
        http_get_bytes(uri)
    } else {
        let p = strip_file_scheme(uri);
        std::fs::read(p).map_err(|e| format!("failed to read '{}': {}", p, e))
    }
}

fn join_table_path(base_uri: &str, rel_or_abs: &str) -> String {
    if rel_or_abs.starts_with("http://")
        || rel_or_abs.starts_with("file://")
        || rel_or_abs.starts_with('/')
    {
        return rel_or_abs.to_string();
    }
    let trimmed_base = base_uri.trim_end_matches('/');
    format!("{}/{}", trimmed_base, rel_or_abs.trim_start_matches('/'))
}

// ============================================================================
// Delta Lake Snapshot Resolver (`_delta_log/*.json`)
// ============================================================================

fn resolve_delta_snapshot(uri: &str) -> Result<TableSnapshot, String> {
    let base_dir = PathBuf::from(strip_file_scheme(uri));
    let log_dir = base_dir.join("_delta_log");
    let entries = std::fs::read_dir(&log_dir).map_err(|e| {
        format!(
            "failed to read Delta log dir '{}': {}",
            log_dir.display(),
            e
        )
    })?;

    let mut commits: Vec<(u64, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        if let Some(stem) = path.file_stem().and_then(|s| s.to_str())
            && let Ok(ver) = stem.parse::<u64>()
        {
            commits.push((ver, path));
        }
    }
    commits.sort_by_key(|(v, _)| *v);
    if commits.is_empty() {
        return Err(format!(
            "no Delta commit JSON files found in '{}'",
            log_dir.display()
        ));
    }

    let mut latest_version = 0u64;
    let mut schema: Vec<String> = Vec::new();
    let mut active_files: BTreeMap<String, DataFileMeta> = BTreeMap::new();

    for (ver, commit_path) in commits {
        latest_version = ver;
        let content = std::fs::read_to_string(&commit_path)
            .map_err(|e| format!("failed to read '{}': {}", commit_path.display(), e))?;
        for line in content.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let obj: serde_json::Value = serde_json::from_str(trimmed).map_err(|e| {
                format!("invalid Delta log JSON in {}: {}", commit_path.display(), e)
            })?;

            if let Some(meta) = obj.get("metaData")
                && let Some(schema_str) = meta.get("schemaString").and_then(|s| s.as_str())
                && let Ok(schema_json) = serde_json::from_str::<serde_json::Value>(schema_str)
                && let Some(fields) = schema_json.get("fields").and_then(|f| f.as_array())
            {
                schema = fields
                    .iter()
                    .filter_map(|f| f.get("name").and_then(|n| n.as_str()).map(String::from))
                    .collect();
            }

            if let Some(add) = obj.get("add") {
                if add.get("deletionVector").is_some_and(|v| !v.is_null()) {
                    return Err(
                        "Delta Deletion Vectors (MoR) are not supported in Stage 1; use CoW tables or Stage 2 (lakehouse-sql)"
                            .to_string(),
                    );
                }
                let Some(rel_path) = add.get("path").and_then(|p| p.as_str()) else {
                    continue;
                };
                let size_bytes = add.get("size").and_then(|s| s.as_u64()).unwrap_or(0);
                let mut num_records = None;
                let mut min_values = HashMap::new();
                let mut max_values = HashMap::new();
                if let Some(stats_str) = add.get("stats").and_then(|s| s.as_str())
                    && let Ok(stats_json) = serde_json::from_str::<serde_json::Value>(stats_str)
                {
                    num_records = stats_json.get("numRecords").and_then(|n| n.as_u64());
                    if let Some(mins) = stats_json.get("minValues").and_then(|m| m.as_object()) {
                        for (k, v) in mins {
                            min_values.insert(k.clone(), ScalarValue::from_json(v));
                        }
                    }
                    if let Some(maxs) = stats_json.get("maxValues").and_then(|m| m.as_object()) {
                        for (k, v) in maxs {
                            max_values.insert(k.clone(), ScalarValue::from_json(v));
                        }
                    }
                }
                let full_path = join_table_path(uri, rel_path);
                active_files.insert(
                    rel_path.to_string(),
                    DataFileMeta {
                        path: full_path,
                        size_bytes,
                        num_records,
                        min_values,
                        max_values,
                    },
                );
            }

            if let Some(rem) = obj.get("remove")
                && let Some(rel_path) = rem.get("path").and_then(|p| p.as_str())
            {
                active_files.remove(rel_path);
            }
        }
    }

    Ok(TableSnapshot {
        snapshot_id: latest_version,
        schema,
        files: active_files.into_values().collect(),
        refreshed_at: Instant::now(),
    })
}

// ============================================================================
// Apache Iceberg Snapshot Resolver (`metadata.json` / REST Catalog + JSON/Avro)
// ============================================================================

fn read_avro_varint(buf: &[u8], pos: &mut usize) -> Result<u64, String> {
    let mut val = 0u64;
    let mut shift = 0u32;
    loop {
        if *pos >= buf.len() {
            return Err("truncated avro varint".to_string());
        }
        let b = buf[*pos];
        *pos += 1;
        val |= ((b & 0x7f) as u64) << shift;
        if (b & 0x80) == 0 {
            return Ok(val);
        }
        shift += 7;
        if shift >= 64 {
            return Err("avro varint overflow".to_string());
        }
    }
}

fn read_avro_zigzag_i64(buf: &[u8], pos: &mut usize) -> Result<i64, String> {
    let n = read_avro_varint(buf, pos)?;
    Ok(((n >> 1) as i64) ^ (-((n & 1) as i64)))
}

fn read_avro_bytes<'a>(buf: &'a [u8], pos: &mut usize) -> Result<&'a [u8], String> {
    let len = read_avro_zigzag_i64(buf, pos)?;
    if len < 0 {
        return Err("negative avro bytes length".to_string());
    }
    let len = len as usize;
    if pos.saturating_add(len) > buf.len() {
        return Err("truncated avro bytes".to_string());
    }
    let slice = &buf[*pos..*pos + len];
    *pos += len;
    Ok(slice)
}

/// Minimal pure-Rust Avro OCF (`Obj\x01`) block extractor: returns decompressed data blocks.
fn decode_avro_ocf_blocks(raw: &[u8]) -> Result<(String, Vec<Vec<u8>>), String> {
    if raw.len() < 20 || &raw[0..4] != b"Obj\x01" {
        return Err("not an Avro OCF file".to_string());
    }
    let mut pos = 4usize;
    let mut schema_json = String::new();
    let mut codec = "null".to_string();

    // Header metadata map: blocks of (count, key-string, value-bytes) terminated by 0
    loop {
        let count = read_avro_zigzag_i64(raw, &mut pos)?;
        if count == 0 {
            break;
        }
        let n = if count < 0 {
            let _block_bytes = read_avro_zigzag_i64(raw, &mut pos)?;
            (-count) as usize
        } else {
            count as usize
        };
        for _ in 0..n {
            let k = std::str::from_utf8(read_avro_bytes(raw, &mut pos)?)
                .map_err(|_| "invalid utf8 in avro header key".to_string())?;
            let v = read_avro_bytes(raw, &mut pos)?;
            if k == "avro.schema" {
                schema_json = String::from_utf8_lossy(v).to_string();
            } else if k == "avro.codec" {
                codec = String::from_utf8_lossy(v).to_string();
            }
        }
    }

    if pos + 16 > raw.len() {
        return Err("truncated avro sync marker".to_string());
    }
    let sync_marker = &raw[pos..pos + 16];
    pos += 16;

    let mut blocks = Vec::new();
    while pos < raw.len() {
        let _obj_count = read_avro_zigzag_i64(raw, &mut pos)?;
        let byte_count = read_avro_zigzag_i64(raw, &mut pos)?;
        if byte_count < 0 || pos.saturating_add(byte_count as usize) > raw.len() {
            return Err("truncated avro data block".to_string());
        }
        let block_raw = &raw[pos..pos + byte_count as usize];
        pos += byte_count as usize;
        if pos + 16 > raw.len() || &raw[pos..pos + 16] != sync_marker {
            return Err("avro sync marker mismatch".to_string());
        }
        pos += 16;

        let decompressed = match codec.as_str() {
            "null" => block_raw.to_vec(),
            "deflate" => {
                let mut dec = flate2::read::DeflateDecoder::new(block_raw);
                let mut out = Vec::new();
                dec.read_to_end(&mut out)
                    .map_err(|e| format!("avro deflate decode failed: {}", e))?;
                out
            }
            other => return Err(format!("unsupported avro codec '{}'", other)),
        };
        blocks.push(decompressed);
    }

    Ok((schema_json, blocks))
}

/// Extracts `.parquet` file paths from an Iceberg manifest (either JSON or Avro OCF).
fn parse_iceberg_manifest_files(
    base_uri: &str,
    raw: &[u8],
    field_names: &HashMap<i64, String>,
) -> Result<Vec<DataFileMeta>, String> {
    // 1. JSON manifest (lightweight catalogs & tests)
    if let Ok(val) = serde_json::from_slice::<serde_json::Value>(raw) {
        let entries = val
            .get("entries")
            .and_then(|e| e.as_array())
            .or_else(|| val.as_array())
            .ok_or_else(|| "Iceberg JSON manifest missing entries array".to_string())?;
        let mut out = Vec::new();
        for entry in entries {
            // status == 2 means DELETED in Iceberg spec
            if entry.get("status").and_then(|s| s.as_i64()) == Some(2) {
                continue;
            }
            let df = entry.get("data_file").unwrap_or(entry);
            let content = df.get("content").and_then(|c| c.as_i64()).unwrap_or(0);
            if content != 0 {
                return Err(
                    "Iceberg v2 delete files (MoR) are not supported in Stage 1; use CoW tables or Stage 2 (lakehouse-sql)"
                        .to_string(),
                );
            }
            let Some(fp) = df.get("file_path").and_then(|p| p.as_str()) else {
                continue;
            };
            let size_bytes = df
                .get("file_size_in_bytes")
                .and_then(|s| s.as_u64())
                .unwrap_or(0);
            let num_records = df.get("record_count").and_then(|r| r.as_u64());
            let mut min_values = HashMap::new();
            let mut max_values = HashMap::new();
            if let Some(lb) = df.get("lower_bounds").and_then(|m| m.as_object()) {
                for (k, v) in lb {
                    let col_name = k
                        .parse::<i64>()
                        .ok()
                        .and_then(|id| field_names.get(&id).cloned())
                        .unwrap_or_else(|| k.clone());
                    min_values.insert(col_name, ScalarValue::from_json(v));
                }
            }
            if let Some(ub) = df.get("upper_bounds").and_then(|m| m.as_object()) {
                for (k, v) in ub {
                    let col_name = k
                        .parse::<i64>()
                        .ok()
                        .and_then(|id| field_names.get(&id).cloned())
                        .unwrap_or_else(|| k.clone());
                    max_values.insert(col_name, ScalarValue::from_json(v));
                }
            }
            out.push(DataFileMeta {
                path: join_table_path(base_uri, fp),
                size_bytes,
                num_records,
                min_values,
                max_values,
            });
        }
        return Ok(out);
    }

    // 2. Avro OCF manifest (`Obj\x01`): extract `.parquet` paths from decompressed blocks.
    let (_schema, blocks) = decode_avro_ocf_blocks(raw)?;
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for block in blocks {
        // Scan length-prefixed UTF-8 strings ending with ".parquet" inside Avro records.
        let mut i = 0usize;
        while i < block.len() {
            if let Some(rel_end) = block[i..].windows(8).position(|w| w == b".parquet") {
                let end = i + rel_end + 8;
                // Walk back over printable path chars to find start of file path.
                let mut start = i + rel_end;
                while start > 0 {
                    let c = block[start - 1];
                    if c.is_ascii_alphanumeric()
                        || matches!(c, b'/' | b'_' | b'-' | b'.' | b':' | b'=')
                    {
                        start -= 1;
                    } else {
                        break;
                    }
                }
                if let Ok(path_str) = std::str::from_utf8(&block[start..end])
                    && path_str.ends_with(".parquet")
                    && seen.insert(path_str.to_string())
                {
                    out.push(DataFileMeta {
                        path: join_table_path(base_uri, path_str),
                        size_bytes: 0,
                        num_records: None,
                        min_values: HashMap::new(),
                        max_values: HashMap::new(),
                    });
                }
                i = end;
            } else {
                break;
            }
        }
    }
    Ok(out)
}

fn find_latest_iceberg_metadata_uri(uri: &str) -> Result<(String, String), String> {
    if uri.starts_with("http://") {
        // REST Catalog endpoint or direct metadata.json URL
        let base = uri.rsplit_once('/').map(|(b, _)| b).unwrap_or(uri);
        return Ok((uri.to_string(), base.to_string()));
    }
    let p = Path::new(strip_file_scheme(uri));
    if p.is_file() {
        let base = p
            .parent()
            .and_then(|m| m.parent())
            .unwrap_or_else(|| Path::new("."))
            .to_string_lossy()
            .to_string();
        return Ok((p.to_string_lossy().to_string(), base));
    }
    let meta_dir = p.join("metadata");
    let hint = meta_dir.join("version-hint.text");
    if let Ok(ver_str) = std::fs::read_to_string(&hint) {
        let v = ver_str.trim();
        let candidate = meta_dir.join(format!("v{}.metadata.json", v));
        if candidate.is_file() {
            return Ok((
                candidate.to_string_lossy().to_string(),
                p.to_string_lossy().to_string(),
            ));
        }
    }
    let entries = std::fs::read_dir(&meta_dir).map_err(|e| {
        format!(
            "failed to read Iceberg metadata dir '{}': {}",
            meta_dir.display(),
            e
        )
    })?;
    let mut best: Option<(u64, PathBuf)> = None;
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(fname) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if let Some(rest) = fname.strip_suffix(".metadata.json") {
            let num = rest
                .strip_prefix('v')
                .unwrap_or(rest)
                .split('-')
                .next()
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            if best.as_ref().is_none_or(|(b, _)| num >= *b) {
                best = Some((num, path));
            }
        }
    }
    let (_, meta_path) = best.ok_or_else(|| {
        format!(
            "no *.metadata.json found in Iceberg metadata dir '{}'",
            meta_dir.display()
        )
    })?;
    Ok((
        meta_path.to_string_lossy().to_string(),
        p.to_string_lossy().to_string(),
    ))
}

fn resolve_iceberg_snapshot(uri: &str) -> Result<TableSnapshot, String> {
    let (meta_uri, default_base) = find_latest_iceberg_metadata_uri(uri)?;
    let raw = read_uri_bytes(&meta_uri)?;
    let root: serde_json::Value = serde_json::from_slice(&raw)
        .map_err(|e| format!("invalid Iceberg metadata JSON '{}': {}", meta_uri, e))?;

    // Iceberg REST Catalog wraps metadata inside `{ "metadata": { ... } }`
    let meta = root.get("metadata").unwrap_or(&root);
    let base_uri = meta
        .get("location")
        .and_then(|l| l.as_str())
        .map(String::from)
        .unwrap_or(default_base);

    let snapshot_id = meta
        .get("current-snapshot-id")
        .and_then(|v| v.as_u64())
        .or_else(|| {
            meta.get("current-snapshot-id")
                .and_then(|v| v.as_i64())
                .and_then(|i| u64::try_from(i).ok())
        })
        .unwrap_or(0);

    let mut schema = Vec::new();
    let mut field_names = HashMap::new();
    let schema_obj = meta
        .get("schemas")
        .and_then(|s| s.as_array())
        .and_then(|arr| arr.last())
        .or_else(|| meta.get("schema"));
    if let Some(fields) = schema_obj
        .and_then(|s| s.get("fields"))
        .and_then(|f| f.as_array())
    {
        for f in fields {
            if let Some(name) = f.get("name").and_then(|n| n.as_str()) {
                schema.push(name.to_string());
                if let Some(id) = f.get("id").and_then(|i| i.as_i64()) {
                    field_names.insert(id, name.to_string());
                }
            }
        }
    }

    let mut files = Vec::new();
    if let Some(snapshots) = meta.get("snapshots").and_then(|s| s.as_array())
        && let Some(snap) = snapshots.iter().find(|s| {
            s.get("snapshot-id")
                .and_then(|id| id.as_u64())
                .is_some_and(|id| id == snapshot_id)
        })
    {
        // Support direct `manifests` array (lightweight) OR `manifest-list` (standard Iceberg)
        if let Some(manifest_paths) = snap.get("manifests").and_then(|m| m.as_array()) {
            for mp in manifest_paths {
                if let Some(s) = mp.as_str() {
                    let m_uri = join_table_path(&base_uri, s);
                    let m_raw = read_uri_bytes(&m_uri)?;
                    files.extend(parse_iceberg_manifest_files(
                        &base_uri,
                        &m_raw,
                        &field_names,
                    )?);
                }
            }
        } else if let Some(ml_path) = snap.get("manifest-list").and_then(|m| m.as_str()) {
            let ml_uri = join_table_path(&base_uri, ml_path);
            let ml_raw = read_uri_bytes(&ml_uri)?;
            if let Ok(ml_json) = serde_json::from_slice::<serde_json::Value>(&ml_raw) {
                let arr = ml_json
                    .as_array()
                    .or_else(|| ml_json.get("manifests").and_then(|m| m.as_array()));
                if let Some(items) = arr {
                    for item in items {
                        let mp = item
                            .as_str()
                            .or_else(|| item.get("manifest_path").and_then(|p| p.as_str()));
                        if let Some(mp_str) = mp {
                            let m_uri = join_table_path(&base_uri, mp_str);
                            let m_raw = read_uri_bytes(&m_uri)?;
                            files.extend(parse_iceberg_manifest_files(
                                &base_uri,
                                &m_raw,
                                &field_names,
                            )?);
                        }
                    }
                }
            } else {
                // Avro OCF manifest-list: extract manifest `.avro` / `.json` paths
                let (_schema, blocks) = decode_avro_ocf_blocks(&ml_raw)?;
                let mut seen = HashSet::new();
                for block in blocks {
                    for suffix in [b".avro".as_slice(), b".json".as_slice()] {
                        let mut i = 0usize;
                        while i < block.len() {
                            if let Some(rel) =
                                block[i..].windows(suffix.len()).position(|w| w == suffix)
                            {
                                let end = i + rel + suffix.len();
                                let mut start = i + rel;
                                while start > 0 {
                                    let c = block[start - 1];
                                    if c.is_ascii_alphanumeric()
                                        || matches!(c, b'/' | b'_' | b'-' | b'.' | b':')
                                    {
                                        start -= 1;
                                    } else {
                                        break;
                                    }
                                }
                                if let Ok(mp_str) = std::str::from_utf8(&block[start..end])
                                    && seen.insert(mp_str.to_string())
                                {
                                    let m_uri = join_table_path(&base_uri, mp_str);
                                    let m_raw = read_uri_bytes(&m_uri)?;
                                    files.extend(parse_iceberg_manifest_files(
                                        &base_uri,
                                        &m_raw,
                                        &field_names,
                                    )?);
                                }
                                i = end;
                            } else {
                                break;
                            }
                        }
                    }
                }
            }
        }
    }

    Ok(TableSnapshot {
        snapshot_id,
        schema,
        files,
        refreshed_at: Instant::now(),
    })
}

fn resolve_snapshot(format: TableFormat, uri: &str) -> Result<TableSnapshot, String> {
    match format {
        TableFormat::Delta => resolve_delta_snapshot(uri),
        TableFormat::Iceberg => resolve_iceberg_snapshot(uri),
    }
}

// ============================================================================
// 3-Tier Snapshot-Aware Cache (L1 Result + L2 Metadata/Footer + L3 Parquet)
// ============================================================================

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct L1Key {
    table: String,
    snapshot_id: u64,
    query_hash: u64,
}

struct L1Entry {
    result: QueryResult,
    bytes: usize,
    expires_at: Instant,
    last_touch: u64,
}

struct L3Entry {
    data: Arc<Vec<u8>>,
    bytes: usize,
    last_touch: u64,
}

#[derive(Default)]
struct LakehouseMetrics {
    queries_executed: AtomicU64,
    l1_hits: AtomicU64,
    l1_misses: AtomicU64,
    l2_footer_hits: AtomicU64,
    l2_footer_misses: AtomicU64,
    l3_file_hits: AtomicU64,
    l3_file_misses: AtomicU64,
    files_pruned_by_stats: AtomicU64,
    files_scanned: AtomicU64,
    materialize_rows_written: AtomicU64,
}

struct AttachedTable {
    name: String,
    format: TableFormat,
    uri: String,
    refresh_ms: u64,
    snapshot: TableSnapshot,
    last_materialized_snapshot: Option<u64>,
    last_materialized_files: HashSet<String>,
}

struct LakehouseState {
    tables: RwLock<HashMap<String, AttachedTable>>,
    l1_cache: Mutex<HashMap<L1Key, L1Entry>>,
    l1_bytes: AtomicU64,
    max_l1_bytes: usize,
    l2_footers: Mutex<HashMap<String, ParquetFooterSummary>>,
    l3_files: Mutex<HashMap<String, L3Entry>>,
    l3_bytes: AtomicU64,
    max_l3_bytes: usize,
    touch_clock: AtomicU64,
    metrics: LakehouseMetrics,
}

impl LakehouseState {
    fn new() -> Self {
        Self {
            tables: RwLock::new(HashMap::new()),
            l1_cache: Mutex::new(HashMap::new()),
            l1_bytes: AtomicU64::new(0),
            max_l1_bytes: DEFAULT_MAX_L1_BYTES,
            l2_footers: Mutex::new(HashMap::new()),
            l3_files: Mutex::new(HashMap::new()),
            l3_bytes: AtomicU64::new(0),
            max_l3_bytes: DEFAULT_MAX_L3_BYTES,
            touch_clock: AtomicU64::new(1),
            metrics: LakehouseMetrics::default(),
        }
    }

    fn next_touch(&self) -> u64 {
        self.touch_clock.fetch_add(1, Ordering::Relaxed)
    }

    fn peek_l1_hit(&self, key: &L1Key) -> Option<QueryResult> {
        let mut cache = self.l1_cache.lock();
        let now = Instant::now();
        if let Some(entry) = cache.get_mut(key) {
            if entry.expires_at > now {
                entry.last_touch = self.next_touch();
                let mut res = entry.result.clone();
                res.from_l1_cache = true;
                self.metrics.l1_hits.fetch_add(1, Ordering::Relaxed);
                return Some(res);
            } else {
                let bytes = entry.bytes as u64;
                cache.remove(key);
                self.l1_bytes.fetch_sub(bytes, Ordering::Relaxed);
            }
        }
        None
    }

    fn get_l1(&self, key: &L1Key) -> Option<QueryResult> {
        if let Some(hit) = self.peek_l1_hit(key) {
            return Some(hit);
        }
        self.metrics.l1_misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    fn put_l1(&self, key: L1Key, result: QueryResult, ttl_secs: u64, max_result_bytes: usize) {
        let bytes = result.approx_bytes();
        if bytes > max_result_bytes || bytes > self.max_l1_bytes {
            return;
        }
        let mut cache = self.l1_cache.lock();
        if let Some(old) = cache.remove(&key) {
            self.l1_bytes.fetch_sub(old.bytes as u64, Ordering::Relaxed);
        }
        while (self.l1_bytes.load(Ordering::Relaxed) as usize).saturating_add(bytes)
            > self.max_l1_bytes
            && !cache.is_empty()
        {
            if let Some(evict_key) = cache
                .iter()
                .min_by_key(|(_, e)| e.last_touch)
                .map(|(k, _)| k.clone())
                && let Some(evicted) = cache.remove(&evict_key)
            {
                self.l1_bytes
                    .fetch_sub(evicted.bytes as u64, Ordering::Relaxed);
            } else {
                break;
            }
        }
        let touch = self.next_touch();
        cache.insert(
            key,
            L1Entry {
                result,
                bytes,
                expires_at: Instant::now() + Duration::from_secs(ttl_secs),
                last_touch: touch,
            },
        );
        self.l1_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    fn get_or_load_parquet_bytes(&self, file_path: &str) -> Result<Arc<Vec<u8>>, String> {
        {
            let mut l3 = self.l3_files.lock();
            if let Some(entry) = l3.get_mut(file_path) {
                entry.last_touch = self.next_touch();
                self.metrics.l3_file_hits.fetch_add(1, Ordering::Relaxed);
                return Ok(Arc::clone(&entry.data));
            }
        }
        self.metrics.l3_file_misses.fetch_add(1, Ordering::Relaxed);
        let raw = read_uri_bytes(file_path)?;
        let bytes = raw.len();
        let arc = Arc::new(raw);
        if bytes <= self.max_l3_bytes {
            let mut l3 = self.l3_files.lock();
            while (self.l3_bytes.load(Ordering::Relaxed) as usize).saturating_add(bytes)
                > self.max_l3_bytes
                && !l3.is_empty()
            {
                if let Some(evict_k) = l3
                    .iter()
                    .min_by_key(|(_, e)| e.last_touch)
                    .map(|(k, _)| k.clone())
                    && let Some(evicted) = l3.remove(&evict_k)
                {
                    self.l3_bytes
                        .fetch_sub(evicted.bytes as u64, Ordering::Relaxed);
                } else {
                    break;
                }
            }
            let touch = self.next_touch();
            if let Some(old) = l3.insert(
                file_path.to_string(),
                L3Entry {
                    data: Arc::clone(&arc),
                    bytes,
                    last_touch: touch,
                },
            ) {
                self.l3_bytes.fetch_sub(old.bytes as u64, Ordering::Relaxed);
            }
            self.l3_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
        }
        Ok(arc)
    }

    fn get_or_load_footer(
        &self,
        file_path: &str,
        raw: &[u8],
    ) -> Result<ParquetFooterSummary, String> {
        {
            let l2 = self.l2_footers.lock();
            if let Some(f) = l2.get(file_path) {
                self.metrics.l2_footer_hits.fetch_add(1, Ordering::Relaxed);
                return Ok(f.clone());
            }
        }
        self.metrics
            .l2_footer_misses
            .fetch_add(1, Ordering::Relaxed);
        let summary = read_parquet_footer_summary(raw)?;
        self.l2_footers
            .lock()
            .insert(file_path.to_string(), summary.clone());
        Ok(summary)
    }

    fn get_snapshot_for_query(
        &self,
        table_name: &str,
        consistency: ConsistencyMode,
    ) -> Result<TableSnapshot, String> {
        let (format, uri, needs_refresh, cached_snap) = {
            let tables = self.tables.read();
            let t = tables
                .get(table_name)
                .ok_or_else(|| format!("lakehouse table '{}' not attached", table_name))?;
            let expired = t.snapshot.refreshed_at.elapsed() >= Duration::from_millis(t.refresh_ms);
            let needs = consistency == ConsistencyMode::Latest || expired;
            (t.format, t.uri.clone(), needs, t.snapshot.clone())
        };
        if !needs_refresh {
            return Ok(cached_snap);
        }
        let fresh = resolve_snapshot(format, &uri)?;
        let mut tables = self.tables.write();
        if let Some(t) = tables.get_mut(table_name) {
            t.snapshot = fresh.clone();
        }
        Ok(fresh)
    }

    fn execute_query_on_files(
        &self,
        plan: &SimplePlan,
        snapshot_id: u64,
        files: &[DataFileMeta],
    ) -> Result<QueryResult, String> {
        let files_total = files.len();
        let mut surviving: Vec<&DataFileMeta> = Vec::with_capacity(files_total);
        let mut files_pruned = 0usize;
        for f in files {
            if let Some(ref pred) = plan.filter
                && !file_may_match_predicate(f, pred)
            {
                files_pruned += 1;
                continue;
            }
            surviving.push(f);
        }
        self.metrics
            .files_pruned_by_stats
            .fetch_add(files_pruned as u64, Ordering::Relaxed);

        let needed = plan.needed_columns();
        let can_early_stop = !plan.has_aggregates() && plan.order_by.is_none();
        let mut files_scanned = 0usize;

        if !plan.has_aggregates() {
            let mut out_cols: Option<Vec<String>> = None;
            let mut out_rows: Vec<Vec<ScalarValue>> = Vec::new();

            for f in surviving {
                if can_early_stop
                    && let Some(lim) = plan.limit
                    && out_rows.len() >= lim
                {
                    break;
                }
                let raw = self.get_or_load_parquet_bytes(&f.path)?;
                let _footer = self.get_or_load_footer(&f.path, &raw)?;
                let table = read_parquet_columns_projected(&raw, needed.as_deref())?;
                files_scanned += 1;
                self.metrics.files_scanned.fetch_add(1, Ordering::Relaxed);

                let proj_cols = resolve_non_agg_columns(plan, &table.schema);
                if out_cols.is_none() {
                    out_cols = Some(proj_cols.iter().map(|(_, alias)| alias.clone()).collect());
                }

                for row_idx in 0..table.num_rows {
                    if let Some(ref pred) = plan.filter {
                        let matches = eval_predicate_on_row(pred, &|col| {
                            get_cell_ci(&table.columns, col, row_idx)
                        });
                        if !matches {
                            continue;
                        }
                    }
                    let row: Vec<ScalarValue> = proj_cols
                        .iter()
                        .map(|(src_col, _)| get_cell_ci(&table.columns, src_col, row_idx))
                        .collect();
                    out_rows.push(row);
                    if can_early_stop
                        && let Some(lim) = plan.limit
                        && out_rows.len() >= lim
                    {
                        break;
                    }
                }
            }

            let columns = out_cols.unwrap_or_else(|| {
                plan.projections
                    .iter()
                    .filter_map(|p| match p {
                        ProjectionItem::Column { name, alias } => {
                            Some(alias.clone().unwrap_or_else(|| name.clone()))
                        }
                        _ => None,
                    })
                    .collect()
            });

            if let Some((ref ob_col, asc)) = plan.order_by
                && let Some(idx) = columns.iter().position(|c| c.eq_ignore_ascii_case(ob_col))
            {
                out_rows.sort_by(|a, b| {
                    let ord = a[idx]
                        .cmp_value(&b[idx])
                        .unwrap_or(std::cmp::Ordering::Equal);
                    if asc { ord } else { ord.reverse() }
                });
            }
            if let Some(lim) = plan.limit {
                out_rows.truncate(lim);
            }

            return Ok(QueryResult {
                columns,
                rows: out_rows,
                snapshot_id,
                from_l1_cache: false,
                files_total,
                files_pruned,
                files_scanned,
            });
        }

        // Aggregation / GROUP BY path
        #[derive(Default)]
        struct AggAcc {
            count: i64,
            sum: f64,
            min: Option<ScalarValue>,
            max: Option<ScalarValue>,
        }

        let mut groups: BTreeMap<Vec<String>, Vec<AggAcc>> = BTreeMap::new();
        let mut group_keys_typed: HashMap<Vec<String>, Vec<ScalarValue>> = HashMap::new();
        let num_proj = plan.projections.len();

        for f in surviving {
            let raw = self.get_or_load_parquet_bytes(&f.path)?;
            let _footer = self.get_or_load_footer(&f.path, &raw)?;
            let table = read_parquet_columns_projected(&raw, needed.as_deref())?;
            files_scanned += 1;
            self.metrics.files_scanned.fetch_add(1, Ordering::Relaxed);

            for row_idx in 0..table.num_rows {
                if let Some(ref pred) = plan.filter {
                    let matches = eval_predicate_on_row(pred, &|col| {
                        get_cell_ci(&table.columns, col, row_idx)
                    });
                    if !matches {
                        continue;
                    }
                }
                let g_vals: Vec<ScalarValue> = plan
                    .group_by
                    .iter()
                    .map(|g| get_cell_ci(&table.columns, g, row_idx))
                    .collect();
                let g_key: Vec<String> =
                    g_vals.iter().map(ScalarValue::to_display_string).collect();
                group_keys_typed.entry(g_key.clone()).or_insert(g_vals);
                let accs = groups
                    .entry(g_key)
                    .or_insert_with(|| (0..num_proj).map(|_| AggAcc::default()).collect());

                for (pi, proj) in plan.projections.iter().enumerate() {
                    if let ProjectionItem::Aggregate { func, col, .. } = proj {
                        let acc = &mut accs[pi];
                        match func {
                            AggFunc::CountStar => acc.count += 1,
                            AggFunc::Count => {
                                if let Some(c) = col
                                    && !matches!(
                                        get_cell_ci(&table.columns, c, row_idx),
                                        ScalarValue::Null
                                    )
                                {
                                    acc.count += 1;
                                }
                            }
                            AggFunc::Sum | AggFunc::Avg => {
                                if let Some(c) = col
                                    && let Some(v) =
                                        get_cell_ci(&table.columns, c, row_idx).as_f64()
                                {
                                    acc.sum += v;
                                    acc.count += 1;
                                }
                            }
                            AggFunc::Min => {
                                if let Some(c) = col {
                                    let v = get_cell_ci(&table.columns, c, row_idx);
                                    if !matches!(v, ScalarValue::Null) {
                                        let replace = acc.min.as_ref().is_none_or(|cur| {
                                            v.cmp_value(cur) == Some(std::cmp::Ordering::Less)
                                        });
                                        if replace {
                                            acc.min = Some(v);
                                        }
                                    }
                                }
                            }
                            AggFunc::Max => {
                                if let Some(c) = col {
                                    let v = get_cell_ci(&table.columns, c, row_idx);
                                    if !matches!(v, ScalarValue::Null) {
                                        let replace = acc.max.as_ref().is_none_or(|cur| {
                                            v.cmp_value(cur) == Some(std::cmp::Ordering::Greater)
                                        });
                                        if replace {
                                            acc.max = Some(v);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // If no GROUP BY and 0 rows matched, emit 1 global aggregate row (standard SQL).
        if plan.group_by.is_empty() && groups.is_empty() {
            groups.insert(
                Vec::new(),
                (0..num_proj).map(|_| AggAcc::default()).collect(),
            );
            group_keys_typed.insert(Vec::new(), Vec::new());
        }

        let columns: Vec<String> = plan
            .projections
            .iter()
            .map(|p| match p {
                ProjectionItem::Wildcard => "*".to_string(),
                ProjectionItem::Column { name, alias } => {
                    alias.clone().unwrap_or_else(|| name.clone())
                }
                ProjectionItem::Aggregate { func, col, alias } => {
                    if let Some(a) = alias {
                        a.clone()
                    } else {
                        match func {
                            AggFunc::CountStar => "count(*)".to_string(),
                            AggFunc::Count => format!("count({})", col.as_deref().unwrap_or("*")),
                            AggFunc::Sum => format!("sum({})", col.as_deref().unwrap_or("")),
                            AggFunc::Min => format!("min({})", col.as_deref().unwrap_or("")),
                            AggFunc::Max => format!("max({})", col.as_deref().unwrap_or("")),
                            AggFunc::Avg => format!("avg({})", col.as_deref().unwrap_or("")),
                        }
                    }
                }
            })
            .collect();

        let mut out_rows = Vec::with_capacity(groups.len());
        for (g_key, accs) in groups {
            let g_vals = group_keys_typed.get(&g_key);
            let mut row = Vec::with_capacity(num_proj);
            for (pi, proj) in plan.projections.iter().enumerate() {
                match proj {
                    ProjectionItem::Column { name, .. } => {
                        let val = plan
                            .group_by
                            .iter()
                            .position(|g| g.eq_ignore_ascii_case(name))
                            .and_then(|gi| g_vals.and_then(|v| v.get(gi).cloned()))
                            .unwrap_or(ScalarValue::Null);
                        row.push(val);
                    }
                    ProjectionItem::Aggregate { func, .. } => {
                        let acc = &accs[pi];
                        let val = match func {
                            AggFunc::CountStar | AggFunc::Count => ScalarValue::Int(acc.count),
                            AggFunc::Sum => ScalarValue::Float(acc.sum),
                            AggFunc::Avg => {
                                if acc.count > 0 {
                                    ScalarValue::Float(acc.sum / acc.count as f64)
                                } else {
                                    ScalarValue::Null
                                }
                            }
                            AggFunc::Min => acc.min.clone().unwrap_or(ScalarValue::Null),
                            AggFunc::Max => acc.max.clone().unwrap_or(ScalarValue::Null),
                        };
                        row.push(val);
                    }
                    ProjectionItem::Wildcard => row.push(ScalarValue::Null),
                }
            }
            out_rows.push(row);
        }

        if let Some((ref ob_col, asc)) = plan.order_by
            && let Some(idx) = columns.iter().position(|c| c.eq_ignore_ascii_case(ob_col))
        {
            out_rows.sort_by(|a, b| {
                let ord = a[idx]
                    .cmp_value(&b[idx])
                    .unwrap_or(std::cmp::Ordering::Equal);
                if asc { ord } else { ord.reverse() }
            });
        }
        if let Some(lim) = plan.limit {
            out_rows.truncate(lim);
        }

        Ok(QueryResult {
            columns,
            rows: out_rows,
            snapshot_id,
            from_l1_cache: false,
            files_total,
            files_pruned,
            files_scanned,
        })
    }

    #[cfg(feature = "lakehouse-sql")]
    fn run_datafusion_query(
        &self,
        primary_table: &str,
        sql: &str,
        opts: &QueryOptions,
    ) -> Result<QueryResult, String> {
        // Refresh primary table if requested, and collect all attached tables so
        // cross-table JOINs work seamlessly with multi-table snapshot cache keys.
        let primary_snap = self.get_snapshot_for_query(primary_table, opts.consistency)?;
        let mut all_snaps: Vec<(String, TableSnapshot)> = {
            let tables = self.tables.read();
            tables
                .values()
                .map(|t| (t.name.clone(), t.snapshot.clone()))
                .collect()
        };
        all_snaps.sort_by(|a, b| a.0.cmp(&b.0));

        // Combined snapshot fingerprint across all attached tables so any joined table
        // commit invalidates L1 automatically.
        let mut fp_buf = String::new();
        for (n, s) in &all_snaps {
            fp_buf.push_str(n);
            fp_buf.push('=');
            fp_buf.push_str(&s.snapshot_id.to_string());
            fp_buf.push(';');
        }
        let multi_snap_id = xxh3_64(fp_buf.as_bytes());
        let normalized_sql: String = sql.split_whitespace().collect::<Vec<_>>().join(" ");
        let qhash = xxh3_64(normalized_sql.as_bytes());

        let l1_key = L1Key {
            table: format!("__df__:{}", primary_table),
            snapshot_id: multi_snap_id,
            query_hash: qhash,
        };
        if opts.cache_mode == CacheMode::Auto
            && let Some(hit) = self.get_l1(&l1_key)
        {
            return Ok(hit);
        }

        let mut inputs = Vec::with_capacity(all_snaps.len());
        let mut total_files = 0usize;
        for (name, snap) in &all_snaps {
            total_files += snap.files.len();
            let has_http = snap.files.iter().any(|f| f.path.starts_with("http://"));
            if has_http {
                let mut mem_files = Vec::with_capacity(snap.files.len());
                for f in &snap.files {
                    mem_files.push(self.get_or_load_parquet_bytes(&f.path)?);
                }
                inputs.push(crate::lakehouse_sql::TableInput {
                    name: name.clone(),
                    file_paths: Vec::new(),
                    in_memory_files: mem_files,
                });
            } else {
                let paths = snap.files.iter().map(|f| f.path.clone()).collect();
                inputs.push(crate::lakehouse_sql::TableInput {
                    name: name.clone(),
                    file_paths: paths,
                    in_memory_files: Vec::new(),
                });
            }
        }

        let res = crate::lakehouse_sql::execute_datafusion_sql(
            sql,
            primary_snap.snapshot_id,
            &inputs,
            total_files,
            0,
        )?;
        self.metrics
            .files_scanned
            .fetch_add(res.files_scanned as u64, Ordering::Relaxed);
        if opts.cache_mode == CacheMode::Auto {
            self.put_l1(
                l1_key,
                res.clone(),
                opts.cache_ttl_secs,
                opts.max_result_cache_bytes,
            );
        }
        Ok(res)
    }

    fn run_query(
        &self,
        table_name: &str,
        sql: &str,
        opts: &QueryOptions,
    ) -> Result<QueryResult, String> {
        self.metrics
            .queries_executed
            .fetch_add(1, Ordering::Relaxed);

        if opts.engine == QueryEngine::DataFusion {
            #[cfg(feature = "lakehouse-sql")]
            {
                return self.run_datafusion_query(table_name, sql, opts);
            }
            #[cfg(not(feature = "lakehouse-sql"))]
            {
                return Err(
                    "ENGINE datafusion requires building Rudis with `--features lakehouse-sql`"
                        .to_string(),
                );
            }
        }

        let native_res = (|| -> Result<QueryResult, String> {
            let plan = parse_simple_sql(sql)?;
            let snap = self.get_snapshot_for_query(table_name, opts.consistency)?;
            let qhash = plan.canonical_hash();
            let l1_key = L1Key {
                table: table_name.to_string(),
                snapshot_id: snap.snapshot_id,
                query_hash: qhash,
            };

            if opts.cache_mode == CacheMode::Auto
                && let Some(hit) = self.get_l1(&l1_key)
            {
                return Ok(hit);
            }

            let res = self.execute_query_on_files(&plan, snap.snapshot_id, &snap.files)?;
            if opts.cache_mode == CacheMode::Auto {
                self.put_l1(
                    l1_key,
                    res.clone(),
                    opts.cache_ttl_secs,
                    opts.max_result_cache_bytes,
                );
            }
            Ok(res)
        })();

        #[cfg(feature = "lakehouse-sql")]
        if native_res.is_err() && opts.engine == QueryEngine::Auto {
            return self.run_datafusion_query(table_name, sql, opts);
        }

        native_res
    }

    fn explain(&self, table_name: &str, sql: &str) -> Result<serde_json::Value, String> {
        let plan = parse_simple_sql(sql)?;
        let snap = self.get_snapshot_for_query(table_name, ConsistencyMode::Cached)?;
        let qhash = plan.canonical_hash();
        let l1_key = L1Key {
            table: table_name.to_string(),
            snapshot_id: snap.snapshot_id,
            query_hash: qhash,
        };
        let l1_cached = {
            let cache = self.l1_cache.lock();
            cache
                .get(&l1_key)
                .is_some_and(|e| e.expires_at > Instant::now())
        };
        let total_files = snap.files.len();
        let pruned_files = if let Some(ref pred) = plan.filter {
            snap.files
                .iter()
                .filter(|f| !file_may_match_predicate(f, pred))
                .count()
        } else {
            0
        };
        let projected_columns = plan.needed_columns().unwrap_or_else(|| snap.schema.clone());
        Ok(serde_json::json!({
            "table": table_name,
            "snapshot_id": snap.snapshot_id,
            "canonical_hash": format!("{:016x}", qhash),
            "l1_cache_hit": l1_cached,
            "files_total": total_files,
            "files_pruned_by_stats": pruned_files,
            "files_to_scan": total_files.saturating_sub(pruned_files),
            "projected_columns": projected_columns,
            "has_aggregates": plan.has_aggregates(),
            "limit": plan.limit,
        }))
    }
}

fn resolve_non_agg_columns(plan: &SimplePlan, schema: &[String]) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for p in &plan.projections {
        match p {
            ProjectionItem::Wildcard => {
                for c in schema {
                    out.push((c.clone(), c.clone()));
                }
            }
            ProjectionItem::Column { name, alias } => {
                let real = schema
                    .iter()
                    .find(|s| s.eq_ignore_ascii_case(name))
                    .cloned()
                    .unwrap_or_else(|| name.clone());
                out.push((real, alias.clone().unwrap_or_else(|| name.clone())));
            }
            ProjectionItem::Aggregate { .. } => {}
        }
    }
    out
}

fn get_cell_ci(
    columns: &BTreeMap<String, ColumnData>,
    col_name: &str,
    row_idx: usize,
) -> ScalarValue {
    let col = columns.get(col_name).or_else(|| {
        columns
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(col_name))
            .map(|(_, v)| v)
    });
    match col {
        Some(ColumnData::Int64(v)) => v
            .get(row_idx)
            .copied()
            .map(ScalarValue::Int)
            .unwrap_or(ScalarValue::Null),
        Some(ColumnData::Double(v)) => v
            .get(row_idx)
            .copied()
            .map(ScalarValue::Float)
            .unwrap_or(ScalarValue::Null),
        Some(ColumnData::Utf8(v)) => v
            .get(row_idx)
            .cloned()
            .map(ScalarValue::Str)
            .unwrap_or(ScalarValue::Null),
        None => ScalarValue::Null,
    }
}

// ============================================================================
// Pipelined Loopback RESP Writer for `LH.MATERIALIZE`
// ============================================================================

fn write_resp_cmd(buf: &mut Vec<u8>, args: &[String]) {
    buf.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for a in args {
        buf.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        buf.extend_from_slice(a.as_bytes());
        buf.extend_from_slice(b"\r\n");
    }
}

fn read_one_resp_reply(reader: &mut BufReader<TcpStream>) -> Result<(), String> {
    let mut line = String::new();
    let n = reader
        .read_line(&mut line)
        .map_err(|e| format!("loopback RESP read failed: {}", e))?;
    if n == 0 {
        return Err("loopback RESP connection closed".to_string());
    }
    if line.starts_with('-') {
        return Err(format!("loopback RESP error: {}", line.trim()));
    }
    if let Some(rest) = line.strip_prefix('$') {
        let len: isize = rest.trim().parse().unwrap_or(-1);
        if len >= 0 {
            let mut discard = vec![0u8; (len as usize) + 2];
            reader
                .read_exact(&mut discard)
                .map_err(|e| format!("loopback RESP bulk read failed: {}", e))?;
        }
    }
    Ok(())
}

fn pipeline_materialize_hashes(
    port: u16,
    prefix: &str,
    pk_col: &str,
    columns: &[String],
    rows: &[Vec<ScalarValue>],
) -> Result<usize, String> {
    let pk_idx = columns
        .iter()
        .position(|c| c.eq_ignore_ascii_case(pk_col))
        .ok_or_else(|| format!("PK column '{}' not present in query output", pk_col))?;
    if rows.is_empty() {
        return Ok(0);
    }
    let stream = TcpStream::connect(("127.0.0.1", port)).map_err(|e| {
        format!(
            "LH.MATERIALIZE loopback connect to 127.0.0.1:{} failed: {}",
            port, e
        )
    })?;
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
    let mut writer = stream
        .try_clone()
        .map_err(|e| format!("loopback clone failed: {}", e))?;
    let mut reader = BufReader::new(stream);

    const BATCH_SIZE: usize = 256;
    let mut written = 0usize;
    let mut batch_buf = Vec::with_capacity(16 * 1024);

    for chunk in rows.chunks(BATCH_SIZE) {
        batch_buf.clear();
        let mut in_batch = 0usize;
        for row in chunk {
            let pk_val = row[pk_idx].to_display_string();
            if pk_val.is_empty() {
                continue;
            }
            let mut cmd = Vec::with_capacity(2 + columns.len() * 2);
            cmd.push("HSET".to_string());
            cmd.push(format!("{}{}", prefix, pk_val));
            for (ci, col_name) in columns.iter().enumerate() {
                cmd.push(col_name.clone());
                cmd.push(row[ci].to_display_string());
            }
            write_resp_cmd(&mut batch_buf, &cmd);
            in_batch += 1;
        }
        if in_batch > 0 {
            writer
                .write_all(&batch_buf)
                .map_err(|e| format!("LH.MATERIALIZE write failed: {}", e))?;
            writer
                .flush()
                .map_err(|e| format!("LH.MATERIALIZE flush failed: {}", e))?;
            for _ in 0..in_batch {
                read_one_resp_reply(&mut reader)?;
            }
            written += in_batch;
        }
    }
    Ok(written)
}

// ============================================================================
// Global Per-Port Registry & RESP Command Dispatcher (`LH.*`)
// ============================================================================

fn registry() -> &'static RwLock<HashMap<u16, Arc<LakehouseState>>> {
    static REG: OnceLock<RwLock<HashMap<u16, Arc<LakehouseState>>>> = OnceLock::new();
    REG.get_or_init(|| RwLock::new(HashMap::new()))
}

fn state_for_port(port: u16) -> Arc<LakehouseState> {
    if let Some(s) = registry().read().get(&port) {
        return Arc::clone(s);
    }
    let mut w = registry().write();
    Arc::clone(
        w.entry(port)
            .or_insert_with(|| Arc::new(LakehouseState::new())),
    )
}

fn write_simple(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(format!("+{}\r\n", s).as_bytes());
}

fn write_err(out: &mut Vec<u8>, msg: &str) {
    out.extend_from_slice(format!("-ERR {}\r\n", msg.replace(['\r', '\n'], " ")).as_bytes());
}

fn write_int(out: &mut Vec<u8>, n: i64) {
    out.extend_from_slice(format!(":{}\r\n", n).as_bytes());
}

fn write_bulk(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(format!("${}\r\n", s.len()).as_bytes());
    out.extend_from_slice(s.as_bytes());
    out.extend_from_slice(b"\r\n");
}

fn write_array_header(out: &mut Vec<u8>, len: usize) {
    out.extend_from_slice(format!("*{}\r\n", len).as_bytes());
}

fn arg_str(args: &[Bytes], idx: usize) -> Result<&str, String> {
    let b = args
        .get(idx)
        .ok_or_else(|| format!("missing argument at position {}", idx))?;
    std::str::from_utf8(b).map_err(|_| "non-UTF8 argument".to_string())
}

/// Returns a JSON summary of Lakehouse tables & 3-tier cache hit rates for Ops MCP.
pub fn stats_json_for_port(port: u16) -> serde_json::Value {
    let state = state_for_port(port);
    let tables: Vec<serde_json::Value> = {
        let map = state.tables.read();
        map.values()
            .map(|t| {
                serde_json::json!({
                    "name": t.name,
                    "format": t.format.as_str(),
                    "uri": t.uri,
                    "snapshot_id": t.snapshot.snapshot_id,
                    "active_files": t.snapshot.files.len(),
                    "refresh_ms": t.refresh_ms,
                    "last_materialized_snapshot": t.last_materialized_snapshot,
                })
            })
            .collect()
    };
    let l1_hits = state.metrics.l1_hits.load(Ordering::Relaxed);
    let l1_misses = state.metrics.l1_misses.load(Ordering::Relaxed);
    let l1_total = l1_hits + l1_misses;
    let l1_hit_rate = if l1_total > 0 {
        (l1_hits as f64) / (l1_total as f64)
    } else {
        0.0
    };
    serde_json::json!({
        "datafusion_enabled": cfg!(feature = "lakehouse-sql"),
        "attached_tables": tables.len(),
        "tables": tables,
        "queries_executed": state.metrics.queries_executed.load(Ordering::Relaxed),
        "l1_hits": l1_hits,
        "l1_misses": l1_misses,
        "l1_hit_rate": l1_hit_rate,
        "l1_cache_bytes": state.l1_bytes.load(Ordering::Relaxed),
        "l2_footer_hits": state.metrics.l2_footer_hits.load(Ordering::Relaxed),
        "l2_footer_misses": state.metrics.l2_footer_misses.load(Ordering::Relaxed),
        "l3_file_hits": state.metrics.l3_file_hits.load(Ordering::Relaxed),
        "l3_file_misses": state.metrics.l3_file_misses.load(Ordering::Relaxed),
        "l3_cache_bytes": state.l3_bytes.load(Ordering::Relaxed),
        "files_pruned_by_stats": state.metrics.files_pruned_by_stats.load(Ordering::Relaxed),
        "files_scanned": state.metrics.files_scanned.load(Ordering::Relaxed),
        "materialize_rows_written": state.metrics.materialize_rows_written.load(Ordering::Relaxed),
    })
}

/// Dispatches `LH.*` commands asynchronously, offloading blocking I/O to a worker thread
/// so Rudis's thread-per-core RESP shards are never blocked.
pub async fn run_for_port(port: u16, cmd: &str, args: &[Bytes], out: &mut Vec<u8>) {
    let state = state_for_port(port);
    let cmd_owned = cmd.to_string();
    let args_owned: Vec<Bytes> = args.to_vec();

    // Fast path: L1 hit for LH.QUERY or pure in-memory LH.LIST/LH.STATS/LH.DROP
    match cmd {
        "LH.LIST" => {
            let names: Vec<String> = {
                let mut v: Vec<String> = state.tables.read().keys().cloned().collect();
                v.sort();
                v
            };
            write_array_header(out, names.len());
            for n in names {
                write_bulk(out, &n);
            }
            return;
        }
        "LH.DROP" => {
            let Ok(name) = arg_str(args, 0) else {
                write_err(out, "usage: LH.DROP <name>");
                return;
            };
            let removed = state.tables.write().remove(name).is_some();
            if removed {
                let mut l1 = state.l1_cache.lock();
                l1.retain(|k, e| {
                    if k.table == name {
                        state.l1_bytes.fetch_sub(e.bytes as u64, Ordering::Relaxed);
                        false
                    } else {
                        true
                    }
                });
            }
            write_int(out, if removed { 1 } else { 0 });
            return;
        }
        "LH.STATS" => {
            let json = stats_json_for_port(port);
            write_bulk(out, &json.to_string());
            return;
        }
        "LH.QUERY" if args.len() >= 2 => {
            if let (Ok(name), Ok(sql), Ok(opts)) = (
                arg_str(args, 0),
                arg_str(args, 1),
                parse_query_options(&args[2..]),
            ) && opts.cache_mode == CacheMode::Auto
                && opts.consistency == ConsistencyMode::Cached
                && opts.engine != QueryEngine::DataFusion
                && let Ok(plan) = parse_simple_sql(sql)
            {
                let snap_id_opt = {
                    let tables = state.tables.read();
                    tables.get(name).and_then(|t| {
                        if t.snapshot.refreshed_at.elapsed() < Duration::from_millis(t.refresh_ms) {
                            Some(t.snapshot.snapshot_id)
                        } else {
                            None
                        }
                    })
                };
                if let Some(sid) = snap_id_opt {
                    let l1_key = L1Key {
                        table: name.to_string(),
                        snapshot_id: sid,
                        query_hash: plan.canonical_hash(),
                    };
                    if let Some(hit) = state.peek_l1_hit(&l1_key) {
                        state
                            .metrics
                            .queries_executed
                            .fetch_add(1, Ordering::Relaxed);
                        write_query_result_resp(out, &hit);
                        return;
                    }
                }
            }
        }
        _ => {}
    }

    // Offload disk/HTTP/Parquet/loopback work to an isolated OS thread via flume channel.
    let (tx, rx) = flume::bounded::<Vec<u8>>(1);
    std::thread::spawn(move || {
        let mut resp = Vec::new();
        match cmd_owned.as_str() {
            "LH.ATTACH" => exec_attach(&state, &args_owned, &mut resp),
            "LH.REFRESH" => exec_refresh(&state, &args_owned, &mut resp),
            "LH.QUERY" => exec_query(&state, &args_owned, &mut resp),
            "LH.EXPLAIN" => exec_explain(&state, &args_owned, &mut resp),
            "LH.MATERIALIZE" => exec_materialize(port, &state, &args_owned, &mut resp),
            _ => write_err(
                &mut resp,
                &format!("unknown lakehouse command '{}'", cmd_owned),
            ),
        }
        let _ = tx.send(resp);
    });

    match rx.recv_async().await {
        Ok(resp) => out.extend_from_slice(&resp),
        Err(_) => write_err(out, "lakehouse worker thread terminated unexpectedly"),
    }
}

fn exec_attach(state: &LakehouseState, args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() < 5 {
        write_err(
            out,
            "usage: LH.ATTACH <name> FORMAT <delta|iceberg> URI <uri> [REFRESH_MS <ms>]",
        );
        return;
    }
    let Ok(name) = arg_str(args, 0) else {
        write_err(out, "invalid table name");
        return;
    };
    let mut format: Option<TableFormat> = None;
    let mut uri: Option<String> = None;
    let mut refresh_ms = DEFAULT_REFRESH_MS;
    let mut i = 1usize;
    while i < args.len() {
        let Ok(kw) = arg_str(args, i) else {
            write_err(out, "invalid option in LH.ATTACH");
            return;
        };
        let Some(val) = args.get(i + 1).and_then(|b| std::str::from_utf8(b).ok()) else {
            write_err(out, &format!("missing value for LH.ATTACH option '{}'", kw));
            return;
        };
        match kw.to_ascii_uppercase().as_str() {
            "FORMAT" => match val.to_ascii_lowercase().as_str() {
                "delta" => format = Some(TableFormat::Delta),
                "iceberg" => format = Some(TableFormat::Iceberg),
                _ => {
                    write_err(
                        out,
                        &format!("unsupported FORMAT '{}' (use delta or iceberg)", val),
                    );
                    return;
                }
            },
            "URI" => uri = Some(val.to_string()),
            "REFRESH_MS" => match val.parse::<u64>() {
                Ok(ms) => refresh_ms = ms,
                Err(_) => {
                    write_err(out, "invalid REFRESH_MS integer");
                    return;
                }
            },
            _ => {
                write_err(out, &format!("unknown LH.ATTACH option '{}'", kw));
                return;
            }
        }
        i += 2;
    }

    let (Some(fmt), Some(u)) = (format, uri) else {
        write_err(out, "LH.ATTACH requires FORMAT and URI");
        return;
    };
    match resolve_snapshot(fmt, &u) {
        Ok(snapshot) => {
            let sid = snapshot.snapshot_id;
            let nfiles = snapshot.files.len();
            state.tables.write().insert(
                name.to_string(),
                AttachedTable {
                    name: name.to_string(),
                    format: fmt,
                    uri: u,
                    refresh_ms,
                    snapshot,
                    last_materialized_snapshot: None,
                    last_materialized_files: HashSet::new(),
                },
            );
            write_simple(out, &format!("OK snapshot={} files={}", sid, nfiles));
        }
        Err(e) => write_err(out, &e),
    }
}

fn exec_refresh(state: &LakehouseState, args: &[Bytes], out: &mut Vec<u8>) {
    let Ok(name) = arg_str(args, 0) else {
        write_err(out, "usage: LH.REFRESH <name>");
        return;
    };
    match state.get_snapshot_for_query(name, ConsistencyMode::Latest) {
        Ok(snap) => write_simple(
            out,
            &format!(
                "OK snapshot={} files={}",
                snap.snapshot_id,
                snap.files.len()
            ),
        ),
        Err(e) => write_err(out, &e),
    }
}

fn parse_query_options(args: &[Bytes]) -> Result<QueryOptions, String> {
    let mut opts = QueryOptions::default();
    let mut i = 0usize;
    while i < args.len() {
        let kw = arg_str(args, i).map_err(|_| "invalid option in LH.QUERY".to_string())?;
        let Some(val) = args.get(i + 1).and_then(|b| std::str::from_utf8(b).ok()) else {
            return Err(format!("missing value for LH.QUERY option '{}'", kw));
        };
        match kw.to_ascii_uppercase().as_str() {
            "CACHE" => match val.to_ascii_lowercase().as_str() {
                "auto" => opts.cache_mode = CacheMode::Auto,
                "plan_only" => opts.cache_mode = CacheMode::PlanOnly,
                "bypass" => opts.cache_mode = CacheMode::Bypass,
                _ => return Err("CACHE must be auto, plan_only, or bypass".to_string()),
            },
            "CACHE_TTL" => {
                opts.cache_ttl_secs = val
                    .parse::<u64>()
                    .map_err(|_| "invalid CACHE_TTL integer".to_string())?;
            }
            "MAX_CACHE_BYTES" => {
                opts.max_result_cache_bytes = val
                    .parse::<usize>()
                    .map_err(|_| "invalid MAX_CACHE_BYTES integer".to_string())?;
            }
            "CONSISTENCY" => match val.to_ascii_lowercase().as_str() {
                "cached" => opts.consistency = ConsistencyMode::Cached,
                "latest" => opts.consistency = ConsistencyMode::Latest,
                _ => return Err("CONSISTENCY must be cached or latest".to_string()),
            },
            "ENGINE" => match val.to_ascii_lowercase().as_str() {
                "auto" => opts.engine = QueryEngine::Auto,
                "native" => opts.engine = QueryEngine::Native,
                "datafusion" => opts.engine = QueryEngine::DataFusion,
                _ => return Err("ENGINE must be auto, native, or datafusion".to_string()),
            },
            _ => return Err(format!("unknown LH.QUERY option '{}'", kw)),
        }
        i += 2;
    }
    Ok(opts)
}

fn write_query_result_resp(out: &mut Vec<u8>, res: &QueryResult) {
    // Format: [columns_array, rows_array, meta_kv_array]
    write_array_header(out, 3);
    write_array_header(out, res.columns.len());
    for c in &res.columns {
        write_bulk(out, c);
    }
    write_array_header(out, res.rows.len());
    for row in &res.rows {
        write_array_header(out, row.len());
        for cell in row {
            write_bulk(out, &cell.to_display_string());
        }
    }
    write_array_header(out, 10);
    write_bulk(out, "snapshot_id");
    write_bulk(out, &res.snapshot_id.to_string());
    write_bulk(out, "cache");
    write_bulk(out, if res.from_l1_cache { "L1_HIT" } else { "MISS" });
    write_bulk(out, "files_total");
    write_bulk(out, &res.files_total.to_string());
    write_bulk(out, "files_pruned");
    write_bulk(out, &res.files_pruned.to_string());
    write_bulk(out, "files_scanned");
    write_bulk(out, &res.files_scanned.to_string());
}

fn exec_query(state: &LakehouseState, args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() < 2 {
        write_err(
            out,
            "usage: LH.QUERY <name> <sql> [CACHE auto|plan_only|bypass] [CACHE_TTL <secs>] [MAX_CACHE_BYTES <bytes>] [CONSISTENCY cached|latest]",
        );
        return;
    }
    let (Ok(name), Ok(sql)) = (arg_str(args, 0), arg_str(args, 1)) else {
        write_err(out, "invalid LH.QUERY arguments");
        return;
    };
    let opts = match parse_query_options(&args[2..]) {
        Ok(o) => o,
        Err(e) => {
            write_err(out, &e);
            return;
        }
    };

    match state.run_query(name, sql, &opts) {
        Ok(res) => write_query_result_resp(out, &res),
        Err(e) => write_err(out, &e),
    }
}

fn exec_explain(state: &LakehouseState, args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() < 2 {
        write_err(out, "usage: LH.EXPLAIN <name> <sql>");
        return;
    }
    let (Ok(name), Ok(sql)) = (arg_str(args, 0), arg_str(args, 1)) else {
        write_err(out, "invalid LH.EXPLAIN arguments");
        return;
    };
    match state.explain(name, sql) {
        Ok(val) => write_bulk(out, &val.to_string()),
        Err(e) => write_err(out, &e),
    }
}

fn exec_materialize(port: u16, state: &LakehouseState, args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() < 6 {
        write_err(
            out,
            "usage: LH.MATERIALIZE <name> <sql> PREFIX <prefix> PK <pk_col>",
        );
        return;
    }
    let (Ok(name), Ok(sql)) = (arg_str(args, 0), arg_str(args, 1)) else {
        write_err(out, "invalid LH.MATERIALIZE arguments");
        return;
    };
    let mut prefix: Option<String> = None;
    let mut pk_col: Option<String> = None;
    let mut i = 2usize;
    while i < args.len() {
        let Ok(kw) = arg_str(args, i) else {
            write_err(out, "invalid option in LH.MATERIALIZE");
            return;
        };
        let Some(val) = args.get(i + 1).and_then(|b| std::str::from_utf8(b).ok()) else {
            write_err(out, &format!("missing value for '{}'", kw));
            return;
        };
        match kw.to_ascii_uppercase().as_str() {
            "PREFIX" => prefix = Some(val.to_string()),
            "PK" => pk_col = Some(val.to_string()),
            _ => {
                write_err(out, &format!("unknown LH.MATERIALIZE option '{}'", kw));
                return;
            }
        }
        i += 2;
    }
    let (Some(pref), Some(pk)) = (prefix, pk_col) else {
        write_err(out, "LH.MATERIALIZE requires PREFIX and PK");
        return;
    };

    let plan = match parse_simple_sql(sql) {
        Ok(p) => p,
        Err(e) => {
            write_err(out, &e);
            return;
        }
    };
    let snap = match state.get_snapshot_for_query(name, ConsistencyMode::Latest) {
        Ok(s) => s,
        Err(e) => {
            write_err(out, &e);
            return;
        }
    };

    // Incremental snapshot optimization: if snapshot hasn't changed, 0 rows written;
    // if snapshot advanced on a non-aggregated query, scan only newly added Parquet files!
    let (already_synced, files_to_scan): (bool, Vec<DataFileMeta>) = {
        let tables = state.tables.read();
        if let Some(t) = tables.get(name) {
            if t.last_materialized_snapshot == Some(snap.snapshot_id) {
                (true, Vec::new())
            } else if !plan.has_aggregates()
                && !t.last_materialized_files.is_empty()
                && t.last_materialized_files
                    .iter()
                    .all(|old| snap.files.iter().any(|f| f.path == *old))
            {
                let delta_files = snap
                    .files
                    .iter()
                    .filter(|f| !t.last_materialized_files.contains(&f.path))
                    .cloned()
                    .collect();
                (false, delta_files)
            } else {
                (false, snap.files.clone())
            }
        } else {
            (false, snap.files.clone())
        }
    };

    if already_synced {
        write_int(out, 0);
        return;
    }

    let res = match state.execute_query_on_files(&plan, snap.snapshot_id, &files_to_scan) {
        Ok(r) => r,
        Err(e) => {
            write_err(out, &e);
            return;
        }
    };

    match pipeline_materialize_hashes(port, &pref, &pk, &res.columns, &res.rows) {
        Ok(written) => {
            state
                .metrics
                .materialize_rows_written
                .fetch_add(written as u64, Ordering::Relaxed);
            if let Some(t) = state.tables.write().get_mut(name) {
                t.last_materialized_snapshot = Some(snap.snapshot_id);
                t.last_materialized_files = snap.files.iter().map(|f| f.path.clone()).collect();
            }
            write_int(out, written as i64);
        }
        Err(e) => write_err(out, &e),
    }
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_export::{CompressionCodec, ParquetColumn, write_parquet_with_codec};

    fn make_temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "rudis_lh_test_{}_{}",
            tag,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write_orders_parquet(path: &Path, ids: Vec<i64>, users: Vec<String>, amounts: Vec<f64>) {
        let cols = vec![
            ParquetColumn {
                name: "order_id".to_string(),
                data: ColumnData::Int64(ids),
            },
            ParquetColumn {
                name: "user_name".to_string(),
                data: ColumnData::Utf8(users),
            },
            ParquetColumn {
                name: "amount".to_string(),
                data: ColumnData::Double(amounts),
            },
        ];
        let bytes = write_parquet_with_codec(&cols, CompressionCodec::Gzip);
        std::fs::write(path, bytes).unwrap();
    }

    #[test]
    fn test_sql_parser_and_canonical_hash() {
        let p1 = parse_simple_sql(
            "SELECT user_name, SUM(amount) AS total FROM orders WHERE order_id >= 10 AND user_name IN ('alice', 'bob') GROUP BY user_name ORDER BY total DESC LIMIT 5",
        )
        .unwrap();
        let p2 = parse_simple_sql(
            "select   user_name , sum(amount) as total from orders where order_id >= 10 and user_name in ('alice','bob') group by user_name order by total desc limit 5;",
        )
        .unwrap();
        assert_eq!(p1.canonical_hash(), p2.canonical_hash());
        assert!(p1.has_aggregates());
        assert_eq!(p1.limit, Some(5));
        assert!(parse_simple_sql("SELECT * FROM a JOIN b ON a.id = b.id").is_err());
    }

    #[test]
    fn test_delta_lake_pruning_projection_and_three_tier_cache() {
        let dir = make_temp_dir("delta");
        let log_dir = dir.join("_delta_log");
        std::fs::create_dir_all(&log_dir).unwrap();

        write_orders_parquet(
            &dir.join("part-0000.parquet"),
            vec![1, 2, 3],
            vec!["alice".into(), "bob".into(), "alice".into()],
            vec![10.5, 25.0, 40.0],
        );
        write_orders_parquet(
            &dir.join("part-0001.parquet"),
            vec![100, 101, 102],
            vec!["carol".into(), "dave".into(), "carol".into()],
            vec![500.0, 200.0, 300.0],
        );

        let commit0 = format!(
            "{}\n{}\n{}\n",
            r#"{"metaData":{"schemaString":"{\"fields\":[{\"name\":\"order_id\"},{\"name\":\"user_name\"},{\"name\":\"amount\"}]}"}}"#,
            r#"{"add":{"path":"part-0000.parquet","size":512,"stats":"{\"numRecords\":3,\"minValues\":{\"order_id\":1,\"amount\":10.5},\"maxValues\":{\"order_id\":3,\"amount\":40.0}}"}}"#,
            r#"{"add":{"path":"part-0001.parquet","size":512,"stats":"{\"numRecords\":3,\"minValues\":{\"order_id\":100,\"amount\":200.0},\"maxValues\":{\"order_id\":102,\"amount\":500.0}}"}}"#
        );
        std::fs::write(log_dir.join("00000000000000000000.json"), commit0).unwrap();

        let state = LakehouseState::new();
        let snap = resolve_delta_snapshot(dir.to_str().unwrap()).unwrap();
        assert_eq!(snap.snapshot_id, 0);
        assert_eq!(snap.files.len(), 2);
        state.tables.write().insert(
            "orders".to_string(),
            AttachedTable {
                name: "orders".to_string(),
                format: TableFormat::Delta,
                uri: dir.to_string_lossy().to_string(),
                refresh_ms: 60_000,
                snapshot: snap,
                last_materialized_snapshot: None,
                last_materialized_files: HashSet::new(),
            },
        );

        let opts = QueryOptions::default();
        // Cold query: should prune part-0000 via min/max stats and scan only part-0001!
        let r1 = state
            .run_query(
                "orders",
                "SELECT order_id, user_name FROM orders WHERE order_id >= 100 ORDER BY order_id ASC",
                &opts,
            )
            .unwrap();
        assert!(!r1.from_l1_cache);
        assert_eq!(r1.files_total, 2);
        assert_eq!(r1.files_pruned, 1);
        assert_eq!(r1.files_scanned, 1);
        assert_eq!(r1.rows.len(), 3);
        assert_eq!(r1.rows[0][0], ScalarValue::Int(100));

        // Repeat query: L1 cache hit!
        let r2 = state
            .run_query(
                "orders",
                "select order_id, user_name from orders where order_id >= 100 order by order_id asc",
                &opts,
            )
            .unwrap();
        assert!(r2.from_l1_cache);
        assert_eq!(r2.rows, r1.rows);

        // New commit v1: adds part-0002; L1 auto-invalidates on new snapshot, L2/L3 stay warm for part-0001!
        write_orders_parquet(
            &dir.join("part-0002.parquet"),
            vec![200],
            vec!["eve".into()],
            vec![999.0],
        );
        let commit1 = r#"{"add":{"path":"part-0002.parquet","size":256,"stats":"{\"numRecords\":1,\"minValues\":{\"order_id\":200,\"amount\":999.0},\"maxValues\":{\"order_id\":200,\"amount\":999.0}}"}}"#;
        std::fs::write(log_dir.join("00000000000000000001.json"), commit1).unwrap();

        let latest_opts = QueryOptions {
            consistency: ConsistencyMode::Latest,
            ..Default::default()
        };
        let r3 = state
            .run_query(
                "orders",
                "SELECT user_name, SUM(amount) AS total FROM orders WHERE order_id >= 100 GROUP BY user_name ORDER BY total DESC",
                &latest_opts,
            )
            .unwrap();
        assert_eq!(r3.snapshot_id, 1);
        assert!(!r3.from_l1_cache);
        assert_eq!(r3.files_pruned, 1); // part-0000 still pruned
        assert_eq!(r3.files_scanned, 2); // part-0001 (L3 hit!) + part-0002
        assert!(state.metrics.l3_file_hits.load(Ordering::Relaxed) >= 1);
        assert!(state.metrics.l2_footer_hits.load(Ordering::Relaxed) >= 1);
        assert_eq!(r3.rows[0][0], ScalarValue::Str("eve".to_string()));
        assert_eq!(r3.rows[0][1], ScalarValue::Float(999.0));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_iceberg_metadata_json_manifest_and_pruning() {
        let dir = make_temp_dir("iceberg");
        let meta_dir = dir.join("metadata");
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&meta_dir).unwrap();
        std::fs::create_dir_all(&data_dir).unwrap();

        write_orders_parquet(
            &data_dir.join("f1.parquet"),
            vec![10, 20],
            vec!["u1".into(), "u2".into()],
            vec![15.0, 25.0],
        );
        write_orders_parquet(
            &data_dir.join("f2.parquet"),
            vec![500, 600],
            vec!["u3".into(), "u4".into()],
            vec![550.0, 650.0],
        );

        let manifest = r#"{
            "entries": [
                {"status": 1, "data_file": {"content": 0, "file_path": "data/f1.parquet", "file_size_in_bytes": 400, "record_count": 2, "lower_bounds": {"1": 10}, "upper_bounds": {"1": 20}}},
                {"status": 1, "data_file": {"content": 0, "file_path": "data/f2.parquet", "file_size_in_bytes": 400, "record_count": 2, "lower_bounds": {"1": 500}, "upper_bounds": {"1": 600}}}
            ]
        }"#;
        std::fs::write(meta_dir.join("m1.json"), manifest).unwrap();
        std::fs::write(meta_dir.join("ml1.json"), r#"["metadata/m1.json"]"#).unwrap();
        let meta_json = format!(
            r#"{{
                "format-version": 2,
                "location": "{}",
                "current-snapshot-id": 4242,
                "schemas": [{{"schema-id": 0, "fields": [{{"id": 1, "name": "order_id"}}, {{"id": 2, "name": "user_name"}}, {{"id": 3, "name": "amount"}}]}}],
                "snapshots": [{{"snapshot-id": 4242, "manifest-list": "metadata/ml1.json"}}]
            }}"#,
            dir.to_string_lossy()
        );
        std::fs::write(meta_dir.join("v1.metadata.json"), meta_json).unwrap();
        std::fs::write(meta_dir.join("version-hint.text"), "1").unwrap();

        let snap = resolve_iceberg_snapshot(dir.to_str().unwrap()).unwrap();
        assert_eq!(snap.snapshot_id, 4242);
        assert_eq!(snap.files.len(), 2);

        let state = LakehouseState::new();
        state.tables.write().insert(
            "ice_orders".to_string(),
            AttachedTable {
                name: "ice_orders".to_string(),
                format: TableFormat::Iceberg,
                uri: dir.to_string_lossy().to_string(),
                refresh_ms: 60_000,
                snapshot: snap,
                last_materialized_snapshot: None,
                last_materialized_files: HashSet::new(),
            },
        );

        let res = state
            .run_query(
                "ice_orders",
                "SELECT COUNT(*) AS cnt, MAX(amount) AS max_amt FROM ice_orders WHERE order_id = 500",
                &QueryOptions::default(),
            )
            .unwrap();
        assert_eq!(res.snapshot_id, 4242);
        assert_eq!(res.files_pruned, 1);
        assert_eq!(res.files_scanned, 1);
        assert_eq!(res.rows[0][0], ScalarValue::Int(1));
        assert_eq!(res.rows[0][1], ScalarValue::Float(550.0));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
