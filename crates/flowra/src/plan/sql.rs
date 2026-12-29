//! Restricted SELECT frontend for logical plans. Never forward SQL to a database.
//!
//! Supported statements are deliberately small, ASCII-only and keyword
//! case-insensitive (an optional trailing semicolon is accepted):
//!
//! * Aggregate: `SELECT g, SUM(v) FROM source GROUP BY g [, TUMBLE(ts, ms)]`
//! * Interval join: `SELECT * FROM orders o JOIN shipments s ON
//!   o.order_id = s.order_id AND s.ts BETWEEN o.ts - 60000 AND o.ts + 60000
//!   [ALLOWED LATENESS ms]`
//! * Lookup join: `SELECT [cols] FROM orders o JOIN LOOKUP [UPSERT|RETRACT]
//!   regions c ON o.region = c.id [TTL ms TIME column]`. `LEFT JOIN` lowers to
//!   `onMiss: "null"`, plain/`INNER JOIN` to `onMiss: "skip"`. The lookup
//!   marker can also be written after the table: `JOIN regions c AS LOOKUP`
//!   or `JOIN regions c AS UPSERT` / `JOIN regions c AS RETRACT`.
//!
//! Lowered graphs use stable node IDs so a SQL statement and its hand-written
//! graph compile to byte-identical plans (`CompiledPlan` equality): aggregate
//! queries use `aggregate`/`output`; join queries use `join`/`output` and the
//! two table names as logical input node IDs.

use super::{MAX_RETENTION_MS, PlanError, Value, json};
use serde_json::Map;

#[derive(Clone, Debug, PartialEq)]
enum Token {
    Ident(String),
    Number(i64),
    Star,
    Dot,
    Eq,
    Comma,
    LParen,
    RParen,
    Plus,
    Minus,
    Semicolon,
}

impl Token {
    fn keyword(&self, expected: &str) -> bool {
        matches!(self, Token::Ident(text) if text.eq_ignore_ascii_case(expected))
    }

    fn describe(&self) -> String {
        match self {
            Token::Ident(text) => format!("identifier '{text}'"),
            Token::Number(number) => format!("number {number}"),
            Token::Star => "'*'".to_owned(),
            Token::Dot => "'.'".to_owned(),
            Token::Eq => "'='".to_owned(),
            Token::Comma => "','".to_owned(),
            Token::LParen => "'('".to_owned(),
            Token::RParen => "')'".to_owned(),
            Token::Plus => "'+'".to_owned(),
            Token::Minus => "'-'".to_owned(),
            Token::Semicolon => "';'".to_owned(),
        }
    }
}

const RESERVED: &[&str] = &[
    "select", "from", "where", "group", "by", "having", "order", "limit", "join", "inner", "left",
    "right", "outer", "on", "and", "or", "as", "lookup", "upsert", "retract", "ttl", "time",
    "allowed", "lateness", "tumble", "sum", "insert", "update", "delete", "union",
];

fn is_reserved(text: &str) -> bool {
    RESERVED
        .iter()
        .any(|keyword| text.eq_ignore_ascii_case(keyword))
}

pub(super) fn valid_sql_identifier(text: &str) -> bool {
    (1..=64).contains(&text.len())
        && text
            .as_bytes()
            .first()
            .is_some_and(|byte| byte.is_ascii_alphabetic() || *byte == b'_')
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn invalid() -> PlanError {
    PlanError::new(
        "unsupported_sql",
        "/sql",
        "expected one of: SELECT g, SUM(v) FROM source GROUP BY g [, TUMBLE(ts, ms)]; \
         SELECT * FROM a x JOIN b y ON x.k = y.k AND y.ts BETWEEN x.ts - N AND x.ts + N; \
         SELECT cols FROM a x JOIN LOOKUP regions c ON x.k = c.id",
    )
}

fn unsupported(message: impl Into<String>) -> PlanError {
    PlanError::new("unsupported_sql", "/sql", message)
}

fn sql_error(code: &str, message: impl Into<String>) -> PlanError {
    PlanError::new(code, "/sql", message)
}

fn tokenize(sql: &str) -> Result<Vec<Token>, PlanError> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if byte.is_ascii_whitespace() {
            index += 1;
            continue;
        }
        if byte.is_ascii_alphabetic() || byte == b'_' {
            let start = index;
            index += 1;
            while index < bytes.len()
                && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_')
            {
                index += 1;
            }
            tokens.push(Token::Ident(sql[start..index].to_owned()));
            continue;
        }
        if byte.is_ascii_digit() {
            let start = index;
            index += 1;
            while index < bytes.len() && bytes[index].is_ascii_digit() {
                index += 1;
            }
            let text = &sql[start..index];
            let number = text.parse::<i64>().map_err(|_| {
                sql_error(
                    "invalid_config",
                    format!("integer literal '{text}' is out of range"),
                )
            })?;
            tokens.push(Token::Number(number));
            continue;
        }
        let token = match byte {
            b'*' => Token::Star,
            b'.' => Token::Dot,
            b'=' => Token::Eq,
            b',' => Token::Comma,
            b'(' => Token::LParen,
            b')' => Token::RParen,
            b'+' => Token::Plus,
            b'-' => Token::Minus,
            b';' => Token::Semicolon,
            _ => {
                return Err(unsupported(format!(
                    "unexpected character '{}' at byte {index}; only the restricted SQL grammar is supported",
                    byte as char
                )));
            }
        };
        tokens.push(token);
        index += 1;
    }
    Ok(tokens)
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn new(tokens: Vec<Token>) -> Self {
        Self { tokens, pos: 0 }
    }

    fn at_end(&self) -> bool {
        self.pos >= self.tokens.len()
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn peek_nth(&self, offset: usize) -> Option<&Token> {
        self.tokens.get(self.pos + offset)
    }

    fn peek_is(&self, expected: &Token) -> bool {
        self.peek() == Some(expected)
    }

    fn peek_keyword(&self, keyword: &str) -> bool {
        self.peek().is_some_and(|token| token.keyword(keyword))
    }

    fn next(&mut self) -> Option<Token> {
        let token = self.tokens.get(self.pos).cloned();
        if token.is_some() {
            self.pos += 1;
        }
        token
    }

    fn expect_keyword(&mut self, keyword: &str) -> Result<(), PlanError> {
        match self.next() {
            Some(token) if token.keyword(keyword) => Ok(()),
            Some(token) => Err(unsupported(format!(
                "expected keyword {keyword}, found {}",
                token.describe()
            ))),
            None => Err(unsupported(format!(
                "expected keyword {keyword}, found end of statement"
            ))),
        }
    }

    fn expect_simple(&mut self, expected: Token, what: &str) -> Result<(), PlanError> {
        match self.next() {
            Some(token) if token == expected => Ok(()),
            Some(token) => Err(unsupported(format!(
                "expected {what}, found {}",
                token.describe()
            ))),
            None => Err(unsupported(format!(
                "expected {what}, found end of statement"
            ))),
        }
    }

    fn expect_ident(&mut self, what: &str) -> Result<String, PlanError> {
        match self.next() {
            Some(Token::Ident(text)) => {
                if !valid_sql_identifier(&text) {
                    return Err(sql_error(
                        "invalid_config",
                        format!(
                            "{what} '{text}' must be 1-64 ASCII letters, digits or '_' and start with a letter or '_'"
                        ),
                    ));
                }
                Ok(text)
            }
            Some(token) => Err(unsupported(format!(
                "expected {what}, found {}",
                token.describe()
            ))),
            None => Err(unsupported(format!(
                "expected {what}, found end of statement"
            ))),
        }
    }

    fn expect_number(&mut self, what: &str) -> Result<i64, PlanError> {
        match self.next() {
            Some(Token::Number(number)) => Ok(number),
            Some(token) => Err(unsupported(format!(
                "expected {what}, found {}",
                token.describe()
            ))),
            None => Err(unsupported(format!(
                "expected {what}, found end of statement"
            ))),
        }
    }

    fn finish(&self) -> Result<(), PlanError> {
        if self.at_end() {
            Ok(())
        } else {
            Err(unsupported(format!(
                "unexpected trailing token {}",
                self.peek().map(Token::describe).unwrap_or_default()
            )))
        }
    }
}

#[derive(Clone, Debug)]
enum SelectItem {
    Star,
    QualifiedStar(String),
    Column(Option<String>, String),
    Function(String, String),
}

#[derive(Clone, Debug)]
struct QualifiedRef {
    qualifier: String,
    field: String,
}

impl QualifiedRef {
    fn describe(&self) -> String {
        format!("{}.{}", self.qualifier, self.field)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Left,
    Right,
}

struct IntervalOn {
    left_key: Vec<String>,
    right_key: Vec<String>,
    left_time: String,
    right_time: String,
    bound_ms: i64,
    allowed_lateness_ms: i64,
}

struct LookupOn {
    left_key: Vec<String>,
    right_key: Vec<String>,
    ttl_ms: Option<i64>,
    time_field: Option<String>,
    lookup_profile: Option<String>,
}

type Projection = (Option<Vec<String>>, Option<Vec<String>>);

fn parse_select_list(parser: &mut Parser) -> Result<Vec<SelectItem>, PlanError> {
    let mut items = Vec::new();
    loop {
        let item = match parser.next() {
            Some(Token::Star) => SelectItem::Star,
            Some(Token::Ident(name)) => {
                if parser.peek_is(&Token::LParen) {
                    parser.next();
                    let argument = parser.expect_ident("function argument")?;
                    parser.expect_simple(Token::RParen, "')'")?;
                    SelectItem::Function(name, argument)
                } else if parser.peek_is(&Token::Dot) {
                    parser.next();
                    if parser.peek_is(&Token::Star) {
                        parser.next();
                        SelectItem::QualifiedStar(name)
                    } else {
                        let field = parser.expect_ident("column name")?;
                        SelectItem::Column(Some(name), field)
                    }
                } else {
                    SelectItem::Column(None, name)
                }
            }
            Some(token) => {
                return Err(unsupported(format!(
                    "unexpected {} in SELECT list",
                    token.describe()
                )));
            }
            None => return Err(unsupported("SELECT list is missing")),
        };
        items.push(item);
        if parser.peek_is(&Token::Comma) {
            parser.next();
            continue;
        }
        break;
    }
    Ok(items)
}

fn parse_alias(parser: &mut Parser, table: &str) -> Result<String, PlanError> {
    if parser.peek_keyword("as") {
        // `AS LOOKUP`, `AS UPSERT` and `AS RETRACT` are join markers, not
        // aliases; leave them for the join parser.
        let marker = parser.peek_nth(1).is_some_and(|token| {
            token.keyword("lookup") || token.keyword("upsert") || token.keyword("retract")
        });
        if marker {
            return Ok(table.to_owned());
        }
        parser.next();
        let alias = parser.expect_ident("table alias")?;
        if is_reserved(&alias) {
            return Err(unsupported(format!(
                "'{alias}' is a reserved keyword and cannot be a table alias"
            )));
        }
        return Ok(alias);
    }
    if let Some(Token::Ident(text)) = parser.peek()
        && !is_reserved(text)
    {
        let alias = text.clone();
        parser.next();
        return Ok(alias);
    }
    Ok(table.to_owned())
}

fn parse_ref(parser: &mut Parser) -> Result<QualifiedRef, PlanError> {
    let qualifier = parser.expect_ident("a table-qualified column reference")?;
    parser.expect_simple(Token::Dot, "'.'")?;
    let field = parser.expect_ident("a column name after '.'")?;
    Ok(QualifiedRef { qualifier, field })
}

fn side_of(
    reference: &QualifiedRef,
    left_alias: &str,
    right_alias: &str,
) -> Result<Side, PlanError> {
    if reference.qualifier == left_alias {
        Ok(Side::Left)
    } else if reference.qualifier == right_alias {
        Ok(Side::Right)
    } else {
        Err(unsupported(format!(
            "unknown table qualifier '{}' in {}; use '{left_alias}' for the left table or '{right_alias}' for the right table",
            reference.qualifier,
            reference.describe()
        )))
    }
}

fn add_equality(
    left: &QualifiedRef,
    right: &QualifiedRef,
    left_alias: &str,
    right_alias: &str,
    left_key: &mut Vec<String>,
    right_key: &mut Vec<String>,
) -> Result<(), PlanError> {
    let left_side = side_of(left, left_alias, right_alias)?;
    let right_side = side_of(right, left_alias, right_alias)?;
    if left_side == right_side {
        return Err(sql_error(
            "invalid_config",
            "join equality must compare a column from the left table with a column from the right table",
        ));
    }
    let (left_field, right_field) = if left_side == Side::Left {
        (left.field.clone(), right.field.clone())
    } else {
        (right.field.clone(), left.field.clone())
    };
    if left_key.contains(&left_field) {
        return Err(sql_error(
            "invalid_config",
            format!("join key column '{left_field}' is used more than once"),
        ));
    }
    if right_key.contains(&right_field) {
        return Err(sql_error(
            "invalid_config",
            format!("join key column '{right_field}' is used more than once"),
        ));
    }
    left_key.push(left_field);
    right_key.push(right_field);
    Ok(())
}

fn parse_offset(parser: &mut Parser) -> Result<(bool, i64), PlanError> {
    let negative = match parser.next() {
        Some(Token::Minus) => true,
        Some(Token::Plus) => false,
        Some(token) => {
            return Err(unsupported(format!(
                "expected '+' or '-' before the interval offset, found {}",
                token.describe()
            )));
        }
        None => {
            return Err(unsupported(
                "expected '+' or '-' before the interval offset",
            ));
        }
    };
    let value = parser.expect_number("interval offset in milliseconds")?;
    Ok((negative, value))
}

fn parse_interval_on(
    parser: &mut Parser,
    left_alias: &str,
    right_alias: &str,
) -> Result<IntervalOn, PlanError> {
    let mut left_key = Vec::new();
    let mut right_key = Vec::new();
    let mut range: Option<(String, String, i64)> = None;
    let mut allowed_lateness_ms = 0_i64;
    loop {
        let is_lateness_clause = parser.peek_keyword("allowed")
            && parser
                .peek_nth(1)
                .is_some_and(|token| token.keyword("lateness"));
        if is_lateness_clause {
            parser.next();
            parser.next();
            let value = parser.expect_number("allowed lateness in milliseconds")?;
            if !(0..=MAX_RETENTION_MS).contains(&value) {
                return Err(sql_error(
                    "invalid_config",
                    format!("allowedLatenessMs must be between 0 and {MAX_RETENTION_MS}"),
                ));
            }
            allowed_lateness_ms = value;
            if !parser.at_end() {
                return Err(unsupported(
                    "ALLOWED LATENESS must be the last clause of the statement",
                ));
            }
            break;
        }
        let first = parse_ref(parser)?;
        if parser.peek_is(&Token::Eq) {
            parser.next();
            let second = parse_ref(parser)?;
            add_equality(
                &first,
                &second,
                left_alias,
                right_alias,
                &mut left_key,
                &mut right_key,
            )?;
        } else if parser.peek_keyword("between") {
            parser.next();
            if range.is_some() {
                return Err(sql_error(
                    "invalid_config",
                    "only one BETWEEN interval condition is allowed",
                ));
            }
            let anchor = parse_ref(parser)?;
            let (first_negative, first_value) = parse_offset(parser)?;
            parser.expect_keyword("and")?;
            let second_anchor = parse_ref(parser)?;
            let (second_negative, second_value) = parse_offset(parser)?;
            if anchor.qualifier != second_anchor.qualifier || anchor.field != second_anchor.field {
                return Err(sql_error(
                    "invalid_config",
                    "BETWEEN bounds must use the same anchor column",
                ));
            }
            let subject_side = side_of(&first, left_alias, right_alias)?;
            let anchor_side = side_of(&anchor, left_alias, right_alias)?;
            if subject_side == anchor_side {
                return Err(sql_error(
                    "invalid_config",
                    "BETWEEN must compare the event-time column of one table against the other table",
                ));
            }
            if !first_negative || second_negative {
                return Err(sql_error(
                    "invalid_config",
                    "interval join requires a symmetric non-negative range: <anchor> - N AND <anchor> + N",
                ));
            }
            if first_value != second_value {
                return Err(sql_error(
                    "invalid_config",
                    "interval join requires equal offsets on both sides of the anchor (symmetric range)",
                ));
            }
            if first_value > MAX_RETENTION_MS {
                return Err(sql_error(
                    "invalid_config",
                    format!("interval bound must be between 0 and {MAX_RETENTION_MS} milliseconds"),
                ));
            }
            let (left_time, right_time) = if subject_side == Side::Right {
                (anchor.field, first.field)
            } else {
                (first.field, anchor.field)
            };
            range = Some((left_time, right_time, first_value));
        } else {
            return Err(unsupported(format!(
                "expected '=' or BETWEEN after {}, found {}",
                first.describe(),
                parser
                    .peek()
                    .map(Token::describe)
                    .unwrap_or_else(|| "end of statement".to_owned())
            )));
        }
        if parser.peek_keyword("and") {
            parser.next();
            continue;
        }
        if parser.at_end() {
            break;
        }
        if parser.peek_keyword("allowed") {
            continue;
        }
        return Err(unsupported(format!(
            "unexpected {} in interval join condition",
            parser.peek().map(Token::describe).unwrap_or_default()
        )));
    }
    let Some((left_time, right_time, bound_ms)) = range else {
        return Err(unsupported(
            "interval join requires a BETWEEN <anchor> - N AND <anchor> + N event-time condition",
        ));
    };
    if left_key.is_empty() {
        return Err(unsupported(
            "interval join requires at least one equality key condition",
        ));
    }
    Ok(IntervalOn {
        left_key,
        right_key,
        left_time,
        right_time,
        bound_ms,
        allowed_lateness_ms,
    })
}

fn parse_lookup_on(
    parser: &mut Parser,
    left_alias: &str,
    right_alias: &str,
) -> Result<LookupOn, PlanError> {
    let mut left_key = Vec::new();
    let mut right_key = Vec::new();
    let mut ttl_ms = None;
    let mut time_field = None;
    let mut lookup_profile = None;
    loop {
        let is_ttl_clause =
            parser.peek_keyword("ttl") && matches!(parser.peek_nth(1), Some(Token::Number(_)));
        if is_ttl_clause {
            parser.next();
            let value = parser.expect_number("TTL in milliseconds")?;
            if !(1..=MAX_RETENTION_MS).contains(&value) {
                return Err(sql_error(
                    "invalid_config",
                    format!("ttlMs must be between 1 and {MAX_RETENTION_MS}"),
                ));
            }
            parser.expect_keyword("time")?;
            let field = parser.expect_ident("lookup event-time column name")?;
            ttl_ms = Some(value);
            time_field = Some(field);
            if !parser.peek_keyword("fetch") && !parser.at_end() {
                return Err(unsupported("expected FETCH PROFILE after TTL"));
            }
        }
        if parser.peek_keyword("fetch") {
            parser.next();
            parser.expect_keyword("profile")?;
            lookup_profile = Some(parser.expect_ident("read-only lookup profile")?);
            if !parser.at_end() {
                return Err(unsupported("FETCH PROFILE must be last"));
            }
            break;
        }
        if is_ttl_clause {
            break;
        }
        let first = parse_ref(parser)?;
        parser.expect_simple(Token::Eq, "'='")?;
        let second = parse_ref(parser)?;
        add_equality(
            &first,
            &second,
            left_alias,
            right_alias,
            &mut left_key,
            &mut right_key,
        )?;
        if parser.peek_keyword("and") {
            parser.next();
            if parser.peek_keyword("fetch") || parser.peek_keyword("ttl") {
                return Err(unsupported("expected a join key after AND"));
            }
            continue;
        }
        if parser.peek_keyword("fetch")
            || (parser.peek_keyword("ttl") && matches!(parser.peek_nth(1), Some(Token::Number(_))))
        {
            continue;
        }
        if parser.at_end() {
            break;
        }
        return Err(unsupported(format!(
            "unexpected {} in lookup join condition",
            parser.peek().map(Token::describe).unwrap_or_default()
        )));
    }
    if left_key.is_empty() {
        return Err(unsupported(
            "lookup join requires at least one ON equality key condition",
        ));
    }
    Ok(LookupOn {
        left_key,
        right_key,
        ttl_ms,
        time_field,
        lookup_profile,
    })
}

fn validate_join_names(
    left_table: &str,
    left_alias: &str,
    right_table: &str,
    right_alias: &str,
) -> Result<(), PlanError> {
    for table in [left_table, right_table] {
        if matches!(table, "join" | "output" | "aggregate") {
            return Err(sql_error(
                "invalid_config",
                format!(
                    "table name '{table}' collides with a lowered node id ('join', 'output' or 'aggregate'); rename the SQL table reference"
                ),
            ));
        }
    }
    if left_table == right_table {
        return Err(sql_error(
            "invalid_config",
            format!(
                "left and right tables both lower to input node '{left_table}'; they must be different"
            ),
        ));
    }
    if left_alias == right_alias {
        return Err(sql_error(
            "invalid_config",
            format!("left and right tables both use alias '{left_alias}'; aliases must differ"),
        ));
    }
    Ok(())
}

fn resolve_lookup_projection(
    select: &[SelectItem],
    left_alias: &str,
    right_alias: &str,
) -> Result<Projection, PlanError> {
    if matches!(select, [SelectItem::Star]) {
        return Ok((None, None));
    }
    let mut left_star = false;
    let mut right_star = false;
    let mut left_fields: Vec<String> = Vec::new();
    let mut right_fields: Vec<String> = Vec::new();
    for item in select {
        let (qualifier, field) = match item {
            SelectItem::QualifiedStar(qualifier) => (qualifier.as_str(), None),
            SelectItem::Column(Some(qualifier), field) => {
                (qualifier.as_str(), Some(field.as_str()))
            }
            SelectItem::Star => {
                return Err(unsupported(
                    "'*' cannot be combined with other SELECT items; use alias.* instead",
                ));
            }
            SelectItem::Function(_, _) => {
                return Err(unsupported(
                    "aggregate functions are only supported in GROUP BY aggregate queries",
                ));
            }
            SelectItem::Column(None, _) => {
                return Err(unsupported(
                    "lookup join SELECT columns must be qualified with a table alias",
                ));
            }
        };
        let is_left = if qualifier == left_alias {
            true
        } else if qualifier == right_alias {
            false
        } else {
            return Err(unsupported(format!(
                "unknown table qualifier '{qualifier}' in SELECT; use '{left_alias}' or '{right_alias}'"
            )));
        };
        let (star, fields) = if is_left {
            (&mut left_star, &mut left_fields)
        } else {
            (&mut right_star, &mut right_fields)
        };
        match field {
            None => {
                if *star || !fields.is_empty() {
                    return Err(unsupported(format!(
                        "table '{qualifier}' is selected more than once"
                    )));
                }
                *star = true;
            }
            Some(field) => {
                if *star {
                    return Err(unsupported(format!(
                        "cannot list column '{field}' after '{qualifier}.*'"
                    )));
                }
                if fields.iter().any(|existing| existing == field) {
                    return Err(unsupported(format!(
                        "column '{qualifier}.{field}' is selected more than once"
                    )));
                }
                fields.push(field.to_owned());
            }
        }
    }
    if !left_star && left_fields.is_empty() {
        return Err(unsupported(
            "lookup join SELECT must include at least one column from the main table",
        ));
    }
    if !right_star && right_fields.is_empty() {
        return Err(unsupported(
            "lookup join SELECT must include at least one column from the lookup table",
        ));
    }
    Ok((
        if left_star { None } else { Some(left_fields) },
        if right_star { None } else { Some(right_fields) },
    ))
}

fn lower_aggregate(
    map: &mut Map<String, Value>,
    parser: &mut Parser,
    group: &str,
    value: &str,
    sql_key: Option<String>,
) -> Result<(), PlanError> {
    let source = parser.expect_ident("source table name")?;
    parser.expect_keyword("group")?;
    parser.expect_keyword("by")?;
    let key = parser.expect_ident("GROUP BY column")?;
    if group != key {
        return Err(unsupported(format!(
            "SELECT group column '{group}' must match GROUP BY column '{key}'"
        )));
    }
    if matches!(group, "sum" | "windowStart" | "windowEnd") {
        return Err(unsupported(format!(
            "group column '{group}' is reserved in aggregate output"
        )));
    }
    if matches!(source.as_str(), "aggregate" | "output") {
        return Err(unsupported(format!(
            "source table '{source}' collides with lowered node ids 'aggregate' or 'output'"
        )));
    }
    let mut tumble: Option<(String, i64)> = None;
    if parser.peek_is(&Token::Comma) {
        parser.next();
        parser.expect_keyword("tumble")?;
        parser.expect_simple(Token::LParen, "'('")?;
        let time = parser.expect_ident("window event-time column")?;
        parser.expect_simple(Token::Comma, "','")?;
        let size = parser.expect_number("window size in milliseconds")?;
        parser.expect_simple(Token::RParen, "')'")?;
        tumble = Some((time, size));
    }
    parser.finish()?;
    let mode = match (sql_key, &tumble) {
        (None, _) => json!({"mode": "append"}),
        (Some(_), Some(_)) => {
            return Err(PlanError::new(
                "invalid_config",
                "/sqlKey",
                "sqlKey requires a non-windowed change stream",
            ));
        }
        (Some(id), None) => json!({"mode": "retract", "key": [id]}),
    };
    let (operator, config, sink) = match &tumble {
        None => (
            "flowra.keyed-sum",
            json!({"groupBy": [group], "value": value}),
            "flowra.changelog-sink",
        ),
        Some((time, size)) => (
            "flowra.tumbling-window",
            json!({"groupBy": [group], "value": value, "time": time, "sizeMs": size}),
            "flowra.append-sink",
        ),
    };
    map.insert(
        "nodes".into(),
        json!([
            {"id": source, "operator": {"id": "flowra.change-input", "version": 1}, "config": mode},
            {"id": "aggregate", "operator": {"id": operator, "version": 1}, "config": config},
            {"id": "output", "operator": {"id": sink, "version": 1}}
        ]),
    );
    map.insert(
        "edges".into(),
        json!([
            {"from": source, "to": "aggregate"},
            {"from": "aggregate", "to": "output"}
        ]),
    );
    Ok(())
}

fn lower_interval(
    map: &mut Map<String, Value>,
    left_table: &str,
    right_table: &str,
    on: IntervalOn,
) -> Result<(), PlanError> {
    let config = json!({
        "allowedLatenessMs": on.allowed_lateness_ms,
        "boundMs": on.bound_ms,
        "leftInput": left_table,
        "leftKey": on.left_key,
        "leftTime": on.left_time,
        "rightInput": right_table,
        "rightKey": on.right_key,
        "rightTime": on.right_time,
    });
    map.insert(
        "nodes".into(),
        json!([
            {"id": left_table, "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
            {"id": right_table, "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
            {"id": "join", "operator": {"id": "flowra.interval-join", "version": 1}, "config": config},
            {"id": "output", "operator": {"id": "flowra.append-sink", "version": 1}}
        ]),
    );
    map.insert(
        "edges".into(),
        json!([
            {"from": left_table, "to": "join"},
            {"from": right_table, "to": "join"},
            {"from": "join", "to": "output"}
        ]),
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn lower_lookup(
    map: &mut Map<String, Value>,
    left_table: &str,
    right_table: &str,
    lookup_mode: &str,
    on_miss: &str,
    on: LookupOn,
    left_fields: Option<Vec<String>>,
    right_fields: Option<Vec<String>>,
) -> Result<(), PlanError> {
    let source_config = json!({"mode": lookup_mode, "key": on.right_key.clone()});
    let mut config = json!({
        "leftInput": left_table,
        "leftKey": on.left_key,
        "onMiss": on_miss,
        "rightInput": right_table,
        "rightKey": on.right_key,
    });
    if let Some(profile) = on.lookup_profile {
        config["lookupProfile"] = json!(profile);
    }
    if let (Some(ttl_ms), Some(time_field)) = (on.ttl_ms, on.time_field) {
        config["ttlMs"] = json!(ttl_ms);
        config["rightTime"] = json!(time_field);
    }
    if let Some(fields) = left_fields {
        config["leftFields"] = json!(fields);
    }
    if let Some(fields) = right_fields {
        config["rightFields"] = json!(fields);
    }
    map.insert(
        "nodes".into(),
        json!([
            {"id": left_table, "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
            {"id": right_table, "operator": {"id": "flowra.change-input", "version": 1}, "config": source_config},
            {"id": "join", "operator": {"id": "flowra.lookup-join", "version": 1}, "config": config},
            {"id": "output", "operator": {"id": "flowra.append-sink", "version": 1}}
        ]),
    );
    map.insert(
        "edges".into(),
        json!([
            {"from": left_table, "to": "join"},
            {"from": right_table, "to": "join"},
            {"from": "join", "to": "output"}
        ]),
    );
    Ok(())
}

pub(super) fn lower(input: &Value) -> Result<Value, PlanError> {
    let mut graph = input.clone();
    let map = graph.as_object_mut().ok_or_else(invalid)?;
    if map.contains_key("draftId") || map.contains_key("nodes") || map.contains_key("edges") {
        return Err(PlanError::new(
            "invalid_plan",
            "/sql",
            "sql cannot be combined with a graph or draft",
        ));
    }
    let sql_value = map.remove("sql").ok_or_else(invalid)?;
    let sql = sql_value
        .as_str()
        .filter(|s| s.len() <= 4096 && s.is_ascii())
        .ok_or_else(invalid)?
        .trim();
    let sql_key = match map.remove("sqlKey") {
        None => None,
        Some(Value::String(id)) if valid_sql_identifier(&id) => Some(id),
        Some(_) => {
            return Err(PlanError::new(
                "invalid_config",
                "/sqlKey",
                "sqlKey must be a column identifier of 1-64 ASCII letters, digits or '_'",
            ));
        }
    };
    let mut tokens = tokenize(sql)?;
    if matches!(tokens.last(), Some(Token::Semicolon)) {
        tokens.pop();
    }
    if tokens.is_empty() {
        return Err(invalid());
    }
    let mut parser = Parser::new(tokens);
    parser.expect_keyword("select")?;
    let select = parse_select_list(&mut parser)?;
    parser.expect_keyword("from")?;
    let aggregate = match select.as_slice() {
        [
            SelectItem::Column(None, group),
            SelectItem::Function(function, value),
        ] if function.eq_ignore_ascii_case("sum") => Some((group.clone(), value.clone())),
        _ => None,
    };
    if let Some((group, value)) = aggregate {
        lower_aggregate(map, &mut parser, &group, &value, sql_key)?;
        return Ok(graph);
    }
    let join_projection_shape = matches!(select.as_slice(), [SelectItem::Star])
        || select.iter().all(|item| {
            matches!(
                item,
                SelectItem::Star | SelectItem::QualifiedStar(_) | SelectItem::Column(Some(_), _)
            )
        });
    if !join_projection_shape {
        return Err(unsupported(
            "SELECT list must be 'g, SUM(v)' for a GROUP BY aggregate, '*' for an interval join, or table-qualified columns (alias.col / alias.*) for a lookup join",
        ));
    }
    let left_table = parser.expect_ident("left table name")?;
    let left_alias = parse_alias(&mut parser, &left_table)?;
    let left_join = if parser.peek_keyword("left") {
        parser.next();
        if parser.peek_keyword("outer") {
            parser.next();
        }
        true
    } else {
        if parser.peek_keyword("inner") {
            parser.next();
        }
        false
    };
    parser.expect_keyword("join")?;

    let mut lookup_mode: Option<&'static str> = None;
    let (right_table, right_alias);
    if parser.peek_keyword("lookup") {
        parser.next();
        let mut mode = "upsert";
        if parser.peek_keyword("upsert") {
            parser.next();
            mode = "upsert";
        } else if parser.peek_keyword("retract") {
            parser.next();
            mode = "retract";
        }
        lookup_mode = Some(mode);
        right_table = parser.expect_ident("lookup table name")?;
        right_alias = parse_alias(&mut parser, &right_table)?;
    } else {
        right_table = parser.expect_ident("right table name")?;
        right_alias = parse_alias(&mut parser, &right_table)?;
        if parser.peek_keyword("as") {
            parser.next();
            if parser.peek_keyword("lookup") {
                parser.next();
                let mut mode = "upsert";
                if parser.peek_keyword("upsert") {
                    parser.next();
                    mode = "upsert";
                } else if parser.peek_keyword("retract") {
                    parser.next();
                    mode = "retract";
                }
                lookup_mode = Some(mode);
            } else if parser.peek_keyword("upsert") {
                parser.next();
                lookup_mode = Some("upsert");
            } else if parser.peek_keyword("retract") {
                parser.next();
                lookup_mode = Some("retract");
            } else {
                return Err(unsupported(
                    "AS after the right table must be followed by a table alias or LOOKUP/UPSERT/RETRACT",
                ));
            }
        }
    }
    validate_join_names(&left_table, &left_alias, &right_table, &right_alias)?;
    if sql_key.is_some() {
        return Err(PlanError::new(
            "unsupported_change_mode",
            "/sqlKey",
            "sqlKey only applies to non-windowed GROUP BY aggregate SQL; JOIN inputs declare append/upsert/retract modes in the SQL statement",
        ));
    }
    parser.expect_keyword("on")?;
    if let Some(mode) = lookup_mode {
        let on = parse_lookup_on(&mut parser, &left_alias, &right_alias)?;
        parser.finish()?;
        let (left_fields, right_fields) =
            resolve_lookup_projection(&select, &left_alias, &right_alias)?;
        let on_miss = if left_join { "null" } else { "skip" };
        lower_lookup(
            map,
            &left_table,
            &right_table,
            mode,
            on_miss,
            on,
            left_fields,
            right_fields,
        )?;
        Ok(graph)
    } else {
        if left_join {
            return Err(unsupported(
                "LEFT JOIN is supported only for LOOKUP joins; interval joins are inner joins on the equality key and BETWEEN time range",
            ));
        }
        let on = parse_interval_on(&mut parser, &left_alias, &right_alias)?;
        parser.finish()?;
        if !matches!(select.as_slice(), [SelectItem::Star]) {
            return Err(unsupported(
                "interval join supports only SELECT *; columns are returned inside the {left, right} envelope",
            ));
        }
        lower_interval(map, &left_table, &right_table, on)?;
        Ok(graph)
    }
}
