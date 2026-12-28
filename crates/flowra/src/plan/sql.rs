//! Restricted aggregate SELECT frontend. Never forward SQL to a database.
use super::{PlanError, Value, json};

fn invalid() -> PlanError {
    PlanError::new(
        "unsupported_sql",
        "/sql",
        "expected SELECT g, SUM(v) FROM source GROUP BY g [ , TUMBLE(ts, milliseconds) ]",
    )
}

fn identifier(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && !s.as_bytes()[0].is_ascii_digit()
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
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
    let sql = map.remove("sql").ok_or_else(invalid)?;
    let sql = sql
        .as_str()
        .filter(|s| s.len() <= 4096 && s.is_ascii())
        .ok_or_else(invalid)?
        .trim();
    let sql = sql
        .strip_suffix(';')
        .unwrap_or(sql)
        .replace(',', " , ")
        .replace('(', " ( ")
        .replace(')', " ) ");
    let tokens: Vec<_> = sql.split_ascii_whitespace().collect();
    let [
        select,
        group,
        ",",
        sum,
        "(",
        value,
        ")",
        from,
        source,
        by_group,
        by,
        key,
        tail @ ..,
    ] = tokens.as_slice()
    else {
        return Err(invalid());
    };
    if ![
        (*select, "select"),
        (*sum, "sum"),
        (*from, "from"),
        (*by_group, "group"),
        (*by, "by"),
    ]
    .iter()
    .all(|(a, b)| a.eq_ignore_ascii_case(b))
        || group != key
        || ![group, value, source].iter().all(|s| identifier(s))
        || matches!(*group, "sum" | "windowStart" | "windowEnd")
        || matches!(*source, "aggregate" | "output")
    {
        return Err(invalid());
    }
    let mode = match map.remove("sqlKey") {
        None => json!({"mode":"append"}),
        Some(Value::String(id)) if identifier(&id) && tail.is_empty() => {
            json!({"mode":"retract","key":[id]})
        }
        _ => {
            return Err(PlanError::new(
                "invalid_config",
                "/sqlKey",
                "sqlKey requires a non-windowed change stream",
            ));
        }
    };
    let (operator, config, sink) = match tail {
        [] => (
            "flowra.keyed-sum",
            json!({"groupBy":[group],"value":value}),
            "flowra.changelog-sink",
        ),
        [",", func, "(", time, ",", ms, ")"]
            if func.eq_ignore_ascii_case("tumble")
                && identifier(time)
                && ms.bytes().all(|b| b.is_ascii_digit()) =>
        {
            let size = ms.parse::<i64>().map_err(|_| invalid())?;
            (
                "flowra.tumbling-window",
                json!({"groupBy":[group],"value":value,"time":time,"sizeMs":size}),
                "flowra.append-sink",
            )
        }
        _ => return Err(invalid()),
    };
    map.insert(
        "nodes".into(),
        json!([
            {"id":source,"operator":{"id":"flowra.change-input","version":1},"config":mode},
            {"id":"aggregate","operator":{"id":operator,"version":1},"config":config},
            {"id":"output","operator":{"id":sink,"version":1}}
        ]),
    );
    map.insert(
        "edges".into(),
        json!([{"from":source,"to":"aggregate"},{"from":"aggregate","to":"output"}]),
    );
    Ok(graph)
}
