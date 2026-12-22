/// A boolean query parsed from text. Operator precedence: `OR < AND < NOT`.
///
/// # Grammar
///
/// ```text
/// or    := and ( "OR" and )*
/// and   := not ( "AND" not )*
/// not   := "NOT" not | terms
/// terms := ( word | "(" or ")" )+
/// ```
///
/// Words are separated by any whitespace and parentheses need no spaces around
/// them, so `rust AND NOT(java)` and `rust AND NOT java` are the same query.
/// Adjacent operands are an implicit `OR`, matching the behaviour of
/// [`BM25Index::search`]: `rust (async AND tokio)` is
/// `rust OR (async AND tokio)`.
///
/// Operators are case-sensitive: `a and b` is three search words. Each `NOT`
/// nests one negation, so `NOT NOT a` parses as `Not(Not(a))`.
///
/// The parser is lenient, so user input never causes a syntax error: an
/// unmatched `)` is ignored, an unclosed `(` ends with the input, and an
/// operator without an operand is an ordinary word. An empty group is an empty
/// `OR`, which matches nothing — inside an `AND` (`a AND ()`) it empties the
/// whole conjunction.
///
/// # Examples
///
/// ```
/// use anda_db_tfs::QueryType;
///
/// let query = QueryType::parse("(hello AND world) OR (rust AND NOT java)");
/// ```
///
/// [`BM25Index::search`]: crate::BM25Index::search
#[derive(Debug, Clone, PartialEq)]
pub enum QueryType {
    /// A single search word.
    Term(String),

    /// Matches when at least one subquery does.
    Or(Vec<QueryType>),

    /// Matches when every subquery does.
    And(Vec<QueryType>),

    /// Matches when the subquery does not.
    Not(Box<QueryType>),
}

const MAX_LOGICAL_QUERY_LEN: usize = 8 * 1024;
/// Combined nesting of parentheses and `NOT`s, which bounds the recursion of
/// the parser and of everything that later walks the tree.
const MAX_LOGICAL_QUERY_DEPTH: usize = 64;
const MAX_LOGICAL_QUERY_OPERANDS: usize = 512;

impl QueryType {
    /// Parses `query` leniently. Nesting deeper than 64 levels degrades to
    /// plain words; use [`QueryType::try_parse`] to reject such input.
    pub fn parse(query: &str) -> Self {
        Parser::new(query).or(0)
    }

    /// Parses `query`, rejecting input that is too long, too deeply nested or
    /// has too many operands.
    pub fn try_parse(query: &str) -> Result<Self, String> {
        if query.len() > MAX_LOGICAL_QUERY_LEN {
            return Err(format!(
                "logical query length {} exceeds maximum {MAX_LOGICAL_QUERY_LEN}",
                query.len()
            ));
        }
        let mut parser = Parser::new(query);
        let parsed = parser.or(0);
        if parser.too_deep {
            return Err(format!(
                "logical query nesting exceeds maximum {MAX_LOGICAL_QUERY_DEPTH}"
            ));
        }
        if parser.operands > MAX_LOGICAL_QUERY_OPERANDS {
            return Err(format!(
                "logical query has {} operands, maximum {MAX_LOGICAL_QUERY_OPERANDS}",
                parser.operands
            ));
        }
        Ok(parsed)
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Lexeme<'a> {
    Open,
    Close,
    Word(&'a str),
}

struct Parser<'a> {
    lexemes: Vec<Lexeme<'a>>,
    next: usize,
    operands: usize,
    /// Groups opened past the depth budget and not closed yet.
    dropped_groups: usize,
    too_deep: bool,
}

impl<'a> Parser<'a> {
    fn new(query: &'a str) -> Self {
        let mut lexemes = Vec::new();
        let mut open_groups = 0;
        for chunk in query.split_whitespace() {
            for part in chunk.split_inclusive(['(', ')']) {
                let (word, parenthesis) = match part.strip_suffix('(') {
                    Some(word) => (word, Some(Lexeme::Open)),
                    None => match part.strip_suffix(')') {
                        Some(word) => (word, Some(Lexeme::Close)),
                        None => (part, None),
                    },
                };
                if !word.is_empty() {
                    lexemes.push(Lexeme::Word(word));
                }
                // Drop unmatched closes before operator lookahead so they
                // cannot hide an operand or turn a leading NOT into a word.
                match parenthesis {
                    Some(Lexeme::Open) => open_groups += 1,
                    Some(Lexeme::Close) if open_groups == 0 => continue,
                    Some(Lexeme::Close) => open_groups -= 1,
                    _ => {}
                }
                lexemes.extend(parenthesis);
            }
        }
        Self {
            lexemes,
            next: 0,
            operands: 0,
            dropped_groups: 0,
            too_deep: false,
        }
    }

    fn peek(&self) -> Option<Lexeme<'a>> {
        self.lexemes.get(self.next).copied()
    }

    /// Whether `word` comes next and has something to operate on.
    fn at_operator(&self, word: &str) -> bool {
        self.peek() == Some(Lexeme::Word(word))
            && !matches!(self.lexemes.get(self.next + 1), None | Some(Lexeme::Close))
    }

    fn or(&mut self, depth: usize) -> QueryType {
        let mut operands = vec![self.and(depth)];
        while self.at_operator("OR") {
            self.next += 1;
            operands.push(self.and(depth));
        }
        unwrap_single(operands, QueryType::Or)
    }

    fn and(&mut self, depth: usize) -> QueryType {
        let mut operands = vec![self.not(depth)];
        while self.at_operator("AND") {
            self.next += 1;
            operands.push(self.not(depth));
        }
        unwrap_single(operands, QueryType::And)
    }

    fn not(&mut self, depth: usize) -> QueryType {
        if !self.at_operator("NOT") {
            return self.terms(depth);
        }
        if depth == MAX_LOGICAL_QUERY_DEPTH {
            self.too_deep = true;
            return self.terms(depth);
        }
        self.next += 1;
        QueryType::Not(Box::new(self.not(depth + 1)))
    }

    /// Adjacent words and groups, up to an operator between two operands or
    /// the end of the enclosing group.
    fn terms(&mut self, depth: usize) -> QueryType {
        let mut operands = Vec::new();
        while let Some(lexeme) = self.peek() {
            let ends = match lexeme {
                Lexeme::Close => self.dropped_groups == 0,
                Lexeme::Word(_) => {
                    !operands.is_empty() && (self.at_operator("OR") || self.at_operator("AND"))
                }
                Lexeme::Open => false,
            };
            if ends {
                break;
            }
            self.next += 1;
            match lexeme {
                Lexeme::Word(word) => operands.push(QueryType::Term(word.to_string())),
                Lexeme::Open if depth < MAX_LOGICAL_QUERY_DEPTH => {
                    operands.push(self.or(depth + 1));
                    if self.peek() == Some(Lexeme::Close) {
                        self.next += 1;
                    }
                }
                Lexeme::Open => {
                    self.too_deep = true;
                    self.dropped_groups += 1;
                }
                Lexeme::Close => self.dropped_groups -= 1,
            }
        }
        self.operands += operands.len();
        unwrap_single(operands, QueryType::Or)
    }
}

fn unwrap_single(
    mut operands: Vec<QueryType>,
    combine: fn(Vec<QueryType>) -> QueryType,
) -> QueryType {
    if operands.len() == 1 {
        operands.remove(0)
    } else {
        combine(operands)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Tests parsing a simple term query
    #[test]
    fn test_simple_term() {
        assert_eq!(
            QueryType::parse("hello"),
            QueryType::Term("hello".to_string())
        );
    }

    /// Tests parsing an AND query
    #[test]
    fn test_and_query() {
        assert_eq!(
            QueryType::parse("hello AND world"),
            QueryType::And(vec![
                QueryType::Term("hello".to_string()),
                QueryType::Term("world".to_string())
            ])
        );
    }

    /// Tests parsing an OR query
    #[test]
    fn test_or_query() {
        assert_eq!(
            QueryType::parse("hello OR world"),
            QueryType::Or(vec![
                QueryType::Term("hello".to_string()),
                QueryType::Term("world".to_string())
            ])
        );
    }

    /// Tests parsing a NOT query
    #[test]
    fn test_not_query() {
        assert_eq!(
            QueryType::parse("NOT hello"),
            QueryType::Not(Box::new(QueryType::Term("hello".to_string())))
        );
    }

    /// Tests parsing a complex query with nested expressions
    #[test]
    fn test_complex_query() {
        assert_eq!(
            QueryType::parse("(hello AND world) OR (rust AND NOT java)"),
            QueryType::Or(vec![
                QueryType::And(vec![
                    QueryType::Term("hello".to_string()),
                    QueryType::Term("world".to_string())
                ]),
                QueryType::And(vec![
                    QueryType::Term("rust".to_string()),
                    QueryType::Not(Box::new(QueryType::Term("java".to_string())))
                ])
            ])
        );
    }

    /// Tests parsing queries with unbalanced parentheses
    #[test]
    fn test_unbalanced_parentheses() {
        // 缺少右括号
        assert_eq!(
            QueryType::parse("(hello AND world"),
            QueryType::And(vec![
                QueryType::Term("hello".to_string()),
                QueryType::Term("world".to_string())
            ])
        );

        // 缺少左括号
        assert_eq!(
            QueryType::parse("hello AND world)"),
            QueryType::And(vec![
                QueryType::Term("hello".to_string()),
                QueryType::Term("world".to_string())
            ])
        );

        // 嵌套括号不平衡
        assert_eq!(
            QueryType::parse("(hello AND (world OR rust)"),
            QueryType::And(vec![
                QueryType::Term("hello".to_string()),
                QueryType::Or(vec![
                    QueryType::Term("world".to_string()),
                    QueryType::Term("rust".to_string())
                ])
            ])
        );
    }

    #[test]
    fn groups_next_to_words_are_or_chunks() {
        let term = |text: &str| QueryType::Term(text.to_string());
        let and = |a: &str, b: &str| QueryType::And(vec![term(a), term(b)]);
        assert_eq!(
            QueryType::parse("(a AND b) c"),
            QueryType::Or(vec![and("a", "b"), term("c")])
        );
        assert_eq!(
            QueryType::parse("x (a AND b)"),
            QueryType::Or(vec![term("x"), and("a", "b")])
        );
        assert_eq!(
            QueryType::parse("(a AND b) (c AND d)"),
            QueryType::Or(vec![and("a", "b"), and("c", "d")])
        );
        assert_eq!(
            QueryType::parse("NOT (a OR b) c"),
            QueryType::Not(Box::new(QueryType::Or(vec![
                QueryType::Or(vec![term("a"), term("b")]),
                term("c"),
            ])))
        );
        // An unclosed group still swallows the rest of the input.
        assert_eq!(
            QueryType::parse("x (a AND b"),
            QueryType::Or(vec![term("x"), and("a", "b")])
        );
    }

    /// Tests that multi-byte UTF-8 characters don't cause panics
    #[test]
    fn test_multibyte_utf8_query() {
        // 纯中文词，不应 panic
        assert_eq!(
            QueryType::parse("巨蟹"),
            QueryType::Term("巨蟹".to_string())
        );

        // 中文词 AND 英文词
        assert_eq!(
            QueryType::parse("巨蟹 AND rust"),
            QueryType::And(vec![
                QueryType::Term("巨蟹".to_string()),
                QueryType::Term("rust".to_string())
            ])
        );

        // 中文词 OR 中文词
        assert_eq!(
            QueryType::parse("巨蟹 OR 天蝎"),
            QueryType::Or(vec![
                QueryType::Term("巨蟹".to_string()),
                QueryType::Term("天蝎".to_string())
            ])
        );

        // 带括号的中文表达式
        assert_eq!(
            QueryType::parse("(巨蟹 AND 座) OR 天蝎"),
            QueryType::Or(vec![
                QueryType::And(vec![
                    QueryType::Term("巨蟹".to_string()),
                    QueryType::Term("座".to_string())
                ]),
                QueryType::Term("天蝎".to_string())
            ])
        );

        // NOT + 中文词
        assert_eq!(
            QueryType::parse("NOT 巨蟹"),
            QueryType::Not(Box::new(QueryType::Term("巨蟹".to_string())))
        );

        // 多个中文词（默认 OR 关系）
        assert_eq!(
            QueryType::parse("巨蟹 天蝎 双鱼"),
            QueryType::Or(vec![
                QueryType::Term("巨蟹".to_string()),
                QueryType::Term("天蝎".to_string()),
                QueryType::Term("双鱼".to_string())
            ])
        );
    }

    #[test]
    fn try_parse_rejects_excessive_parenthesis_depth() {
        let query = format!("{}hello{}", "(".repeat(MAX_LOGICAL_QUERY_DEPTH + 1), ")");
        assert!(QueryType::try_parse(&query).is_err());
    }

    #[test]
    fn parenthesis_floods_neither_overflow_the_stack_nor_lose_the_words() {
        let x = QueryType::Term("x".to_string());
        // An unmatched ')' costs nothing, so no amount of them is an error.
        let query = format!("x{}", ")".repeat(8000));
        assert_eq!(QueryType::try_parse(&query).unwrap(), x);
        assert_eq!(
            QueryType::parse(&")".repeat(1_000_000)),
            QueryType::Or(vec![])
        );
        assert_eq!(QueryType::parse(&format!("x{}", " )".repeat(100_000))), x);

        // Past the depth budget a pair of parentheses is dropped, and what
        // follows it is not.
        let query = format!("{}x", "(".repeat(1_000_000));
        assert_eq!(QueryType::parse(&query), x);
        let query = format!("NOT {}x{} OR y", "(".repeat(70), ")".repeat(70));
        assert_eq!(QueryType::parse(&query), QueryType::parse("NOT x OR y"));
        let _ = QueryType::parse(&")(".repeat(500_000));
    }

    /// Spacing is not part of the grammar. An exclusion that silently turned
    /// into search words would return exactly the excluded documents.
    #[test]
    fn operators_need_no_particular_spacing() {
        for (query, canonical) in [
            ("a AND NOT(b)", "a AND NOT b"),
            ("NOT(a)", "NOT a"),
            ("a AND(b OR c)", "a AND (b OR c)"),
            ("(a)AND(b)", "a AND b"),
            ("a AND\nb", "a AND b"),
            ("a\tOR\u{3000}b", "a OR b"),
            ("a AND NOT\tb", "a AND NOT b"),
            ("(a AND b)(c AND d)", "(a AND b) OR (c AND d)"),
            ("a(b AND c)", "a OR (b AND c)"),
        ] {
            assert_eq!(
                QueryType::parse(query),
                QueryType::parse(canonical),
                "{query}"
            );
        }
    }

    #[test]
    fn operators_without_operands_are_words() {
        let or = |words: &[&str]| {
            QueryType::Or(
                words
                    .iter()
                    .map(|w| QueryType::Term(w.to_string()))
                    .collect(),
            )
        };
        assert_eq!(QueryType::parse("NOT"), QueryType::Term("NOT".to_string()));
        assert_eq!(QueryType::parse("AND a"), or(&["AND", "a"]));
        assert_eq!(QueryType::parse("a OR"), or(&["a", "OR"]));
        assert_eq!(QueryType::parse("(a AND)"), or(&["a", "AND"]));
        assert_eq!(QueryType::parse("a NOT b"), or(&["a", "NOT", "b"]));
        assert_eq!(QueryType::parse("  "), or(&[]));
    }

    #[test]
    fn try_parse_bounds_length_and_operands() {
        let words = |n: usize| vec!["a"; n].join(" ");
        assert!(QueryType::try_parse(&words(MAX_LOGICAL_QUERY_OPERANDS)).is_ok());
        assert!(QueryType::try_parse(&words(MAX_LOGICAL_QUERY_OPERANDS + 1)).is_err());
        assert!(QueryType::try_parse(&"()".repeat(MAX_LOGICAL_QUERY_OPERANDS + 1)).is_err());
        assert!(QueryType::try_parse(&"x".repeat(MAX_LOGICAL_QUERY_LEN + 1)).is_err());
    }

    #[test]
    fn unmatched_closing_parentheses_are_ignored() {
        for (query, canonical) in [
            (")NOT alpha", "NOT alpha"),
            ("alpha AND ))NOT(beta)", "alpha AND NOT beta"),
            ("alpha AND) beta", "alpha AND beta"),
        ] {
            assert_eq!(
                QueryType::parse(query),
                QueryType::parse(canonical),
                "{query}"
            );
        }
        assert_eq!(
            QueryType::parse("hello AND world))"),
            QueryType::And(vec![
                QueryType::Term("hello".to_string()),
                QueryType::Term("world".to_string())
            ])
        );
        assert_eq!(
            QueryType::parse("a) OR b)"),
            QueryType::Or(vec![
                QueryType::Term("a".to_string()),
                QueryType::Term("b".to_string())
            ])
        );
        assert_eq!(
            QueryType::parse("NOT NOT a))"),
            QueryType::Not(Box::new(QueryType::Not(Box::new(QueryType::Term(
                "a".to_string()
            )))))
        );
        assert_eq!(QueryType::parse(")))"), QueryType::Or(vec![]));
    }

    #[test]
    fn parse_not_chains_nest_one_negation_per_not() {
        assert_eq!(
            QueryType::parse("NOT a"),
            QueryType::Not(Box::new(QueryType::Term("a".to_string())))
        );
        assert_eq!(
            QueryType::parse("NOT NOT a"),
            QueryType::Not(Box::new(QueryType::Not(Box::new(QueryType::Term(
                "a".to_string()
            )))))
        );
        assert_eq!(
            QueryType::parse("b AND NOT NOT a"),
            QueryType::And(vec![
                QueryType::Term("b".to_string()),
                QueryType::Not(Box::new(QueryType::Not(Box::new(QueryType::Term(
                    "a".to_string()
                )))))
            ])
        );
        // Operators are case-sensitive: a lowercase `not` is a search word.
        assert_eq!(
            QueryType::parse("not a"),
            QueryType::Or(vec![
                QueryType::Term("not".to_string()),
                QueryType::Term("a".to_string())
            ])
        );
        // A NOT flood is bounded like a parenthesis flood.
        let flood = "NOT ".repeat(100_000) + "a";
        let _ = QueryType::parse(&flood);
        assert!(QueryType::try_parse(&("NOT ".repeat(65) + "a")).is_err());
    }
}
