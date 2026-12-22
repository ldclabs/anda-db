use anda_db_tfs::{Token, TokenStream, Tokenizer};

/// A tokenizer outside this crate: the whole text is one unchanged token.
#[derive(Clone)]
pub struct RawTokenizer;

pub struct RawStream(Option<Token>, Token);

impl Tokenizer for RawTokenizer {
    type TokenStream<'a> = RawStream;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> RawStream {
        let token = Token {
            offset_to: text.len(),
            text: text.to_string(),
            ..Default::default()
        };
        RawStream(Some(token), Token::default())
    }
}

impl TokenStream for RawStream {
    fn advance(&mut self) -> bool {
        self.0.take().map(|token| self.1 = token).is_some()
    }

    fn token(&self) -> &Token {
        &self.1
    }

    fn token_mut(&mut self) -> &mut Token {
        &mut self.1
    }
}
