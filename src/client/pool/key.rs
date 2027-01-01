use std::{collections::HashMap, fmt, num::NonZeroUsize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Token(NonZeroUsize);

/// Issues tokens which are unique to this counter (until it wraps around).
#[derive(Debug)]
pub(super) struct TokenCounter(NonZeroUsize);

impl Default for TokenCounter {
    fn default() -> Self {
        Self(NonZeroUsize::MIN)
    }
}

impl TokenCounter {
    pub(super) fn issue(&mut self) -> Token {
        let token = Token(self.0);
        self.0 = self.0.checked_add(1).unwrap_or(NonZeroUsize::MIN);
        token
    }
}

pub(crate) struct TokenMap<K> {
    counter: TokenCounter,
    map: HashMap<K, Token>,
}

impl<K> fmt::Debug for TokenMap<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenMap")
            .field("counter", &self.counter)
            .finish()
    }
}

impl<K> Default for TokenMap<K> {
    fn default() -> Self {
        Self {
            counter: TokenCounter::default(),
            map: HashMap::new(),
        }
    }
}

impl<K> TokenMap<K>
where
    K: Eq + std::hash::Hash,
{
    pub fn insert(&mut self, key: K) -> Token {
        *self.map.entry(key).or_insert_with(|| self.counter.issue())
    }

    /// Forget every key whose token does not satisfy `keep`.
    pub(super) fn retain(&mut self, mut keep: impl FnMut(Token) -> bool) {
        self.map.retain(|_, token| keep(*token));
    }
}

#[cfg(test)]
pub(crate) mod test_key {

    use super::*;

    #[test]
    fn token_wrap() {
        let mut map = TokenMap {
            counter: TokenCounter(NonZeroUsize::MAX),
            ..Default::default()
        };
        let foo = map.insert("key");
        assert_eq!(foo.0, NonZeroUsize::new(usize::MAX).unwrap());

        let bar = map.insert("bar");
        assert_eq!(bar.0, NonZeroUsize::new(1).unwrap());

        assert_eq!(map.insert("bar"), bar);
        assert_ne!(map.insert("key"), bar);
    }
}
