use std::collections::HashMap;

pub struct KVStore {
    store: HashMap<String, String>,
}

#[derive(PartialEq, Eq, Debug)]
pub enum KVStoreError {
    KeyNotFound,
}

impl KVStore {
    pub fn from<const N: usize>(kvs: [(String, String); N]) -> KVStore {
        KVStore {
            store: HashMap::from(kvs),
        }
    }

    pub fn get(&self, key: &str) -> Option<&String> {
        self.store.get(key)
    }
    pub fn set(&mut self, key: String, value: String) -> Result<(), KVStoreError> {
        self.store.insert(key, value);
        Ok(())
    }
    pub fn delete(&mut self, key: String) -> Result<(), KVStoreError> {
        self.store
            .remove(&key)
            .map(|_| ())
            .ok_or(KVStoreError::KeyNotFound)
    }
}

#[cfg(test)]
mod tests {
    use crate::kvstore::KVStoreError::KeyNotFound;

    use super::*;

    fn setup() -> KVStore {
        KVStore::from([
            ("name".to_string(), "Andrew".to_string()),
            ("color".to_string(), "blue".to_string()),
            ("age".to_string(), "69".to_string()),
        ])
    }

    #[test]
    fn test_get() {
        let kv = setup();

        assert_eq!(kv.get("name"), Some(&"Andrew".to_string()));
        assert_eq!(kv.get("color"), Some(&"blue".to_string()));
        assert_eq!(kv.get("age"), Some(&"69".to_string()));

        assert_eq!(kv.get("names"), None);
    }

    #[test]
    fn test_set() {
        let mut kv = setup();

        assert_eq!(kv.set("key".to_string(), "value".to_string()), Ok(()));
        assert_eq!(kv.get("key"), Some(&"value".to_string()));

        assert_eq!(kv.set("name".to_string(), "Andrew2".to_string()), Ok(()));
        assert_eq!(kv.get("name"), Some(&"Andrew2".to_string()));
    }

    #[test]
    fn test_del() {
        let mut kv = setup();

        assert_eq!(kv.set("key".to_string(), "value".to_string()), Ok(()));
        assert_eq!(kv.set("name".to_string(), "Andrew2".to_string()), Ok(()));

        assert_eq!(kv.delete("hello".to_string()), Err(KeyNotFound));
        assert_eq!(kv.delete("name".to_string()), Ok(()));
    }
}
