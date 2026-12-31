//! The fields that an application adds to the state file while its node runs.

use serde_json::{Map, Value};

use super::EventLoopState;

impl EventLoopState {
    /// Adds `fields` to what the state file of this run publishes, for a value that the
    /// application learns after the start, as `NodeDriver::init_state_file` gives only what it
    /// knows then. The next write has them, at the latest the one of the state refresh. It does
    /// nothing with no state file. A key of the engine stays the engine's (see
    /// `StateFile::set_discovery`).
    ///
    /// ```no_run
    /// use habilis_network::embed::EventLoopState;
    ///
    /// # fn demo(state: &EventLoopState) {
    /// let mut fields = serde_json::Map::new();
    /// fields.insert("computer".to_owned(), "laptop".into());
    /// state.set_discovery(fields);
    /// # }
    /// ```
    pub fn set_discovery(&self, fields: Map<String, Value>) {
        if let Some(state_file) = self.state_file.as_ref() {
            state_file.set_discovery(fields);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{env, fs, process};

    use serde_json::{Map, Value};

    use crate::daemon::state_file::StateFile;
    use crate::protocol::{AuthorKey, MeshId, MeshName, Nickname};
    use crate::testing;

    #[test]
    fn a_field_given_after_the_start_is_in_the_next_write() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = env::temp_dir().join(format!("late-discovery-{}", process::id()));
            drop(fs::remove_dir_all(&dir));
            fs::create_dir_all(&dir).expect("a test folder");
            let path = dir.join("nick.state.json");
            let mut state = testing::fresh_state();
            state.state_file = Some(StateFile::new(
                path.clone(),
                &MeshId::from("abcd"),
                &Nickname::from("nick"),
                &MeshName::try_new("chat").expect("a name"),
                &AuthorKey::from([0xab; 32]),
            ));
            state.write_peer_count();

            let mut fields = Map::new();
            fields.insert("computer".to_owned(), "laptop".into());
            fields.insert("nickname".to_owned(), "someone-else".into());
            state.set_discovery(fields);
            state.write_peer_count();

            let text = fs::read_to_string(&path).expect("the state file");
            let written: Value = serde_json::from_str(&text).expect("a document");
            assert_eq!(written["computer"], "laptop", "the late field");
            assert_eq!(written["nickname"], "nick", "a key of the engine");
            drop(state);
            drop(fs::remove_dir_all(&dir));
        });
    }
}
