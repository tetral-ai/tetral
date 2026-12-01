use std::collections::{BTreeMap, BTreeSet};

use tetral_runtime_protocol::tetral::agent_controller::v1 as bridge;

use crate::failures::RuntimeFailure;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Place {
    ForkCopy,
    Own,
}

pub struct LoadAssembly {
    response: bridge::LoadContextResponse,
    entries: BTreeMap<(Place, i64), usize>,
    inputs: BTreeMap<String, usize>,
    whole: BTreeSet<String>,
    continuation: String,
}

impl LoadAssembly {
    pub fn start(
        mut response: bridge::LoadContextResponse,
    ) -> Result<LoadAssembly, RuntimeFailure> {
        let continuation = std::mem::take(&mut response.continuation);
        let mut entries = BTreeMap::new();
        let fork_entries = response
            .fork_copy
            .as_ref()
            .map_or(&[][..], |copy| copy.entries.as_slice());
        for (place, list) in [
            (Place::ForkCopy, fork_entries),
            (Place::Own, &response.entries[..]),
        ] {
            for (index, entry) in list.iter().enumerate() {
                if part_bytes(&entry.parts_json) > entry.content_bytes
                    || entries.insert((place, entry.sequence), index).is_some()
                {
                    return Err(RuntimeFailure::MalformedBridgeAnswer);
                }
            }
        }
        let mut inputs = BTreeMap::new();
        let mut whole = BTreeSet::new();
        for (index, input) in response.inputs.iter().enumerate() {
            if input.content_json.is_some() {
                whole.insert(input.runtime_input_id.clone());
            }
            let held = input.content_json.as_deref().map_or(0, str::len);
            if held as i64 > input.content_bytes
                || (input.content_json.is_some() && held as i64 != input.content_bytes)
                || inputs
                    .insert(input.runtime_input_id.clone(), index)
                    .is_some()
            {
                return Err(RuntimeFailure::MalformedBridgeAnswer);
            }
        }
        Ok(LoadAssembly {
            response,
            entries,
            inputs,
            whole,
            continuation,
        })
    }

    pub fn continuation(&self) -> Option<&str> {
        (!self.continuation.is_empty()).then_some(self.continuation.as_str())
    }

    pub fn apply(&mut self, page: bridge::InputContentPage) -> Result<(), RuntimeFailure> {
        if self.continuation.is_empty() || page.receipt.is_some() {
            return Err(RuntimeFailure::MalformedBridgeAnswer);
        }
        for content in page.entries {
            let place = if content.fork_copy {
                Place::ForkCopy
            } else {
                Place::Own
            };
            let index = *self
                .entries
                .get(&(place, content.sequence))
                .ok_or(RuntimeFailure::MalformedBridgeAnswer)?;
            let entry = match place {
                Place::ForkCopy => self
                    .response
                    .fork_copy
                    .as_mut()
                    .and_then(|copy| copy.entries.get_mut(index)),
                Place::Own => self.response.entries.get_mut(index),
            }
            .ok_or(RuntimeFailure::MalformedBridgeAnswer)?;
            if content.first_part_index != entry.parts_json.len() as i64 {
                return Err(RuntimeFailure::MalformedBridgeAnswer);
            }
            entry.parts_json.extend(content.parts_json);
            if part_bytes(&entry.parts_json) > entry.content_bytes {
                return Err(RuntimeFailure::MalformedBridgeAnswer);
            }
        }
        for content in page.contents {
            let index = *self
                .inputs
                .get(&content.runtime_input_id)
                .ok_or(RuntimeFailure::MalformedBridgeAnswer)?;
            let input = self
                .response
                .inputs
                .get_mut(index)
                .ok_or(RuntimeFailure::MalformedBridgeAnswer)?;
            let held = input.content_json.get_or_insert_with(String::new);
            let given_whole = self.whole.contains(&content.runtime_input_id);
            match content.content_offset {
                None if !given_whole
                    && held.is_empty()
                    && content.content_json.len() as i64 == input.content_bytes =>
                {
                    held.push_str(&content.content_json);
                    self.whole.insert(content.runtime_input_id);
                }
                Some(offset) if !given_whole && offset == held.len() as i64 => {
                    held.push_str(&content.content_json)
                }
                None | Some(_) => return Err(RuntimeFailure::MalformedBridgeAnswer),
            }
            if held.len() as i64 > input.content_bytes {
                return Err(RuntimeFailure::MalformedBridgeAnswer);
            }
        }
        self.continuation = page.continuation;
        Ok(())
    }

    pub fn finish(self) -> Result<bridge::LoadContextResponse, RuntimeFailure> {
        if !self.continuation.is_empty() {
            return Err(RuntimeFailure::MalformedBridgeAnswer);
        }
        let fork_entries = self
            .response
            .fork_copy
            .as_ref()
            .map_or(&[][..], |copy| copy.entries.as_slice());
        let entries_whole = fork_entries
            .iter()
            .chain(&self.response.entries)
            .all(|entry| part_bytes(&entry.parts_json) == entry.content_bytes);
        let inputs_whole = self.response.inputs.iter().all(|input| {
            input.content_json.as_deref().map_or(0, str::len) as i64 == input.content_bytes
        });
        if !entries_whole || !inputs_whole {
            return Err(RuntimeFailure::MalformedBridgeAnswer);
        }
        Ok(self.response)
    }
}

fn part_bytes(parts: &[String]) -> i64 {
    parts.iter().map(|part| part.len() as i64).sum()
}
