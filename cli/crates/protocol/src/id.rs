use crate::field::{NulFree, Text, TextRule};

pub type Id = Text<NulFree>;

pub type SafeId = Text<Safe>;

pub enum Safe {}

impl TextRule for Safe {
    const NAME: &'static str = "identity without '/' that is not '.' or '..'";
    fn accepts(text: &str) -> bool {
        NulFree::accepts(text) && !text.contains('/') && text != "." && text != ".."
    }
}

impl SafeId {
    pub fn to_id(&self) -> Id {
        Id::new(self.as_str()).expect("a safe identity is an identity")
    }
}
