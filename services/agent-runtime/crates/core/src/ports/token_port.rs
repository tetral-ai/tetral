use crate::answers::Role;
use crate::ids::BearerToken;

pub trait TokenPort: Clone + Send + Sync + 'static {
    fn outbound_token(&self) -> BearerToken;

    fn runtime_id(&self) -> &str;

    fn role_of(&self, token: &BearerToken) -> Option<Role>;
}
