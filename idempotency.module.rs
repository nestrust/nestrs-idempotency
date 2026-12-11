use crate::{IdempotencyStore, InMemoryIdempotencyStore};
use nest_core::{
    injector::instance_wrapper::InjectionToken,
    interfaces::module_definition_interface::{ModuleDefinition, ModuleMetadata, NativeProvider},
};
use std::sync::Arc;

#[derive(Default)]
pub struct IdempotencyModule;

pub struct IdempotencyStorage(pub Arc<dyn IdempotencyStore>);

impl IdempotencyModule {
    pub fn for_root(store: Option<Arc<dyn IdempotencyStore>>) -> ModuleDefinition {
        let mut metadata = ModuleMetadata::new::<Self>("IdempotencyModule");
        let token = InjectionToken::of::<IdempotencyStorage>();
        let store = store.unwrap_or_else(|| Arc::new(InMemoryIdempotencyStore::default()));
        metadata.providers.push(NativeProvider::value(
            token.clone(),
            "IdempotencyStorage",
            Arc::new(IdempotencyStorage(store)),
        ));
        metadata.exports.push(token);
        ModuleDefinition::dynamic_module(metadata)
    }
}
