//! Schema data container for Venice store key and value schemas.
//!
//! **Java equivalent**: `com.linkedin.venice.schema.SchemaData` and
//! `com.linkedin.venice.schema.SchemaEntry`

use apache_avro::Schema;
use std::collections::HashMap;
use std::sync::Arc;

/// Schema entry holding both the parsed schema and its original JSON string.
///
/// **Java equivalent**: `com.linkedin.venice.schema.SchemaEntry`
#[derive(Debug, Clone)]
pub(crate) struct SchemaEntry {
    id: i32,
    schema_str: Arc<String>,
    schema: Arc<Schema>,
}

impl SchemaEntry {
    pub(crate) fn new(id: i32, schema_str: String, schema: Schema) -> Self {
        Self {
            id,
            schema_str: Arc::new(schema_str),
            schema: Arc::new(schema),
        }
    }

    pub(crate) fn get_id(&self) -> i32 {
        self.id
    }

    pub(crate) fn get_schema(&self) -> &Schema {
        &self.schema
    }

    pub(crate) fn schema_arc(&self) -> Arc<Schema> {
        Arc::clone(&self.schema)
    }

    pub(crate) fn get_schema_str(&self) -> &str {
        &self.schema_str
    }

    pub(crate) fn schema_str_arc(&self) -> Arc<String> {
        Arc::clone(&self.schema_str)
    }
}

/// Schema data container
///
/// **Java equivalent**: `com.linkedin.venice.schema.SchemaData`
/// (RequestBasedMetadata.java line 96, line 442)
#[derive(Debug, Clone)]
pub(crate) struct SchemaData {
    #[allow(dead_code)]
    pub(crate) store_name: String,
    pub(crate) key_schema: Option<SchemaEntry>,
    pub(crate) value_schemas: HashMap<i32, SchemaEntry>,
    pub(crate) max_value_schema_id: i32,
}

impl SchemaData {
    pub(crate) fn new(store_name: String) -> Self {
        Self {
            store_name,
            key_schema: None,
            value_schemas: HashMap::new(),
            max_value_schema_id: -1,
        }
    }

    pub(crate) fn set_key_schema(&mut self, entry: SchemaEntry) {
        self.key_schema = Some(entry);
    }

    pub(crate) fn add_value_schema(&mut self, entry: SchemaEntry) {
        let id = entry.get_id();
        if id > self.max_value_schema_id {
            self.max_value_schema_id = id;
        }
        self.value_schemas.insert(id, entry);
    }

    #[cfg(test)]
    pub(crate) fn get_key_schema(&self) -> Option<&Schema> {
        self.key_schema.as_ref().map(|e| e.get_schema())
    }

    #[allow(dead_code)]
    pub(crate) fn get_key_schema_str(&self) -> Option<&str> {
        self.key_schema.as_ref().map(|e| e.get_schema_str())
    }

    #[cfg(test)]
    pub(crate) fn get_value_schema(&self, id: i32) -> Option<&Schema> {
        self.value_schemas.get(&id).map(|e| e.get_schema())
    }

    pub(crate) fn key_schema_arc(&self) -> Option<Arc<Schema>> {
        self.key_schema.as_ref().map(|e| e.schema_arc())
    }

    pub(crate) fn value_schema_arc(&self, id: i32) -> Option<Arc<Schema>> {
        self.value_schemas.get(&id).map(|e| e.schema_arc())
    }

    #[allow(dead_code)]
    pub(crate) fn key_schema_str_arc(&self) -> Option<Arc<String>> {
        self.key_schema.as_ref().map(|e| e.schema_str_arc())
    }

    pub(crate) fn value_schema_str_arc(&self, id: i32) -> Option<Arc<String>> {
        self.value_schemas.get(&id).map(|e| e.schema_str_arc())
    }

    #[allow(dead_code)]
    pub(crate) fn get_value_schema_str(&self, id: i32) -> Option<&str> {
        self.value_schemas.get(&id).map(|e| e.get_schema_str())
    }

    #[allow(dead_code)]
    pub(crate) fn get_max_value_schema_id(&self) -> i32 {
        self.max_value_schema_id
    }

    /// Find schema ID by comparing schema structure
    pub(crate) fn get_schema_id(&self, schema: &Schema) -> Option<i32> {
        for (id, entry) in &self.value_schemas {
            if entry.get_schema() == schema {
                return Some(*id);
            }
        }
        None
    }
}
