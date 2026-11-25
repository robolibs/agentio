/// Machine identity metadata.
pub mod machine;
/// Bidirectional machine-name mappings.
pub mod table;
/// Topic normalization and participant qualification.
pub mod topic;

pub use machine::Machine;
pub use table::NameTable;
pub use topic::{
    RESERVED_PREFIX, is_reserved, normalize_topic, qualify_participant_topic, topic_under,
};
