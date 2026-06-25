#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Entry {        //represent a key-value pair or a deletion, either a live value or a tombstone
    Value(Vec<u8>),
    Tombstone,          //if key is deleted or not
}   