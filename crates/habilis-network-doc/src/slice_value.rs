//! The value of a held slice.

use serde_json::Value;

use crate::chunk_pointer::ChunkPointer;

/// What the slice value needs of the value it holds: whether it is `null`, and a way to move it out and
/// leave `null`. A store holds a JSON value, and a proof holds a byte.
pub(crate) trait Body: Clone {
    /// Whether the value is `null`, the value of a tombstone.
    fn is_null(&self) -> bool;
    /// Moves the value out and leaves `null` in its place.
    fn take_out(&mut self) -> Self;
}

impl Body for Value {
    fn is_null(&self) -> bool {
        Value::is_null(self)
    }

    fn take_out(&mut self) -> Self {
        self.take()
    }
}

/// What a slice holds: the value itself, a pointer to a chunked value that is not here yet, or a
/// chunked value with its pointer. An inline value is an object, or `null` for a tombstone.
#[derive(Debug)]
pub(crate) enum SliceValue<Content = Value> {
    Inline(Content),
    /// A pointer to a chunked value that is not fetched yet. `last` is the last complete value of the author, which
    /// a reader keeps seeing until the new value is whole. It is `None` for the first version of an author, and a
    /// reader sees nothing of the author then.
    Pointer {
        pointer: ChunkPointer,
        last: Option<Content>,
    },
    /// The value of a chunked slice, read whole. The signed frame of the slice names the pointer.
    Chunked {
        pointer: ChunkPointer,
        value: Content,
    },
}

impl<Content: Body> SliceValue<Content> {
    /// Whether the slice is a tombstone.
    pub(crate) fn is_tombstone(&self) -> bool {
        matches!(self, Self::Inline(value) if value.is_null())
    }

    /// The value that a reader of the view sees, or `None` when a reader sees nothing of the author: a pointer that
    /// is not fetched, and has no complete value before it.
    pub(crate) fn to_value(&self) -> Option<Content> {
        match self {
            Self::Inline(value) | Self::Chunked { value, .. } => Some(value.clone()),
            Self::Pointer { last, .. } => last.clone(),
        }
    }

    /// The value, when the slice holds it whole.
    pub(crate) fn resolved(&self) -> Option<&Content> {
        match self {
            Self::Inline(value) | Self::Chunked { value, .. } => Some(value),
            Self::Pointer { .. } => None,
        }
    }

    /// The pointer, when the slice has one.
    pub(crate) fn pointer(&self) -> Option<&ChunkPointer> {
        match self {
            Self::Inline(_) => None,
            Self::Pointer { pointer, .. } | Self::Chunked { pointer, .. } => Some(pointer),
        }
    }

    /// Takes the last complete value out of the slice, which a new version is about to replace. A tombstone has none.
    pub(crate) fn take_complete(&mut self) -> Option<Content> {
        let taken = match self {
            Self::Inline(value) | Self::Chunked { value, .. } => Some(value.take_out()),
            Self::Pointer { last, .. } => last.take(),
        };
        taken.filter(|value| !value.is_null())
    }

    /// Keeps `value`, the whole value that `pointer` names, in place of the pointer that is not fetched, and says whether
    /// it did. It does not when the slice holds another pointer, a pointer that is fetched already, or an inline
    /// value: a newer version replaced the one that `pointer` names. The last complete value is dropped, as the whole
    /// value takes its place.
    pub(crate) fn fetched(&mut self, pointer: ChunkPointer, value: Content) -> bool {
        if !matches!(self, Self::Pointer { pointer: held, .. } if *held == pointer) {
            return false;
        }
        *self = Self::Chunked { pointer, value };
        true
    }

    /// Keeps `value` whole with the pointer that the slice holds, for the author that wrote the value and chunked it
    /// itself. A slice that holds no pointer that is not fetched keeps what it holds.
    pub(crate) fn completed(&mut self, value: Content) {
        if let Self::Pointer { pointer, .. } = *self {
            *self = Self::Chunked { pointer, value };
        }
    }

    /// The value of a slice that a frame of a new version puts in the place of `held`. A pointer to the root
    /// that `held` holds whole keeps the value, so a sweep keeps its chunks; any other pointer keeps the last
    /// complete value of `held` for readers until the new value is whole; an inline value stands alone.
    pub(crate) fn replacing(self, held: Option<&mut Self>) -> Self {
        match (self, held) {
            (
                Self::Pointer { pointer, .. },
                Some(Self::Chunked {
                    pointer: held_pointer,
                    value: held_value,
                }),
            ) if *held_pointer == pointer => Self::Chunked {
                pointer,
                value: held_value.take_out(),
            },
            (Self::Pointer { pointer, .. }, held) => Self::Pointer {
                pointer,
                last: held.and_then(Self::take_complete),
            },
            (value, _) => value,
        }
    }
}

impl SliceValue<Value> {
    /// The value as the slice was signed: the value of an inline slice, and the pointer of a chunked one.
    pub(crate) fn signed(&self) -> Value {
        match self {
            Self::Inline(value) => value.clone(),
            Self::Pointer { pointer, .. } | Self::Chunked { pointer, .. } => pointer.to_value(),
        }
    }
}

#[cfg(kani)]
mod proofs;
