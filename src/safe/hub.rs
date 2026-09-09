use super::Endpoint;

/// The center side of a fixed set of independent safe links.
///
/// A hub has no membership mutation or aggregate send/receive operation. Its
/// stable peer indices expose the unchanged endpoint capability for one link
/// at a time.
pub struct Hub<A, B> {
    peers: Vec<Endpoint<A, B>>,
}

impl<A, B> Hub<A, B> {
    pub(super) const fn new(peers: Vec<Endpoint<A, B>>) -> Self {
        Self { peers }
    }

    /// Number of fixed peers created with this hub.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.peers.len()
    }

    /// Whether this hub has no peers.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.peers.is_empty()
    }

    /// Get the center endpoint for one stable peer index.
    ///
    /// `None` means that `index` is outside this hub. A present endpoint can
    /// still read `None` when that peer's slot is empty.
    #[must_use]
    pub fn peer(&self, index: usize) -> Option<&Endpoint<A, B>> {
        self.peers.get(index)
    }
}
