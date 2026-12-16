//! Preserve the registrar's zeroizing request and response owners.
use std::fmt;
use zeroize::Zeroizing;

/// Opaque owned plaintext, zeroized on drop.
pub struct SecretBytes(Zeroizing<Vec<u8>>);

impl SecretBytes {
    /// Take ownership of plaintext bytes.
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(Zeroizing::new(bytes))
    }

    /// Fill preallocated zeroizing storage, including on a producer error.
    pub fn try_fill<E>(
        capacity: usize,
        fill: impl FnOnce(&mut Vec<u8>) -> Result<(), E>,
    ) -> Result<Self, E> {
        let mut value = Self::new(Vec::with_capacity(capacity));
        fill(&mut value.0)?;
        Ok(value)
    }

    /// Borrow plaintext for internal use by the payload owner.
    pub fn expose_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for SecretBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretBytes(..)")
    }
}
