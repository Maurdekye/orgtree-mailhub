//! Wire DTOs matching the Orgtree Mail hub 2.10.0 protocol.

pub mod mail;
pub mod presence;
pub mod profile;
pub mod safety;
pub mod sync;
pub mod threads;
pub mod tokens;
pub mod transfers;

pub use mail::*;
pub use presence::*;
pub use profile::*;
pub use safety::*;
pub use sync::*;
pub use threads::*;
pub use tokens::*;
pub use transfers::*;
