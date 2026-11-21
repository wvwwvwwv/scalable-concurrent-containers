#![deny(warnings, clippy::all, clippy::pedantic)]

#[cfg(test)]
use std::sync::Mutex;

use scc as _;

#[cfg(test)]
mod exp;

#[cfg(test)]
mod oom;

#[cfg(test)]
pub(crate) static SERIALIZER: Mutex<()> = Mutex::new(());
