#![deny(warnings, clippy::all, clippy::pedantic)]

use scc as _;

#[cfg(test)]
mod hash_index;

#[cfg(test)]
mod hash_map;

#[cfg(test)]
mod tree_index;
