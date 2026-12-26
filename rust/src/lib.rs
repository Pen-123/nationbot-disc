//! NationBot Rust prototype library: models, document store, game logic.
//! The binary (`nationbot-rs`) wires these to Discord via poise/serenity.

pub mod db;
pub mod exec;
pub mod game;
pub mod models;
pub mod provinces;
pub mod timeutil;
