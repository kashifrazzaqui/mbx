pub mod cli;
pub mod daemon;
pub mod doctor;
pub mod hooks;
pub mod launcher;
pub mod session;
pub mod watch;

pub const SKILL_MD: &str = include_str!("../../../skills/mbx/SKILL.md");
