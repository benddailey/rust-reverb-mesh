//! A minimal app whose `reverb:start` is this crate's, scaled across `REVERB_SCALING`.
//!
//! ```text
//! cargo run --example app -- reverb:start --port 8080
//! ```

use std::process::ExitCode;

fn main() -> ExitCode {
    laravel::Application::configure()
        .with_commands(|commands, _| reverb_mesh::register(commands))
        .run()
}
