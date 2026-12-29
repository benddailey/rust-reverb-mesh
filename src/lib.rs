//! reverb-mesh: the Laravel for Rust Reverb server, forked, and scaled across a mesh of peer servers.
//!
//! [`register`] replaces the framework's `reverb:start` command with this crate's.

// The forked server calls rustls's `builder()`, as upstream does; deprecated since the rustls this crate resolves.
#![allow(deprecated)]

mod mesh;
mod server;

pub use server::register;

// The forked server refers to the framework's internals as `crate::config`, `crate::crypt`, and so on, as it does
// upstream, where the crate is the framework itself.
pub(crate) use laravel_console::console;
pub(crate) use laravel_core::*;
// Only a forked test refers to the server as `crate::reverb`.
#[cfg(test)]
use server as reverb;

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn register_replaces_the_frameworks_reverb_start() {
        use laravel::testing::MakesConsoleRequests as _;
        let app = laravel::Application::configure()
            .replace_env(laravel::config::Env::default())
            .with_commands(|commands, _| crate::register(commands))
            .create();
        app.command("reverb:start --help")
            .await
            .assert_successful()
            .assert_output_contains("REVERB_SCALING");
    }
}
