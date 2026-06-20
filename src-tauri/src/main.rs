// Prevents an extra console window only for Windows release builds.
// Other platforms ignore this Windows-only subsystem attribute.
#![cfg_attr(all(target_os = "windows", not(debug_assertions)), windows_subsystem = "windows")]

fn main() {
    devicehub_lib::run()
}
