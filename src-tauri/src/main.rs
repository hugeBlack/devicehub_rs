// Prevents an extra console window on Windows in release builds. In debug the
// console stays so tracing output is visible.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

fn main() {
    devicehub_lib::run()
}
