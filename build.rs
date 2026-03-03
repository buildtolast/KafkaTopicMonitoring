use std::env;
use std::fs;
use std::path::Path;

fn main() {
    let out_dir = env::var("OUT_DIR").unwrap();
    let dest = Path::new(&out_dir).join("index.html");

    let frontend_dir = Path::new("src/frontend");

    // Shell fragments
    let shell_head = fs::read_to_string(frontend_dir.join("shell_head.html"))
        .expect("Failed to read shell_head.html");
    let shell_mid = fs::read_to_string(frontend_dir.join("shell_mid.html"))
        .expect("Failed to read shell_mid.html");
    let shell_foot = fs::read_to_string(frontend_dir.join("shell_foot.html"))
        .expect("Failed to read shell_foot.html");

    // CSS files — order matters for cascade
    let css_files = [
        "variables.css",
        "layout.css",
        "topbar.css",
        "cards.css",
        "sankey.css",
        "dashboard.css",
        "panel.css",
        "broker.css",
        "wizard.css",
        "legend.css",
    ];

    // JS files — order matters for dependencies
    let js_files = [
        "state.js",
        "utils.js",
        "websocket.js",
        "sankey.js",
        "dashboard.js",
        "panel.js",
        "broker.js",
        "wizard.js",
        "app.js",
        "init.js",
    ];

    let mut output = String::new();

    // HEAD: doctype, meta, <style> opener
    output.push_str(&shell_head);

    // CSS
    for css in &css_files {
        let path = frontend_dir.join("styles").join(css);
        if path.exists() {
            let content = fs::read_to_string(&path)
                .unwrap_or_else(|_| panic!("Failed to read {}", path.display()));
            output.push_str(&format!("\n/* === {} === */\n", css));
            output.push_str(&content);
        } else {
            output.push_str(&format!("\n/* === {} (pending) === */\n", css));
        }
    }

    // MID: </style>, body, <script> opener
    output.push_str(&shell_mid);

    // JS
    for js in &js_files {
        let path = frontend_dir.join("js").join(js);
        if path.exists() {
            let content = fs::read_to_string(&path)
                .unwrap_or_else(|_| panic!("Failed to read {}", path.display()));
            output.push_str(&format!("\n// === {} === //\n", js));
            output.push_str(&content);
        } else {
            output.push_str(&format!("\n// === {} (pending) === //\n", js));
        }
    }

    // FOOT: </script></body></html>
    output.push_str(&shell_foot);

    fs::write(&dest, &output).expect("Failed to write index.html");

    // Re-run build if frontend files change
    println!("cargo:rerun-if-changed=src/frontend/");
}
