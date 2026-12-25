// Embeds the Go Lua scripts that the native state runtime executes, so the Rust
// service runs byte-for-byte the scripts the Go queue and state store run.
// The Go sources are the single source of truth; there is no checked-in copy.
use std::{env, fs, path::PathBuf};

fn lua_root() -> PathBuf {
    PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap())
        .join("../../../pkg/execution/state/redis_state/lua")
}

fn out_dir() -> PathBuf {
    PathBuf::from(env::var_os("OUT_DIR").unwrap())
}

fn main() {
    // Go loads these as they are: none has an include directive.
    for name in [
        "new.lua",
        "saveResponse.lua",
        "savePending.lua",
        "updateMetadata.lua",
        "setStatus.lua",
    ] {
        copy(name);
    }
    enqueue();
}

fn copy(name: &str) {
    let source = lua_root().join(name);
    println!("cargo:rerun-if-changed={}", source.display());
    let body = fs::read(source).expect("Go state script is required");
    fs::write(out_dir().join(name), body).unwrap();
}

// Go expands each `-- $include(name.lua)` directive in queue/enqueue.lua with the
// contents of includes/name.lua (every occurrence, single pass) before loading
// the script into Redis. Do the same here.
fn enqueue() {
    let root = lua_root();
    let path = root.join("queue/enqueue.lua");
    println!("cargo:rerun-if-changed={}", path.display());
    let mut expanded = fs::read_to_string(path).expect("queue/enqueue.lua is required");
    for name in [
        "update_pointer_score.lua",
        "ends_with.lua",
        "update_account_queues.lua",
        "get_partition_item.lua",
        "enqueue_to_partition.lua",
        "update_backlog_pointer.lua",
    ] {
        let path = root.join("includes").join(name);
        println!("cargo:rerun-if-changed={}", path.display());
        let body = fs::read_to_string(path).expect("enqueue include is required");
        expanded = expanded.replace(&format!("-- $include({name})"), &body);
    }
    fs::write(out_dir().join("enqueue.lua"), expanded).unwrap();
}
