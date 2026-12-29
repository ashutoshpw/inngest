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
        "saveDefer.lua",
        "saveRejectedDefer.lua",
        "setDeferStatus.lua",
        "savePause.lua",
        "deletePause.lua",
    ] {
        copy(name);
    }
    for (name, fenced_name, blocked_reply) in [
        ("new.lua", "directNew.lua", "-3"),
        ("saveResponse.lua", "directSaveResponse.lua", "{-3}"),
        ("savePending.lua", "directSavePending.lua", "-3"),
        ("updateMetadata.lua", "directUpdateMetadata.lua", "-3"),
        ("setStatus.lua", "directSetStatus.lua", "-3"),
        ("saveDefer.lua", "directSaveDefer.lua", "-3"),
        ("saveRejectedDefer.lua", "directSaveRejectedDefer.lua", "-3"),
        ("setDeferStatus.lua", "directSetDeferStatus.lua", "-3"),
        ("savePause.lua", "directSavePause.lua", "-2"),
        ("deletePause.lua", "directDeletePause.lua", "2"),
    ] {
        direct_copy(name, fenced_name, blocked_reply);
    }
    for name in [
        "enqueue",
        "lease",
        "extendLease",
        "requeue",
        "requeueByID",
        "dequeue",
        "removeItem",
        "partitionPeek",
        "partitionLease",
        "partitionRequeue",
        "peek",
        "accountPeek",
        "cleanupEmptyAccount",
        "dropPartitionPointerIfEmpty",
        "configLease",
    ] {
        queue(name);
    }
    queue_direct("enqueue");
    native_queue("wakeRequeued");
}

fn copy(name: &str) {
    let source = lua_root().join(name);
    println!("cargo:rerun-if-changed={}", source.display());
    let body = fs::read(source).expect("Go state script is required");
    fs::write(out_dir().join(name), body).unwrap();
}

// Direct-owner writes use separate script copies so a per-run fence is checked
// atomically without changing any Go-shared script. The store appends the
// fence key after the script's ordinary keys; the original body ignores it.
fn direct_copy(name: &str, output_name: &str, blocked_reply: &str) {
    let source = lua_root().join(name);
    println!("cargo:rerun-if-changed={}", source.display());
    let body = fs::read_to_string(source).expect("Go state script is required");
    let guarded = format!(
        "-- Direct-only run fence.\nlocal directFenceKey = KEYS[#KEYS]\nif redis.call(\"EXISTS\", directFenceKey) ~= 0 then return {blocked_reply} end\n{body}"
    );
    fs::write(out_dir().join(output_name), guarded).unwrap();
}

// Go expands each `-- $include(name.lua)` directive of a queue script with the
// contents of includes/name.lua (every occurrence, single pass) before loading
// the script into Redis (redis_state.go readRedisScripts). Do the same here.
fn queue(name: &str) {
    const OPEN: &str = "-- $include(";
    let root = lua_root();
    let path = root.join(format!("queue/{name}.lua"));
    println!("cargo:rerun-if-changed={}", path.display());
    let source = fs::read_to_string(path).expect("Go queue script is required");
    let mut expanded = source.clone();
    for directive in source.split(OPEN).skip(1) {
        let include = &directive[..directive.find(')').expect("unclosed include")];
        let path = root.join("includes").join(include);
        println!("cargo:rerun-if-changed={}", path.display());
        let body = fs::read_to_string(path).expect("queue include is required");
        expanded = expanded.replace(&format!("{OPEN}{include})"), &body);
    }
    fs::write(out_dir().join(format!("{name}.lua")), expanded).unwrap();
}

fn queue_direct(name: &str) {
    const OPEN: &str = "-- $include(";
    let root = lua_root();
    let path = root.join(format!("queue/{name}.lua"));
    println!("cargo:rerun-if-changed={}", path.display());
    let source = fs::read_to_string(path).expect("Go queue script is required");
    let mut expanded = source.clone();
    for directive in source.split(OPEN).skip(1) {
        let include = &directive[..directive.find(')').expect("unclosed include")];
        let path = root.join("includes").join(include);
        println!("cargo:rerun-if-changed={}", path.display());
        let body = fs::read_to_string(path).expect("queue include is required");
        expanded = expanded.replace(&format!("{OPEN}{include})"), &body);
    }
    let guarded = format!(
        "-- Direct-only enqueue fence.\nlocal directFenceKey = KEYS[#KEYS]\nif redis.call(\"EXISTS\", directFenceKey) ~= 0 then return 3 end\n{expanded}"
    );
    // The Go script reserves KEYS[21] and KEYS[22] for up to two optional
    // indexes. Direct enqueue appends a fence key after the indexes, so with
    // zero or one indexes that fence would otherwise occupy an optional slot
    // and be ZADDed to as if it were an index. #KEYS is 21 + index_count: the
    // base script has 20 keys, then zero to two indexes, then the fence.
    let index_guard = "local directIndexCount = #KEYS - 21\nif directIndexCount < 1 then keyItemIndexA = \"\" end\nif directIndexCount < 2 then keyItemIndexB = \"\" end\n";
    let marker = "-- Add optional indexes.";
    assert_eq!(
        guarded.matches(marker).count(),
        1,
        "Go enqueue script optional-index marker changed"
    );
    let guarded = guarded.replacen(marker, &format!("{index_guard}{marker}"), 1);
    fs::write(out_dir().join(format!("direct-{name}.lua")), guarded).unwrap();
}

// Native-only queue scripts use the same Go helpers while adding guards that
// must not change the scripts shared with legacy workers.
fn native_queue(name: &str) {
    let manifest = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap());
    let source_path = manifest.join(format!("src/lua/{name}.lua"));
    println!("cargo:rerun-if-changed={}", source_path.display());
    let source = fs::read_to_string(&source_path).expect("native queue script is required");
    let root = lua_root();
    const OPEN: &str = "-- $include(";
    let mut expanded = source.clone();
    for directive in source.split(OPEN).skip(1) {
        let include = &directive[..directive.find(')').expect("unclosed include")];
        let path = root.join("includes").join(include);
        println!("cargo:rerun-if-changed={}", path.display());
        let body = fs::read_to_string(path).expect("queue include is required");
        expanded = expanded.replace(&format!("{OPEN}{include})"), &body);
    }
    fs::write(out_dir().join(format!("{name}.lua")), expanded).unwrap();
}
