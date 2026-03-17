# Rust Concepts — Lessons from KafkaWorkflow

## RUST_BACKTRACE and Unsafe Precondition Violations

### The Bug

When running KafkaWorkflow on Rust 1.78+, the application crashes with:

```
unsafe precondition violated: slice::from_raw_parts requires pointer to be
aligned and non-null, and the total size of the slice not to exceed `isize::MAX`
```

The crash originates in `rdkafka-0.36.2/src/groups.rs` line 88, inside the
`GroupInfo::members()` method.

Setting `RUST_BACKTRACE=1` makes the crash disappear. This is not a fix — it
masks the underlying undefined behavior.

---

### What is `RUST_BACKTRACE`?

`RUST_BACKTRACE` is an environment variable that controls whether Rust prints a
stack trace when a program panics.

| Value | Behavior |
|-------|----------|
| unset | No backtrace on panic |
| `1` | Print backtrace on panic |
| `full` | Print backtrace with full symbols (including inlined frames) |

When set, the Rust runtime initializes backtrace infrastructure at startup:
symbol resolution tables, debug info parsing, and platform-specific unwinding
setup. This changes the process memory layout — allocations shift, stack frames
grow, and timing of operations changes subtly.

---

### What is Undefined Behavior (UB)?

Undefined Behavior is code that violates the language's safety contract. The
compiler assumes UB never happens, so when it does, *anything* can occur:

- Works perfectly (the most dangerous outcome — hides the bug)
- Crashes immediately
- Corrupts unrelated data
- Behaves differently across runs, platforms, or optimization levels

The key insight: **UB is not deterministic**. Any environmental change — a new
env var, different allocation patterns, compiler flags, time of day — can flip
whether UB manifests as a crash or runs silently.

---

### Why `RUST_BACKTRACE=1` "Fixes" the Crash

It doesn't fix anything. Here's what actually happens:

1. **Without `RUST_BACKTRACE`**: The Rust runtime does minimal startup. When
   librdkafka returns a consumer group with 0 members, the C struct has
   `members = NULL, member_cnt = 0`. rdkafka 0.36 calls
   `slice::from_raw_parts(NULL, 0)` — UB. The precondition check fires and
   aborts.

2. **With `RUST_BACKTRACE=1`**: The runtime initializes backtrace support early.
   This shifts memory layout. One of these effects occurs:
   - The Kafka poll happens at a slightly different time, and the group
     now has members (non-null pointer)
   - The allocator places the struct at a different address that coincidentally
     satisfies alignment checks
   - Thread scheduling changes mean the problematic code path isn't hit

This is textbook UB behavior — the bug is always there, but environmental
changes determine whether it's observable.

---

### `slice::from_raw_parts` Safety Contract

```rust
pub unsafe fn from_raw_parts<'a, T>(data: *const T, len: usize) -> &'a [T]
```

The caller must guarantee:
1. `data` is non-null (even if `len == 0`)
2. `data` is properly aligned for type `T`
3. `data` points to `len` consecutive initialized values of `T`
4. The total size (`len * size_of::<T>()`) does not exceed `isize::MAX`
5. The memory is not mutated for the lifetime `'a`

**The zero-length trap**: Many C APIs return NULL when a collection is empty.
Rust's `slice::from_raw_parts` still requires a valid, aligned, non-null pointer
even for a zero-length slice. The correct pattern is:

```rust
// WRONG — UB when ptr is NULL, even with len 0
slice::from_raw_parts(ptr, len)

// CORRECT — guard against NULL
if ptr.is_null() {
    &[]
} else {
    slice::from_raw_parts(ptr, len)
}

// ALSO CORRECT — use NonNull
NonNull::new(ptr)
    .map(|p| slice::from_raw_parts(p.as_ptr(), len))
    .unwrap_or(&[])
```

---

### Rust's UB Detection Timeline

Rust has progressively tightened enforcement of unsafe contracts:

| Version | Change |
|---------|--------|
| < 1.78 | No runtime checks. `slice::from_raw_parts(NULL, 0)` silently works |
| 1.78 | Added `assert_unsafe_precondition!` — checks run in debug builds |
| 1.81+ | Checks enabled in more build configurations |
| 1.84+ | `ub_checks` cfg flag controls checking; may run in release builds |

Code that has always been UB suddenly starts crashing when you upgrade Rust.
This is Rust doing its job — surfacing latent bugs that were always there.

---

### The Actual Fix

The fix in rdkafka (merged in master, available in 0.37+) is a 3-line null
check:

```rust
// Before (0.36.2) — UB when members is NULL
pub fn members(&self) -> &[GroupMemberInfo] {
    unsafe {
        slice::from_raw_parts(
            self.0.members as *const GroupMemberInfo,
            self.0.member_cnt as usize,
        )
    }
}

// After (0.37+) — safe
pub fn members(&self) -> &[GroupMemberInfo] {
    if self.0.members.is_null() {
        return &[];
    }
    unsafe {
        slice::from_raw_parts(
            self.0.members as *const GroupMemberInfo,
            self.0.member_cnt as usize,
        )
    }
}
```

**Resolution**: Upgraded from `rdkafka = "0.36"` to `rdkafka = "0.39"` in
`Cargo.toml`. All 98 tests pass.

---

### General Lessons

1. **Never use env vars as "fixes" for crashes**. If `RUST_BACKTRACE=1` changes
   whether your code crashes, you have UB. Find the root cause.

2. **Null + zero-length is still UB in Rust**. When wrapping C APIs that return
   NULL for empty collections, always add a null check before
   `slice::from_raw_parts`.

3. **Upgrade Rust regularly**. Newer versions catch bugs that older versions
   silently accepted. A crash on upgrade is a gift — it shows you a bug that
   was always there.

4. **Keep dependencies updated**. `rdkafka` 0.36 had this latent UB for years.
   The fix was trivial but required someone to hit it on a newer Rust version.

5. **`unsafe` blocks require paranoia**. Every `unsafe` call should have a
   comment explaining why the safety contract is satisfied, and what
   preconditions the caller guarantees.

---

## Other Rust Concepts in This Project

### `Arc<RwLock<T>>` — Shared Mutable State

KafkaWorkflow uses `Arc<RwLock<DashboardState>>` to share topology data between
the collector thread (writer) and HTTP handlers (readers).

- `Arc` — atomic reference counting for shared ownership across threads
- `RwLock` — multiple concurrent readers OR one exclusive writer
- Prefer `RwLock` over `Mutex` when reads vastly outnumber writes (as in a
  dashboard where many browsers read, one collector writes)

### `include_str!` — Compile-Time Embedding

The frontend HTML is embedded into the binary at compile time:

```rust
const INDEX_HTML: &str = include_str!(concat!(env!("OUT_DIR"), "/index.html"));
```

This means:
- No filesystem dependency at runtime — single binary deployment
- Frontend changes require `cargo build` (triggers `build.rs`)
- The string is baked into the `.rodata` section of the ELF/Mach-O binary

### Feature Flags — `cmake-build` and `ssl`

```toml
rdkafka = { version = "0.39", features = ["cmake-build", "ssl"] }
```

- `cmake-build`: Compiles librdkafka from source using cmake (no system
  dependency required)
- `ssl`: Enables TLS/SASL support for secure Kafka connections
- Without `cmake-build`, you'd need `librdkafka` installed system-wide

### `thiserror` — Ergonomic Error Types

```rust
#[derive(Debug, thiserror::Error)]
pub enum KfwError {
    #[error("Kafka error: {0}")]
    Kafka(#[from] rdkafka::error::KafkaError),
    #[error("Config error: {0}")]
    Config(String),
    // ...
}
```

The `#[from]` attribute auto-generates `From` impls, enabling the `?` operator
for error propagation. `#[error("...")]` generates `Display` impls.
