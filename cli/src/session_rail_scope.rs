//! Read the per-session statute set compiled by `Tightbeam.Rails`.
//!
//! The shared Elixir `Tightbeam.RailScope` matcher runs once when the session
//! workdir sidecar is provisioned. Hooks use this small reader only after the
//! statute's own pattern or action has matched, so an unrelated call never
//! depends on the sidecar or a runtime lookup.

use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value;

const SCOPE_FILE: &str = ".tightbeam-rail-scope.json";
const SESSION_FILE: &str = ".tightbeam-session";
const SESSION_WORKDIR_ENV: &str = "TIGHTBEAM_SESSION_WORKDIR";
const TEST_ROOT_ENV: &str = "TIGHTBEAM_TEST_ROOT";

/// Return success only when this statute appears in the calling session's
/// compiled scope set. An anchor captured by the adapter takes precedence, and
/// resolves to the nearest session marker above it; otherwise use the nearest
/// marker above the hook process cwd. Event cwd fields never select the scope.
///
/// Under a test root (F1, wi_34a7be66; Step 2 R2) the search never leaves it:
/// the start must lie canonically within the root and only ancestors within it
/// are searched, by the same containment the bounded dispatch walks use.
pub fn run(args: &[String]) -> Result<bool, String> {
    let hook_cwd = env::current_dir()
        .map_err(|error| format!("could not resolve calling session workdir: {error}"))?;
    let explicit_path = env::var_os(SESSION_WORKDIR_ENV);
    let test_root = env::var_os(TEST_ROOT_ENV).map(PathBuf::from);
    let session_workdir = resolve_session_workdir(
        &hook_cwd,
        explicit_path.as_deref().map(Path::new),
        test_root.as_deref(),
    )?;
    run_in(&session_workdir, args)
}

fn run_in(session_workdir: &Path, args: &[String]) -> Result<bool, String> {
    let [flag, statute] = args else {
        return Err("usage: tightbeam rail-scope-check --statute <qualified-name>".to_owned());
    };
    if flag != "--statute" || statute.is_empty() {
        return Err("usage: tightbeam rail-scope-check --statute <qualified-name>".to_owned());
    }

    compiled_statute_matches(session_workdir, statute)
}

fn resolve_session_workdir(
    hook_cwd: &Path,
    explicit_session_workdir: Option<&Path>,
    test_root: Option<&Path>,
) -> Result<PathBuf, String> {
    let explicit_path = explicit_session_workdir.filter(|path| !path.as_os_str().is_empty());

    match explicit_path {
        Some(path) => find_explicit_session_workdir(path, test_root),
        None => session_workdir_at_or_above(hook_cwd, "hook working directory", test_root),
    }
}

fn find_explicit_session_workdir(path: &Path, test_root: Option<&Path>) -> Result<PathBuf, String> {
    if path.as_os_str().is_empty() || !path.is_absolute() {
        return Err(format!(
            "{SESSION_WORKDIR_ENV} must name an absolute session workdir"
        ));
    }

    session_workdir_at_or_above(path, SESSION_WORKDIR_ENV, test_root)
}

fn session_workdir_at_or_above(
    start_dir: &Path,
    source: &str,
    test_root: Option<&Path>,
) -> Result<PathBuf, String> {
    let mut start_dir = start_dir
        .canonicalize()
        .map_err(|error| format!("could not resolve {source}: {error}"))?;
    let not_found = |start: &Path| {
        format!(
            "no {SESSION_FILE} was found at or above {source} {}",
            start.display()
        )
    };

    // A start outside the test root (a symlink in it that resolves outside
    // included) finds nothing; nothing above the root is ever searched.
    let test_root = match test_root {
        Some(root) => {
            let Some((canonical_start, canonical_root)) =
                crate::base_dir::canonical_dirs_within_test_root(&start_dir, root)
            else {
                return Err(not_found(&start_dir));
            };
            start_dir = canonical_start;
            Some(canonical_root)
        }
        None => None,
    };

    for directory in start_dir.ancestors().take_while(|directory| {
        test_root
            .as_ref()
            .is_none_or(|root| directory.starts_with(root))
    }) {
        let marker = directory.join(SESSION_FILE);

        match fs::symlink_metadata(&marker) {
            Ok(metadata) if metadata.file_type().is_file() => {
                return Ok(directory.to_path_buf());
            }
            Ok(_) => {
                return Err(format!(
                    "{SESSION_FILE} at {} is not a regular file",
                    marker.display()
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!("could not inspect {}: {error}", marker.display()));
            }
        }
    }

    Err(not_found(&start_dir))
}

fn compiled_statute_matches(session_workdir: &Path, statute: &str) -> Result<bool, String> {
    let path = session_workdir.join(SCOPE_FILE);
    if !path.is_file() {
        return Err(format!(
            "{SCOPE_FILE} was not found in calling session workdir {}",
            session_workdir.display()
        ));
    }

    let bytes = fs::read_to_string(&path)
        .map_err(|error| format!("could not read {}: {error}", path.display()))?;
    let document: Value = serde_json::from_str(&bytes)
        .map_err(|error| format!("invalid {}: {error}", path.display()))?;
    let statutes = document
        .get("statutes")
        .and_then(Value::as_array)
        .ok_or_else(|| format!("{} has no statute array", path.display()))?;

    for item in statutes {
        if !item.is_string() {
            return Err(format!("{} has a non-string statute name", path.display()));
        }
    }

    Ok(statutes.iter().any(|item| item.as_str() == Some(statute)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temporary_workdir() -> PathBuf {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock follows epoch")
            .as_nanos();
        std::env::temp_dir().join(format!("tightbeam-rail-scope-{suffix}"))
    }

    fn write_scope(workdir: &Path, archetype: &str, statutes: &[&str]) {
        fs::create_dir_all(workdir).expect("create session workdir");
        fs::write(workdir.join(SESSION_FILE), "fixture-session")
            .expect("write fixture session marker");
        let document = serde_json::json!({
            "archetype": archetype,
            "statutes": statutes,
        });
        fs::write(
            workdir.join(SCOPE_FILE),
            serde_json::to_string(&document).expect("serialize session scope"),
        )
        .expect("write session scope");
    }

    fn run_from_hook_cwd(hook_cwd: &Path, statute: &str) -> Result<bool, String> {
        let args = ["--statute".to_owned(), statute.to_owned()];
        let session_workdir = resolve_session_workdir(hook_cwd, None, None)?;
        run_in(&session_workdir, &args)
    }

    fn run_for_explicit_session(
        hook_cwd: &Path,
        session_workdir: &Path,
        statute: &str,
    ) -> Result<bool, String> {
        let args = ["--statute".to_owned(), statute.to_owned()];
        let session_workdir = resolve_session_workdir(hook_cwd, Some(session_workdir), None)?;
        run_in(&session_workdir, &args)
    }

    #[test]
    fn substrate_session_outside_tool_cwd_is_not_denied_by_its_scope() {
        let root = temporary_workdir();
        let session_workdir = root.join("substrate-session");
        let caller_project = session_workdir.join("repo/src");
        let tool_cwd = root.join("other-session/repo");
        write_scope(&session_workdir, "local-worker", &[]);
        write_scope(
            &tool_cwd,
            "agentic-engineering.coder",
            &["agentic-engineering.no-git-stash"],
        );
        fs::create_dir_all(&caller_project).expect("create caller project subdirectory");

        assert!(
            !run_for_explicit_session(
                &tool_cwd,
                &caller_project,
                "agentic-engineering.no-git-stash"
            )
            .expect("substrate session does not match the kungfu statute")
        );

        fs::remove_dir_all(root).expect("remove workdir");
    }

    #[test]
    fn nested_kungfu_session_uses_its_scope_instead_of_the_outer_workdir() {
        let root = temporary_workdir();
        let outer_session_workdir = root.join("substrate-session");
        let session_workdir = outer_session_workdir.join("nested-kungfu-session");
        let caller_project = session_workdir.join("repo/src");
        let event_cwd = outer_session_workdir.join("repo");
        write_scope(&outer_session_workdir, "local-worker", &[]);
        write_scope(
            &session_workdir,
            "agentic-engineering.coder",
            &["agentic-engineering.no-git-stash"],
        );
        fs::create_dir_all(&caller_project).expect("create caller project subdirectory");
        fs::create_dir_all(&event_cwd).expect("create event working directory");

        assert!(
            run_for_explicit_session(
                &event_cwd,
                &caller_project,
                "agentic-engineering.no-git-stash"
            )
            .expect("caller session includes the kungfu statute")
        );

        fs::remove_file(session_workdir.join(SCOPE_FILE)).expect("remove nested scope sidecar");
        assert!(
            run_for_explicit_session(
                &event_cwd,
                &caller_project,
                "agentic-engineering.no-git-stash"
            )
            .expect_err("a missing nested scope must not borrow the outer session sidecar")
            .contains("not found in calling session workdir")
        );

        fs::remove_dir_all(root).expect("remove workdir");
    }

    #[test]
    fn a_subdirectory_uses_the_nearest_session_sidecar() {
        let root = temporary_workdir();
        let session_workdir = root.join("session");
        let hook_cwd = session_workdir.join("repo/src");
        write_scope(
            &session_workdir,
            "agentic-engineering.coder",
            &["agentic-engineering.no-git-stash"],
        );
        fs::create_dir_all(&hook_cwd).expect("create hook subdirectory");

        assert!(
            run_from_hook_cwd(&hook_cwd, "agentic-engineering.no-git-stash")
                .expect("a subdirectory finds its session root sidecar")
        );

        fs::remove_dir_all(root).expect("remove workdir");
    }

    #[test]
    fn an_explicit_session_root_overrides_a_matching_hook_working_directory() {
        let root = temporary_workdir();
        let substrate_session = root.join("substrate-session");
        let other_session = root.join("other-session");
        write_scope(&substrate_session, "local-worker", &[]);
        write_scope(
            &other_session,
            "agentic-engineering.coder",
            &["agentic-engineering.no-git-stash"],
        );

        assert!(
            !run_for_explicit_session(
                &other_session,
                &substrate_session,
                "agentic-engineering.no-git-stash"
            )
            .expect("explicit caller root selects the substrate scope")
        );

        fs::remove_dir_all(root).expect("remove workdir");
    }

    #[test]
    fn an_empty_explicit_session_root_falls_back_to_nearest_marker() {
        let root = temporary_workdir();
        let session_workdir = root.join("session");
        let hook_cwd = session_workdir.join("repo/src");
        write_scope(
            &session_workdir,
            "agentic-engineering.coder",
            &["agentic-engineering.no-git-stash"],
        );
        fs::create_dir_all(&hook_cwd).expect("create hook subdirectory");

        let session_workdir =
            resolve_session_workdir(&hook_cwd, Some(Path::new("")), None).expect("empty is absent");
        assert!(
            run_in(
                &session_workdir,
                &[
                    "--statute".to_owned(),
                    "agentic-engineering.no-git-stash".to_owned()
                ]
            )
            .expect("fallback reads nearest session scope")
        );

        fs::remove_dir_all(root).expect("remove workdir");
    }

    #[test]
    fn missing_or_malformed_session_scope_does_not_supply_a_statute_set() {
        let root = temporary_workdir();
        fs::create_dir_all(&root).expect("create workdir");

        assert!(compiled_statute_matches(&root, "named-statute").is_err());

        fs::write(root.join(SCOPE_FILE), "not json").expect("write malformed scope");
        assert!(compiled_statute_matches(&root, "named-statute").is_err());

        fs::write(
            root.join(SCOPE_FILE),
            r#"{"archetype":"agentic-engineering.coder"}"#,
        )
        .expect("write old scope schema");
        assert!(compiled_statute_matches(&root, "named-statute").is_err());

        fs::write(
            root.join(SCOPE_FILE),
            r#"{"archetype":"agentic-engineering.coder","statutes":[17]}"#,
        )
        .expect("write malformed statute set");
        assert!(compiled_statute_matches(&root, "named-statute").is_err());

        fs::remove_dir_all(root).expect("remove workdir");
    }

    // Step 2 R2: with a test root, the marker walk is bounded by canonical
    // containment. Each fixture lives in the suite's own temp tree; the "root"
    // is a directory inside it, so the decoy above it is still test-owned.
    fn bounded_fixture() -> (PathBuf, PathBuf) {
        let fixture = temporary_workdir();
        let root = fixture.join("root");
        fs::create_dir_all(&root).expect("create test root");
        (fixture, root)
    }

    #[test]
    fn r2_t1_a_marker_above_the_test_root_is_never_selected() {
        let (fixture, root) = bounded_fixture();
        write_scope(&fixture, "decoy", &["decoy.statute"]);
        let start = root.join("work");
        fs::create_dir_all(&start).expect("create start inside the root");

        let refused = resolve_session_workdir(&start, None, Some(&root))
            .expect_err("the decoy above the root is not selected");
        assert!(
            refused.contains("no .tightbeam-session was found at or above"),
            "{refused}"
        );

        // Positive control: with no test root the same layout selects the decoy.
        assert_eq!(
            resolve_session_workdir(&start, None, None).expect("unbounded walk finds the decoy"),
            fixture.canonicalize().expect("canonical fixture")
        );

        fs::remove_dir_all(fixture).expect("remove fixture");
    }

    #[test]
    fn r2_t2_a_marker_inside_the_test_root_is_selected() {
        let (fixture, root) = bounded_fixture();
        let session = root.join("session");
        write_scope(&session, "inside", &["inside.statute"]);
        let start = session.join("repo/src");
        fs::create_dir_all(&start).expect("create start");

        assert_eq!(
            resolve_session_workdir(&start, None, Some(&root)).expect("marker inside the root"),
            session.canonicalize().expect("canonical session")
        );

        fs::remove_dir_all(fixture).expect("remove fixture");
    }

    #[test]
    fn r2_t3_an_anchor_outside_the_test_root_is_refused() {
        let (fixture, root) = bounded_fixture();
        let outside = fixture.join("outside-session");
        write_scope(&outside, "outside", &["outside.statute"]);
        let hook_cwd = root.join("work");
        fs::create_dir_all(&hook_cwd).expect("create hook cwd");

        let refused = resolve_session_workdir(&hook_cwd, Some(&outside), Some(&root))
            .expect_err("an anchor outside the root finds nothing");
        assert!(refused.contains(SESSION_WORKDIR_ENV), "{refused}");
        assert!(
            refused.contains("no .tightbeam-session was found at or above"),
            "{refused}"
        );

        // Control: without a test root the same anchor is used.
        assert_eq!(
            resolve_session_workdir(&hook_cwd, Some(&outside), None).expect("unbounded anchor"),
            outside.canonicalize().expect("canonical outside")
        );

        fs::remove_dir_all(fixture).expect("remove fixture");
    }

    #[cfg(unix)]
    #[test]
    fn r2_t4_a_symlink_in_the_root_that_resolves_outside_is_not_followed_out() {
        use std::os::unix::fs::symlink;

        let (fixture, root) = bounded_fixture();
        let outside = fixture.join("outside-session");
        write_scope(&outside, "outside", &["outside.statute"]);
        let link = root.join("escape");
        symlink(&outside, &link).expect("link out of the root");

        let refused = resolve_session_workdir(&link, None, Some(&root))
            .expect_err("a link out of the root finds nothing");
        assert!(
            refused.contains("no .tightbeam-session was found at or above"),
            "{refused}"
        );

        // Control: without a test root the link's target marker is selected.
        assert_eq!(
            resolve_session_workdir(&link, None, None).expect("unbounded link"),
            outside.canonicalize().expect("canonical outside")
        );

        fs::remove_dir_all(fixture).expect("remove fixture");
    }
}
