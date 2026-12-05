//! Git checkout and warm build-cache scanner for the workspace volume.
//!
//! Remote and branch come straight from `.git/config` and `.git/HEAD`, which is
//! the same answer `git config remote.origin.url` / `git rev-parse --abbrev-ref
//! HEAD` give without spawning git for every repo. Linked worktrees (`.git` file
//! with `gitdir:`) are followed.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use herdr_proto::RepoInfo;
use notify::{RecursiveMode, Watcher};
use tokio::sync::mpsc;

pub const MAX_DEPTH: usize = 3;
pub const WARM_CACHE_DIRS: &[&str] = &[
    "target",
    "node_modules",
    ".venv",
    "venv",
    ".cargo",
    "__pycache__",
];
const SKIP_DIRS: &[&str] = &[
    "node_modules",
    "target",
    ".venv",
    "venv",
    "__pycache__",
    ".cache",
    "lost+found",
];

/// Scan `root` (to [`MAX_DEPTH`]) for git working trees. Sorted by path.
pub fn scan(root: &Path) -> Vec<RepoInfo> {
    let mut out = Vec::new();
    walk(root, 0, &mut out);
    out.sort_by(|a, b| a.path.cmp(&b.path));
    out
}

fn walk(dir: &Path, depth: usize, out: &mut Vec<RepoInfo>) {
    let dot_git = dir.join(".git");
    if dot_git.exists() {
        if let Some(info) = inspect_repo(dir, &dot_git) {
            out.push(info);
        }
        return; // never descend into a repo's own tree
    }
    if depth >= MAX_DEPTH {
        return;
    }
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    let mut children: Vec<PathBuf> = rd
        .filter_map(Result::ok)
        .filter(|e| e.file_type().map(|t| t.is_dir()).unwrap_or(false))
        .filter(|e| {
            let n = e.file_name();
            let n = n.to_string_lossy();
            !n.starts_with('.') && !SKIP_DIRS.contains(&n.as_ref())
        })
        .map(|e| e.path())
        .collect();
    children.sort();
    for c in children {
        walk(&c, depth + 1, out);
    }
}

fn inspect_repo(work: &Path, dot_git: &Path) -> Option<RepoInfo> {
    let git_dir = resolve_git_dir(work, dot_git)?;
    let common = std::fs::read_to_string(git_dir.join("commondir"))
        .ok()
        .map(|c| git_dir.join(c.trim()))
        .unwrap_or_else(|| git_dir.clone());
    let remote = std::fs::read_to_string(common.join("config"))
        .ok()
        .and_then(|c| parse_origin_url(&c));
    let branch = std::fs::read_to_string(git_dir.join("HEAD"))
        .ok()
        .map(|h| parse_head(&h));
    let has_warm_cache = WARM_CACHE_DIRS.iter().any(|d| work.join(d).is_dir());
    Some(RepoInfo {
        path: work.to_string_lossy().into_owned(),
        remote,
        branch,
        has_warm_cache,
    })
}

fn resolve_git_dir(work: &Path, dot_git: &Path) -> Option<PathBuf> {
    if dot_git.is_dir() {
        return Some(dot_git.to_path_buf());
    }
    let s = std::fs::read_to_string(dot_git).ok()?;
    let p = s.trim().strip_prefix("gitdir:")?.trim();
    let p = Path::new(p);
    Some(if p.is_absolute() {
        p.to_path_buf()
    } else {
        work.join(p)
    })
}

/// `url` of `[remote "origin"]` in a git config file.
pub fn parse_origin_url(config: &str) -> Option<String> {
    let mut in_origin = false;
    for line in config.lines() {
        let l = line.trim();
        if l.starts_with('[') {
            in_origin = l.replace(' ', "") == "[remote\"origin\"]";
            continue;
        }
        if in_origin {
            if let Some((k, v)) = l.split_once('=') {
                if k.trim() == "url" {
                    return Some(v.trim().to_string());
                }
            }
        }
    }
    None
}

/// Branch name from `.git/HEAD`, or `HEAD` when detached.
pub fn parse_head(head: &str) -> String {
    let h = head.trim();
    match h.strip_prefix("ref:") {
        Some(r) => r
            .trim()
            .strip_prefix("refs/heads/")
            .unwrap_or(r.trim())
            .to_string(),
        None => "HEAD".to_string(),
    }
}

/// Directories to watch (non-recursively) so new repos, branch switches and
/// new cache dirs are noticed without a recursive inotify watch over
/// `node_modules` and `target`.
fn watch_set(root: &Path, repos: &[RepoInfo]) -> BTreeSet<PathBuf> {
    let mut set = BTreeSet::new();
    fn dirs(dir: &Path, depth: usize, set: &mut BTreeSet<PathBuf>) {
        if dir.join(".git").exists() {
            return;
        }
        set.insert(dir.to_path_buf());
        if depth + 1 >= MAX_DEPTH {
            return;
        }
        if let Ok(rd) = std::fs::read_dir(dir) {
            for e in rd.filter_map(Result::ok) {
                let n = e.file_name();
                let n = n.to_string_lossy();
                if e.file_type().map(|t| t.is_dir()).unwrap_or(false)
                    && !n.starts_with('.')
                    && !SKIP_DIRS.contains(&n.as_ref())
                {
                    dirs(&e.path(), depth + 1, set);
                }
            }
        }
    }
    dirs(root, 0, &mut set);
    for r in repos {
        let p = PathBuf::from(&r.path);
        set.insert(p.clone());
        if p.join(".git").is_dir() {
            set.insert(p.join(".git"));
        }
    }
    set
}

/// Scan now, then rescan on filesystem changes (debounced) and every
/// `fallback` interval. Sends a snapshot whenever the result changes.
pub async fn watch(
    root: PathBuf,
    debounce: Duration,
    fallback: Duration,
    tx: mpsc::Sender<Vec<RepoInfo>>,
) {
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel::<()>();
    let mut watcher =
        match notify::recommended_watcher(move |res: notify::Result<notify::Event>| {
            if res.is_ok() {
                let _ = ev_tx.send(());
            }
        }) {
            Ok(w) => Some(w),
            Err(e) => {
                tracing::warn!(
                    "filesystem watcher unavailable ({e}); rescanning every {fallback:?}"
                );
                None
            }
        };
    let mut watched: BTreeSet<PathBuf> = BTreeSet::new();
    let mut last: Option<Vec<RepoInfo>> = None;
    loop {
        let r = root.clone();
        let repos = tokio::task::spawn_blocking(move || scan(&r))
            .await
            .unwrap_or_default();
        if let Some(w) = watcher.as_mut() {
            let r = root.clone();
            let rr = repos.clone();
            let want = tokio::task::spawn_blocking(move || watch_set(&r, &rr))
                .await
                .unwrap_or_default();
            for gone in watched.difference(&want) {
                let _ = w.unwatch(gone);
            }
            for new in want.difference(&watched) {
                if let Err(e) = w.watch(new, RecursiveMode::NonRecursive) {
                    tracing::debug!(path = %new.display(), "watch failed: {e}");
                }
            }
            watched = want;
        }
        if last.as_ref() != Some(&repos) {
            if tx.send(repos.clone()).await.is_err() {
                return;
            }
            last = Some(repos);
        }
        // Wait for a change (or the fallback tick), then let the burst settle.
        tokio::select! {
            ev = ev_rx.recv() => {
                if ev.is_none() { tokio::time::sleep(fallback).await; }
                tokio::time::sleep(debounce).await;
                while ev_rx.try_recv().is_ok() {}
            }
            _ = tokio::time::sleep(fallback) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mkrepo(dir: &Path, remote: Option<&str>, head: &str) {
        std::fs::create_dir_all(dir.join(".git")).unwrap();
        std::fs::write(dir.join(".git/HEAD"), head).unwrap();
        let mut cfg = String::from("[core]\n\tbare = false\n");
        if let Some(r) = remote {
            cfg.push_str(&format!(
                "[remote \"origin\"]\n\turl = {r}\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n"
            ));
        }
        std::fs::write(dir.join(".git/config"), cfg).unwrap();
    }

    #[test]
    fn finds_repos_and_caches() {
        let d = tempfile::tempdir().unwrap();
        let root = d.path();
        mkrepo(
            &root.join("app"),
            Some("git@github.com:o/app.git"),
            "ref: refs/heads/main\n",
        );
        std::fs::create_dir_all(root.join("app/target")).unwrap();
        mkrepo(&root.join("org/lib"), None, "0123456789abcdef\n");
        mkrepo(&root.join("a/b/c/too-deep"), None, "ref: refs/heads/x\n");
        // a repo inside node_modules must be ignored
        mkrepo(
            &root.join("app/node_modules/dep"),
            None,
            "ref: refs/heads/x\n",
        );

        let repos = scan(root);
        assert_eq!(repos.len(), 2, "{repos:#?}");
        let app = &repos[0];
        assert!(app.path.ends_with("app"));
        assert_eq!(app.remote.as_deref(), Some("git@github.com:o/app.git"));
        assert_eq!(app.branch.as_deref(), Some("main"));
        assert!(app.has_warm_cache);
        let lib = &repos[1];
        assert_eq!(lib.branch.as_deref(), Some("HEAD"));
        assert!(!lib.has_warm_cache);
        assert_eq!(lib.name(), "lib");
    }

    #[test]
    fn worktree_gitdir_file() {
        let d = tempfile::tempdir().unwrap();
        let main = d.path().join("main");
        mkrepo(
            &main,
            Some("https://x/y/proj.git"),
            "ref: refs/heads/main\n",
        );
        let wt_git = main.join(".git/worktrees/feat");
        std::fs::create_dir_all(&wt_git).unwrap();
        std::fs::write(wt_git.join("HEAD"), "ref: refs/heads/feature\n").unwrap();
        std::fs::write(wt_git.join("commondir"), "../..\n").unwrap();
        let wt = d.path().join("feat");
        std::fs::create_dir_all(&wt).unwrap();
        std::fs::write(wt.join(".git"), format!("gitdir: {}\n", wt_git.display())).unwrap();
        let repos = scan(d.path());
        let f = repos.iter().find(|r| r.path.ends_with("feat")).unwrap();
        assert_eq!(f.branch.as_deref(), Some("feature"));
        assert_eq!(f.remote.as_deref(), Some("https://x/y/proj.git"));
    }

    #[tokio::test]
    async fn watcher_reports_new_repo() {
        let d = tempfile::tempdir().unwrap();
        let (tx, mut rx) = mpsc::channel(4);
        let root = d.path().to_path_buf();
        tokio::spawn(watch(
            root.clone(),
            Duration::from_millis(50),
            Duration::from_millis(300),
            tx,
        ));
        assert!(rx.recv().await.unwrap().is_empty());
        mkrepo(&root.join("new"), None, "ref: refs/heads/main\n");
        let snap = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snap.len(), 1);
    }
}
