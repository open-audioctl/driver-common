//! Safe allowlisted local PNG asset lookup under `$XDG_DATA_HOME/open-audioctl/assets/`.
//!
//! Vendor artwork is only loaded from explicitly allowlisted `(asset_id, relative_path)` pairs
//! confined under the configured root directory after `fs::canonicalize`, bounded to
//! [`MAX_ASSET_BYTES`] (2 MiB), and validated against the 8-byte PNG file signature.

use std::fs::{self, File};
use std::io::Read as _;
use std::path::{Component, Path, PathBuf};

use open_audioctl_contract::{AssetData, AssetProvider};

use crate::stdio::MAX_ASSET_BYTES;

/// Standard 8-byte PNG file signature (`\x89PNG\r\n\x1a\n`).
pub const PNG_MAGIC: &[u8; 8] = b"\x89PNG\r\n\x1a\n";

const ASSET_MIME_PNG: &str = "image/png";

/// Resolve the default local assets directory (`$XDG_DATA_HOME/open-audioctl/assets` or
/// `$HOME/.local/share/open-audioctl/assets`).
///
/// Returns `None` if neither `XDG_DATA_HOME` nor `HOME` is set to a non-empty absolute path;
/// never falls back to a relative `.local/share` path.
#[must_use]
pub fn default_assets_root() -> Option<PathBuf> {
    if let Some(xdg) = std::env::var_os("XDG_DATA_HOME")
        && !xdg.is_empty()
    {
        let path = PathBuf::from(xdg);
        if path.is_absolute() {
            return Some(path.join("open-audioctl").join("assets"));
        }
    }
    let home = std::env::var_os("HOME")?;
    if home.is_empty() {
        return None;
    }
    let home_path = PathBuf::from(home);
    if !home_path.is_absolute() {
        return None;
    }
    Some(
        home_path
            .join(".local")
            .join("share")
            .join("open-audioctl")
            .join("assets"),
    )
}

fn is_safe_relative_path(path: &Path) -> bool {
    let mut has_normal = false;
    for component in path.components() {
        match component {
            Component::Normal(_) => has_normal = true,
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return false,
        }
    }
    has_normal
}

/// Allowlisted local PNG asset store implementing [`AssetProvider`].
#[derive(Debug, Clone)]
pub struct LocalPngAssetStore {
    root: Option<PathBuf>,
    allowlist: Vec<(String, PathBuf)>,
}

impl LocalPngAssetStore {
    /// Construct a [`LocalPngAssetStore`] from an optional root directory and an allowlist of
    /// `(asset_id, relative_filename)` entries.
    #[must_use]
    pub fn new<I, K, P>(root: Option<PathBuf>, allowlist: I) -> Self
    where
        I: IntoIterator<Item = (K, P)>,
        K: Into<String>,
        P: Into<PathBuf>,
    {
        let entries = allowlist
            .into_iter()
            .map(|(id, path)| (id.into(), path.into()))
            .collect();
        Self {
            root,
            allowlist: entries,
        }
    }

    /// Construct a [`LocalPngAssetStore`] rooted at a specific directory (for tests or custom layouts).
    #[must_use]
    pub fn with_root<I, K, P>(root: impl Into<PathBuf>, allowlist: I) -> Self
    where
        I: IntoIterator<Item = (K, P)>,
        K: Into<String>,
        P: Into<PathBuf>,
    {
        Self::new(Some(root.into()), allowlist)
    }

    /// Construct a [`LocalPngAssetStore`] rooted at [`default_assets_root`].
    #[must_use]
    pub fn xdg_default<I, K, P>(allowlist: I) -> Self
    where
        I: IntoIterator<Item = (K, P)>,
        K: Into<String>,
        P: Into<PathBuf>,
    {
        Self::new(default_assets_root(), allowlist)
    }

    /// Return the configured root directory, if any.
    #[must_use]
    pub fn root(&self) -> Option<&Path> {
        self.root.as_deref()
    }

    fn lookup_relative_path(&self, asset_id: &str) -> Option<&Path> {
        self.allowlist
            .iter()
            .find(|(id, _)| id == asset_id)
            .map(|(_, rel)| rel.as_path())
            .filter(|rel| is_safe_relative_path(rel))
    }

    fn open_png(&self, asset_id: &str) -> Option<(File, usize)> {
        let root = self.root.as_deref()?;
        let rel = self.lookup_relative_path(asset_id)?;
        let canonical_root = fs::canonicalize(root).ok()?;
        let candidate = canonical_root.join(rel);
        let canonical_file = fs::canonicalize(&candidate).ok()?;
        if !canonical_file.starts_with(&canonical_root) {
            return None;
        }

        let min_u64 = u64::try_from(PNG_MAGIC.len()).unwrap_or(8);
        let max_u64 = u64::try_from(MAX_ASSET_BYTES).unwrap_or(u64::MAX);
        let pre_meta = fs::metadata(&canonical_file).ok()?;
        if !pre_meta.is_file() || pre_meta.len() < min_u64 || pre_meta.len() > max_u64 {
            return None;
        }

        let mut file = File::open(&canonical_file).ok()?;
        let meta = file.metadata().ok()?;
        if !meta.is_file() || meta.len() < min_u64 || meta.len() > max_u64 {
            return None;
        }

        let mut magic = [0u8; 8];
        file.read_exact(&mut magic).ok()?;
        if &magic != PNG_MAGIC {
            return None;
        }

        let total_len = usize::try_from(meta.len())
            .unwrap_or(MAX_ASSET_BYTES)
            .min(MAX_ASSET_BYTES);
        Some((file, total_len))
    }

    /// Load an allowlisted PNG asset if it exists, stays confined under `root` after
    /// canonicalization, is a regular file of at most 2 MiB, and starts with [`PNG_MAGIC`].
    #[must_use]
    pub fn get_asset(&self, asset_id: &str) -> Option<AssetData> {
        let (file, expected_len) = self.open_png(asset_id)?;
        let mut bytes = Vec::with_capacity(expected_len);
        bytes.extend_from_slice(PNG_MAGIC);

        let max_remaining = u64::try_from(MAX_ASSET_BYTES - PNG_MAGIC.len()).unwrap_or(u64::MAX);
        file.take(max_remaining.saturating_add(1))
            .read_to_end(&mut bytes)
            .ok()?;

        if bytes.len() > MAX_ASSET_BYTES || bytes.len() < expected_len {
            return None;
        }

        Some(AssetData {
            mime_type: ASSET_MIME_PNG.to_owned(),
            bytes,
        })
    }

    /// Return `true` when `asset_id` resolves to a valid local PNG asset.
    #[must_use]
    pub fn has_asset(&self, asset_id: &str) -> bool {
        self.open_png(asset_id).is_some()
    }

    /// Return `Some(asset_id)` only when `asset_id` resolves to a valid local PNG asset.
    #[must_use]
    pub fn asset_id_if_available(&self, asset_id: &str) -> Option<String> {
        self.has_asset(asset_id).then(|| asset_id.to_owned())
    }
}

impl AssetProvider for LocalPngAssetStore {
    fn get_asset(&self, asset_id: &str) -> Option<AssetData> {
        Self::get_asset(self, asset_id)
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "open-audioctl-runtime-assets-{tag}-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    #[test]
    fn loads_valid_png_and_rejects_bad_magic_oversized_and_unknown() {
        let root = temp_dir("basic");
        let store = LocalPngAssetStore::with_root(&root, [("vendor/model", "vendor/model.png")]);

        assert!(store.get_asset("vendor/model").is_none());
        assert!(store.get_asset("vendor/unknown").is_none());
        assert!(store.get_asset("../etc/passwd").is_none());

        let file_path = root.join("vendor").join("model.png");
        fs::create_dir_all(file_path.parent().expect("parent")).expect("mkdir");

        // Bad magic rejected.
        fs::write(&file_path, b"not a valid png file").expect("write bad magic");
        assert!(store.get_asset("vendor/model").is_none());
        assert!(!store.has_asset("vendor/model"));

        // Valid PNG accepted.
        let mut valid_png = PNG_MAGIC.to_vec();
        valid_png.extend_from_slice(&[0x00, 0x00, 0x00, 0x0d, b'I', b'H', b'D', b'R']);
        fs::write(&file_path, &valid_png).expect("write valid png");
        let asset = store.get_asset("vendor/model").expect("valid png loads");
        assert_eq!(asset.mime_type, "image/png");
        assert_eq!(asset.bytes, valid_png);
        assert_eq!(
            store.asset_id_if_available("vendor/model").as_deref(),
            Some("vendor/model")
        );

        // Oversized (> 2 MiB) rejected.
        let mut oversized = PNG_MAGIC.to_vec();
        oversized.resize(MAX_ASSET_BYTES + 1, 0u8);
        fs::write(&file_path, &oversized).expect("write oversized");
        assert!(store.get_asset("vendor/model").is_none());

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn rejects_symlink_escape_outside_assets_root() {
        let root = temp_dir("root");
        let outside = temp_dir("outside");

        let mut valid_png = PNG_MAGIC.to_vec();
        valid_png.extend_from_slice(&[1, 2, 3, 4]);
        let secret_file = outside.join("escaped.png");
        fs::write(&secret_file, &valid_png).expect("write outside png");

        let vendor_dir = root.join("vendor");
        fs::create_dir_all(&vendor_dir).expect("mkdir vendor");
        symlink(&secret_file, vendor_dir.join("model.png")).expect("create escaping symlink");

        let store = LocalPngAssetStore::with_root(&root, [("vendor/model", "vendor/model.png")]);
        assert!(
            store.get_asset("vendor/model").is_none(),
            "symlink escaping root must be rejected"
        );

        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&outside);
    }

    #[test]
    fn rejects_directory_and_none_root_and_parent_traversal_allowlist() {
        let root = temp_dir("dir");
        fs::create_dir_all(root.join("vendor").join("dir.png")).expect("mkdir dir.png");

        let store = LocalPngAssetStore::with_root(
            &root,
            [
                ("vendor/dir", "vendor/dir.png"),
                ("vendor/bad", "../escape.png"),
            ],
        );
        assert!(store.get_asset("vendor/dir").is_none());
        assert!(store.get_asset("vendor/bad").is_none());

        let empty_root = LocalPngAssetStore::new(None, [("vendor/dir", "vendor/dir.png")]);
        assert!(empty_root.get_asset("vendor/dir").is_none());

        let _ = fs::remove_dir_all(&root);
    }
}
