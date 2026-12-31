use super::manifest::{Manifest, PluginForm};
use flowra_plugin_sdk::PluginError;
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{Cursor, Read};
use std::path::{Component, Path, PathBuf};

pub(crate) const MANIFEST_FILE: &str = "plugin.toml";
pub(crate) const SCHEMA_FILE: &str = "schema.json";
pub(crate) const ARTIFACT_FILE: &str = "plugin.wasm";

const PROCESS_FILE: &str = "plugin.py";
const NATIVE_FILE: &str = "plugin.bin";

pub(crate) const MAX_MANIFEST_BYTES: u64 = 32 * 1024;
pub(crate) const MAX_SCHEMA_BYTES: u64 = 64 * 1024;
pub(crate) const MAX_ARTIFACT_BYTES: u64 = 4 * 1024 * 1024;
pub(crate) const MAX_NATIVE_ARTIFACT_BYTES: u64 = 32 * 1024 * 1024;
pub(crate) const MAX_ARCHIVE_BYTES: u64 = 36 * 1024 * 1024;
pub(crate) const MAX_ARCHIVE_ENTRIES: usize = 64;
const MAX_UNPACKED_BYTES: u64 = 64 * 1024 * 1024;
/// Browser/management offline import accepts only the three root files that
/// make up a complete Rust package. Extra entries (including any install hook
/// or script) are rejected instead of being silently ignored.
const IMPORT_ENTRIES: [&str; 5] = [
    MANIFEST_FILE,
    SCHEMA_FILE,
    ARTIFACT_FILE,
    PROCESS_FILE,
    NATIVE_FILE,
];

#[derive(Debug)]
pub(crate) struct Package {
    pub manifest: Manifest,
    pub form: PluginForm,
    pub bytes: Vec<u8>,
    /// Lowercase hex SHA-256 of the executable artifact.
    pub digest: String,
    /// Local install channel observed by `Package::load`: `directory` or
    /// `archive`. The source path itself is never persisted.
    pub install_kind: Option<&'static str>,
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn missing(file: &str) -> PluginError {
    if file == ARTIFACT_FILE || file == PROCESS_FILE || file == NATIVE_FILE {
        PluginError::new("missing_artifact")
    } else if file == MANIFEST_FILE {
        PluginError::new("missing_manifest")
    } else {
        PluginError::new("missing_schema")
    }
}

fn read_limited(path: &Path, limit: u64) -> Result<Vec<u8>, PluginError> {
    let file = File::open(path).map_err(|_| PluginError::new("invalid_package"))?;
    let mut bytes = Vec::new();
    file.take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| PluginError::new("invalid_package"))?;
    if bytes.len() as u64 > limit {
        return Err(PluginError::new("package_too_large"));
    }
    Ok(bytes)
}

/// Load one of the three files from an extracted package directory. Symlinks
/// are never followed, so a package cannot point at host files.
fn read_package_file(directory: &Path, name: &str, limit: u64) -> Result<Vec<u8>, PluginError> {
    let path: PathBuf = directory.join(name);
    let metadata = fs::symlink_metadata(&path).map_err(|_| missing(name))?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(PluginError::new("unsafe_package_entry"));
    }
    if metadata.len() > limit {
        return Err(PluginError::new("package_too_large"));
    }
    read_limited(&path, limit)
}

fn parse_manifest(manifest: &[u8]) -> Result<Manifest, PluginError> {
    let manifest = std::str::from_utf8(manifest)
        .map_err(|_| PluginError::at("invalid_manifest", "/plugin"))?;
    Manifest::parse(manifest)
}

fn finish(manifest: Manifest, schema: &[u8], bytes: Vec<u8>) -> Result<Package, PluginError> {
    let schema =
        std::str::from_utf8(schema).map_err(|_| PluginError::at("invalid_schema", "/form"))?;
    let form = PluginForm::parse(schema)?;
    let limit = if manifest.native_plugin() {
        MAX_NATIVE_ARTIFACT_BYTES
    } else {
        MAX_ARTIFACT_BYTES
    };
    if bytes.len() as u64 > limit {
        return Err(PluginError::new("package_too_large"));
    }
    if manifest.native_plugin() {
        validate_native_artifact(&bytes)?;
    } else if manifest.process_plugin() {
        if bytes.is_empty() || bytes.contains(&0) || std::str::from_utf8(&bytes).is_err() {
            return Err(PluginError::new("invalid_process_source"));
        }
    } else {
        super::runtime::validate_artifact(&bytes, &manifest.permissions)?;
    }
    let digest = sha256_hex(&bytes);
    Ok(Package {
        manifest,
        form,
        bytes,
        digest,
        install_kind: None,
    })
}

fn from_directory(directory: &Path) -> Result<Package, PluginError> {
    let manifest = read_package_file(directory, MANIFEST_FILE, MAX_MANIFEST_BYTES)?;
    let schema = read_package_file(directory, SCHEMA_FILE, MAX_SCHEMA_BYTES)?;
    let manifest = parse_manifest(&manifest)?;
    let (file, limit) = if manifest.native_plugin() {
        (NATIVE_FILE, MAX_NATIVE_ARTIFACT_BYTES)
    } else if manifest.process_plugin() {
        (PROCESS_FILE, MAX_ARTIFACT_BYTES)
    } else {
        (ARTIFACT_FILE, MAX_ARTIFACT_BYTES)
    };
    let bytes = read_package_file(directory, file, limit)?;
    finish(manifest, &schema, bytes)
}

/// Native plugins are OS executables, never scripts. The static check rejects
/// obvious scripts before installation; the OS loader remains the authority
/// at execution time. A wrong-architecture or corrupted executable is
/// rejected by the host and never silently downgraded to an interpreter.
fn validate_native_artifact(bytes: &[u8]) -> Result<(), PluginError> {
    // Validate the target and format, not only a two-byte magic. The
    // operating system loader still validates the full program on launch.
    let valid = if cfg!(windows) {
        let machine: u16 = if cfg!(target_arch = "x86_64") {
            0x8664
        } else if cfg!(target_arch = "aarch64") {
            0xaa64
        } else {
            return Err(PluginError::new("invalid_native_artifact"));
        };
        bytes.starts_with(b"MZ")
            && bytes.get(60..64).is_some_and(|offset| {
                let start = u32::from_le_bytes(offset.try_into().unwrap()) as usize;
                bytes.get(start..).is_some_and(|pe| {
                    pe.len() >= 24
                        && pe.starts_with(b"PE\0\0")
                        && pe[4..6] == machine.to_le_bytes()
                        && pe[22] & 2 != 0
                        && pe[23] & 0x20 == 0
                })
            })
    } else if cfg!(target_os = "linux") {
        let machine: u16 = if cfg!(target_arch = "x86_64") {
            62
        } else if cfg!(target_arch = "aarch64") {
            183
        } else {
            return Err(PluginError::new("invalid_native_artifact"));
        };
        bytes.len() >= 64
            && bytes.starts_with(b"\x7fELF\x02\x01\x01")
            && matches!(bytes[16..18], [2 | 3, 0])
            && bytes[18..20] == machine.to_le_bytes()
    } else {
        false
    };
    if valid {
        Ok(())
    } else {
        Err(PluginError::new("invalid_native_artifact"))
    }
}

fn safe_entry_path(path: &Path) -> Result<Option<&str>, PluginError> {
    let mut name = None;
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::Normal(part) => {
                if name.is_some() {
                    // The package contract keeps the three files at the root.
                    return Ok(None);
                }
                let Some(part) = part.to_str() else {
                    return Err(PluginError::new("unsafe_package_entry"));
                };
                name = Some(part);
            }
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(PluginError::new("unsafe_package_entry"));
            }
        }
    }
    Ok(name)
}

/// Read a plain `.tar` package. Every entry must stay at the archive root;
/// links, special files and traversal paths are rejected before extraction.
fn from_tar(bytes: Vec<u8>, strict: bool) -> Result<Package, PluginError> {
    let mut archive = tar::Archive::new(Cursor::new(&bytes));
    let entries = archive
        .entries()
        .map_err(|_| PluginError::new("invalid_package"))?;
    let mut manifest = None;
    let mut schema = None;
    let mut wasm = None;
    let mut process = None;
    let mut native_bin = None;
    let mut count = 0usize;
    let mut declared = 0u64;
    for entry in entries {
        count += 1;
        if count > MAX_ARCHIVE_ENTRIES {
            return Err(PluginError::new("too_many_entries"));
        }
        let mut entry = entry.map_err(|_| PluginError::new("invalid_package"))?;
        let kind = entry.header().entry_type();
        let path = entry
            .path()
            .map_err(|_| PluginError::new("unsafe_package_entry"))?;
        // A backslash is a separator on Windows and a plain character on Unix;
        // reject it outright so the same archive can never mean two paths.
        if path
            .as_os_str()
            .as_encoded_bytes()
            .iter()
            .any(|byte| *byte == b'\\' || *byte == 0)
        {
            return Err(PluginError::new("unsafe_package_entry"));
        }
        let Some(name) = safe_entry_path(&path)? else {
            if kind.is_file() || kind.is_symlink() || kind.is_hard_link() {
                // Nested files are not part of the executable payload. Still
                // reject links so no unsafe entry can hide in the archive.
                if kind.is_symlink() || kind.is_hard_link() {
                    return Err(PluginError::new("unsafe_package_entry"));
                }
                if strict {
                    // Offline import keeps the package at the archive root:
                    // no hooks, scripts or nested resources are accepted.
                    return Err(PluginError::new("unexpected_package_entry"));
                }
            }
            continue;
        };
        if kind.is_symlink() || kind.is_hard_link() {
            return Err(PluginError::new("unsafe_package_entry"));
        }
        if kind.is_dir() {
            continue;
        }
        if !kind.is_file() {
            return Err(PluginError::new("unsafe_package_entry"));
        }
        if strict && !IMPORT_ENTRIES.contains(&name) {
            return Err(PluginError::new("unexpected_package_entry"));
        }
        let size = entry
            .header()
            .size()
            .map_err(|_| PluginError::new("invalid_package"))?;
        declared = declared
            .checked_add(size)
            .ok_or_else(|| PluginError::new("package_too_large"))?;
        if declared > MAX_UNPACKED_BYTES {
            return Err(PluginError::new("package_too_large"));
        }
        let slot = match name {
            MANIFEST_FILE => (&mut manifest, MAX_MANIFEST_BYTES as usize),
            SCHEMA_FILE => (&mut schema, MAX_SCHEMA_BYTES as usize),
            PROCESS_FILE => (&mut process, MAX_ARTIFACT_BYTES as usize),
            ARTIFACT_FILE => (&mut wasm, MAX_ARTIFACT_BYTES as usize),
            NATIVE_FILE => (&mut native_bin, MAX_NATIVE_ARTIFACT_BYTES as usize),
            _ => continue,
        };
        if size > slot.1 as u64 {
            return Err(PluginError::new("package_too_large"));
        }
        if slot.0.is_some() {
            return Err(PluginError::new("duplicate_package_entry"));
        }
        let mut content = Vec::with_capacity(size as usize);
        entry
            .by_ref()
            .take(slot.1 as u64 + 1)
            .read_to_end(&mut content)
            .map_err(|_| PluginError::new("invalid_package"))?;
        if content.len() > slot.1 {
            return Err(PluginError::new("package_too_large"));
        }
        *slot.0 = Some(content);
    }
    let manifest = manifest.ok_or_else(|| missing(MANIFEST_FILE))?;
    let schema = schema.ok_or_else(|| missing(SCHEMA_FILE))?;
    let manifest = parse_manifest(&manifest)?;
    let bytes = if manifest.native_plugin() {
        if strict && (wasm.is_some() || process.is_some()) {
            return Err(PluginError::new("unexpected_package_entry"));
        }
        native_bin
    } else if manifest.process_plugin() {
        if strict && (wasm.is_some() || native_bin.is_some()) {
            return Err(PluginError::new("unexpected_package_entry"));
        }
        process
    } else {
        if strict && (native_bin.is_some() || process.is_some()) {
            return Err(PluginError::new("unexpected_package_entry"));
        }
        wasm
    }
    .ok_or_else(|| missing(ARTIFACT_FILE))?;
    finish(manifest, &schema, bytes)
}

impl Package {
    /// Load a package from a directory or a plain `.tar` archive.
    pub fn load(path: &Path) -> Result<Self, PluginError> {
        let metadata =
            fs::symlink_metadata(path).map_err(|_| PluginError::new("package_not_found"))?;
        if metadata.file_type().is_symlink() {
            return Err(PluginError::new("unsafe_package_entry"));
        }
        if metadata.is_dir() {
            let mut package = from_directory(path)?;
            package.install_kind = Some("directory");
            return Ok(package);
        }
        if !metadata.is_file() {
            return Err(PluginError::new("invalid_package"));
        }
        if metadata.len() > MAX_ARCHIVE_BYTES {
            return Err(PluginError::new("package_too_large"));
        }
        let bytes = read_limited(path, MAX_ARCHIVE_BYTES)?;
        let mut package = from_tar(bytes, false)?;
        package.install_kind = Some("archive");
        Ok(package)
    }

    /// Parse a package uploaded through the management API. Only an
    /// uncompressed tar of the three root files is accepted. Zip/gzip are
    /// rejected explicitly (no extraction path for them exists), and the
    /// strict entry check keeps install hooks/scripts out of the package.
    /// Parsing is entirely static: nothing is executed, imported or fetched.
    pub fn load_import(bytes: Vec<u8>) -> Result<Self, PluginError> {
        if bytes.is_empty() {
            return Err(PluginError::new("invalid_package"));
        }
        if bytes.len() as u64 > MAX_ARCHIVE_BYTES {
            return Err(PluginError::new("package_too_large"));
        }
        let is_zip = bytes.starts_with(b"PK\x03\x04")
            || bytes.starts_with(b"PK\x05\x06")
            || bytes.starts_with(b"PK\x07\x08");
        if is_zip || bytes.starts_with(&[0x1f, 0x8b]) {
            return Err(PluginError::detail(
                "unsupported_package_format",
                None,
                "offline import accepts only an uncompressed .tar package (no zip/gzip); repack the three root files as a plain tar",
            ));
        }
        let mut package = from_tar(bytes, true)?;
        package.install_kind = Some("upload");
        Ok(package)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_package(directory: &Path, manifest: &str, schema: &str, wasm: &[u8]) {
        fs::create_dir_all(directory).unwrap();
        fs::write(directory.join(MANIFEST_FILE), manifest).unwrap();
        fs::write(directory.join(SCHEMA_FILE), schema).unwrap();
        fs::write(directory.join(ARTIFACT_FILE), wasm).unwrap();
    }

    fn asset_wasm() -> &'static [u8] {
        include_bytes!("../../../../examples/plugins/normalize/plugin.wasm")
    }

    fn manifest() -> String {
        r#"[plugin]
id = "org.example.normalize"
name = "规范字段"
version = "0.1.0"
type = "transform"
category = "数据清洗"
description = "清理空白。"
sdk_version = 1
"#
        .into()
    }

    fn schema() -> &'static str {
        r#"{"fields":[
            {"key":"column","label":"输入字段","component":"column-select","required":true}
        ]}"#
    }

    #[test]
    fn directory_package_is_loaded_and_digest_matches_artifact() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("pkg");
        write_package(&dir, &manifest(), schema(), asset_wasm());
        let package = Package::load(&dir).unwrap();
        assert_eq!(package.manifest.id, "org.example.normalize");
        assert_eq!(package.digest, sha256_hex(asset_wasm()));
        assert_eq!(package.digest.len(), 64);
    }

    #[test]
    fn missing_artifact_symlinks_and_traversal_are_rejected() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("pkg");
        write_package(&dir, &manifest(), schema(), asset_wasm());
        fs::remove_file(dir.join(ARTIFACT_FILE)).unwrap();
        assert_eq!(Package::load(&dir).unwrap_err().code, "missing_artifact");
        fs::write(dir.join(ARTIFACT_FILE), asset_wasm()).unwrap();
        fs::write(dir.join("extra.txt"), b"x").unwrap();
        assert!(Package::load(&dir).is_ok());

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(dir.join(ARTIFACT_FILE), dir.join("link.wasm")).unwrap();
            fs::remove_file(dir.join(ARTIFACT_FILE)).unwrap();
            std::os::unix::fs::symlink(dir.join("link.wasm"), dir.join(ARTIFACT_FILE)).unwrap();
            assert_eq!(
                Package::load(&dir).unwrap_err().code,
                "unsafe_package_entry"
            );
        }

        let tar_path = tmp.path().join("bad.tar");
        let mut builder = tar::Builder::new(Vec::new());
        let mut header = tar::Header::new_gnu();
        header.set_size(2);
        header.set_mode(0o644);
        let name = b"../plugin.wasm";
        {
            let gnu = header.as_gnu_mut().unwrap();
            gnu.name[..name.len()].copy_from_slice(name);
        }
        header.set_cksum();
        builder.append(&header, &b"xx"[..]).unwrap();
        let bytes = builder.into_inner().unwrap();
        fs::write(&tar_path, bytes).unwrap();
        assert_eq!(
            Package::load(&tar_path).unwrap_err().code,
            "unsafe_package_entry"
        );
    }

    #[test]
    fn valid_tar_package_and_missing_members() {
        let tmp = tempfile::tempdir().unwrap();
        let tar_path = tmp.path().join("plugin.tar");
        let builder = tar::Builder::new(Vec::new());
        let mut archive = builder;
        let mut add = |name: &str, bytes: &[u8]| {
            let mut header = tar::Header::new_gnu();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            archive.append_data(&mut header, name, bytes).unwrap();
        };
        add(MANIFEST_FILE, manifest().as_bytes());
        add(SCHEMA_FILE, schema().as_bytes());
        add(ARTIFACT_FILE, asset_wasm());
        let bytes = archive.into_inner().unwrap();
        fs::write(&tar_path, bytes).unwrap();
        let package = Package::load(&tar_path).unwrap();
        assert_eq!(
            package.manifest.kind,
            super::super::manifest::PluginKind::Transform
        );

        let mut bad = tar::Builder::new(Vec::new());
        let mut header = tar::Header::new_gnu();
        header.set_size(manifest().len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        bad.append_data(&mut header, MANIFEST_FILE, manifest().as_bytes())
            .unwrap();
        let mut header = tar::Header::new_gnu();
        header.set_size(schema().len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        bad.append_data(&mut header, SCHEMA_FILE, schema().as_bytes())
            .unwrap();
        fs::write(&tar_path, bad.into_inner().unwrap()).unwrap();
        assert_eq!(
            Package::load(&tar_path).unwrap_err().code,
            "missing_artifact"
        );
    }

    #[test]
    fn native_package_requires_os_executable_not_a_script() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("native");
        fs::create_dir_all(&dir).unwrap();
        let manifest = r#"[plugin]
id = "org.example.native-source"
name = "原生示例源"
version = "0.1.0"
type = "source"
category = "示例"
description = "原生可执行文件静态检查。"
sdk_version = 1
permissions = ["rust-source-v1"]
"#;
        fs::write(dir.join(MANIFEST_FILE), manifest).unwrap();
        fs::write(dir.join(SCHEMA_FILE), r#"{"fields":[]}"#).unwrap();
        let mut header = vec![0u8; 128];
        if cfg!(windows) {
            header[..2].copy_from_slice(b"MZ");
            header[60] = 64;
            header[64..68].copy_from_slice(b"PE\0\0");
            header[68..70].copy_from_slice(if cfg!(target_arch = "x86_64") {
                &[0x64, 0x86]
            } else {
                &[0x64, 0xaa]
            });
            header[86] = 2;
        } else {
            header[..7].copy_from_slice(b"\x7fELF\x02\x01\x01");
            header[16] = 2;
            header[18] = if cfg!(target_arch = "x86_64") {
                62
            } else {
                183
            };
        }
        let header = header.as_slice();
        assert!(validate_native_artifact(&header[..20]).is_err());
        fs::write(dir.join(NATIVE_FILE), header).unwrap();
        let package = Package::load(&dir).unwrap();
        assert!(package.manifest.native_source() && !package.manifest.process_source());
        assert_eq!(package.digest, sha256_hex(header));

        fs::write(
            dir.join(NATIVE_FILE),
            b"#!/usr/bin/env python3\nprint('not a native executable')\n",
        )
        .unwrap();
        assert_eq!(
            Package::load(&dir).unwrap_err().code,
            "invalid_native_artifact"
        );
        fs::remove_file(dir.join(NATIVE_FILE)).unwrap();
        fs::write(
            dir.join(PROCESS_FILE),
            b"print('wrong legacy file for native permission')\n",
        )
        .unwrap();
        assert_eq!(Package::load(&dir).unwrap_err().code, "missing_artifact");
    }
}
