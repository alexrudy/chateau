//! Unix socket listeners which clean up their socket files.

use std::fs;
use std::io;
use std::ops::Deref;
use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _};
use std::path::{Path, PathBuf};

use crate::stream::unix::{UnixListener, UnixStream};

/// A unix socket listener which removes its socket file when dropped.
///
/// Listeners for sockets passed by systemd never remove the file, which systemd owns.
///
/// For other listeners, the file is only removed if it is still the one created by this listener, so that a
/// socket since created at the same path is left alone. Nothing is removed if the process
/// exits without dropping the listener; binding the same path again removes the stale file.
#[derive(Debug)]
pub struct BindUnixListener {
    listener: UnixListener,
    /// The socket file to remove, if this listener created it.
    created: Option<(PathBuf, FileId)>,
}

impl BindUnixListener {
    /// Bind to a path, first removing any socket there which nothing is listening on.
    pub(super) async fn bind(path: &Path) -> io::Result<Self> {
        remove_stale(path).await?;
        let listener = UnixListener::bind(path)?;

        // Resolved now, so that changing directory doesn't affect removing the file.
        let path = std::path::absolute(path)?;
        let file = FileId::of(&fs::symlink_metadata(&path)?);

        Ok(Self {
            listener,
            created: Some((path, file)),
        })
    }

    /// Wrap a listener whose socket file belongs to someone else.
    pub(super) fn inherited(listener: UnixListener) -> Self {
        Self {
            listener,
            created: None,
        }
    }

    pub(super) fn listener_mut(&mut self) -> &mut UnixListener {
        &mut self.listener
    }
}

impl Deref for BindUnixListener {
    type Target = UnixListener;

    fn deref(&self) -> &Self::Target {
        &self.listener
    }
}

impl Drop for BindUnixListener {
    // This runs while the socket is still open, so its inode can't have been reused.
    fn drop(&mut self) {
        let Some((path, file)) = &self.created else {
            return;
        };
        let ours = fs::symlink_metadata(path).is_ok_and(|metadata| FileId::of(&metadata) == *file);

        if ours {
            if let Err(error) = fs::remove_file(path) {
                tracing::warn!(path = %path.display(), "unable to remove socket file: {error}");
            }
        }
    }
}

/// Identifies a file, regardless of the path used to reach it.
#[derive(Debug, PartialEq, Eq)]
struct FileId {
    device: u64,
    inode: u64,
}

impl FileId {
    fn of(metadata: &fs::Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        }
    }
}

/// Remove a socket file left behind by a listener which no longer exists.
///
/// Anything which isn't a socket, or which accepts a connection, is an error.
async fn remove_stale(path: &Path) -> io::Result<()> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };

    if !metadata.file_type().is_socket() {
        return Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            "path exists and is not a socket",
        ));
    }

    match UnixStream::connect(path).await {
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            "another listener is using this socket",
        )),
        Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => fs::remove_file(path),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A path in the temporary directory, which is removed when dropped.
    struct TempPath(PathBuf);

    impl TempPath {
        fn new(name: &str) -> Self {
            let path = std::env::temp_dir().join(format!("ch-{name}-{}", std::process::id()));
            let _ = fs::remove_file(&path);
            Self(path)
        }
    }

    impl Drop for TempPath {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.0);
        }
    }

    #[tokio::test]
    async fn removes_the_socket_when_dropped() {
        let path = TempPath::new("drop");
        let listener = BindUnixListener::bind(&path.0).await.unwrap();
        assert!(path.0.exists());

        drop(listener);
        assert!(!path.0.exists());
    }

    #[tokio::test]
    async fn replaces_a_stale_socket() {
        let path = TempPath::new("stale");
        drop(std::os::unix::net::UnixListener::bind(&path.0).unwrap());
        assert!(path.0.exists());

        BindUnixListener::bind(&path.0).await.unwrap();
    }

    #[tokio::test]
    async fn leaves_a_live_socket() {
        let path = TempPath::new("live");
        let _listener = BindUnixListener::bind(&path.0).await.unwrap();

        let error = BindUnixListener::bind(&path.0).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
        UnixStream::connect(&path.0).await.unwrap();
    }

    #[tokio::test]
    async fn leaves_other_files() {
        let path = TempPath::new("file");
        fs::write(&path.0, "keep").unwrap();

        let error = BindUnixListener::bind(&path.0).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
        assert_eq!(fs::read_to_string(&path.0).unwrap(), "keep");
    }

    #[tokio::test]
    async fn leaves_a_replacement_when_dropped() {
        let path = TempPath::new("swap");
        let listener = BindUnixListener::bind(&path.0).await.unwrap();

        fs::remove_file(&path.0).unwrap();
        let _replacement = std::os::unix::net::UnixListener::bind(&path.0).unwrap();

        drop(listener);
        assert!(path.0.exists());
    }
}
